use super::*;
use crate::cache::FileVersionId;
#[cfg(feature = "shuttle")]
use crate::io::sync::Mutex;
#[cfg(not(loom))]
use crate::io::sync::thread;
use crate::io::test_schedule::TestSchedule;

fn pool(chunk_count: u32) -> MemoryPool {
    MemoryPool::new(chunk_count).unwrap()
}

#[test]
fn empty_pool_has_no_mapping_or_chunks() {
    TestSchedule::once(|| {
        let pool = pool(0);
        assert!(pool.inner.memory.is_none());
        assert_eq!(pool.free_count(), 0);
        assert_eq!(pool.caller_pinned_chunks(), 0);
        assert!(pool.allocate().is_none());
    });
}

fn fill(writer: &mut MemoryChunkWriter<'_>, block: BlockKey) {
    let bytes = writer.bytes_mut();
    bytes.fill(block.file_version().get() as u8);
    bytes[..8].copy_from_slice(&block.file_version().get().to_le_bytes());
    bytes[8..12].copy_from_slice(&block.index().to_le_bytes());
}

fn holds_its_block(reader: &MemoryChunkReader<'_>) -> bool {
    let (block, bytes) = (reader.block(), reader.bytes());
    let tag = block.file_version().get() as u8;
    bytes[..8] == block.file_version().get().to_le_bytes()
        && bytes[8..12] == block.index().to_le_bytes()
        && bytes
            .chunks(PAGE_SIZE)
            .all(|page| page[PAGE_SIZE - 1] == tag)
}

fn publish(pool: &MemoryPool, block: BlockKey) -> ChunkId {
    let mut writer = pool.allocate().unwrap();
    fill(&mut writer, block);
    writer.publish(block).chunk()
}

fn striped_chunk() -> (Arc<MemoryPool>, ChunkId, BlockKey, Bytes) {
    let pool = Arc::new(pool(2));
    let block = BlockKey::new(FileVersionId::new(7), 0);
    let mut writer = pool.allocate().unwrap();
    writer.bytes_mut()[0] = 77;
    let reader = writer.publish(block);
    let chunk = reader.chunk();
    let unstriped = reader.try_into_bytes(0..1).ok().unwrap();
    let bytes = pool
        .read(chunk, block)
        .unwrap()
        .try_into_bytes(0..1)
        .ok()
        .unwrap();
    drop(unstriped);
    assert_eq!(bytes.as_ptr() as usize, pool.chunk_addr(chunk));
    (pool, chunk, block, bytes)
}

fn enable_stripe(pool: &Arc<MemoryPool>, chunk: ChunkId, block: BlockKey, stripe: usize) {
    let reader = pool
        .read_from_table_on_stripe(chunk, block, stripe as u8)
        .unwrap();
    drop(
        reader
            .try_into_bytes(0..1)
            .ok()
            .expect("stripe setup must succeed"),
    );
}

#[cfg(not(loom))]
#[test]
fn zero_copy_minimum_applies_even_when_the_chunk_already_has_a_caller_pin() {
    TestSchedule::once(|| {
        let limited = pool(2);
        let key = BlockKey::new(FileVersionId::new(1), 0);
        let min = 16 * 1024;
        limited.set_zero_copy_min_bytes(min);
        let chunk = publish(&limited, key);
        let read = |range| limited.read(chunk, key).unwrap().try_into_bytes(range);
        assert!(read(BLOCK_SIZE..BLOCK_SIZE).is_ok_and(|bytes| bytes.is_empty()));
        let first = read(0..min).ok().unwrap();
        let second = read(1..min + 2).ok().unwrap();
        assert_eq!(first.as_ptr() as usize, limited.chunk_addr(chunk));
        assert_eq!(second.as_ptr(), first.as_ptr().wrapping_add(1));
        assert_eq!(limited.caller_pinned_chunks(), 1);
        assert!(read(1..min).is_err());
        drop((first, second));
        assert_eq!(limited.caller_pinned_chunks(), 0);

        let always_copy = pool(2);
        always_copy.set_zero_copy_min_bytes(usize::MAX);
        let chunk = publish(&always_copy, key);
        let reader = always_copy.read(chunk, key).unwrap();
        assert!(reader.try_into_bytes(0..BLOCK_SIZE).is_err());
        assert_eq!(always_copy.caller_pinned_chunks(), 0);
    });
}

#[cfg(not(loom))]
#[test]
fn zero_copy_minimum_does_not_bypass_chunk_bounds() {
    TestSchedule::once_panics("lies within a chunk", || {
        let pool = pool(2);
        pool.set_zero_copy_min_bytes(usize::MAX);
        let key = BlockKey::new(FileVersionId::new(1), 0);
        let chunk = publish(&pool, key);
        let reader = pool.read(chunk, key).unwrap();
        drop(reader.try_into_bytes(BLOCK_SIZE..BLOCK_SIZE + 1));
    });
}

#[cfg(not(loom))]
#[test]
fn small_reads_share_a_bounded_delay_after_a_multi_stripe_drain() {
    TestSchedule::check(|| {
        let pool = Arc::new(pool(2));
        let key = BlockKey::new(FileVersionId::new(1), 0);
        let chunk = publish(&pool, key);
        let read = |len| pool.read(chunk, key).unwrap().try_into_bytes(0..len);
        drop(read(1).ok().unwrap());
        for stripe in 0..3 {
            enable_stripe(&pool, chunk, key, stripe);
        }

        // The other chunk takes the sole token and keeps it idle.
        let other_key = BlockKey::new(FileVersionId::new(2), 0);
        let other = pool.allocate().unwrap().publish(other_key);
        let other_chunk = other.chunk();
        drop(other.try_into_bytes(0..1).ok().unwrap());
        enable_stripe(&pool, other_chunk, other_key, 0);

        // Three displaced stripes defer exactly two page reads across threads.
        let peer = Arc::clone(&pool);
        let small = thread::spawn(move || {
            let reader = peer.read(chunk, key).unwrap();
            assert!(reader.try_into_bytes(0..PAGE_SIZE).is_err());
        });
        assert!(read(1).is_err());
        small.join().unwrap();
        let bytes = read(PAGE_SIZE).ok().unwrap();
        assert_eq!(bytes.as_ptr() as usize, pool.chunk_addr(chunk));
    });
}

#[cfg(not(loom))]
#[test]
fn promotion_across_stack_pages_enables_the_stripe_probed_by_read() {
    #[inline(never)]
    fn pin_across_stack_pages(reader: MemoryChunkReader<'_>, pages: usize) -> Bytes {
        let page = std::hint::black_box([0u8; PAGE_SIZE]);
        let bytes = if pages == 0 {
            reader.try_into_bytes(0..1).ok().unwrap()
        } else {
            pin_across_stack_pages(reader, pages - 1)
        };
        std::hint::black_box(&page);
        bytes
    }

    TestSchedule::once(|| {
        let pool = Arc::new(pool(2));
        let block = BlockKey::new(FileVersionId::new(1), 0);
        let chunk = publish(&pool, block);
        drop(
            pool.read(chunk, block)
                .unwrap()
                .try_into_bytes(0..1)
                .ok()
                .unwrap(),
        );

        for depth in 1..=3 {
            pool.inner.drain_chunk(chunk);
            let reader = pool.read(chunk, block).unwrap();
            let ReaderHold::Table {
                stripe: probed_stripe,
                ..
            } = reader.hold
            else {
                panic!("drained chunk must take a table hold");
            };
            let slice = pin_across_stack_pages(reader, depth);
            let next = read_after_probe(&pool, chunk, block, usize::from(probed_stripe));
            assert!(
                next.is_some(),
                "promotion {depth} stack pages deeper must enable the stripe probed by read()"
            );
            drop((slice, next));
        }
    });
}

// Resume a reader that saw STRIPE_ENABLED before a possible eviction.
fn read_after_probe(
    pool: &Arc<MemoryPool>,
    chunk: ChunkId,
    block: BlockKey,
    stripe: usize,
) -> Option<Bytes> {
    let inner = &pool.inner;
    let stripe = inner.caller_pins.acquire_enabled_for_test(
        stripe,
        chunk,
        block,
        |c, key| inner.table.has_published_block(c, key),
        |c| inner.release_striped_chunk(c),
    )?;
    let reader = MemoryChunkReader {
        inner,
        hold: ReaderHold::Striped {
            chunk,
            block,
            stripe,
        },
    };
    Some(reader.try_into_bytes(0..1).ok().unwrap())
}

#[test]
fn two_stripes_keep_one_share_until_the_last_slice_drops() {
    TestSchedule::once(|| {
        let (pool, chunk, block, initial) = striped_chunk();
        enable_stripe(&pool, chunk, block, 0);
        enable_stripe(&pool, chunk, block, 1);
        let inner = Arc::downgrade(&pool.inner);
        let stale = BlockKey::new(FileVersionId::new(8), 0);
        assert!(read_after_probe(&pool, chunk, stale, 0).is_none());
        let first = read_after_probe(&pool, chunk, block, 0).unwrap();
        let second = read_after_probe(&pool, chunk, block, 1).unwrap();
        drop(initial);
        assert_eq!(inner.strong_count(), 2);
        assert!(pool.pin_for_eviction(chunk).unwrap().unpublish());
        assert!(pool.read(chunk, block).is_none());
        assert!(read_after_probe(&pool, chunk, block, 1).is_none());
        drop(first);
        assert!(read_after_probe(&pool, chunk, block, 0).is_none());
        assert_eq!(pool.free_count(), 1);
        drop(pool);
        assert_eq!(inner.strong_count(), 1);
        assert_eq!(&second[..], &[77]);
        drop(second);
        assert!(inner.upgrade().is_none());
    });
}

#[cfg(not(loom))]
#[test]
fn concurrent_two_stripe_slice_drop_after_pool_drop() {
    TestSchedule::check(|| {
        let (pool, chunk, block, initial) = striped_chunk();
        enable_stripe(&pool, chunk, block, 0);
        enable_stripe(&pool, chunk, block, 1);
        let first = read_after_probe(&pool, chunk, block, 0).unwrap();
        let second = read_after_probe(&pool, chunk, block, 1).unwrap();
        drop(initial);
        drop(pool);

        let one = thread::spawn(move || drop(first));
        let two = thread::spawn(move || drop(second));
        one.join().unwrap();
        two.join().unwrap();
    });
}

#[cfg(not(any(loom, feature = "shuttle")))]
#[test]
fn concurrent_same_stripe_slice_drop_after_pool_drop() {
    let (pool, chunk, block, initial) = striped_chunk();
    enable_stripe(&pool, chunk, block, 0);
    let first = read_after_probe(&pool, chunk, block, 0).unwrap();
    let second = read_after_probe(&pool, chunk, block, 0).unwrap();
    let inner = Arc::downgrade(&pool.inner);
    drop(initial);
    drop(pool);

    // Both slices share one pool reference. Only the last release can free it.
    assert_eq!(inner.strong_count(), 1);
    assert_eq!(&first[..], &[77]);
    assert_eq!(&second[..], &[77]);
    let gate = std::sync::Barrier::new(2);
    thread::scope(|scope| {
        for slice in [first, second] {
            let gate = &gate;
            scope.spawn(move || {
                gate.wait();
                drop(slice);
            });
        }
    });
    assert!(inner.upgrade().is_none());
}

#[test]
fn late_speculation_cannot_release_a_second_share() {
    TestSchedule::once(|| {
        let (pool, chunk, block, bytes) = striped_chunk();
        assert!(pool.pin_for_eviction(chunk).unwrap().unpublish());
        drop(bytes);
        assert_eq!(pool.free_count(), 2);
        assert!(read_after_probe(&pool, chunk, block, 0).is_none());
        assert_eq!(Arc::strong_count(&pool.inner), 1);
        assert_eq!(pool.free_count(), 2);
    });
}

#[cfg(all(loom, not(feature = "shuttle")))]
#[test]
fn loom_memory_pool_last_slice_races_speculative_read_and_pool_drop() {
    loom::model(|| {
        let (pool, chunk, block, bytes) = striped_chunk();
        let inner = Arc::downgrade(&pool.inner);
        assert!(pool.pin_for_eviction(chunk).unwrap().unpublish());
        // Loom selects stripe zero for the original hold. The second reader
        // already passed the relaxed probe on that same stripe.
        let reader = loom::thread::spawn(move || {
            assert!(read_after_probe(&pool, chunk, block, 0).is_none());
            drop(pool);
        });
        assert_eq!(&bytes[..], &[77]);
        drop(bytes);
        reader.join().unwrap();
        assert!(inner.upgrade().is_none());
    });
}

#[cfg(all(loom, not(feature = "shuttle")))]
#[test]
fn loom_memory_pool_two_stripes_finish_after_pool_drop() {
    loom::model(|| {
        let (pool, chunk, block, first) = striped_chunk();
        enable_stripe(&pool, chunk, block, 1);
        let inner = Arc::downgrade(&pool.inner);
        let second = read_after_probe(&pool, chunk, block, 1).unwrap();
        drop(pool);
        assert_eq!(inner.strong_count(), 1);
        let reader = loom::thread::spawn(move || {
            assert_eq!(&second[..], &[77]);
            drop(second);
        });
        assert_eq!(&first[..], &[77]);
        drop(first);
        reader.join().unwrap();
        assert!(inner.upgrade().is_none());
    });
}

#[cfg(all(loom, not(feature = "shuttle")))]
#[test]
fn loom_memory_pool_mixed_unstriped_and_striped_drop_after_pool_drop() {
    loom::model(|| {
        let pool = Arc::new(pool(2));
        let block = BlockKey::new(FileVersionId::new(11), 0);
        let mut writer = pool.allocate().unwrap();
        writer.bytes_mut()[0] = 0x5C;
        let reader = writer.publish(block);
        let chunk = reader.chunk();
        // First zero-copy slice adopts `UNSTRIPED_SLICE`; second promotes `chunk` to `STRIPED`
        // while sharing the single budget token and holding separate `Arc<PoolInner>` shares.
        let unstriped = reader.try_into_bytes(0..1).ok().unwrap();
        let striped = pool
            .read(chunk, block)
            .unwrap()
            .try_into_bytes(0..1)
            .ok()
            .unwrap();
        let inner = Arc::downgrade(&pool.inner);
        drop(pool);

        let t = loom::thread::spawn(move || {
            assert_eq!(&striped[..], &[0x5C]);
            drop(striped);
        });
        assert_eq!(&unstriped[..], &[0x5C]);
        drop(unstriped);
        t.join().unwrap();
        assert!(inner.upgrade().is_none());
    });
}

#[cfg(all(loom, not(feature = "shuttle")))]
#[test]
fn loom_memory_pool_unstriped_drop_races_reallocate_and_repromote() {
    loom::model(|| {
        let pool = Arc::new(pool(2));
        let block_a = BlockKey::new(FileVersionId::new(1), 0);
        let block_b = BlockKey::new(FileVersionId::new(2), 0);

        let mut writer = pool.allocate().unwrap();
        writer.bytes_mut()[0] = 0x11;
        let reader_a = writer.publish(block_a);
        let chunk_a = reader_a.chunk();
        let unstriped_a = reader_a.try_into_bytes(0..1).ok().unwrap();
        // Unpublish `chunk_a` so `unstriped_a` owns the last `ChunkTable` hold on `chunk_a`.
        assert!(pool.pin_for_eviction(chunk_a).unwrap().unpublish());

        // Consume the second physical chunk so reallocating `chunk_a` requires `unstriped_a`
        // to release its `ChunkTable` hold first.
        let _held_other = pool.allocate().unwrap();

        let mover = Arc::clone(&pool);
        let t = loom::thread::spawn(move || {
            if let Some(mut reused) = mover.allocate() {
                assert_eq!(reused.lease.chunk(), chunk_a);
                reused.bytes_mut()[0] = 0x22;
                let reader_b = reused.publish(block_b);
                if let Ok(slice_b) = reader_b.try_into_bytes(0..1) {
                    assert_eq!(&slice_b[..], &[0x22]);
                }
            }
        });

        assert_eq!(&unstriped_a[..], &[0x11]);
        drop(unstriped_a);
        t.join().unwrap();
        drop(_held_other);
        assert_eq!(pool.caller_pinned_chunks(), 0);
    });
}

#[test]
fn the_chunks_start_at_a_huge_pages_boundary() {
    TestSchedule::once(|| {
        let pool = pool(3);
        let first = pool.inner.chunk_start(ChunkId::new(0)).as_ptr() as usize;
        assert!(first.is_multiple_of(PoolMemory::HUGE_PAGE));
    });
}

#[test]
fn chunks_are_page_aligned_and_apart() {
    TestSchedule::once(|| {
        let pool = pool(4);
        let mut writers: Vec<_> = std::iter::from_fn(|| pool.allocate()).collect();
        assert_eq!(writers.len(), 4);
        let mut starts: Vec<usize> = writers
            .iter_mut()
            .map(|writer| writer.bytes_mut().as_ptr() as usize)
            .collect();
        assert!(starts.iter().all(|start| start.is_multiple_of(PAGE_SIZE)));
        starts.sort_unstable();
        assert!(
            starts
                .windows(2)
                .all(|pair| pair[1] - pair[0] >= BLOCK_SIZE)
        );
    });
}

#[test]
fn a_published_chunk_reads_back_its_block() {
    TestSchedule::once(|| {
        let pool = pool(2);
        let block = BlockKey::new(FileVersionId::new(7), 3);
        let chunk = publish(&pool, block);
        let reader = pool.read(chunk, block).unwrap();
        assert_eq!(reader.bytes().len(), BLOCK_SIZE);
        assert!(holds_its_block(&reader));
        assert!(
            pool.read(chunk, BlockKey::new(FileVersionId::new(7), 4))
                .is_none()
        );
    });
}

#[test]
fn an_evicted_chunk_is_freed_after_its_last_reader() {
    TestSchedule::once(|| {
        let pool = pool(1);
        let block = BlockKey::new(FileVersionId::new(1), 0);
        let chunk = publish(&pool, block);
        let reader = pool.read(chunk, block).unwrap();
        assert!(pool.pin_for_eviction(chunk).unwrap().unpublish());
        assert!(pool.allocate().is_none(), "the reader still copies from it");
        assert!(holds_its_block(&reader));
        drop(reader);
        assert_eq!(pool.free_count(), 1);
    });
}

#[test]
fn table_held_reader_joining_striped_chunk_releases_its_table_pin_and_pool_share() {
    TestSchedule::once(|| {
        let pool = pool(2);
        let block = BlockKey::new(FileVersionId::new(1), 0);
        let chunk = publish(&pool, block);

        // First zero-copy read warms the chunk as `AdoptedUnstriped`.
        let unstriped = pool
            .read(chunk, block)
            .unwrap()
            .try_into_bytes(0..64)
            .ok()
            .unwrap();
        drop(unstriped);

        // Acquire two table-pinned readers before either promotes to `STRIPED`: the first
        // wins `AdoptedAndStriped`, and the second hits `JoinedExisting` (which must release
        // its own temporary `ChunkPin` rather than leaking a table hold).
        let r1 = pool.read_from_table(chunk, block).unwrap();
        let r2 = pool.read_from_table(chunk, block).unwrap();
        let s1 = r1.try_into_bytes(0..64).ok().unwrap();
        let s2 = r2.try_into_bytes(0..64).ok().unwrap();
        assert_eq!(Arc::strong_count(&pool.inner), 2);

        assert!(pool.pin_for_eviction(chunk).unwrap().unpublish());
        assert_eq!(pool.free_count(), 1, "chunk stays held while slices live");
        drop((s1, s2));
        assert_eq!(pool.free_count(), 2, "all table holds released after drain");
        assert_eq!(Arc::strong_count(&pool.inner), 1);
    });
}

#[test]
fn try_into_bytes_is_zero_copy_releases_pin_on_drop_and_falls_back_at_limit() {
    TestSchedule::once(|| {
        let pool = Arc::new(pool(2));
        let block_a = BlockKey::new(FileVersionId::new(1), 0);
        let block_b = BlockKey::new(FileVersionId::new(2), 0);
        let chunk_a = publish(&pool, block_a);
        let chunk_b = publish(&pool, block_b);

        let offset = 4099;
        let len = 256;
        let expected_a =
            pool.read(chunk_a, block_a).unwrap().bytes()[offset..offset + len].to_vec();

        let reader_a = pool.read(chunk_a, block_a).unwrap();
        let bytes_a = reader_a
            .try_into_bytes(offset..offset + len)
            .ok()
            .expect("first chunk fits within pin limit");
        assert_eq!(bytes_a.as_ptr() as usize, pool.chunk_addr(chunk_a) + offset);
        assert_eq!(bytes_a.as_ptr() as usize % PAGE_SIZE, offset % PAGE_SIZE);
        assert_eq!(&bytes_a[..], &expected_a[..]);
        assert_eq!(pool.caller_pinned_chunks(), 1);

        // A second zero-copy slice of the same chunk shares its caller-pin slot.
        let reader_a2 = pool.read(chunk_a, block_a).unwrap();
        let bytes_a2 = reader_a2
            .try_into_bytes(100..200)
            .ok()
            .expect("same chunk reuses its slot");
        assert_eq!(bytes_a2.as_ptr() as usize, pool.chunk_addr(chunk_a) + 100);
        assert_eq!(pool.caller_pinned_chunks(), 1);

        // On a 2-chunk pool, the second chunk must stay evictable so try_into_bytes falls back.
        let reader_b = pool.read(chunk_b, block_b).unwrap();
        let returned_b = reader_b
            .try_into_bytes(0..64)
            .expect_err("pin budget reserves one chunk for eviction");
        assert!(holds_its_block(&returned_b));
        drop(returned_b);

        // Unpublishing chunk_a while held keeps it from freeing until every Bytes drops.
        assert!(pool.pin_for_eviction(chunk_a).unwrap().unpublish());
        assert_eq!(pool.free_count(), 0);
        drop(bytes_a2);
        assert_eq!(pool.free_count(), 0);
        assert_eq!(pool.caller_pinned_chunks(), 1);
        assert_eq!(&bytes_a[..], &expected_a[..]);

        // Cloning Bytes shares the underlying pin until the last clone drops.
        let bytes_keep = bytes_a.clone();
        drop(bytes_a);
        assert_eq!(pool.free_count(), 0);
        drop(bytes_keep);
        assert_eq!(pool.caller_pinned_chunks(), 0);
        assert_eq!(pool.free_count(), 1);

        // Dropping the caller's Arc<MemoryPool> keeps a zero-copy Bytes valid until dropped.
        let expected_b = pool.read(chunk_b, block_b).unwrap().bytes()[0..64].to_vec();
        let bytes_b = pool
            .read(chunk_b, block_b)
            .unwrap()
            .try_into_bytes(0..64)
            .ok()
            .expect("chunk_b now fits within pin limit");
        assert!(pool.pin_for_eviction(chunk_b).unwrap().unpublish());
        drop(pool);
        assert_eq!(&bytes_b[..], &expected_b[..]);
        drop(bytes_b);
    });
}

#[cfg(not(loom))]
#[test]
fn direct_fill_reclaims_partial_chunks_and_clears_only_the_final_page_tail() {
    TestSchedule::once(|| {
        let pool = pool(1);
        let mut partial = pool
            .allocate()
            .unwrap()
            .prepare_fill(NonZeroU32::new(BLOCK_SIZE as u32).unwrap());
        partial.copy_in(0, &[0xaa; 2 * PAGE_SIZE]);
        drop(partial);
        assert_eq!(pool.free_count(), 1);

        let len = NonZeroU32::new(PAGE_SIZE as u32 + 3).unwrap();
        let mut fill = pool.allocate().unwrap().prepare_fill(len);
        fill.copy_in(0, &[7; PAGE_SIZE - 1]);
        fill.copy_in(PAGE_SIZE - 1, b"last");
        fill.copy_in(2 * PAGE_SIZE, &[]);
        let key = BlockKey::new(FileVersionId::new(1), 0);
        let reader = fill.publish(key);
        assert_eq!(reader.block(), key);
        assert_eq!(reader.write_len() as usize, 2 * PAGE_SIZE);
        let bytes = reader.bytes();
        assert_eq!(&bytes[..PAGE_SIZE - 1], &[7; PAGE_SIZE - 1]);
        assert_eq!(&bytes[PAGE_SIZE - 1..PAGE_SIZE + 3], b"last");
        assert!(bytes[PAGE_SIZE + 3..2 * PAGE_SIZE].iter().all(|&b| b == 0));
        assert!(reader.unpublish());
        drop(reader);
        assert_eq!(pool.free_count(), 1);
    });
}

#[test]
fn lend_for_write_uses_exact_lent_pages_and_zeros_tail_page_residue() {
    TestSchedule::once(|| {
        let pool = Arc::new(pool(1));
        let prior_block = BlockKey::new(FileVersionId::new(1), 0);
        let mut prior_writer = pool.allocate().unwrap();
        prior_writer.bytes_mut().fill(0xAA);
        let prior_reader = prior_writer.publish(prior_block);
        assert!(prior_reader.unpublish());
        drop(prior_reader);
        assert_eq!(pool.free_count(), 1);

        // Reuse the dirty 0xAA-filled 1 MiB chunk for a 100-byte tail block (1 page = 4096 B).
        let short_block = BlockKey::new(FileVersionId::new(2), 0);
        let actual_len = NonZeroU32::new(100).unwrap();
        let writer = pool.allocate().unwrap();
        let (mut read_buf, lent) = writer.lend_for_read(&pool, actual_len);
        let payload = [0x5Au8; 100];
        read_buf.copy_in(0, &payload);
        let reader = lent.publish(read_buf, short_block);

        let spill_buf = reader.lend_for_write(&pool, ());
        assert_eq!(
            spill_buf.len(),
            PAGE_SIZE,
            "spilling a 1-page block lends 4 KiB instead of 1 MiB"
        );
        // SAFETY: `spill_buf` keeps the published chunk pinned and immutable for `PAGE_SIZE` bytes.
        let spilled = unsafe { std::slice::from_raw_parts(spill_buf.as_ptr(), spill_buf.len()) };
        assert_eq!(&spilled[..100], &payload[..]);
        assert!(
            spilled[100..PAGE_SIZE].iter().all(|&b| b == 0),
            "tail of the lent 4 KiB page must contain zero residual bytes from prior occupant"
        );

        drop(spill_buf);
        assert!(reader.unpublish());
        drop(reader);
        assert_eq!(pool.free_count(), 1);
    });
}

/// A pool too small for every thread, so chunks are reused under readers with stale entries.
#[cfg(feature = "shuttle")]
#[test]
fn concurrent_allocate_read_and_evict() {
    TestSchedule::check(|| {
        const THREADS: u64 = 4;
        const ROUNDS: u32 = 3;
        let pool = pool(4);
        // Stands in for the index.
        let published = Mutex::new(Vec::<(ChunkId, BlockKey)>::new());
        thread::scope(|scope| {
            for thread in 0..THREADS {
                let (pool, published) = (&pool, &published);
                scope.spawn(move || {
                    for round in 0..ROUNDS {
                        let block = BlockKey::new(FileVersionId::new(thread), round);
                        if let Some(mut writer) = pool.allocate() {
                            fill(&mut writer, block);
                            let reader = writer.publish(block);
                            assert!(holds_its_block(&reader));
                            published.lock().unwrap().push((reader.chunk(), block));
                        }
                        let entry = {
                            let published = published.lock().unwrap();
                            published
                                .get(round as usize % published.len().max(1))
                                .copied()
                        };
                        // Maybe evicted, and its chunk reused, by now.
                        if let Some((chunk, block)) = entry
                            && let Some(reader) = pool.read(chunk, block)
                        {
                            assert!(holds_its_block(&reader));
                        }
                        if round % 2 == 1 {
                            let oldest = {
                                let mut published = published.lock().unwrap();
                                (!published.is_empty()).then(|| published.remove(0))
                            };
                            if let Some((chunk, block)) = oldest {
                                let victim = pool.pin_for_eviction(chunk).unwrap();
                                assert_eq!(victim.block(), block);
                                assert!(victim.unpublish());
                            }
                        }
                    }
                });
            }
        });
        for (chunk, block) in published.into_inner().unwrap() {
            assert!(pool.read(chunk, block).unwrap().unpublish());
        }
        assert_eq!(pool.free_count(), pool.chunk_count());
    });
}

#[cfg(not(any(loom, feature = "shuttle")))]
#[test]
fn miri_concurrent_striped_memory_slice_drop_and_eviction_drain() {
    const ROUNDS: u32 = if cfg!(miri) { 16 } else { 256 };
    let pool = pool(2);
    for round in 0..ROUNDS {
        let block = BlockKey::new(FileVersionId::new(7), round);
        let mut writer = pool.allocate().unwrap();
        let expected = round.to_le_bytes();
        writer.bytes_mut()[..4].copy_from_slice(&expected);
        let reader = writer.publish(block);
        let chunk = reader.chunk();
        // The first slice warms the chunk. Independent hits then share one striped hold.
        drop(reader.try_into_bytes(0..4).ok().unwrap());
        let pin = |stripe| {
            pool.read_from_table_on_stripe(chunk, block, stripe)
                .unwrap()
                .try_into_bytes(0..4)
                .ok()
                .unwrap()
        };
        let first = pin(0);
        let victim = pool.pin_for_eviction(chunk).unwrap();
        let gate = std::sync::Barrier::new(2);
        thread::scope(|scope| {
            let gate = &gate;
            scope.spawn(move || {
                // Race both a same-stripe decrement and a separate stripe's drain.
                let second = pin((round % 2) as u8);
                let clone = second.clone();
                drop(second);
                gate.wait();
                assert_eq!(&clone[..], &expected);
                drop(clone);
            });
            gate.wait();
            assert!(victim.unpublish());
            drop(victim);
            assert_eq!(pool.free_count(), 1);
            assert_eq!(&first[..], &expected);
            drop(first);
        });
        assert_eq!(pool.caller_pinned_chunks(), 0);
        assert_eq!(pool.free_count(), 2);
    }

    // Race the last slice against pool teardown, then force it to outlive the pool.
    for after_drop in [false, true] {
        let (pool, _, _, last) = striped_chunk();
        let inner = Arc::downgrade(&pool.inner);
        let gate = std::sync::Barrier::new(2);
        thread::scope(|scope| {
            scope.spawn(|| {
                gate.wait();
                assert_eq!(&last[..], &[77]);
                drop(last);
            });
            if after_drop {
                drop(pool);
                assert_eq!(inner.strong_count(), 1);
                gate.wait();
            } else {
                gate.wait();
                drop(pool);
            }
        });
        assert!(inner.upgrade().is_none());
    }
}
