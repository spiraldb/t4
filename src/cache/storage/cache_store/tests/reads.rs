use super::*;
use crate::io::sync::thread;
use crate::io::test_schedule::TestSchedule;

#[test]
fn the_default_policy_streams_blocks_through_both_tiers() {
    TestSchedule::check(|| {
        let files: Vec<_> = ["a", "b", "c"]
            .iter()
            .map(|name| DiskFile::new(name.into(), MIB))
            .collect();
        let queue_depth = NonZeroU32::new(8).unwrap();
        let log = Some(Path::new("a.log"));
        let disk =
            CacheFiles::open(&FileSystem::default(), &files, log, queue_depth, true).unwrap();
        let (memory, disk_chunks) = (NonZeroU32::new(2).unwrap(), NonZeroU32::new(3).unwrap());
        let policy = Arc::new(ClockPolicy::new(memory.get(), disk_chunks));
        let cache = ObjectCache::new(memory, disk, policy).unwrap();
        let size = 10 * MIB;
        let data = file_bytes(size);
        let file = cache.resolve(b"a", Some("v1"), size).unwrap();
        for index in 0..10 {
            let start = index * MIB;
            let (out, _) = read_through(&cache, &file, &data, start..start + MIB);
            assert_eq!(out, data[start as usize..(start + MIB) as usize]);
            if index < 2 {
                memory_chunk(&cache, &file, index as u32);
            } else {
                assert!(
                    location(&cache, &file, index as u32).is_some(),
                    "block {index} cached on its first read"
                );
            }
        }
        assert_eq!(cache.tiers.disk().files.free_chunk_count(), 0);
        assert!(location(&cache, &file, 9).is_some());
        let (out, _) = read_through(&cache, &file, &data, 0..size);
        assert_eq!(out, data, "every read right, wherever its blocks were");
        cache.check_at_rest().unwrap();
    });
}

#[test]
fn a_remote_read_fetches_whole_blocks_and_then_hits() {
    TestSchedule::once(|| {
        let (cache, policy) = cache(4, 1);
        let size = 2 * MIB + MIB / 2;
        let data = file_bytes(size);
        let file = cache.resolve(b"a.parquet", Some("v1"), size).unwrap();

        let range = 100..2 * MIB + 10;
        let (out, fetches) = read_through(&cache, &file, &data, range.clone());
        assert_eq!(fetches, [0..size], "all three blocks in one GET");
        assert_eq!(out, data[100..2 * MIB as usize + 10]);
        assert_eq!(cache.tiers.memory.free_count(), 1);

        let (out, fetches) = read_through(&cache, &file, &data, range);
        assert!(fetches.is_empty());
        assert_eq!(out, data[100..2 * MIB as usize + 10]);

        // Past the end, the read is clamped to the file.
        let (out, fetches) = read_through(&cache, &file, &data, 2 * MIB..u64::MAX);
        assert!(fetches.is_empty());
        assert_eq!(out, data[2 * MIB as usize..]);

        let remote_reads = policy
            .heard()
            .iter()
            .filter(|heard| matches!(heard, Heard::Remote(_)))
            .count();
        assert_eq!(remote_reads, 3, "one a block, on the first read");
    });
}

#[test]
fn a_read_fetches_only_the_blocks_memory_lacks() {
    TestSchedule::once(|| {
        let (cache, _policy) = cache(4, 1);
        let data = file_bytes(4 * MIB);
        let file = cache.resolve(b"a", Some("v1"), 4 * MIB).unwrap();
        read_through(&cache, &file, &data, MIB..2 * MIB);
        read_through(&cache, &file, &data, 3 * MIB..4 * MIB);

        let mut read =
            block_on(cache.read(&file, 10..4 * MIB - 10, None, &FetchRuns::default())).unwrap();
        assert_eq!(read.bytes(), 10..4 * MIB - 10);
        assert_eq!(read.fetches(), [0..MIB, 2 * MIB..3 * MIB]);
        for fetch in read.fetches().to_vec() {
            let fetched = &data[fetch.start as usize..fetch.end as usize];
            block_on(cache.take_fetched(&mut read, fetch, fetched)).unwrap();
        }
        assert_eq!(read.into_bytes().unwrap(), data[10..4 * MIB as usize - 10]);
    });
}

#[test]
fn the_policy_hears_each_block_where_it_is() {
    TestSchedule::once(|| {
        let (cache, policy) = cache(4, 4);
        let data = file_bytes(3 * MIB);
        let file = cache.resolve(b"a", Some("v1"), 3 * MIB).unwrap();
        read_through(&cache, &file, &data, 0..2 * MIB);
        let in_memory = memory_chunk(&cache, &file, 0);
        assert!(
            cache
                .tiers
                .disk()
                .enqueue(memory_chunk(&cache, &file, 1), key(&file, 1))
        );
        cache.wait_for_disk_writes();
        let on_disk = disk_chunk(&cache, &file, 1);

        let before = policy.heard().len();
        read_through(&cache, &file, &data, 0..3 * MIB);
        let heard = &policy.heard()[before..];
        assert_eq!(heard[0], Heard::MemoryHit(in_memory));
        assert_eq!(heard[1], Heard::DiskHit(on_disk));
        assert_eq!(heard[2], Heard::Remote(key(&file, 2)));
        assert!(matches!(heard[3], Heard::Admit(Tier::Memory, _, block) if block == key(&file, 2)));
    });
}

#[test]
fn concurrent_reads_of_one_block_fetch_it_once() {
    TestSchedule::check(|| {
        const THREADS: usize = 8;
        let (cache, _policy) = cache(THREADS as u32, 1);
        let data = file_bytes(MIB);
        let file = cache.resolve(b"a", Some("v1"), MIB).unwrap();
        let fetched: Vec<_> = thread::scope(|scope| {
            let readers: Vec<_> = (0..THREADS)
                .map(|_| scope.spawn(|| read_through(&cache, &file, &data, 0..MIB)))
                .collect();
            readers
                .into_iter()
                .map(|reader| reader.join().unwrap())
                .collect()
        });
        for (out, _) in &fetched {
            assert_eq!(out, &data);
        }
        let fetches: Vec<_> = fetched.iter().flat_map(|(_, fetches)| fetches).collect();
        assert_eq!(fetches, [&(0..MIB)], "one fetch");
        assert_eq!(cache.tiers.memory.free_count(), THREADS as u32 - 1);
        cache.check_at_rest().unwrap();
    });
}

#[test]
fn a_stale_entry_reads_as_remote() {
    TestSchedule::once(|| {
        let (cache, _policy) = cache(1, 1);
        let data = file_bytes(MIB);
        let old = cache.resolve(b"old", Some("v1"), MIB).unwrap();
        read_through(&cache, &old, &data, 0..MIB);
        let chunk = memory_chunk(&cache, &old, 0);

        // Evicted: closed, but its entry not yet dropped.
        assert!(
            cache
                .tiers
                .memory
                .pin_for_eviction(chunk)
                .unwrap()
                .unpublish()
        );
        let (_, fetches) = read_through(&cache, &old, &data, 0..MIB);
        assert_eq!(fetches, [0..MIB]);

        // The chunk reused for another file's block, a read still holding the old entry.
        assert!(
            cache
                .tiers
                .blocks
                .remove_if(key(&old, 0), Location::Memory(chunk))
        );
        let other = cache.resolve(b"other", Some("v1"), MIB).unwrap();
        read_through(&cache, &other, &data, 0..MIB);
        assert_eq!(location(&cache, &other, 0), Some(Location::Memory(chunk)));
        assert!(matches!(
            cache
                .tiers
                .hold(key(&old, 0), Some(Location::Memory(chunk))),
            HeldBlock::Remote
        ));
    });
}

#[test]
fn blocks_moved_to_disk_read_back_from_disk() {
    TestSchedule::once(|| {
        let (cache, _policy) = cache(4, 4);
        let size = 2 * MIB + 5000;
        let data = file_bytes(size);
        let file = cache.resolve(b"a", Some("v1"), size).unwrap();
        read_through(&cache, &file, &data, 0..size);
        for index in 0..3 {
            let chunk = memory_chunk(&cache, &file, index);
            assert!(cache.tiers.disk().enqueue(chunk, key(&file, index)));
            cache.wait_for_disk_writes();
            disk_chunk(&cache, &file, index);
        }
        assert_eq!(cache.tiers.memory.free_count(), 4);
        assert_eq!(cache.tiers.disk().files.free_chunk_count(), 1);

        for range in [0..size, 5000..5001, 4095..MIB + 4097, 2 * MIB + 10..size] {
            let (out, fetches) = read_through(&cache, &file, &data, range.clone());
            assert!(fetches.is_empty(), "{range:?}");
            assert_eq!(out, data[range.start as usize..range.end as usize]);
        }
        cache.check_at_rest().unwrap();
    });
}

#[test]
fn a_new_version_reads_none_of_the_old_ones_blocks() {
    TestSchedule::once(|| {
        let (cache, _policy) = cache(4, 1);
        let data = file_bytes(MIB);
        let v1 = cache.resolve(b"a", Some("v1"), MIB).unwrap();
        read_through(&cache, &v1, &data, 0..MIB);
        let v2 = cache.resolve(b"a", Some("v2"), MIB).unwrap();
        let (_, fetches) = read_through(&cache, &v2, &data, 0..MIB);
        assert_eq!(fetches, [0..MIB]);
    });
}

#[test]
fn wait_until_at_rest_allows_a_fetch_to_finish() {
    TestSchedule::check(|| {
        let cache = ObjectCache::new(NonZeroU32::MIN, None, Arc::new(TestPolicy::new())).unwrap();
        let file = cache.resolve(b"a", Some("v1"), MIB).unwrap();
        let claim = cache.in_flight.claim(key(&file, 0), Admit::Memory).unwrap();
        let error = cache.wait_until_at_rest(Duration::ZERO).unwrap_err();
        assert_eq!(error, AtRestError::BlockInFlight);
        assert!(error.is_transient());

        let worker = thread::spawn(move || drop(claim));
        assert_eq!(cache.wait_until_at_rest(Duration::from_secs(5)), Ok(vec![]));
        worker.join().unwrap();
    });
}

#[test]
fn the_check_at_rest_finds_held_free_and_unnamed_chunks() {
    TestSchedule::once(|| {
        let (cache, _policy) = cache(2, 1);
        let data = file_bytes(MIB);
        let file = cache.resolve(b"a", Some("v1"), MIB).unwrap();
        read_through(&cache, &file, &data, 0..MIB);
        let chunk = memory_chunk(&cache, &file, 0);
        assert_eq!(cache.check_at_rest(), Ok(vec![(Tier::Memory, chunk)]));

        let reader = cache.tiers.memory.read(chunk, key(&file, 0)).unwrap();
        let held = cache.check_at_rest().unwrap_err();
        assert_eq!(
            held,
            AtRestError::ChunkHeld {
                tier: Tier::Memory,
                chunk
            }
        );
        assert!(held.is_transient());
        assert_eq!(cache.wait_until_at_rest(Duration::ZERO), Err(held));
        // Evicted, and its entry not yet dropped.
        assert!(reader.unpublish());
        drop(reader);
        let named = cache.check_at_rest().unwrap_err();
        assert!(named.to_string().contains("which holds None"), "{named}");
        assert!(
            cache
                .tiers
                .blocks
                .remove_if(key(&file, 0), Location::Memory(chunk))
        );
        assert_eq!(cache.check_at_rest(), Ok(vec![]));

        drop(
            cache
                .tiers
                .memory
                .allocate()
                .unwrap()
                .publish(key(&file, 0)),
        );
        let unnamed = cache.check_at_rest().unwrap_err();
        assert!(!unnamed.is_transient());
        assert!(
            unnamed.to_string().contains("which no entry names"),
            "{unnamed}"
        );
    });
}

#[test]
fn chunk_invariant_mapping_is_non_transient_and_cancelled_read_buffer_release_quiesces() {
    use std::num::NonZeroU32;

    use crate::cache::storage::chunks::ChunkAtRestError;

    TestSchedule::once(|| {
        let held = AtRestError::from_chunk(Tier::Memory, ChunkAtRestError::Held(ChunkId::new(0)));
        assert!(held.is_transient());
        let releasing =
            AtRestError::from_chunk(Tier::Disk, ChunkAtRestError::Releasing(ChunkId::new(1)));
        assert!(releasing.is_transient());
        let corrupt = AtRestError::from_chunk(
            Tier::Memory,
            ChunkAtRestError::Invariant("corrupt slot".to_owned()),
        );
        assert!(
            !corrupt.is_transient(),
            "ChunkAtRestError::Invariant must never map to a transient AtRestError"
        );
    });

    // Cancelled promotion's lent `AlignedBuf` dropping on a background worker thread concurrently
    // with `yield_until_at_rest` must never trigger a false `AtRestError::Invariant`.
    TestSchedule::iterations(256, || {
        let (cache, _policy) = cache(1, 1);
        let writer = cache.tiers.memory.allocate().unwrap();
        let (buf, lent) = writer.lend_for_read(
            &cache.tiers.memory,
            NonZeroU32::new(crate::PAGE_SIZE as u32).unwrap(),
        );
        drop(lent);
        let releaser = thread::spawn(move || drop(buf));
        assert_eq!(cache.yield_until_at_rest(1_000), Ok(vec![]));
        releaser.join().unwrap();
    });
}

#[test]
fn warm_single_chunk_ram_hit_is_zero_copy_aligned_and_releases_pin_on_drop() {
    TestSchedule::once(|| {
        let (cache, _policy) = cache(2, 2);
        let data = file_bytes(2 * MIB);
        let file = cache.resolve(b"hot", Some("v1"), 2 * MIB).unwrap();
        read_through(&cache, &file, &data, 0..MIB);
        let chunk = memory_chunk(&cache, &file, 0);

        // Both the direct single-block fast path and the PartialRead path return a zero-copy slice
        // inside the resident chunk with address matching file offset mod 4 KiB.
        for range in [100..4200, 4095..4097, MIB - 128..MIB] {
            let fast = cache
                .try_read_resident_block(b"hot", "v1", 2 * MIB, range.clone(), None, None)
                .expect("warm single-block hit");
            assert_eq!(fast, data[range.start as usize..range.end as usize]);
            assert_eq!(
                fast.as_ptr() as usize,
                cache.tiers.memory.chunk_addr(chunk) + range.start as usize
            );
            assert_eq!(
                fast.as_ptr() as u64 % crate::PAGE_SIZE_U64,
                range.start % crate::PAGE_SIZE_U64
            );
            assert_eq!(cache.tiers.memory.caller_pinned_chunks(), 1);
            drop(fast);
            assert_eq!(cache.tiers.memory.caller_pinned_chunks(), 0);

            let read =
                block_on(cache.read(&file, range.clone(), None, &FetchRuns::default())).unwrap();
            assert!(read.fetches().is_empty());
            let slow_path = read.into_bytes().unwrap();
            assert_eq!(slow_path, data[range.start as usize..range.end as usize]);
            assert_eq!(
                slow_path.as_ptr() as usize,
                cache.tiers.memory.chunk_addr(chunk) + range.start as usize
            );
            assert_eq!(
                slow_path.as_ptr() as u64 % crate::PAGE_SIZE_U64,
                range.start % crate::PAGE_SIZE_U64
            );
            assert_eq!(cache.tiers.memory.caller_pinned_chunks(), 1);
            drop(slow_path);
            assert_eq!(cache.tiers.memory.caller_pinned_chunks(), 0);
        }

        // Evicting while a caller holds the zero-copy Bytes keeps data intact; dropping frees it.
        let held = cache
            .try_read_resident_block(b"hot", "v1", 2 * MIB, 4097..8200, None, None)
            .unwrap();
        assert_eq!(cache.tiers.memory.free_count(), 1);
        assert!(cache.tiers.evict_from_memory(chunk));
        assert_eq!(
            cache.tiers.memory.free_count(),
            1,
            "pinned chunk stays allocated until held Bytes drops"
        );
        assert_eq!(held, data[4097..8200]);
        drop(held);
        assert_eq!(cache.tiers.memory.caller_pinned_chunks(), 0);
        assert_eq!(cache.tiers.memory.free_count(), 2);
        cache.check_at_rest().unwrap();
    });
}

#[test]
fn zero_copy_minimum_frees_every_chunk_for_reuse_with_small_results_still_live() {
    use crate::PAGE_SIZE_U64 as PAGE;

    TestSchedule::once(|| {
        let size = 2 * MIB;
        let data = file_bytes(size);
        for min in [16 * 1024, usize::MAX] {
            let (cache, _) = cache(2, 1);
            let cache = cache.with_zero_copy_min_bytes(min);
            let pool = &cache.tiers.memory;
            let file = cache.resolve(b"warm", Some("v1"), size).unwrap();
            read_through(&cache, &file, &data, 0..size);
            let mut held = Vec::new();
            for index in 0..2 {
                let chunk = memory_chunk(&cache, &file, index);
                let base = u64::from(index) * MIB;
                let ranges = [137..4233, 4090..4110, 1..16384, 0..16384, 0..MIB];
                for local in ranges.into_iter().chain((0..64).map(|i| i..i + 73)) {
                    let range = base + local.start..base + local.end;
                    let fast = cache
                        .try_read_memory(b"warm", "v1", size, range.clone(), None)
                        .unwrap();
                    let read =
                        block_on(cache.read(&file, range.clone(), None, &FetchRuns::default()))
                            .unwrap();
                    assert!(read.fetches().is_empty());
                    let pinned = fast.len() >= min;
                    for bytes in [fast, read.into_bytes().unwrap()] {
                        assert_eq!(bytes, data[range.start as usize..range.end as usize]);
                        assert_eq!(bytes.as_ptr() as u64 % PAGE, range.start % PAGE);
                        if pinned {
                            assert_eq!(
                                bytes.as_ptr() as usize,
                                pool.chunk_addr(chunk) + local.start as usize
                            );
                            assert_eq!(pool.caller_pinned_chunks(), 1);
                        } else {
                            held.push((range.clone(), bytes));
                        }
                    }
                    assert_eq!(pool.caller_pinned_chunks(), 0);
                }
                assert!(cache.tiers.evict_from_memory(chunk));
            }
            assert_eq!(pool.free_count(), 2);
            let other = cache.resolve(b"other", Some("v1"), size).unwrap();
            read_through(&cache, &other, &vec![0x55; data.len()], 0..size);
            assert_eq!(pool.free_count(), 0);
            drop(cache);
            for (range, bytes) in held {
                assert_eq!(bytes, data[range.start as usize..range.end as usize]);
            }
        }
    });
}

#[test]
fn warm_multi_chunk_and_mixed_tier_reads_preserve_alignment() {
    TestSchedule::once(|| {
        let (cache, _policy) = cache(4, 4);
        let size = 3 * MIB + 500;
        let data = file_bytes(size);
        let file = cache.resolve(b"multi", Some("v1"), size).unwrap();

        // Warm all three blocks in RAM and read across block boundaries with unaligned offsets.
        read_through(&cache, &file, &data, 0..size);
        for range in [4097..2 * MIB + 13, MIB - 17..3 * MIB + 500, 137..MIB + 1] {
            let fast = cache
                .try_read_resident_block(b"multi", "v1", size, range.clone(), None, None)
                .expect("multi-block warm RAM hits assemble directly via ReadOutput");
            assert_eq!(fast, data[range.start as usize..range.end as usize]);
            assert_eq!(
                fast.as_ptr() as u64 % crate::PAGE_SIZE_U64,
                range.start % crate::PAGE_SIZE_U64
            );
            let read =
                block_on(cache.read(&file, range.clone(), None, &FetchRuns::default())).unwrap();
            assert!(read.fetches().is_empty());
            let bytes = read.into_bytes().unwrap();
            assert_eq!(bytes, data[range.start as usize..range.end as usize]);
            assert_eq!(
                bytes.as_ptr() as u64 % crate::PAGE_SIZE_U64,
                range.start % crate::PAGE_SIZE_U64
            );
            assert_eq!(cache.tiers.memory.caller_pinned_chunks(), 0);
        }

        // Move block 1 to disk and evict block 2 so a single read mixes RAM + disk + remote.
        let block1_chunk = memory_chunk(&cache, &file, 1);
        assert!(cache.tiers.disk().enqueue(block1_chunk, key(&file, 1)));
        cache.wait_for_disk_writes();
        disk_chunk(&cache, &file, 1);
        assert!(
            cache
                .tiers
                .evict_from_memory(memory_chunk(&cache, &file, 2))
        );
        assert!(location(&cache, &file, 2).is_none());

        let range = 100..2 * MIB + 50;
        let mut read =
            block_on(cache.read(&file, range.clone(), None, &FetchRuns::default())).unwrap();
        assert_eq!(read.fetches(), [2 * MIB..3 * MIB]);
        block_on(cache.take_fetched(
            &mut read,
            2 * MIB..3 * MIB,
            &data[2 * MIB as usize..3 * MIB as usize],
        ))
        .unwrap();
        let bytes = read.into_bytes().unwrap();
        assert_eq!(bytes, data[range.start as usize..range.end as usize]);
        assert_eq!(
            bytes.as_ptr() as u64 % crate::PAGE_SIZE_U64,
            range.start % crate::PAGE_SIZE_U64
        );
        drop(bytes);
        cache.check_at_rest().unwrap();
    });
}

impl ObjectCache {
    fn check_landed_slice(
        &self,
        file: &CacheableFile<'_>,
        data: &[u8],
        range: Range<u64>,
        shares: bool,
    ) {
        let guard = Arc::new(());
        let mut landed =
            ReadOutput::new_with_guard(0..file.version().size(), Box::new(Arc::clone(&guard)))
                .unwrap();
        landed.copy_in(0, data);
        let claim = self.in_flight.claim(key(file, 0), Admit::Disk).unwrap();
        claim.landed(landed.into_bytes().unwrap());
        let read = block_on(self.read(file, range.clone(), None, &FetchRuns::default())).unwrap();
        let bytes = read.into_bytes().unwrap();
        drop(claim);
        // Only the returned bytes can still hold the landed allocation.
        assert_eq!(Arc::strong_count(&guard) > 1, shares, "range={range:?}");
        assert_eq!(
            bytes,
            data[range.start as usize..range.end.min(file.version().size()) as usize]
        );
        assert_eq!(
            bytes.as_ptr() as u64 % crate::PAGE_SIZE_U64,
            range.start % crate::PAGE_SIZE_U64
        );
    }
}

#[test]
fn landed_tail_reads_apply_the_minimum_after_the_clamp() {
    if TestSchedule::concurrent_only() {
        return;
    }
    arbtest::arbtest(|u| {
        let random_size = u.int_in_range(1..=MIB)?;
        let size = *u.choose(&[1, 65536, 65537, MIB, random_size])?;
        let start = u.int_in_range(0..=size - 1)?;
        let end = if u.arbitrary()? {
            u64::MAX
        } else {
            u.int_in_range(start + 1..=size)?
        };
        let len = (end.min(size) - start) as usize;
        let min = *u.choose(&[0, len, len + 1, 256 * 1024, usize::MAX])?;
        TestSchedule::once(move || {
            let cache = ObjectCache::new(NonZeroU32::MIN, None, Arc::new(TestPolicy::new()))
                .unwrap()
                .with_zero_copy_min_bytes(min);
            let file = cache.resolve(b"tail", Some("v1"), size).unwrap();
            let shares = (size <= 65536 || len > 65536) && len >= min;
            cache.check_landed_slice(&file, &file_bytes(size), start..end, shares);
        });
        Ok(())
    });
}

#[test]
fn small_landed_slices_release_the_block_and_warm_hits_share_the_pool() {
    TestSchedule::once(|| {
        let (mut cache, _) = cache(2, 1);
        let data = file_bytes(MIB);
        let file = cache.resolve(b"slice", Some("v1"), MIB).unwrap();
        let offset = 4095;
        for (min, len, shares) in [
            (256 * 1024, 65537, false),
            (256 * 1024, 256 * 1024 - 1, false),
            (256 * 1024, 256 * 1024, true),
            (usize::MAX, MIB, false),
            (0, 64, false),
            (0, 65536, false),
            (0, 65537, true),
        ] {
            cache = cache.with_zero_copy_min_bytes(min);
            let start = if len == MIB { 0 } else { offset };
            cache.check_landed_slice(&file, &data, start..start + len, shares);
        }

        read_through(&cache, &file, &data, 0..MIB);
        let chunk = memory_chunk(&cache, &file, 0);
        let warm = cache
            .try_read_memory(b"slice", "v1", MIB, offset..offset + 65536, None)
            .unwrap();
        assert_eq!(
            warm.as_ptr() as usize,
            cache.tiers.memory.chunk_addr(chunk) + offset as usize
        );
        assert_eq!(warm, data[offset as usize..offset as usize + 65536]);
        drop(warm);
        cache.check_at_rest().unwrap();
    });
}
