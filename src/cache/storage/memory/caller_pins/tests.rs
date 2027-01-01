#![expect(
    clippy::cast_possible_truncation,
    reason = "The test fixtures use bounded ranges and low bytes for data patterns."
)]
use super::*;
use crate::cache::FileVersionId;
#[cfg(feature = "shuttle")]
use crate::cache::storage::chunks::ChunkTable;
#[cfg(feature = "shuttle")]
use crate::io::sync::Arc;
#[cfg(feature = "shuttle")]
use crate::io::sync::Barrier;
#[cfg(feature = "shuttle")]
use crate::io::sync::thread;
use crate::io::test_schedule::TestSchedule;

fn block(id: u64) -> BlockKey {
    BlockKey::new(FileVersionId::new(id), 0)
}

#[test]
fn aligned_stacks_reach_every_stripe() {
    for stride in [
        1 << 20,
        2 << 20,
        0x201000,
        0x202000,
        0x204000,
        0x206000,
        0x20c000,
        4 << 20,
        0x401000,
        8 << 20,
        0x801000,
        64 << 20,
    ] {
        let mut seen = [false; CallerPins::STRIPE_COUNT];
        for i in 0..256 {
            let sp = i * stride;
            let stripe = CallerPins::stripe_for_stack(sp);
            if (sp >> 20) == ((sp + 4096) >> 20) {
                assert_eq!(stripe, CallerPins::stripe_for_stack(sp + 4096));
            }
            seen[stripe] = true;
        }
        assert!(seen.into_iter().all(|used| used), "stride {stride:#x}");

        for base_regions in [64usize, 97, 512, 4096] {
            let base = (base_regions << 20) + 32 * stride;
            let mut window = [false; CallerPins::STRIPE_COUNT];
            for i in 0..16 {
                let stripe = CallerPins::stripe_for_stack(base - i * stride);
                assert!(
                    !std::mem::replace(&mut window[stripe], true),
                    "16-thread window collided on stripe {stripe} at stride {stride:#x}"
                );
            }
        }
    }

    // An 8 MiB main thread stack adjacent to fifteen ~2 MiB worker stacks must not wrap onto a worker.
    for worker_stride in [2 << 20, 0x201000, 0x206000, 0x20c000] {
        for main_base in [0x16b7_f03c_usize, 0x7fff_0000_1000] {
            let mut seen = [false; CallerPins::STRIPE_COUNT];
            seen[CallerPins::stripe_for_stack(main_base)] = true;
            let worker_start = main_base + (4 << 20) + 0x16000;
            for i in 0..15 {
                let stripe = CallerPins::stripe_for_stack(worker_start + i * worker_stride);
                assert!(
                    !std::mem::replace(&mut seen[stripe], true),
                    "main + 15 workers collided on stripe {stripe} at stride {worker_stride:#x}"
                );
            }
        }
    }
}

fn acquire_for_test(pins: &CallerPins, chunk: ChunkId, table_holds: &[AtomicU32]) -> Option<u8> {
    acquire_on_stripe(pins, chunk, table_holds, pins.current_stripe())
}

fn acquire_on_stripe(
    pins: &CallerPins,
    chunk: ChunkId,
    table_holds: &[AtomicU32],
    stripe: usize,
) -> Option<u8> {
    let key = block(u64::from(chunk.index()) + 1);
    if let Some(stripe) = pins.try_acquire_striped_on(
        stripe,
        chunk,
        key,
        |_, _| true,
        |c| {
            table_holds[c.index() as usize].fetch_sub(1, Ordering::AcqRel);
        },
    ) {
        return Some(stripe);
    }
    // Simulate caller acquiring a temporary ChunkPin (+1) before `try_promote_or_join`.
    table_holds[chunk.index() as usize].fetch_add(1, Ordering::AcqRel);
    match pins.try_promote_or_join(
        chunk,
        key,
        stripe,
        |_, _| true,
        |_| {},
        |c| {
            table_holds[c.index() as usize].fetch_sub(1, Ordering::AcqRel);
        },
    ) {
        PromoteOutcome::AdoptedUnstriped => Some(CallerPins::UNSTRIPED_SLICE),
        PromoteOutcome::AdoptedAndStriped { stripe } => Some(stripe),
        PromoteOutcome::JoinedExisting { stripe } => {
            table_holds[chunk.index() as usize].fetch_sub(1, Ordering::AcqRel);
            Some(stripe)
        }
        PromoteOutcome::Exhausted => {
            table_holds[chunk.index() as usize].fetch_sub(1, Ordering::AcqRel);
            None
        }
    }
}

fn release_for_test(pins: &CallerPins, stripe: u8, chunk: ChunkId, table_holds: &[AtomicU32]) {
    if stripe == CallerPins::UNSTRIPED_SLICE {
        table_holds[chunk.index() as usize].fetch_sub(1, Ordering::AcqRel);
        // SAFETY: `stripe == UNSTRIPED_SLICE` owns `UNSTRIPED_OWNER` on `pins`.
        unsafe { CallerPins::release_unstriped_raw(pins, chunk) };
        return;
    }
    pins.release_striped(stripe, chunk, |c| {
        table_holds[c.index() as usize].fetch_sub(1, Ordering::AcqRel);
    });
}

#[cfg(not(feature = "shuttle"))]
#[test]
fn striped_slice_drops_race_pool_teardown_and_the_last_drain() {
    use std::num::NonZeroU32;
    use std::sync::Arc;
    use std::sync::Barrier;

    use crate::cache::storage::memory::MemoryPool;

    let pool = MemoryPool::new(NonZeroU32::new(2).unwrap()).unwrap();
    let mut writer = pool.allocate().unwrap();
    writer.bytes_mut()[0] = 77;
    let key = block(1);
    let reader = writer.publish(key);
    let chunk = reader.chunk();
    let unstriped = reader.try_into_bytes(0..1).ok().unwrap();
    let pin = |stripe| {
        pool.read_from_table_on_stripe(chunk, key, stripe)
            .unwrap()
            .try_into_bytes(0..1)
            .ok()
            .unwrap()
    };
    let pairs = [0, 1].map(|stripe| (pin(stripe), pin(stripe)));
    drop(unstriped);
    let inner = Arc::downgrade(&pool.inner);
    assert_eq!(inner.strong_count(), 2);
    let gate = Barrier::new(3);
    std::thread::scope(|scope| {
        for (early, last) in pairs {
            let gate = &gate;
            scope.spawn(move || {
                gate.wait();
                drop(early);
                gate.wait();
                assert_eq!(&last[..], &[77]);
                drop(last);
            });
        }
        // Race the first drops with teardown. Both last slices outlive the pool.
        gate.wait();
        drop(pool);
        gate.wait();
    });
    assert!(inner.upgrade().is_none());
}

#[test]
fn reserves_at_least_one_chunk_and_counts_distinct_chunks() {
    TestSchedule::once(|| {
        let zero = CallerPins::new(0);
        assert_eq!(zero.limit(), 0);

        let one = CallerPins::new(1);
        let holds_one = [AtomicU32::new(0)];
        assert_eq!(one.limit(), 0);
        assert!(acquire_for_test(&one, ChunkId::new(0), &holds_one).is_none());
        assert_eq!(holds_one[0].load(Ordering::Acquire), 0);

        let two = CallerPins::new(2);
        let holds_two = [AtomicU32::new(0), AtomicU32::new(0)];
        assert_eq!(two.limit(), 1);
        let s0_a = acquire_for_test(&two, ChunkId::new(0), &holds_two).unwrap();
        let s0_b = acquire_for_test(&two, ChunkId::new(0), &holds_two).unwrap();
        assert_eq!(two.pinned_chunks(), 1);
        assert_eq!(
            holds_two[0].load(Ordering::Acquire),
            2,
            "first unstriped hold plus promoted shared striped hold"
        );
        assert!(
            acquire_for_test(&two, ChunkId::new(1), &holds_two).is_none(),
            "second chunk leaves none evictable"
        );
        release_for_test(&two, s0_a, ChunkId::new(0), &holds_two);
        assert_eq!(
            holds_two[0].load(Ordering::Acquire),
            1,
            "one shared striped table hold remains"
        );
        assert_eq!(two.pinned_chunks(), 1, "one hold remains on chunk 0");
        assert!(acquire_for_test(&two, ChunkId::new(1), &holds_two).is_none());
        release_for_test(&two, s0_b, ChunkId::new(0), &holds_two);
        assert_eq!(two.pinned_chunks(), 0);

        // Chunk 1 now reclaims idle chunk 0's parked token and unpins chunk 0 first.
        let s1_a = acquire_for_test(&two, ChunkId::new(1), &holds_two).unwrap();
        let s1_b = acquire_for_test(&two, ChunkId::new(1), &holds_two).unwrap();
        release_for_test(&two, s1_a, ChunkId::new(1), &holds_two);
        assert_eq!(holds_two[0].load(Ordering::Acquire), 0);
        assert_eq!(holds_two[1].load(Ordering::Acquire), 1);
        release_for_test(&two, s1_b, ChunkId::new(1), &holds_two);
        assert_eq!(two.pinned_chunks(), 0);
        two.drain_chunk(ChunkId::new(1), |c| {
            holds_two[c.index() as usize].fetch_sub(1, Ordering::AcqRel);
        });
        assert_eq!(holds_two[1].load(Ordering::Acquire), 0);
    });
}

#[test]
fn pinned_chunks_counts_only_live_readers_across_sparse_stripes() {
    TestSchedule::once(|| {
        let pins = CallerPins::new(2);
        let chunk = ChunkId::new(0);
        let holds = [AtomicU32::new(0)];
        let pin = |stripe| acquire_on_stripe(&pins, chunk, &holds, stripe).unwrap();
        let release = |stripe| release_for_test(&pins, stripe, chunk, &holds);
        release(pin(0)); // Warm the chunk.
        let first = pin(0);
        assert_eq!(first, 0);
        release(first);
        assert_eq!(pins.pinned_chunks(), 0);

        let higher = [1, 32, CallerPins::STRIPE_COUNT - 1].map(pin);
        for stripe in higher {
            assert_eq!(pins.pinned_chunks(), 1);
            release(stripe);
        }
        assert_eq!(pins.pinned_chunks(), 0);
        assert_eq!(holds[0].load(Ordering::Acquire), 1, "idle striped hold");
        pins.drain_chunk(chunk, |_| {
            holds[0].fetch_sub(1, Ordering::AcqRel);
        });
        assert_eq!(holds[0].load(Ordering::Acquire), 0);
    });
}

#[test]
fn reclaim_windows_visit_each_chunk_before_the_first_repeat() {
    TestSchedule::once(|| {
        for count in [2, 7, 16, 17, 20, 255, 256, 257] {
            let pins = CallerPins::new(count);
            let mut seen = vec![false; count as usize];
            let mut probes = std::iter::repeat_with(|| pins.reclaim_window()).flatten();
            for chunk in probes.by_ref().take(count as usize) {
                let slot = &mut seen[chunk.index() as usize];
                assert!(!*slot, "repeated {chunk:?} in pool of {count}");
                *slot = true;
            }
            assert_eq!(probes.next(), Some(ChunkId::new(0)));
        }
    });
}

#[test]
fn reclaim_probes_one_window_per_attempt() {
    TestSchedule::once(|| {
        let pins = CallerPins::new(256);
        let holds: Vec<_> = (0..256).map(|_| AtomicU32::new(0)).collect();
        let mut active = Vec::new();
        for id in 0..pins.limit() {
            let chunk = ChunkId::new(id);
            let first = acquire_for_test(&pins, chunk, &holds).unwrap();
            let second = acquire_for_test(&pins, chunk, &holds).unwrap();
            release_for_test(&pins, first, chunk, &holds);
            active.push((chunk, second));
        }
        let target = ChunkId::new(255);
        assert_eq!(pins.pinned_chunks(), 224);
        assert_eq!(pins.free_tokens.load(Ordering::Acquire), 0);
        assert!(acquire_for_test(&pins, target, &holds).is_none());
        assert_eq!(pins.reclaim_cursor.load(Ordering::Relaxed), 16);

        // Chunk zero comes just after the last window of the permutation.
        pins.reclaim_cursor.store(256 - 16, Ordering::Relaxed);
        let (donor, stripe) = active.swap_remove(0);
        release_for_test(&pins, stripe, donor, &holds);
        assert!(acquire_for_test(&pins, target, &holds).is_none());
        assert_eq!(holds[0].load(Ordering::Acquire), 1);
        let stripe = acquire_for_test(&pins, target, &holds).unwrap();
        assert_eq!(holds[0].load(Ordering::Acquire), 0);
        release_for_test(&pins, stripe, target, &holds);
        for (chunk, stripe) in active {
            release_for_test(&pins, stripe, chunk, &holds);
        }
    });
}

#[cfg(not(loom))]
#[test]
fn parked_pins_cover_sequential_zero_copy_reads_across_the_reserve() {
    TestSchedule::once(|| {
        let pins = CallerPins::new(256);
        let holds: Vec<_> = (0..256).map(|_| AtomicU32::new(0)).collect();
        let limit = pins.limit();
        assert_eq!(limit, 224);
        for id in 0..limit {
            let chunk = ChunkId::new(id);
            let first = acquire_for_test(&pins, chunk, &holds).unwrap();
            let second = acquire_for_test(&pins, chunk, &holds).unwrap();
            release_for_test(&pins, first, chunk, &holds);
            release_for_test(&pins, second, chunk, &holds);
        }
        assert_eq!(pins.pinned_chunks(), 0);

        // Keep every new hold live so each reserve chunk must reclaim another parked donor.
        let tail: Vec<_> = (limit..256)
            .map(|id| {
                let chunk = ChunkId::new(id);
                let stripe = acquire_for_test(&pins, chunk, &holds)
                    .unwrap_or_else(|| panic!("no zero-copy pin for chunk {id}"));
                (chunk, stripe)
            })
            .collect();
        assert_eq!(tail.len(), 32);
        for (chunk, stripe) in tail {
            release_for_test(&pins, stripe, chunk, &holds);
        }
    });
}

#[cfg(feature = "shuttle")]
fn wait_for_fast_pin(pins: &CallerPins, chunk: ChunkId, stripe: usize) -> u8 {
    loop {
        if let Some(hold) =
            pins.try_acquire_striped_on(stripe, chunk, block(1), |_, _| true, |_| unreachable!())
        {
            return hold;
        }
        thread::yield_now();
    }
}

#[cfg(feature = "shuttle")]
#[test]
fn pin_scan_counts_a_fast_reader_across_first_promotion_and_drain() {
    TestSchedule::iterations(64, || {
        let pins = CallerPins::new(2);
        let chunk = ChunkId::new(0);
        let holds = [AtomicU32::new(0)];
        let pin = || acquire_on_stripe(&pins, chunk, &holds, 0).unwrap();
        release_for_test(&pins, pin(), chunk, &holds);

        thread::scope(|scope| {
            scope.spawn(|| release_for_test(&pins, pin(), chunk, &holds));
            let reader = wait_for_fast_pin(&pins, chunk, 0);
            let drain = scope.spawn(|| pins.drain_chunk(chunk, |_| unreachable!()));
            let scan = scope.spawn(|| pins.pinned_chunks());
            assert_eq!(scan.join().unwrap(), 1);
            drain.join().unwrap();
            release_for_test(&pins, reader, chunk, &holds);
        });
        assert_eq!(pins.pinned_chunks(), 0);
        assert_eq!(holds[0].load(Ordering::Acquire), 0);
    });
}

#[cfg(feature = "shuttle")]
#[test]
fn pin_scan_counts_a_fast_reader_on_a_new_higher_stripe() {
    TestSchedule::iterations(64, || {
        let pins = CallerPins::new(2);
        let chunk = ChunkId::new(0);
        let holds = [AtomicU32::new(0)];
        let pin = |stripe| acquire_on_stripe(&pins, chunk, &holds, stripe).unwrap();
        let release = |stripe| release_for_test(&pins, stripe, chunk, &holds);
        release(pin(0));
        let high = CallerPins::STRIPE_COUNT - 1;
        let old = high - 1;
        // The scan reads the mask and then probes each idle lower stripe before the old one.
        // The handoff can run at any of those steps.
        for idle in 0..old {
            release(pin(idle));
        }
        let first = pin(old);
        thread::scope(|scope| {
            let joiner = scope.spawn(|| pin(high));
            let reader = scope.spawn(|| {
                let last = wait_for_fast_pin(&pins, chunk, high);
                release(first);
                last
            });
            // The two holds overlap, so the chunk stays pinned for the whole scan.
            assert_eq!(pins.pinned_chunks(), 1);
            release(reader.join().unwrap());
            release(joiner.join().unwrap());
        });
        assert_eq!(pins.pinned_chunks(), 0);
        pins.drain_chunk(chunk, |_| {
            holds[0].fetch_sub(1, Ordering::AcqRel);
        });
        assert_eq!(holds[0].load(Ordering::Acquire), 0);
    });
}

#[cfg(feature = "shuttle")]
#[test]
fn two_joiners_can_open_the_same_stripe() {
    TestSchedule::iterations(500, || {
        let pins = CallerPins::new(3);
        let chunk = ChunkId::new(0);
        let holds = [AtomicU32::new(0)];
        let pin = || acquire_on_stripe(&pins, chunk, &holds, 0).unwrap();
        release_for_test(&pins, pin(), chunk, &holds);
        let first = pin();
        let join = || {
            assert!(matches!(
                pins.try_promote_or_join(
                    chunk,
                    block(1),
                    1,
                    |_, _| true,
                    |_| unreachable!(),
                    |_| unreachable!()
                ),
                PromoteOutcome::JoinedExisting { stripe: 1 }
            ));
        };
        thread::scope(|scope| {
            scope.spawn(join);
            join();
        });
        pins.drain_chunk(chunk, |_| unreachable!());
        for stripe in [first, 1, 1] {
            release_for_test(&pins, stripe, chunk, &holds);
        }
        assert_eq!(pins.pinned_chunks(), 0);
        assert_eq!(holds[0].load(Ordering::Acquire), 0);
    });
}

#[cfg(feature = "shuttle")]
#[test]
fn concurrent_acquire_and_release_never_leak_or_exceed_limit() {
    TestSchedule::iterations(500, || {
        let pins = Arc::new(CallerPins::new(4));
        let table_holds: Arc<Vec<AtomicU32>> =
            Arc::new((0..4).map(|_| AtomicU32::new(0)).collect());
        assert_eq!(pins.limit(), 3);
        let handles: Vec<_> = (0..4u32)
            .map(|worker| {
                let pins = Arc::clone(&pins);
                let table_holds = Arc::clone(&table_holds);
                thread::spawn(move || {
                    let chunks = [ChunkId::new(worker % 4), ChunkId::new((worker + 1) % 4)];
                    let mut held = Vec::new();
                    for chunk in chunks {
                        if let Some(stripe) = acquire_for_test(&pins, chunk, &table_holds) {
                            assert!((1..=pins.limit()).contains(&pins.pinned_chunks()));
                            held.push((stripe, chunk));
                        }
                    }
                    for (stripe, chunk) in held {
                        release_for_test(&pins, stripe, chunk, &table_holds);
                    }
                })
            })
            .collect();
        for handle in handles {
            handle.join().unwrap();
        }
        assert_eq!(pins.pinned_chunks(), 0);
        for id in 0..4 {
            pins.drain_chunk(ChunkId::new(id), |c| {
                table_holds[c.index() as usize].fetch_sub(1, Ordering::AcqRel);
            });
            assert_eq!(table_holds[id as usize].load(Ordering::Acquire), 0);
        }
    });
}

/// `ChunkTable` and `CallerPins` used together as `MemoryPool` does, without its 1 MiB chunks.
#[cfg(feature = "shuttle")]
struct PinnedTable {
    table: ChunkTable,
    pins: CallerPins,
}

#[cfg(feature = "shuttle")]
impl PinnedTable {
    fn published(chunk_count: u32) -> Self {
        let table = Self {
            table: ChunkTable::new(chunk_count),
            pins: CallerPins::new(chunk_count),
        };
        for _ in 0..chunk_count {
            table.refill(0);
        }
        table
    }

    fn key(chunk: ChunkId, generation: u32) -> BlockKey {
        BlockKey::new(FileVersionId::new(u64::from(chunk.index())), generation)
    }

    fn refill(&self, generation: u32) {
        if let Some(lease) = self.table.allocate() {
            self.pins.on_allocate(lease.chunk());
            let key = Self::key(lease.chunk(), generation);
            lease.publish(key);
        }
    }

    fn evict(&self, chunk: ChunkId) {
        let victim = self.table.pin(chunk).unwrap();
        assert!(victim.unpublish());
        self.pins
            .drain_chunk(chunk, |c| self.table.release_shared_hold(c));
    }

    #[expect(
        clippy::mem_forget,
        reason = "The test transfers the pin to the raw release path."
    )]
    fn acquire(&self, stripe: usize, chunk: ChunkId, generation: u32) -> Option<u8> {
        let key = Self::key(chunk, generation);
        let is_published = |c, block| self.table.has_published_block(c, block);
        let on_unpin = |c| self.table.release_shared_hold(c);
        let striped = self
            .pins
            .try_acquire_striped_on(stripe, chunk, key, is_published, on_unpin);
        if let Some(stripe) = striped {
            // While our striped hold is live, the chunk cannot be freed or reassigned to another owner.
            if let Some(pin) = self.table.pin(chunk) {
                assert_eq!(pin.block(), key);
            }
            return Some(stripe);
        }
        let pin = self.table.pin_block(chunk, key)?;
        let promoted =
            self.pins
                .try_promote_or_join(chunk, key, stripe, is_published, |_| {}, on_unpin);
        match promoted {
            PromoteOutcome::AdoptedUnstriped => {
                std::mem::forget(pin);
                Some(CallerPins::UNSTRIPED_SLICE)
            }
            PromoteOutcome::AdoptedAndStriped { stripe } => {
                std::mem::forget(pin);
                Some(stripe)
            }
            PromoteOutcome::JoinedExisting { stripe } => Some(stripe),
            PromoteOutcome::Exhausted => None,
        }
    }

    fn release(&self, chunk: ChunkId, stripe: u8) {
        if stripe == CallerPins::UNSTRIPED_SLICE {
            self.table.release_shared_hold(chunk);
            // SAFETY: an unstriped slice owns `UNSTRIPED_OWNER` until this release.
            unsafe { CallerPins::release_unstriped_raw(&raw const self.pins, chunk) };
            return;
        }
        self.pins
            .release_striped(stripe, chunk, |c| self.table.release_shared_hold(c));
    }
}

#[cfg(feature = "shuttle")]
#[test]
fn promotions_joins_and_drains_race_for_reclaimed_tokens_across_cursor_wraparound() {
    const CHUNKS: u32 = 68;
    const BUSY: u32 = 57;
    const PARKED: u32 = 60;
    TestSchedule::iterations(500, || {
        let table = Arc::new(PinnedTable::published(CHUNKS));
        assert_eq!(table.pins.limit(), PARKED);
        // Busy and parked chunks own every token. A cold chunk must reclaim a parked one.
        let mut held = Vec::new();
        for chunk in (0..PARKED).map(ChunkId::new) {
            let unstriped = table.acquire(0, chunk, 0).unwrap();
            assert_eq!(unstriped, CallerPins::UNSTRIPED_SLICE);
            if chunk.index() < BUSY {
                held.push((chunk, unstriped));
            } else {
                let striped = table.acquire(0, chunk, 0).unwrap();
                table.release(chunk, unstriped);
                table.release(chunk, striped);
            }
        }
        assert_eq!(table.pins.free_tokens.load(Ordering::Acquire), 0);
        // With stride 43 the first window misses 57..60. A truncated product visits 59.
        // The cursor wraps to 8 and the next window reaches 58.
        table
            .pins
            .reclaim_cursor
            .store(u32::MAX - 7, Ordering::Relaxed);
        let cold = ChunkId::new(PARKED);
        assert_eq!(table.acquire(0, cold, 0), None);
        assert_eq!(table.pins.reclaim_cursor.load(Ordering::Relaxed), 8);
        held.push((
            cold,
            table
                .acquire(0, cold, 0)
                .expect("idle donor in second window"),
        ));

        let start = Arc::new(Barrier::new(4));
        let workers: Vec<_> = (0..4u32)
            .map(|worker| {
                let (table, start) = (Arc::clone(&table), Arc::clone(&start));
                thread::spawn(move || {
                    let parked = ChunkId::new(BUSY);
                    let stripe = worker as usize % 2;
                    start.wait();
                    if worker == 3 {
                        table.evict(parked);
                        table.refill(1);
                    }
                    let mut held = Vec::new();
                    let own_cold = ChunkId::new(CHUNKS - 1 - worker);
                    for chunk in [own_cold, parked, cold] {
                        for generation in 0..2 {
                            if let Some(hold) = table.acquire(stripe, chunk, generation) {
                                held.push((chunk, hold));
                            }
                        }
                    }
                    // Release half here, so that releases race the other promotions.
                    for (chunk, hold) in held.split_off(held.len() / 2) {
                        table.release(chunk, hold);
                    }
                    held
                })
            })
            .collect();
        for worker in workers {
            held.extend(worker.join().unwrap());
        }
        // Only here do no holds change while the chunks are counted.
        assert!(table.pins.pinned_chunks() >= BUSY);
        assert!(table.pins.pinned_chunks() <= table.pins.limit());
        assert!(table.pins.reclaim_cursor.load(Ordering::Relaxed) < u32::MAX - 7);

        let releaser = {
            let table = Arc::clone(&table);
            let later = held.split_off(held.len() / 2);
            thread::spawn(move || {
                for (chunk, hold) in later {
                    table.release(chunk, hold);
                }
            })
        };
        for (chunk, hold) in held {
            table.release(chunk, hold);
        }
        for chunk in (0..CHUNKS).map(ChunkId::new) {
            if table.table.has_published_flag(chunk) {
                table.evict(chunk);
            }
        }
        releaser.join().unwrap();
        assert_eq!(table.pins.pinned_chunks(), 0);
        assert_eq!(
            table.pins.free_tokens.load(Ordering::Acquire),
            table.pins.limit()
        );
        assert_eq!(table.table.free_count(), CHUNKS);
    });
}

#[test]
fn stripe_counter_saturation_falls_back_cleanly_without_wrapping_control_bits() {
    TestSchedule::once(|| {
        let pins = CallerPins::new(2);
        let chunk = ChunkId::new(0);
        let key = block(1);
        let holds = [AtomicU32::new(0), AtomicU32::new(0)];

        // First acquire takes the one-shot unstriped path; second promotes onto a stripe.
        let first = acquire_for_test(&pins, chunk, &holds).unwrap();
        assert_eq!(first, CallerPins::UNSTRIPED_SLICE);
        let stripe = acquire_for_test(&pins, chunk, &holds).unwrap();
        assert!((stripe as usize) < CallerPins::STRIPE_COUNT);
        release_for_test(&pins, first, chunk, &holds);

        // Fast-forward the active stripe counter to `STRIPE_COUNT_MASK - 1`.
        let bump = STRIPE_COUNT_MASK - 2;
        let word = pins.stripe_word(stripe as usize, chunk);
        word.fetch_add(bump, Ordering::AcqRel);

        // Acquiring the final slot up to `STRIPE_COUNT_MASK` succeeds.
        assert_eq!(
            pins.try_acquire_striped_on(stripe as usize, chunk, key, |_, _| true, |_| {}),
            Some(stripe)
        );
        assert_eq!(
            word.load(Ordering::Acquire),
            STRIPE_ENABLED | STRIPE_COUNT_MASK
        );

        // At saturation, both `try_acquire_striped_on` and `try_promote_or_join` return
        // `None` / `Exhausted` (copy fallback) without mutating `STRIPE_DRAINING`.
        assert_eq!(
            pins.try_acquire_striped_on(stripe as usize, chunk, key, |_, _| true, |_| {}),
            None
        );
        assert!(matches!(
            pins.try_promote_or_join(chunk, key, stripe as usize, |_, _| true, |_| {}, |_| {}),
            PromoteOutcome::Exhausted
        ));
        assert_eq!(
            word.load(Ordering::Acquire),
            STRIPE_ENABLED | STRIPE_COUNT_MASK
        );

        // A stale low probe must also fall back without a carry or a panic.
        assert_eq!(
            pins.acquire_enabled_for_test(stripe as usize, chunk, key, |_, _| true, |_| {}),
            None
        );
        assert_eq!(
            word.load(Ordering::Acquire),
            STRIPE_ENABLED | STRIPE_COUNT_MASK
        );

        // Undo the synthetic `bump` and release the 2 real holds cleanly.
        word.fetch_sub(bump, Ordering::AcqRel);
        release_for_test(&pins, stripe, chunk, &holds);
        release_for_test(&pins, stripe, chunk, &holds);
        pins.drain_chunk(chunk, |c| {
            holds[c.index() as usize].fetch_sub(1, Ordering::AcqRel);
        });
        assert_eq!(holds[0].load(Ordering::Acquire), 0);
    });
}

#[test]
fn full_pool_sweeps_reuse_stripes_without_spending_the_reserve() {
    TestSchedule::once(|| {
        let pins = CallerPins::new(64);
        let holds: Vec<_> = (0..64).map(|_| AtomicU32::new(0)).collect();
        let chunks = (0..64).map(ChunkId::new);
        // All workers can hit each of the first 56 chunks. A full pass over
        // the remaining eight displaces eight of these shared donors.
        for chunk in chunks.clone().take(56) {
            let first = acquire_for_test(&pins, chunk, &holds).unwrap();
            for stripe in 0..16 {
                let outcome = pins.try_promote_or_join(
                    chunk,
                    block(1),
                    stripe,
                    |_, _| true,
                    |c| {
                        holds[c.index() as usize].fetch_add(1, Ordering::Relaxed);
                    },
                    |_| unreachable!(),
                );
                assert!(matches!(
                    outcome,
                    PromoteOutcome::AdoptedAndStriped { .. }
                        | PromoteOutcome::JoinedExisting { .. }
                ));
                release_for_test(&pins, stripe as u8, chunk, &holds);
            }
            release_for_test(&pins, first, chunk, &holds);
        }
        for chunk in chunks.clone().skip(56) {
            let first = acquire_for_test(&pins, chunk, &holds).unwrap();
            let second = acquire_for_test(&pins, chunk, &holds).unwrap();
            release_for_test(&pins, first, chunk, &holds);
            release_for_test(&pins, second, chunk, &holds);
        }
        let donors: Vec<_> = chunks
            .clone()
            .filter(|c| holds[c.index() as usize].load(Ordering::Relaxed) == 0)
            .collect();
        assert_eq!(donors.len(), 8);
        for chunk in donors {
            for _ in 1..16 {
                assert!(pins.defer_small_read(chunk));
            }
            assert!(!pins.defer_small_read(chunk));
        }
        let mut retained = Vec::new();
        for chunk in chunks {
            if let Some(stripe) = acquire_for_test(&pins, chunk, &holds) {
                retained.push((stripe, chunk));
            }
        }
        assert_eq!(retained.len(), 56);
        assert_eq!(pins.pinned_chunks(), 56);
        for (stripe, chunk) in retained {
            release_for_test(&pins, stripe, chunk, &holds);
        }
    });
}
