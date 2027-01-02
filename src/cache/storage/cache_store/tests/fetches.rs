use super::*;
use crate::io::error as io_error;
use crate::io::sync::thread;
use crate::io::test_schedule::TestSchedule;

#[test]
fn fetched_bytes_land_in_pieces_of_any_size() {
    TestSchedule::once(|| {
        let (cache, _policy) = cache(4, 1);
        let size = 2 * MIB + MIB / 2;
        let data = file_bytes(size);
        let file = cache.resolve(b"a", Some("v1"), size).unwrap();
        let mut read =
            block_on(cache.read(&file, 100..size - 100, None, &FetchRuns::default())).unwrap();
        assert_eq!(read.fetches(), [0..size]);
        let mut blocks = cache.receive(&mut read, 0..size).unwrap();
        let mut at: usize = 0;
        for len in [1, 4095, 100_000, MIB as usize, usize::MAX] {
            let end = at.saturating_add(len).min(data.len());
            block_on(blocks.land(&data[at..end])).unwrap();
            at = end;
        }
        block_on(blocks.finish()).unwrap();
        assert_eq!(read.into_bytes().unwrap(), data[100..size as usize - 100]);
        let (out, fetches) = read_through(&cache, &file, &data, 0..size);
        assert!(fetches.is_empty(), "every block cached");
        assert_eq!(out, data);
    });
}

#[test]
fn a_fetch_bringing_more_than_it_holds_is_refused() {
    TestSchedule::once(|| {
        let (cache, _policy) = cache(1, 1);
        let file = cache.resolve(b"a", Some("v1"), MIB).unwrap();
        let mut read = block_on(cache.read(&file, 0..MIB, None, &FetchRuns::default())).unwrap();
        let mut blocks = cache.receive(&mut read, 0..MIB).unwrap();
        assert!(block_on(blocks.land(&file_bytes(MIB + 1)[..])).is_err());
    });
}

#[test]
fn a_fetch_cut_short_caches_nothing() {
    TestSchedule::once(|| {
        let (cache, _policy) = cache(1, 1);
        let data = file_bytes(MIB);
        let file = cache.resolve(b"a", Some("v1"), MIB).unwrap();

        let mut read = block_on(cache.read(&file, 0..MIB, None, &FetchRuns::default())).unwrap();
        let mut blocks = cache.receive(&mut read, 0..MIB).unwrap();
        block_on(blocks.land(&data[..MIB as usize / 2])).unwrap();
        assert!(block_on(blocks.finish()).is_err());
        assert!(location(&cache, &file, 0).is_none());

        let mut read = block_on(cache.read(&file, 0..MIB, None, &FetchRuns::default())).unwrap();
        let mut blocks = cache.receive(&mut read, 0..MIB).unwrap();
        block_on(blocks.land(&data[..MIB as usize / 2])).unwrap();
        drop(blocks);
        assert!(location(&cache, &file, 0).is_none());
        assert_eq!(cache.tiers.memory.free_count(), 1);
        cache.check_at_rest().unwrap();
    });
}

#[test]
fn a_read_waits_for_a_block_another_is_fetching() {
    TestSchedule::once(|| {
        let (cache, _policy) = cache(2, 1);
        let reads = FetchRuns::default();
        let data = file_bytes(MIB);
        let file = cache.resolve(b"a", Some("v1"), MIB).unwrap();
        let mut fetching = block_on(cache.read(&file, 0..MIB, None, &reads)).unwrap();
        assert_eq!(fetching.fetches(), [0..MIB]);
        let (mut waiting, work) = cache
            .start_planned_read(&file, 10..20, None, &reads)
            .unwrap();
        assert_eq!(waiting.fetches(), [], "no second fetch");
        assert_eq!(cache.in_flight_blocks(), 1);

        block_on(cache.take_fetched(&mut fetching, 0..MIB, &data)).unwrap();
        let left = block_on(work.finish(&mut waiting, None)).unwrap();
        assert!(left.is_empty(), "{left:?}");
        assert_eq!(waiting.into_bytes().unwrap(), data[10..20]);
        assert_eq!(fetching.into_bytes().unwrap(), data);
        cache.check_at_rest().unwrap();
    });
}

#[test]
fn a_closed_entry_cannot_redirect_waiters_before_or_during_a_fill() {
    TestSchedule::once(|| {
        for (admit, split, stop_writer) in [
            (Admit::Memory, 0, false),
            (Admit::Memory, 4, false),
            (Admit::Disk, 4, false),
            (Admit::Disk, 4, true),
        ] {
            let (cache, policy) = cache(1, 1);
            policy.set_admit(admit);
            let reads = FetchRuns::default();
            let file = cache.resolve(b"race", Some("v1"), 8).unwrap();
            let mut owner = block_on(cache.read(&file, 0..2, None, &reads)).unwrap();
            assert_eq!(owner.fetches(), [0..8]);
            let (mut waiter, work) = cache.start_planned_read(&file, 2..8, None, &reads).unwrap();
            let mut fetch = cache.receive(&mut owner, 0..8).unwrap();
            block_on(fetch.land(&b"abcdefgh"[..split])).unwrap();
            if stop_writer {
                block_on(cache.shutdown()).unwrap();
            }

            // A second producer wins the index, then eviction closes its chunk.
            let key = key(&file, 0);
            let finish = |location| {
                block_on(fetch.land(&b"abcdefgh"[split..])).unwrap();
                block_on(fetch.finish()).unwrap();
                cache.wait_for_disk_writes();
                cache.tiers.blocks.remove_if(key, location);
            };
            if admit == Admit::Disk {
                let pin = cache.tiers.memory.allocate().unwrap().publish(key);
                let location = Location::Memory(pin.chunk());
                assert!(cache.tiers.blocks.install(key, None, location));
                assert!(pin.unpublish());
                finish(location);
            } else {
                let pin = cache
                    .tiers
                    .disk()
                    .files
                    .allocate_chunk()
                    .unwrap()
                    .publish(key);
                let location = Location::Disk(pin.chunk());
                assert!(cache.tiers.blocks.install(key, None, location));
                assert!(pin.unpublish());
                finish(location);
            }

            assert!(block_on(work.finish(&mut waiter, None)).unwrap().is_empty());
            assert!(waiter.fetches().is_empty());
            assert_eq!(waiter.into_bytes().unwrap(), &b"cdefgh"[..]);
            cache.check_at_rest().unwrap();
        }
    });
}

#[test]
fn a_read_waiting_for_a_fetch_given_up_on_fetches_the_block_itself() {
    TestSchedule::once(|| {
        let (cache, _policy) = cache(2, 1);
        let reads = FetchRuns::default();
        let data = file_bytes(MIB);
        let file = cache.resolve(b"a", Some("v1"), MIB).unwrap();
        let given_up = block_on(cache.read(&file, 0..MIB, None, &reads)).unwrap();
        let (mut waiting, work) = cache
            .start_planned_read(&file, 0..MIB, None, &reads)
            .unwrap();
        drop(given_up);

        let retry = block_on(work.finish(&mut waiting, None)).unwrap();
        assert_eq!(retry.len(), 1, "the fetch ended without the block");
        let work = cache
            .retry_planned(&mut waiting, &file, 0..MIB, None, retry, &reads)
            .unwrap();
        assert_eq!(waiting.fetches(), [0..MIB]);
        block_on(cache.take_fetched(&mut waiting, 0..MIB, &data)).unwrap();
        let left = block_on(work.finish(&mut waiting, None)).unwrap();
        assert!(left.is_empty(), "{left:?}");
        assert_eq!(waiting.into_bytes().unwrap(), data);
        cache.check_at_rest().unwrap();
    });
}

/// A plan asked of the policy: the blocks it saw and each one's source.
type HeardPlan = (Range<u32>, Vec<Option<BlockSource>>);

#[derive(Default)]
struct HeardPlans(Mutex<Vec<HeardPlan>>);

impl ReadPolicy for HeardPlans {
    fn plan(&self, read: &LocatedRead<'_>) -> ReadPlan {
        let sources = read.blocks().map(|block| read.source(block)).collect();
        self.0.lock().unwrap().push((read.blocks(), sources));
        FetchRuns::default().plan(read)
    }

    fn on_io(&self, _event: &IoEvent<'_>) {}
}

#[test]
fn a_retry_of_blocks_apart_is_planned_once() {
    TestSchedule::once(|| {
        let (cache, _policy) = cache(4, 1);
        let reads = FetchRuns::default();
        let data = file_bytes(3 * MIB);
        let file = cache.resolve(b"a", Some("v1"), 3 * MIB).unwrap();
        read_through(&cache, &file, &data, MIB..2 * MIB);
        let given_up = block_on(cache.read(&file, 0..3 * MIB, None, &reads)).unwrap();
        let (mut waiting, work) = cache
            .start_planned_read(&file, 0..3 * MIB, None, &reads)
            .unwrap();
        drop(given_up);

        let retry = block_on(work.finish(&mut waiting, None)).unwrap();
        assert_eq!(retry.len(), 2, "blocks 0 and 2");
        let heard = HeardPlans::default();
        let work = cache
            .retry_planned(&mut waiting, &file, 0..3 * MIB, None, retry, &heard)
            .unwrap();
        let (memory, remote) = (Some(BlockSource::Memory), Some(BlockSource::Remote));
        assert_eq!(
            *heard.0.lock().unwrap(),
            [(0..3, vec![remote, memory, remote])]
        );
        assert_eq!(waiting.fetches(), [0..MIB, 2 * MIB..3 * MIB]);
        for fetch in [0..MIB, 2 * MIB..3 * MIB] {
            let fetched = &data[fetch.start as usize..fetch.end as usize];
            block_on(cache.take_fetched(&mut waiting, fetch, fetched)).unwrap();
        }
        let left = block_on(work.finish(&mut waiting, None)).unwrap();
        assert!(left.is_empty(), "{left:?}");
        assert_eq!(waiting.into_bytes().unwrap(), data);
        cache.check_at_rest().unwrap();
    });
}

#[test]
fn a_racing_read_joins_a_fetch_in_flight() {
    TestSchedule::once(|| {
        let (cache, _policy) = cache(2, 1);
        let data = file_bytes(MIB);
        let file = cache.resolve(b"a", Some("v1"), MIB).unwrap();
        let mut first = block_on(cache.read(&file, 0..MIB, None, &RacesInFlight)).unwrap();
        let mut racing = block_on(cache.read(&file, 0..MIB, None, &RacesInFlight)).unwrap();
        assert_eq!(racing.fetches(), [0..MIB], "raced, not waited for");
        let fetch = cache.in_flight.get(key(&file, 0)).unwrap();
        assert_eq!(fetch.requests(), 3, "one in flight, two racing it");

        block_on(cache.take_fetched(&mut racing, 0..MIB, &data)).unwrap();
        assert!(
            cache.in_flight.get(key(&file, 0)).is_none(),
            "the first to land ends the fetch"
        );
        block_on(cache.take_fetched(&mut first, 0..MIB, &data)).unwrap();
        assert_eq!(fetch.requests(), 0);
        assert_eq!(cache.tiers.memory.free_count(), 1, "one copy cached");
        assert_eq!(first.into_bytes().unwrap(), data);
        assert_eq!(racing.into_bytes().unwrap(), data);
        cache.check_at_rest().unwrap();
    });
}

#[test]
fn a_plan_taken_that_the_cache_cant_carry_out_fetches_as_the_default() {
    TestSchedule::once(|| {
        let (cache, _policy) = cache(4, 1);
        let reads = FetchRuns::default();
        let data = file_bytes(2 * MIB);
        let file = cache.resolve(b"a", Some("v1"), 2 * MIB).unwrap();
        let (mut read, mut work) = cache.start_read(&file, 0..2 * MIB, None, &reads);

        let held = work.locate(&mut read).unwrap().unwrap();
        assert_eq!(held.run().planned_by(&reads, &file, None).gets().len(), 1);
        work.take_gets(&mut read, held, &ReadPlan::default());
        assert!(work.locate(&mut read).unwrap().is_none());
        assert_eq!(read.fetches(), [0..2 * MIB], "the default's GET");

        block_on(cache.take_fetched(&mut read, 0..2 * MIB, &data)).unwrap();
        assert!(block_on(work.finish(&mut read, None)).unwrap().is_empty());
        assert_eq!(read.into_bytes().unwrap(), data);
        cache.check_at_rest().unwrap();
    });
}

#[test]
fn bypass_fetches_exact_range_and_leaves_cache_empty() {
    TestSchedule::once(|| {
        let (cache, policy) = cache(2, 2);
        policy.set_admit(Admit::Bypass);
        let size = 2 * MIB + 400;
        let data = file_bytes(size);
        let file = cache.resolve(b"a", Some("v1"), size).unwrap();

        for range in [100..500, MIB - 200..MIB + 200, 2 * MIB + 10..2 * MIB + 350] {
            let (out, fetches) = read_through(&cache, &file, &data, range.clone());
            assert_eq!(out, data[range.start as usize..range.end as usize]);
            assert_eq!(fetches, [range]);
        }
        assert_eq!(cache.tiers.memory.free_count(), 2);
        assert_eq!(cache.tiers.disk().files.free_chunk_count(), 2);
        cache.check_at_rest().unwrap();
    });
}

fn cold_bypass_cache() -> ObjectCache {
    let one = NonZeroU32::new(1).unwrap();
    let policy = ClockPolicy::new(one.get(), one).with_bypass_below(4);
    cache_with_policy(1, 1, Arc::new(policy))
}

#[test]
fn cold_bypass_skips_the_log_and_joins_only_a_matching_fill() {
    TestSchedule::check(|| {
        let cache = cold_bypass_cache();
        let reads = FetchRuns::default();
        let small = |tag| {
            cache
                .resolve_for_read(b"a", Some(tag), 8, &(6..12), None)
                .unwrap()
        };
        {
            // A cold bypass must finish even while another operation owns the log.
            let _changes = cache.tiers.changes_guard();
            assert!(small("v1").is_none());
            assert!(
                cache
                    .resolve_for_read(b"a", Some("v1"), 8, &(0..8), Some(ReadIntent::Bypass))
                    .unwrap()
                    .is_none()
            );
            assert!(!cache.tiers.paths.has_provisional());
            assert_eq!(cache.tiers.paths.next_id(), 0);
        }
        let (file, lease) = cache.resolve_provisional(b"a", Some("v1"), 8).unwrap();
        let mut fill = block_on(cache.read(&file, 0..8, None, &reads))
            .unwrap()
            .with_provisional(lease);
        assert!(small("v2").is_none());
        let (joined, lease) = small("v1").unwrap();
        assert!(lease.is_some());
        assert_eq!(joined.version(), file.version());
        let (waiter, work) = cache
            .start_planned_read(&joined, 6..8, None, &reads)
            .unwrap();
        let mut waiter = waiter.with_provisional(lease);
        assert!(waiter.fetches().is_empty());
        block_on(cache.take_fetched(&mut fill, 0..8, b"abcdefgh")).unwrap();
        assert!(block_on(work.finish(&mut waiter, None)).unwrap().is_empty());
        assert_eq!(waiter.into_bytes().unwrap(), &b"gh"[..]);
        assert_eq!(cache.tiers.paths.next_id(), 1);
        cache.check_at_rest().unwrap();
    });
}

#[test]
fn cold_bypass_resolves_the_same_version_across_commit() {
    TestSchedule::check(|| {
        let cache = Arc::new(cold_bypass_cache());
        let (file, lease) = cache.resolve_provisional(b"a", Some("v1"), 8).unwrap();
        let mut fill = block_on(cache.read(&file, 0..8, None, &FetchRuns::default()))
            .unwrap()
            .with_provisional(lease);
        let mut blocks = cache.receive(&mut fill, 0..8).unwrap();
        block_on(blocks.land(&b"abcdefgh"[..])).unwrap();

        let reader = Arc::clone(&cache);
        let lookup = thread::spawn(move || {
            reader
                .resolve_for_read(b"a", Some("v1"), 8, &(6..8), None)
                .unwrap()
                .map(|(joined, _)| joined.version())
        });
        block_on(blocks.finish()).unwrap();
        assert_eq!(lookup.join().unwrap(), Some(file.version()));
        cache.check_at_rest().unwrap();
    });
}

#[test]
fn a_cold_bypass_can_finish_a_canceled_fill() {
    TestSchedule::check(|| {
        let cache = cold_bypass_cache();
        let (file, lease) = cache.resolve_provisional(b"a", Some("v1"), 8).unwrap();
        let fill = block_on(cache.read(&file, 0..8, None, &RacesInFlight))
            .unwrap()
            .with_provisional(lease);
        let (joined, lease) = cache
            .resolve_for_read(b"a", Some("v1"), 8, &(6..8), None)
            .unwrap()
            .unwrap();
        let mut hedge = block_on(cache.read(&joined, 6..8, None, &RacesInFlight))
            .unwrap()
            .with_provisional(lease);
        drop(fill);
        block_on(cache.take_fetched(&mut hedge, 0..8, b"abcdefgh")).unwrap();
        assert_eq!(hedge.into_bytes().unwrap(), &b"gh"[..]);
        assert_eq!(cache.known_size(b"a", Some("v1")), Some(8));
        memory_chunk(&cache, &file, 0);
        cache.check_at_rest().unwrap();
    });
}

#[test]
fn oversized_bypass_revokes_the_version_of_a_concurrent_fill() {
    // A custom policy can bypass a read even without a threshold.
    for (cold, merged) in [(false, false), (false, true), (true, false)] {
        TestSchedule::check(move || {
            let (cache, custom) = if cold {
                (cold_bypass_cache(), None)
            } else {
                let (cache, policy) = cache(1, 1);
                (cache, Some(policy))
            };
            let reads = FetchRuns::default();
            let size = MIB + 1;
            let (file, fill_lease) = cache.resolve_provisional(b"a", Some("v1"), size).unwrap();
            let range = MIB - 1..size;
            let (joined, lease) = cache
                .resolve_for_read(b"a", Some("v1"), size, &range, None)
                .unwrap()
                .unwrap();
            assert_eq!(file.version(), joined.version());
            if let Some(policy) = &custom {
                policy.set_admit(Admit::Bypass);
            }
            let mut bypass = block_on(cache.read(&joined, range.clone(), None, &reads))
                .unwrap()
                .with_provisional(lease);
            let mut blocks = cache.receive(&mut bypass, range).unwrap();

            if let Some(policy) = &custom {
                policy.set_admit(Admit::Memory);
            }
            let mut fill = block_on(cache.read(&file, MIB..size, Some(ReadIntent::Warm), &reads))
                .unwrap()
                .with_provisional(fill_lease);
            if merged {
                blocks.abort_oversized(true);
            } else {
                block_on(blocks.land(&b"x"[..])).unwrap();
                assert!(block_on(blocks.land(&b"yz"[..])).is_err());
            }
            drop(blocks);
            block_on(cache.take_fetched(&mut fill, MIB..size, b"y")).unwrap();
            assert_eq!(fill.into_bytes().unwrap(), &b"y"[..]);
            assert_eq!(cache.known_size(b"a", Some("v1")), None);
            assert_eq!(location(&cache, &file, 1), None);
            cache.check_at_rest().unwrap();
        });
    }
}

#[test]
fn oversized_merged_cold_bypass_revokes_the_fill() {
    use std::num::NonZeroU64;

    use bytes::Bytes;
    use futures_util::FutureExt;
    use futures_util::StreamExt;
    use futures_util::stream;

    use crate::cache::cache_stores::StoreFetch;
    use crate::cache::network::Network;
    use crate::cache::network::RangeReader;

    struct Oversized;

    impl RangeReader for Oversized {
        type Error = crate::RemoteError;
        type Body<'a> = crate::RemoteByteStream;

        fn path(&self) -> &str {
            "a"
        }

        async fn get(&self, range: Range<u64>) -> crate::RemoteResult<Self::Body<'_>> {
            if range == (2..4) {
                return std::future::pending().await;
            }
            assert_eq!(range, 0..2, "both bypasses must share one GET");
            Ok(stream::iter([Ok(Bytes::from_static(b"xyz"))]).boxed())
        }

        fn cache_error(error: crate::Error) -> Self::Error {
            panic!("{error}")
        }

        fn wrong_length(message: String) -> Self::Error {
            message.into()
        }
    }

    TestSchedule::check(|| {
        let cache = cold_bypass_cache();
        let reads = FetchRuns::default();
        let size = MIB + 1;
        let (file, lease) = cache.resolve_provisional(b"a", Some("v1"), size).unwrap();
        let mut fill = block_on(cache.read(&file, MIB..size, Some(ReadIntent::Warm), &reads))
            .unwrap()
            .with_provisional(lease);
        let bypass = |range: Range<u64>| {
            let (joined, lease) = cache
                .resolve_for_read(b"a", Some("v1"), size, &range, None)
                .unwrap()
                .unwrap();
            assert_eq!(file.version(), joined.version());
            let mut read = block_on(cache.read(&joined, range.clone(), None, &reads))
                .unwrap()
                .with_provisional(lease);
            StoreFetch::InProcess(cache.receive(&mut read, range).unwrap())
        };
        let network = Network::new(
            Arc::new(FetchRuns::default()),
            NonZeroU64::new(2).unwrap(),
            2,
            None,
            None,
            Clock::default(),
        );
        // Hold both bytes of capacity until the adjacent GETs queue.
        let mut blocker = Box::pin(network.fetch_direct(&Oversized, 2..4));
        let mut low = Box::pin(network.fetch(&Oversized, bypass(0..1)));
        let mut high = Box::pin(network.fetch(&Oversized, bypass(1..2)));
        assert!(blocker.as_mut().now_or_never().is_none());
        assert!(low.as_mut().now_or_never().is_none());
        assert!(high.as_mut().now_or_never().is_none());
        drop(blocker);
        assert!(block_on(high).is_err());
        drop(low);
        block_on(cache.take_fetched(&mut fill, MIB..size, b"y")).unwrap();
        assert_eq!(fill.into_bytes().unwrap(), &b"y"[..]);
        assert_eq!(cache.known_size(b"a", Some("v1")), None);
        assert_eq!(location(&cache, &file, 1), None);
        cache.check_at_rest().unwrap();
    });
}

#[test]
fn bypass_widened_blocks_are_dropped_without_claiming_in_flight() {
    TestSchedule::once(|| {
        let (cache, policy) = cache(2, 2);
        let data = file_bytes(2 * MIB);
        let file = cache.resolve(b"a", Some("v1"), 2 * MIB).unwrap();

        // Widen block 0's GET to cover block 1 too, while policy bypasses block 1.
        struct WidenAll;
        impl ReadPolicy for WidenAll {
            fn plan(&self, read: &LocatedRead<'_>) -> ReadPlan {
                ReadPlan::new(vec![PlannedGet::once(0..read.file_blocks())])
            }
            fn on_io(&self, _event: &IoEvent<'_>) {}
        }

        let (mut read, mut work) = cache.start_read(&file, 0..MIB, None, &WidenAll);
        let held = work.locate(&mut read).unwrap().unwrap();
        policy.set_admit(Admit::Bypass);
        let gets = held.run().planned_by(&WidenAll, &file, None);
        work.take_gets(&mut read, held, &gets);
        assert!(
            cache.in_flight.get(key(&file, 1)).is_none(),
            "bypassed widened block claims no in-flight slot"
        );
        let fetches = read.fetches();
        assert_eq!(fetches, [0..2 * MIB]);
        block_on(cache.take_fetched(&mut read, 0..2 * MIB, &data)).unwrap();
        block_on(work.finish(&mut read, None)).unwrap();
        assert_eq!(read.into_bytes().unwrap(), data[..MIB as usize]);
        assert!(location(&cache, &file, 0).is_some());
        assert_eq!(
            location(&cache, &file, 1),
            None,
            "widened bypass not cached"
        );
        cache.check_at_rest().unwrap();
    });
}

#[test]
fn bypassed_prefix_defers_commit_until_the_requested_block_settles() {
    TestSchedule::check(|| {
        let (cache, policy) = cache(2, 2);
        let reads = FetchRuns::default();
        let size = MIB + 3;
        let prefix = vec![0; MIB as usize];
        for (tag, placement) in [
            ("v1", Admit::Memory),
            ("v2", Admit::Disk),
            ("v3", Admit::Discard),
        ] {
            policy.set_admit(placement);
            let (file, provisional) = cache.resolve_provisional(b"a", Some(tag), size).unwrap();
            let (read, mut work) = cache.start_read(&file, MIB..size, None, &reads);
            let mut read = read.with_provisional(provisional);
            let held = work.locate(&mut read).unwrap().unwrap();
            // The policy bypasses only the prefix that the GET adds to the read.
            policy.set_admit(Admit::Bypass);
            let plan = ReadPlan::new(vec![PlannedGet::once(0..2)]);
            work.take_gets(&mut read, held, &plan);
            let mut blocks = cache.receive(&mut read, 0..size).unwrap();
            block_on(blocks.land(prefix.as_slice())).unwrap();
            assert_eq!(cache.known_size(b"a", Some(tag)), None);
            block_on(blocks.land(&b"end"[..])).unwrap();
            block_on(blocks.finish()).unwrap();
            block_on(work.finish(&mut read, None)).unwrap();
            cache.wait_for_disk_writes();
            assert_eq!(read.into_bytes().unwrap(), &b"end"[..]);
            assert_eq!(cache.known_size(b"a", Some(tag)), Some(size));
            assert_eq!(location(&cache, &file, 0), None);
            assert_eq!(
                location(&cache, &file, 1).is_some(),
                placement != Admit::Discard
            );
        }
        cache.check_at_rest().unwrap();
    });
}

#[test]
fn bypass_hits_block_cached_between_plan_and_locate() {
    TestSchedule::once(|| {
        let (cache, policy) = cache(2, 2);
        let data = file_bytes(MIB);
        let file = cache.resolve(b"a", Some("v1"), MIB).unwrap();

        // Plan a read while block 0 is cold (PlannedBlock.location() is None).
        let reads = FetchRuns::default();
        let (mut read, mut work) = cache.start_read(&file, 100..500, None, &reads);

        // Meanwhile, another read fills and caches block 0 into RAM and leaves in_flight.
        let (warm, _) = read_through(&cache, &file, &data, 0..MIB);
        assert_eq!(warm, data);
        memory_chunk(&cache, &file, 0);

        // Locate with Admit::Bypass rechecks the index and serves from RAM with zero GETs.
        policy.set_admit(Admit::Bypass);
        assert!(work.locate(&mut read).unwrap().is_none());
        assert_eq!(read.fetches(), Vec::<Range<u64>>::new());
        assert!(block_on(work.finish(&mut read, None)).unwrap().is_empty());
        assert_eq!(read.into_bytes().unwrap(), data[100..500]);
        cache.check_at_rest().unwrap();
    });
}

#[test]
fn bypass_survives_retry_and_carves_widening_around_previously_bypassed_block() {
    TestSchedule::once(|| {
        let (cache, policy) = cache(2, 2);
        let data = file_bytes(2 * MIB);
        let file = cache.resolve(b"a", Some("v1"), 2 * MIB).unwrap();

        // Always tries to widen to 0..2, even on retry when only block 1 is remote.
        struct WidenToTwo;
        impl ReadPolicy for WidenToTwo {
            fn plan(&self, _read: &LocatedRead<'_>) -> ReadPlan {
                ReadPlan::new(vec![PlannedGet::once(0..2)])
            }
            fn on_io(&self, _event: &IoEvent<'_>) {}
        }

        // Another reader holds an in-flight claim on block 1 that will be abandoned.
        let default_reads = FetchRuns::default();
        let (other_read, _other_work) = cache
            .start_planned_read(&file, MIB..2 * MIB, None, &default_reads)
            .unwrap();
        assert_eq!(other_read.fetches(), [MIB..2 * MIB]);

        // Round 1: block 0 bypasses (500..MIB), block 1 waits on the in-flight claim.
        policy.set_admit(Admit::Bypass);
        let (mut read, work) = cache
            .start_planned_read(&file, 500..2 * MIB, None, &WidenToTwo)
            .unwrap();
        assert_eq!(read.fetches(), [500..MIB]);
        block_on(cache.take_fetched(&mut read, 500..MIB, &data[500..MIB as usize])).unwrap();

        // Abandon the other reader's in-flight claim on block 1 -> triggers Retry for block 1.
        drop(other_read);
        let retry = block_on(work.finish(&mut read, None)).unwrap();
        assert_eq!(retry.len(), 1);

        // Round 2: policy admits block 1 to Memory, WidenToTwo plans 0..2 over the previously
        // bypassed block 0 -> carved around block 0 so only 1..2 is fetched.
        policy.set_admit(Admit::Memory);
        let work = cache
            .retry_planned(&mut read, &file, 500..2 * MIB, None, retry, &WidenToTwo)
            .unwrap();
        assert_eq!(read.fetches(), [MIB..2 * MIB]);
        block_on(cache.take_fetched(&mut read, MIB..2 * MIB, &data[MIB as usize..])).unwrap();
        assert!(block_on(work.finish(&mut read, None)).unwrap().is_empty());

        assert_eq!(read.into_bytes().unwrap(), data[500..]);
        assert_eq!(location(&cache, &file, 0), None, "block 0 never cached");
        memory_chunk(&cache, &file, 1);
        cache.check_at_rest().unwrap();
    });
}

#[test]
fn discarded_block_coalesces_highly_fragmented_pieces_for_waiter() {
    TestSchedule::once(|| {
        let (cache, policy) = cache(2, 1);
        policy.set_admit(Admit::Discard);
        let reads = FetchRuns::default();
        let size = 4096u64;
        let data = bytes::Bytes::from(file_bytes(size));
        let file = cache.resolve(b"fragmented", Some("v1"), size).unwrap();

        let mut fetching = block_on(cache.read(&file, 0..10, None, &reads)).unwrap();
        assert_eq!(fetching.fetches(), [0..size]);
        let (mut waiting, work) = cache
            .start_planned_read(&file, 13..size, None, &reads)
            .unwrap();
        assert_eq!(waiting.fetches(), [], "waiter shares the in-flight fetch");

        // Land more than 256 tiny pieces to exercise Passing's coalescing fallback.
        let mut blocks = cache.receive(&mut fetching, 0..size).unwrap();
        let mut at = 0usize;
        while at < data.len() {
            let end = (at + 10).min(data.len());
            block_on(blocks.land(data.slice(at..end))).unwrap();
            at = end;
        }
        block_on(blocks.finish()).unwrap();

        let left = block_on(work.finish(&mut waiting, None)).unwrap();
        assert!(left.is_empty(), "{left:?}");
        assert_eq!(fetching.into_bytes().unwrap(), data.slice(0..10));
        let waiter_bytes = waiting.into_bytes().unwrap();
        assert_eq!(waiter_bytes, data.slice(13..size as usize));
        assert_eq!(waiter_bytes.as_ptr() as usize % crate::PAGE_SIZE, 13);
        assert_eq!(location(&cache, &file, 0), None, "discarded, not cached");
        cache.check_at_rest().unwrap();
    });
}

#[test]
fn disk_error_returns_while_a_remote_fetch_stalls() {
    TestSchedule::once(|| {
        let fixture = TruncationFixture::new(2);
        let (cache, policy) = fixture.seed_blocks(b"a", &file_bytes(2 * MIB), 1);
        policy.set_disk_hit(DiskHit::Stay);
        let file = cache.resolve(b"a", Some("v1"), 2 * MIB).unwrap();
        let producer = cache.in_flight.claim(key(&file, 1), Admit::Disk).unwrap();
        fixture.set_size("cache", TruncationFixture::OWNER_PAGE);
        let reads = FetchRuns::default();
        let (mut read, work) = cache
            .start_planned_read(&file, 0..2 * MIB, None, &reads)
            .unwrap();
        assert!(read.fetches().is_empty());
        let mut finish = std::pin::pin!(work.finish(&mut read, None));
        let result = block_on(std::future::poll_fn(|cx| {
            let result = finish.as_mut().poll(cx);
            if result.is_pending() {
                assert!(
                    location(&cache, &file, 0).is_some(),
                    "disk failure must end the wait"
                );
            }
            result
        }));
        assert!(
            matches!(result, Err(io_error::Error::Io(err)) if err.kind() == std::io::ErrorKind::UnexpectedEof)
        );
        assert_eq!(location(&cache, &file, 0), None);
        #[cfg(unix)]
        assert_eq!(cache.waiting_reads(), 0);
        drop(producer);
        cache.check_at_rest().unwrap();
    });
}

#[test]
fn timeout_allows_retry_while_a_younger_waiter_gets_the_original_result() {
    use futures_util::FutureExt;

    use crate::cache::storage::in_flight::WaitTimer;

    TestSchedule::once(|| {
        let (cache, policy) = cache(2, 1);
        let cache = cache.with_in_flight_wait_timeout(Some(Duration::from_secs(1)));
        policy.set_admit(Admit::Discard);
        let reads = FetchRuns::default();
        let file = cache.resolve(b"a", Some("v1"), 4).unwrap();
        let mut producer = block_on(cache.read(&file, 0..4, None, &reads)).unwrap();
        let (mut older, work) = cache.start_planned_read(&file, 0..4, None, &reads).unwrap();
        let timer: crate::cache::Sleep = Arc::new(|_| Box::pin(shuttle::future::yield_now()));
        let mut timed = Box::pin(work.finish(&mut older, Some(WaitTimer::sleep(&timer))));
        block_on(std::future::poll_fn(|cx| {
            assert!(timed.as_mut().poll(cx).is_pending());
            std::task::Poll::Ready(())
        }));
        let (mut younger, work) = cache.start_planned_read(&file, 0..4, None, &reads).unwrap();
        let mut untimed = Box::pin(work.finish(&mut younger, None));
        assert!(untimed.as_mut().now_or_never().is_none());
        let retry = block_on(timed).unwrap();
        assert_eq!(retry.len(), 1);
        let work = cache
            .retry_planned(&mut older, &file, 0..4, None, retry, &reads)
            .unwrap();
        assert_eq!(older.fetches(), [0..4]);
        assert!(untimed.as_mut().now_or_never().is_none());
        block_on(cache.take_fetched(&mut producer, 0..4, b"data")).unwrap();
        assert!(untimed.now_or_never().unwrap().unwrap().is_empty());
        assert_eq!(younger.into_bytes().unwrap(), &b"data"[..]);
        assert!(block_on(work.finish(&mut older, None)).unwrap().is_empty());
        drop(older);
        cache.check_at_rest().unwrap();
    });
}
