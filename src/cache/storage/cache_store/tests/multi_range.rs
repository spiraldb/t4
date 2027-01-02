use bytes::Bytes;
use futures_util::FutureExt;

use super::*;
use crate::PAGE_SIZE_U64 as PAGE;
use crate::cache::policy::Io;
use crate::cache::policy::IoPhase;
use crate::io::sync::thread;
use crate::io::test_schedule::TestSchedule;

// Generate only the fetched part of a virtual file, even across a 100,000-block gap.
fn payload(range: Range<u64>) -> Bytes {
    let len = (range.end - range.start) as usize;
    let pattern = std::array::from_fn::<_, 251, _>(|i| ((range.start + i as u64) % 251) as u8);
    let mut data = pattern.repeat(len.div_ceil(pattern.len()));
    data.truncate(len);
    Bytes::from(data)
}

fn verify(size: u64, ranges: &[Range<u64>], output: &[Bytes]) {
    assert_eq!(ranges.len(), output.len());
    for (range, bytes) in ranges.iter().zip(output) {
        let end = range.end.min(size);
        let start = range.start.min(end);
        assert_eq!(bytes.len() as u64, end - start);
        if !bytes.is_empty() {
            assert_eq!(bytes.as_ptr() as u64 % PAGE, start % PAGE);
            assert!(
                bytes
                    .iter()
                    .enumerate()
                    .all(|(i, &byte)| u64::from(byte) == (start + i as u64) % 251),
                "{range:?}"
            );
        }
    }
}

fn planned<'a>(
    cache: &'a ObjectCache,
    file: &CacheableFile<'a>,
    ranges: &[Range<u64>],
    intent: Option<ReadIntent>,
    reads: &'a dyn ReadPolicy,
) -> (PartialRead, TierWork<'a>) {
    let spans = ReadSpans::new(file.version.size(), ranges);
    let (mut read, mut work) = cache.start_read_ranges(file, spans, intent, reads);
    while let Some(held) = work.locate(&mut read).unwrap() {
        let gets = held.run().planned_by(reads, file, intent);
        work.take_gets(&mut read, held, &gets);
    }
    (read, work)
}

fn serve(
    cache: &ObjectCache,
    file: &CacheableFile<'_>,
    ranges: &[Range<u64>],
    intent: Option<ReadIntent>,
    reads: &dyn ReadPolicy,
) -> Vec<Bytes> {
    let (mut read, work) = planned(cache, file, ranges, intent, reads);
    for mut fetch in cache.prepare_fetches(&mut read).unwrap() {
        let data = payload(fetch.range());
        for piece in data.chunks(65521) {
            block_on(fetch.land(piece)).unwrap();
        }
        block_on(fetch.finish()).unwrap();
    }
    assert!(block_on(work.finish(&mut read, None)).unwrap().is_empty());
    cache.wait_for_disk_writes();
    let output = read.into_ranges().unwrap();
    verify(file.version.size(), ranges, &output);
    output
}

#[derive(Default)]
struct DiskReads(Mutex<Vec<u64>>);

impl ReadPolicy for DiskReads {
    fn plan(&self, _: &LocatedRead<'_>) -> ReadPlan {
        panic!("unexpected network fetch")
    }

    fn on_io(&self, event: &IoEvent<'_>) {
        if event.phase() == IoPhase::Started {
            assert!(matches!(event.io(), Io::DiskRead { .. }));
            self.0.lock().unwrap().push(event.io().bytes());
        }
    }
}

fn consecutive() -> Vec<Range<u64>> {
    (0..8).map(|i| i * MIB..i * MIB + PAGE).collect()
}

fn separated() -> [Range<u64>; 2] {
    [PAGE..2 * PAGE, 225 * PAGE..226 * PAGE]
}

#[test]
fn disk_reads_only_requested_pages_and_ticks_clock_once() {
    TestSchedule::once(|| {
        let reads = FetchRuns::default();
        let cache = cache_with_policy(1, 2, Arc::new(ClockPolicy::new(1, NonZeroU32::new(2))));
        let file = cache.resolve(b"clock", Some("v"), 2 * MIB).unwrap();
        for index in 0..2 {
            let start = index * MIB;
            drop(serve(&cache, &file, &[start..start + PAGE], None, &reads));
        }
        disk_chunk(&cache, &file, 0);
        let disk = DiskReads::default();
        drop(serve(&cache, &file, &separated(), None, &disk));
        disk_chunk(&cache, &file, 0);
        assert_eq!(*disk.0.lock().unwrap(), [PAGE, PAGE]);
        drop(serve(&cache, &file, &separated(), None, &disk));
        memory_chunk(&cache, &file, 0);
        assert_eq!(*disk.0.lock().unwrap(), [PAGE, PAGE, MIB]);
        cache.check_at_rest().unwrap();
    });
}

#[test]
fn eight_disk_blocks_and_no_room_fallback_skip_every_gap() {
    TestSchedule::once(|| {
        let (cache, policy) = cache(1, 8);
        policy.set_admit(Admit::Disk);
        let file = cache.resolve(b"disk", Some("v"), 8 * MIB).unwrap();
        let ranges = consecutive();
        let reads = FetchRuns::default();
        for range in &ranges {
            drop(serve(
                &cache,
                &file,
                std::slice::from_ref(range),
                None,
                &reads,
            ));
        }
        let disk = DiskReads::default();
        drop(serve(&cache, &file, &ranges, None, &disk));
        assert_eq!(*disk.0.lock().unwrap(), [PAGE; 8]);
        let reserved = cache.tiers.memory.allocate().unwrap();
        policy.set_disk_hit(DiskHit::Promote);
        let disk = DiskReads::default();
        drop(serve(&cache, &file, &separated(), None, &disk));
        assert_eq!(*disk.0.lock().unwrap(), [PAGE, PAGE]);
        assert_eq!(
            policy
                .heard()
                .iter()
                .filter(|e| matches!(e, Heard::DiskHit(_)))
                .count(),
            9
        );
        drop(reserved);
        cache.check_at_rest().unwrap();
    });
}

#[test]
fn cold_plans_split_only_at_holes_limits_or_raced_footers() {
    TestSchedule::once(|| {
        let cache = ObjectCache::new(NonZeroU32::MIN, None, Arc::new(TestPolicy::new())).unwrap();
        let reads = FetchRuns::racing_footers(FetchRuns::FOOTER_RACE);
        let plan = |path: &[u8], size, ranges: &[Range<u64>], intent| {
            let file = cache.resolve(path, Some("v"), size).unwrap();
            let (read, _work) = planned(&cache, &file, ranges, intent, &reads);
            read.planned_races()
                .into_iter()
                .map(|(bytes, race, _)| {
                    assert_eq!((bytes.start % MIB, bytes.end % MIB), (0, 0));
                    (bytes.start / MIB..bytes.end / MIB, race)
                })
                .collect::<Vec<_>>()
        };
        let ranges = consecutive();
        for intent in [None, Some(ReadIntent::Latency)] {
            assert_eq!(
                plan(b"body", 8 * MIB, &ranges, intent),
                [(0..4, 1), (4..8, 1)]
            );
            for path in [b"t.parquet".as_slice(), b"t.vortex"] {
                assert_eq!(
                    plan(path, 8 * MIB, &ranges, intent),
                    [(0..4, 1), (4..6, 1), (6..8, 2)]
                );
            }
        }
        for intent in [ReadIntent::Warm, ReadIntent::Throughput, ReadIntent::Bypass] {
            assert_eq!(
                plan(b"t.vortex", 8 * MIB, &ranges, Some(intent)),
                [(0..8, 1)]
            );
        }
        let adjacent = [0..PAGE, 2 * MIB - PAGE..2 * MIB];
        assert_eq!(plan(b"adjacent", 2 * MIB, &adjacent, None), [(0..2, 1)]);
        let sparse = [9, 4, 0, 3, 0].map(|i| i * MIB..i * MIB + PAGE);
        assert_eq!(
            plan(b"gaps", 10 * MIB, &sparse, None),
            [(0..1, 1), (3..5, 1), (9..10, 1)]
        );
        let far = 100_000;
        assert_eq!(
            plan(b"far", (far + 1) * MIB, &[0..1, far * MIB..u64::MAX], None),
            [(0..1, 1), (far..far + 1, 1)]
        );
        cache.check_at_rest().unwrap();
    });
}

struct WidenSparse;

impl ReadPolicy for WidenSparse {
    fn plan(&self, read: &LocatedRead<'_>) -> ReadPlan {
        assert_eq!(read.source(1), Some(BlockSource::Memory));
        ReadPlan::new(vec![PlannedGet::once(0..3)])
    }

    fn on_io(&self, _: &IoEvent<'_>) {}
}

#[test]
fn widened_sparse_get_places_only_the_cold_gap_as_unasked() {
    for admit in [Admit::Memory, Admit::Disk, Admit::Bypass] {
        TestSchedule::once(move || {
            let (cache, policy) = cache(3, 3);
            let file = cache.resolve(b"gap", Some("v"), 3 * MIB).unwrap();
            let ranges = [0..1, 2 * MIB..2 * MIB + 1];
            let spans = ReadSpans::new(file.version.size(), &ranges);
            let (mut read, mut work) = cache.start_read_ranges(&file, spans, None, &WidenSparse);
            let held = work.locate(&mut read).unwrap().unwrap();
            policy.set_admit(admit);
            let plan = held.run().planned_by(&WidenSparse, &file, None);
            work.take_gets(&mut read, held, &plan);
            let gap = key(&file, 1);
            assert_eq!(read.fetches(), [0..3 * MIB]);
            assert_eq!(
                policy.heard(),
                [
                    Heard::Remote(key(&file, 0)),
                    Heard::Remote(key(&file, 2)),
                    Heard::Widened(gap),
                ]
            );
            assert_eq!(cache.in_flight.get(gap).is_some(), admit != Admit::Bypass);
            block_on(cache.take_fetched(&mut read, 0..3 * MIB, &payload(0..3 * MIB))).unwrap();
            assert!(block_on(work.finish(&mut read, None)).unwrap().is_empty());
            cache.wait_for_disk_writes();
            verify(3 * MIB, &ranges, &read.into_ranges().unwrap());
            match admit {
                Admit::Memory => {
                    memory_chunk(&cache, &file, 1);
                }
                Admit::Disk => {
                    disk_chunk(&cache, &file, 1);
                }
                Admit::Bypass => assert_eq!(location(&cache, &file, 1), None),
                Admit::Discard => unreachable!(),
            }
            if admit != Admit::Bypass {
                drop(serve(
                    &cache,
                    &file,
                    &[MIB..MIB + 1],
                    None,
                    &DiskReads::default(),
                ));
            }
            cache.check_at_rest().unwrap();
        });
    }
}

#[test]
fn stale_sparse_endpoints_cancel_the_get_before_gap_placement() {
    TestSchedule::once(|| {
        let (cache, policy) = cache(3, 1);
        let file = cache.resolve(b"stale", Some("v"), 3 * MIB).unwrap();
        let claims = [0, 2].map(|i| cache.in_flight.claim(key(&file, i), Admit::Memory).unwrap());
        let spans = ReadSpans::new(file.version.size(), &[0..1, 2 * MIB..2 * MIB + 1]);
        let (mut read, mut work) = cache.start_read_ranges(&file, spans, None, &WidenSparse);
        let held = work.locate(&mut read).unwrap().unwrap();
        let plan = ReadPlan::new(vec![PlannedGet::new(0..3, 2.try_into().unwrap())]);
        assert!(held.run().located(&file, None).accepts(&plan));
        drop(claims);
        work.take_gets(&mut read, held, &plan);
        assert!(read.fetches().is_empty());
        assert!(policy.heard().is_empty());
        assert!(cache.in_flight.get(key(&file, 1)).is_none());
        assert_eq!(block_on(work.finish(&mut read, None)).unwrap().len(), 2);
        cache.check_at_rest().unwrap();
    });
}

#[test]
fn widened_get_discards_requested_memory_and_disk_hits() {
    TestSchedule::once(|| {
        let (cache, policy) = cache(3, 3);
        let file = cache.resolve(b"hits", Some("v"), 3 * MIB).unwrap();
        let reads = FetchRuns::default();
        drop(serve(&cache, &file, &[MIB..MIB + 1], None, &reads));
        policy.set_admit(Admit::Disk);
        drop(serve(&cache, &file, &[0..1], None, &reads));
        let before = policy.heard().len();
        let ranges = [0..1, MIB..MIB + 1, 2 * MIB..2 * MIB + 1];
        let (mut read, work) = planned(&cache, &file, &ranges, None, &WidenSparse);
        assert_eq!(read.fetches(), [0..3 * MIB]);
        assert_eq!(
            &policy.heard()[before..],
            [
                Heard::DiskHit(disk_chunk(&cache, &file, 0)),
                Heard::MemoryHit(memory_chunk(&cache, &file, 1)),
                Heard::Remote(key(&file, 2)),
            ]
        );
        let mut bytes = payload(0..3 * MIB).to_vec();
        bytes[..2 * MIB as usize].fill(255);
        block_on(cache.take_fetched(&mut read, 0..3 * MIB, &bytes)).unwrap();
        assert!(block_on(work.finish(&mut read, None)).unwrap().is_empty());
        cache.wait_for_disk_writes();
        verify(3 * MIB, &ranges, &read.into_ranges().unwrap());
        cache.check_at_rest().unwrap();
    });
}

#[test]
fn bypass_skips_holes_and_joins_only_contiguous_windows() {
    TestSchedule::once(|| {
        let cache = ObjectCache::new(
            NonZeroU32::MIN,
            None,
            Arc::new(ClockPolicy::new(1, None).with_bypass_below(100)),
        )
        .unwrap();
        let size = 4 * MIB;
        let file = cache.resolve(b"bypass", Some("v"), size).unwrap();
        let reads = FetchRuns::default();
        let ranges = [
            MIB - 13..MIB + 7,
            5..9,
            size - 2..u64::MAX,
            5..9,
            MIB + 3..MIB + 11,
        ];
        let (read, work) = planned(&cache, &file, &ranges, None, &reads);
        assert_eq!(read.fetches(), [5..9, MIB - 13..MIB + 11, size - 2..size]);
        drop((read, work));
        drop(serve(&cache, &file, &ranges, None, &reads));
        let threshold = [0..50, 2 * MIB..2 * MIB + 50];
        let (read, work) = planned(&cache, &file, &threshold, None, &reads);
        assert_eq!(read.fetches(), [0..MIB, 2 * MIB..3 * MIB]);
        drop((read, work));
        cache.check_at_rest().unwrap();
    });
}

#[test]
fn memory_batch_pins_once_and_copies_small_slices_even_inside_a_merged_span() {
    TestSchedule::once(|| {
        let policy = Arc::new(TestPolicy::new());
        let cache = ObjectCache::new(
            NonZeroU32::new(3).unwrap(),
            None,
            Arc::<TestPolicy>::clone(&policy),
        )
        .unwrap()
        .with_zero_copy_min_bytes(128);
        let file = cache.resolve(b"pins", Some("v"), 2 * MIB).unwrap();
        let ranges = [
            PAGE..3 * PAGE,
            PAGE + 1..PAGE + 10,
            7 * PAGE..7 * PAGE + 1,
            10 * PAGE..12 * PAGE,
        ];
        drop(serve(&cache, &file, &ranges, None, &FetchRuns::default()));
        let hits = || {
            policy
                .heard()
                .iter()
                .filter(|e| matches!(e, Heard::MemoryHit(_)))
                .count()
        };
        assert!(
            cache
                .try_read_resident_ranges(
                    file.path,
                    "v",
                    2 * MIB,
                    &[1..2, MIB..MIB + 1],
                    None,
                    None
                )
                .is_none()
        );
        assert_eq!(hits(), 0);
        let mut bytes = cache
            .try_read_resident_ranges(file.path, "v", 2 * MIB, &ranges, None, None)
            .unwrap();
        verify(2 * MIB, &ranges, &bytes);
        assert_eq!(hits(), 1);
        let chunk = memory_chunk(&cache, &file, 0);
        let base = cache.tiers.memory.chunk_addr(chunk);
        for (i, range) in ranges.iter().enumerate() {
            assert_eq!(
                bytes[i].as_ptr() as usize == base + range.start as usize,
                i == 0 || i == 3
            );
        }
        assert_eq!(cache.tiers.memory.caller_pinned_chunks(), 1);
        drop(bytes.pop());
        drop(bytes.remove(0));
        assert_eq!(cache.tiers.memory.caller_pinned_chunks(), 0);
        cache.check_at_rest().unwrap();
    });
}

fn verify_landed_ranges(cache: &ObjectCache, file: &CacheableFile<'_>, ranges: &[Range<u64>]) {
    let size = file.version.size();
    let guard = Arc::new(());
    let mut landed = ReadOutput::new_with_guard(0..size, Box::new(Arc::clone(&guard))).unwrap();
    landed.copy_in(0, &payload(0..size));
    let chunk = landed.into_bytes().unwrap();
    let claim = cache.in_flight.claim(key(file, 0), Admit::Disk).unwrap();
    claim.landed(chunk.clone());
    let mut output = serve(cache, file, ranges, None, &FetchRuns::default());
    let shares = |bytes: &Bytes| {
        bytes.len() >= cache.zero_copy_min_bytes && (size <= 65536 || bytes.len() > 65536)
    };
    for (range, bytes) in ranges.iter().zip(&output) {
        if !bytes.is_empty() {
            assert_eq!(
                bytes.as_ptr() == chunk[range.start as usize..].as_ptr(),
                shares(bytes),
                "{range:?}"
            );
        }
    }
    drop((claim, chunk));
    output.retain(|bytes| !shares(bytes));
    assert_eq!(Arc::strong_count(&guard), 1);
}

#[test]
fn landed_and_cold_spans_release_small_subslices() {
    TestSchedule::once(|| {
        let cache = ObjectCache::new(NonZeroU32::MIN, None, Arc::new(TestPolicy::new())).unwrap();
        let file = cache.resolve(b"landed", Some("v"), MIB).unwrap();
        let overlap = [1..MIB / 2, 33..36, MIB - 3..MIB];
        let pages = std::array::from_fn::<_, 18, _>(|i| {
            let start = i as u64 * PAGE;
            start..start + 1000
        });
        verify_landed_ranges(&cache, &file, &pages);
        verify_landed_ranges(&cache, &file, &overlap);
        verify_landed_ranges(&cache, &file, &[0..65536, 0..65537]);
        cache.check_at_rest().unwrap();

        let cache = cache.with_zero_copy_min_bytes(128);
        let cold = serve(&cache, &file, &overlap, None, &FetchRuns::default());
        assert_ne!(cold[1].as_ptr(), cold[0][32..].as_ptr());
        cache.check_at_rest().unwrap();
    });
}

fn verify_pages(size: u64, ranges: &[Range<u64>]) {
    use std::collections::BTreeSet;

    // Enumerate each requested page independently of the merge algorithm.
    let mut expected = BTreeSet::new();
    for r in ranges {
        let end = r.end.min(size);
        if r.start < end {
            expected.extend(r.start / PAGE..=(end - 1) / PAGE);
        }
    }
    let canonical = ReadSpans::new(size, ranges);
    let mut actual = Vec::new();
    for span in canonical.spans().iter().filter(|span| !span.is_empty()) {
        let first = span.start / PAGE;
        if let Some(last) = actual.last() {
            assert!(first > last + 1);
        }
        actual.extend(first..=(span.end - 1) / PAGE);
    }
    assert_eq!(actual, expected.into_iter().collect::<Vec<_>>());
}

#[test]
fn arbtest_sparse_reads_match_a_virtual_file_across_tiers() {
    if TestSchedule::concurrent_only() {
        return;
    }
    arbtest::arbtest(|u| {
        let tail = u.int_in_range(1..=MIB)?;
        let size = *u.choose(&[0, tail % PAGE, tail, MIB, 4 * MIB + tail, 260 * MIB + tail])?;
        let path = *u.choose(&[b"a.parquet".as_slice(), b"a.vortex", b"plain"])?;
        let intent = *u.choose(&[
            None,
            Some(ReadIntent::Latency),
            Some(ReadIntent::Throughput),
            Some(ReadIntent::Warm),
            Some(ReadIntent::Bypass),
        ])?;
        let (memory, disk) = *u.choose(&[(3, 0), (0, 4), (2, 3)])?;
        let min = *u.choose(&[0, 128, 4096, 65536, usize::MAX])?;
        let threshold = *u.choose(&[0, 128, PAGE, 64 * 1024, u64::MAX])?;
        let scripted = u.arbitrary::<bool>()?;
        let promote = u.arbitrary::<bool>()?;
        let evict_to_disk = u.arbitrary::<bool>()?;
        let count = u.int_in_range(0..=16)?;
        let mut ranges: Vec<Range<u64>> = Vec::new();
        for _ in 0..count {
            let start = u.int_in_range(0..=size)?;
            let len = u.int_in_range(1..=65537)?;
            let near = size.saturating_sub(len);
            let next = match u.int_in_range(0..=13)? {
                0 => start..start,
                1 => start + len..start,
                2 => size..u64::MAX,
                3 => near..u64::MAX,
                4 => u64::MAX..u64::MAX,
                5 => ranges.last().cloned().unwrap_or(0..1),
                6 => MIB - 17..MIB + len,
                7 => 0..PAGE,
                8 => 225 * PAGE..226 * PAGE,
                9 => 1..len,
                10 => near..size + len,
                11 => {
                    let at = ranges.last().map_or(0, |r| r.start.min(size));
                    at + 1..at + len
                }
                _ => start..start + len,
            };
            ranges.push(next);
        }
        verify_pages(size, &ranges);
        TestSchedule::once(move || {
            let chunks = NonZeroU32::new(disk);
            let files = chunks.map(|n| {
                CacheFiles::in_memory(NonZeroU32::new(32).unwrap(), NonZeroU32::MIN, n.get())
                    .unwrap()
            });
            let policy: Arc<dyn PlacementPolicy> = if scripted {
                let policy = TestPolicy::new();
                if memory == 0 || (disk != 0 && promote) {
                    policy.set_admit(Admit::Disk);
                }
                if promote {
                    policy.set_disk_hit(DiskHit::Promote);
                }
                if !evict_to_disk || disk == 0 {
                    policy.set_victim_action(VictimAction::Drop);
                }
                Arc::new(policy)
            } else {
                Arc::new(ClockPolicy::new(memory, chunks).with_bypass_below(threshold))
            };
            let cache = ObjectCache::open(
                memory,
                files,
                policy,
                None,
                Clock::default(),
                #[cfg(feature = "simulation")]
                None,
            )
            .unwrap()
            .with_zero_copy_min_bytes(min);
            let file = cache.resolve(path, Some("v"), size).unwrap();
            let reads = FetchRuns::racing_footers(FetchRuns::FOOTER_RACE);
            if (1..=MIB).contains(&size) {
                verify_landed_ranges(&cache, &file, &ranges);
            }
            for _ in 0..3 {
                let mut output = serve(&cache, &file, &ranges, intent, &reads);
                if let Some(hit) =
                    cache.try_read_resident_ranges(path, "v", size, &ranges, intent, None)
                {
                    assert_eq!(hit, output);
                }
                // Only small outputs remain live. None can retain a memory chunk.
                output.retain(|bytes| bytes.len() < min);
                assert_eq!(cache.tiers.memory.caller_pinned_chunks(), 0);
                cache.check_at_rest().unwrap();
            }
        });
        Ok(())
    })
    .size_min(192)
    .budget_ms(750)
    .run();
}

#[test]
fn concurrent_sparse_reads_match_a_virtual_file_across_tiers() {
    use shuttle::rand::Rng;

    use crate::io::sync::Barrier;

    fn choose<T: Copy>(values: &[T]) -> T {
        values[shuttle::rand::thread_rng().gen_range(0..values.len())]
    }

    // Shuttle records the inputs with the schedule so that one replay reproduces both.
    TestSchedule::check(|| {
        let mut rng = shuttle::rand::thread_rng();
        let (memory, disk) = choose(&[(3, 0), (0, 4), (2, 3)]);
        let min = choose(&[0, 128, 4096, 65536, usize::MAX]);
        let chunks = NonZeroU32::new(disk);
        let files = chunks.map(|n| {
            CacheFiles::in_memory(NonZeroU32::new(32).unwrap(), NonZeroU32::MIN, n.get()).unwrap()
        });
        let policy: Arc<dyn PlacementPolicy> = if disk != 0 && rng.gen_bool(0.5) {
            let policy = TestPolicy::new();
            policy.set_admit(Admit::Disk);
            policy.set_disk_hit(DiskHit::Promote);
            policy.set_victim_action(VictimAction::Drop);
            Arc::new(policy)
        } else {
            let threshold = choose(&[0, PAGE, u64::MAX]);
            Arc::new(ClockPolicy::new(memory, chunks).with_bypass_below(threshold))
        };
        let cache = Arc::new(
            ObjectCache::open(
                memory,
                files,
                policy,
                None,
                Clock::default(),
                #[cfg(feature = "simulation")]
                None,
            )
            .unwrap()
            .with_zero_copy_min_bytes(min),
        );

        // Both readers hit the warm block and overlap in a distant cold block.
        let cold = rng.gen_range(2..=260) * MIB;
        let size = cold + rng.gen_range(2 * PAGE..=MIB);
        let file = cache.resolve(b"sparse", Some("v"), size).unwrap();
        let reads = FetchRuns::default();
        drop(serve(
            &cache,
            &file,
            &[0..PAGE],
            Some(ReadIntent::Warm),
            &reads,
        ));
        let start = Arc::new(Barrier::new(2));
        let readers = [0, 1].map(|offset| {
            let intent = choose(&[
                None,
                Some(ReadIntent::Latency),
                Some(ReadIntent::Throughput),
                Some(ReadIntent::Warm),
                Some(ReadIntent::Bypass),
            ]);
            let warm = rng.gen_range(0..MIB - PAGE);
            let ranges = [
                cold + offset..cold + rng.gen_range(PAGE..=65537),
                warm..warm + rng.gen_range(1..=PAGE),
                cold + 3..cold + 7,
                size - rng.gen_range(1..=127)..u64::MAX,
            ];
            let cache = Arc::clone(&cache);
            let start = Arc::clone(&start);
            thread::spawn(move || {
                start.wait();
                let reads = FetchRuns::default();
                let mut output = serve(&cache, &file, &ranges, intent, &reads);
                output.retain(|bytes| bytes.len() < min);
                output
            })
        });
        let retained = readers.map(|reader| reader.join().unwrap());
        assert_eq!(cache.tiers.memory.caller_pinned_chunks(), 0);
        cache.check_at_rest().unwrap();
        drop(retained);
    });
}

#[test]
fn sparse_waiters_take_discarded_pieces_or_retry_after_a_cancelled_leader() {
    use crate::io::sync::Barrier;

    TestSchedule::check(|| {
        let policy = Arc::new(TestPolicy::new());
        policy.set_admit(Admit::Discard);
        let cache = Arc::new(ObjectCache::new(NonZeroU32::MIN, None, policy).unwrap());
        let size = 6 * PAGE;
        let file = cache.resolve(b"wait", Some("v"), size).unwrap();
        let ranges = [9..27, 4 * PAGE..size];
        let reads = FetchRuns::default();
        for cancel in [false, true] {
            let (mut owner, work) = planned(&cache, &file, &ranges, None, &reads);
            let mut fetch = cache.receive(&mut owner, 0..size).unwrap();
            block_on(fetch.land(payload(0..PAGE))).unwrap();
            let ready = Arc::new(Barrier::new(2));
            let other = Arc::clone(&cache);
            let waiting = Arc::clone(&ready);
            let single = thread::spawn(move || {
                let reads = FetchRuns::default();
                let mut future = std::pin::pin!(other.read(&file, 9..27, None, &reads));
                assert!(future.as_mut().now_or_never().is_none());
                waiting.wait();
                let mut read = block_on(future).unwrap();
                for get in read.fetches() {
                    block_on(other.take_fetched(&mut read, get.clone(), &payload(get))).unwrap();
                }
                assert_eq!(read.into_bytes().unwrap(), payload(9..27));
            });
            let (mut waiter, waits) = planned(&cache, &file, &ranges, None, &reads);
            assert!(waiter.fetches().is_empty());
            let (mut cancelled, abandoned) = planned(&cache, &file, &ranges, None, &reads);
            assert!(
                abandoned
                    .finish(&mut cancelled, None)
                    .now_or_never()
                    .is_none()
            );
            drop(cancelled);
            ready.wait();
            if cancel {
                drop(fetch);
                assert!(owner.into_ranges().is_none());
            } else {
                block_on(fetch.land(payload(PAGE..size))).unwrap();
                block_on(fetch.finish()).unwrap();
                verify(size, &ranges, &owner.into_ranges().unwrap());
            }
            drop(work);
            let left = block_on(waits.finish(&mut waiter, None)).unwrap();
            if left.is_empty() {
                verify(size, &ranges, &waiter.into_ranges().unwrap());
            } else {
                assert!(cancel);
                let mut retry = cache.retry(
                    &file,
                    ReadSpans::new(size, &ranges).summary(),
                    None,
                    left,
                    &reads,
                );
                while let Some(held) = retry.locate(&mut waiter).unwrap() {
                    let gets = held.run().planned_by(&reads, &file, None);
                    retry.take_gets(&mut waiter, held, &gets);
                }
                for get in waiter.fetches() {
                    block_on(cache.take_fetched(&mut waiter, get.clone(), &payload(get))).unwrap();
                }
                assert!(
                    block_on(retry.finish(&mut waiter, None))
                        .unwrap()
                        .is_empty()
                );
                verify(size, &ranges, &waiter.into_ranges().unwrap());
            }
            single.join().unwrap();
            cache.check_at_rest().unwrap();
        }
    });
}

#[test]
fn sparse_disk_failure_evicts_once_and_drains_sibling_loans() {
    TestSchedule::check(|| {
        let fs = FileSystem::default();
        let path = Path::new("disk");
        let disk = CacheFiles::open(
            &fs,
            &[DiskFile::new(path.into(), MIB)],
            None,
            NonZeroU32::new(4),
            true,
        )
        .unwrap();
        let policy = Arc::new(TestPolicy::new());
        policy.set_admit(Admit::Disk);
        let cache = ObjectCache::new(NonZeroU32::MIN, disk, policy).unwrap();
        let file = cache.resolve(b"short", Some("v"), MIB).unwrap();
        let reads = FetchRuns::default();
        drop(serve(&cache, &file, &separated(), None, &reads));
        let (mut cancelled, work) = planned(&cache, &file, &separated(), None, &reads);
        drop(work.finish(&mut cancelled, None).now_or_never());
        drop(cancelled);
        cache.yield_until_at_rest(1000).unwrap();
        fs.open_existing(path, true)
            .unwrap()
            .set_size(3 * PAGE)
            .unwrap();
        let (mut read, work) = planned(&cache, &file, &separated(), None, &reads);
        assert!(block_on(work.finish(&mut read, None)).is_err());
        assert!(read.into_ranges().is_none());
        assert_eq!(location(&cache, &file, 0), None);
        cache.check_at_rest().unwrap();
    });
}

#[test]
fn sparse_memory_hits_race_eviction_and_single_range_refill() {
    TestSchedule::check(|| {
        let cache = Arc::new(
            ObjectCache::new(
                NonZeroU32::new(2).unwrap(),
                None,
                Arc::new(TestPolicy::new()),
            )
            .unwrap(),
        );
        let size = 12 * PAGE;
        let file = cache.resolve(b"evict", Some("v"), size).unwrap();
        let reads = FetchRuns::default();
        let ranges = [1..2 * PAGE, 7 * PAGE..size];
        drop(serve(&cache, &file, &ranges, None, &reads));
        let chunk = memory_chunk(&cache, &file, 0);
        let other = Arc::clone(&cache);
        let evict = thread::spawn(move || {
            other.tiers.evict_from_memory(chunk);
            let (bytes, _) = read_through(&other, &file, &payload(0..size), 3..size);
            assert_eq!(bytes, payload(3..size));
        });
        if let Some(hit) = cache.try_read_resident_ranges(file.path, "v", size, &ranges, None, None)
        {
            verify(size, &ranges, &hit);
        }
        drop(serve(&cache, &file, &ranges, None, &reads));
        evict.join().unwrap();
        assert_eq!(cache.tiers.memory.caller_pinned_chunks(), 0);
        cache.check_at_rest().unwrap();
    });
}

#[test]
fn bypass_keeps_one_slot_per_block_across_a_policy_get() {
    TestSchedule::once(|| {
        let (cache, _) = cache(1, 1);
        let file = cache.resolve(b"slots", Some("v"), 3 * MIB).unwrap();
        // Supply adjacent destinations directly to exercise the planner before normalization.
        let spans = ReadSpans::Batch {
            spans: vec![0..1, 2 * MIB - 2..2 * MIB - 1, 2 * MIB - 1..2 * MIB + 1],
            ranges: Vec::new(),
        };
        let (mut read, blocks) = cache.plan_ranges(file.version, spans);
        read.plan_bypass(&blocks[1]);
        let run = LocatedRun {
            first: 0,
            asked: 0..2 * MIB,
            sources: vec![BlockSource::Remote, BlockSource::Memory],
        };
        read.plan_gets(
            &ReadPlan::new(vec![PlannedGet::once(0..1)]),
            0..2,
            &run,
            |_, _| {
                Some(partial_read::FetchBlockPlan::new(
                    partial_read::BlockFate::Asked(Admit::Memory),
                    None,
                ))
            },
            |_, _| panic!("the GET covers only the requested block"),
        );
        read.plan_bypass(&blocks[2]);
        assert_eq!(read.fetches(), [2 * MIB - 2..2 * MIB + 1, 0..MIB]);
        let fetch = read.prepare_fetch(2 * MIB - 2..2 * MIB + 1).unwrap();
        assert_eq!(fetch.blocks.len(), 2);
    });
}
