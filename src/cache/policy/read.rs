//! Given a plan it can't carry out, the cache fetches the read as [`FetchRuns`] does.

use std::num::NonZeroU8;
use std::ops::Range;
use std::time::Duration;

#[cfg(verus_only)]
use vstd::prelude::*;

use crate::cache::BLOCK_SIZE_U64;

/// What a read is for, as its caller says through `GetOptions::extensions`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ReadIntent {
    Latency,
    Throughput,
    Warm,
}

/// Hooks take `&self`: a policy brings its own state and concurrency.
pub trait ReadPolicy: Send + Sync {
    /// GETs covering each remote block in `read` once, within the file; they may widen, split or
    /// merge runs. Large or sparse reads are planned one bounded sub-run at a time, with widening
    /// clamped between adjacent sub-runs. A block in flight may be covered only by racing it with
    /// more requests than it has.
    fn plan(&self, read: &LocatedRead<'_>) -> ReadPlan;

    /// In shared mode, the task polling the read delivers its disk events in wire order; if the
    /// caller drops or cancels the read early, remaining queued disk events are discarded without
    /// synthesizing a terminal event.
    fn on_io(&self, event: &IoEvent<'_>);
}

#[derive(Clone, Debug)]
pub struct LocatedRead<'r> {
    path: &'r [u8],
    file_size: u64,
    asked: Range<u64>,
    intent: Option<ReadIntent>,
    first: u32,
    sources: &'r [BlockSource],
}

impl<'r> LocatedRead<'r> {
    pub(in crate::cache) fn new(
        path: &'r [u8],
        file_size: u64,
        asked: Range<u64>,
        intent: Option<ReadIntent>,
        first: u32,
        sources: &'r [BlockSource],
    ) -> Self {
        Self {
            path: crate::cache::CachePath::logical_path(path),
            file_size,
            asked,
            intent,
            first,
            sources,
        }
    }

    pub fn path(&self) -> &'r [u8] {
        self.path
    }

    pub fn file_size(&self) -> u64 {
        self.file_size
    }

    /// The file's bytes the read asked for within this located run, clamped to the file.
    pub fn asked(&self) -> Range<u64> {
        self.asked.clone()
    }

    pub fn intent(&self) -> Option<ReadIntent> {
        self.intent
    }

    pub(super) fn is_bulk(&self) -> bool {
        match self.intent {
            None | Some(ReadIntent::Latency) => false,
            Some(ReadIntent::Throughput | ReadIntent::Warm) => true,
        }
    }

    #[expect(
        clippy::expect_used,
        reason = "The file size limit bounds the block count to u32."
    )]
    pub fn blocks(&self) -> Range<u32> {
        let count = u32::try_from(self.sources.len()).expect("a file's block numbers fit a u32");
        self.first..self.first + count
    }

    pub fn source(&self, block: u32) -> Option<BlockSource> {
        let index = block.checked_sub(self.first)?;
        self.sources.get(index as usize).copied()
    }

    #[expect(
        clippy::expect_used,
        reason = "The file size limit bounds the block count to u32."
    )]
    pub fn file_blocks(&self) -> u32 {
        u32::try_from(self.file_size.div_ceil(BLOCK_SIZE_U64))
            .expect("a file's block numbers fit a u32")
    }

    pub fn block_bytes(&self, block: u32) -> Range<u64> {
        let start = u64::from(block) * BLOCK_SIZE_U64;
        start.min(self.file_size)..(start + BLOCK_SIZE_U64).min(self.file_size)
    }

    /// Validates a policy's plan against the located blocks in `O(gets log gets + sources)` time,
    /// regardless of how wide a client's GET ranges are (fuzzed: `shared_owner`).
    pub(in crate::cache) fn accepts(&self, plan: &ReadPlan) -> bool {
        let mut gets: Vec<VerifiedGet> = plan
            .gets()
            .iter()
            .map(|get| VerifiedGet {
                start: get.blocks.start,
                end: get.blocks.end,
                race: u32::from(get.race.get()),
            })
            .collect();
        gets.sort_unstable_by_key(|get| get.start);
        ValidatedReadPlan::validate(gets, self.first, self.sources, self.file_blocks()).is_some()
    }

    pub fn remote_runs(&self) -> impl Iterator<Item = Range<u32>> + '_ {
        let mut blocks = self.blocks().zip(self.sources.iter()).peekable();
        std::iter::from_fn(move || {
            let (start, _) = blocks.find(|(_, source)| **source == BlockSource::Remote)?;
            let mut end = start + 1;
            while blocks
                .next_if(|(_, source)| **source == BlockSource::Remote)
                .is_some()
            {
                end += 1;
            }
            Some(start..end)
        })
    }
}

#[cfg_attr(verus_only, verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BlockSource {
    Memory,
    Disk,
    Remote,
    InFlight { requests: u32 },
}

#[cfg_attr(verus_only, verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct VerifiedGet {
    start: u32,
    end: u32,
    race: u32,
}

#[cfg_attr(verus_only, verus_verify)]
struct ValidatedReadPlan {
    #[cfg_attr(not(verus_only), allow(dead_code))]
    gets: Vec<VerifiedGet>,
}

#[cfg_attr(verus_only, verus_verify)]
impl ValidatedReadPlan {
    #[cfg(verus_only)]
    verus_impl! {
        #[verifier::type_invariant]
        spec fn non_empty_and_disjoint(self) -> bool {
            &&& forall|i: int| #![trigger self.gets@[i]]
                0 <= i < self.gets@.len() ==> self.gets@[i].start < self.gets@[i].end
            &&& Self::gets_ordered_disjoint(self.gets@)
        }

        spec fn spec_gets(self) -> Seq<VerifiedGet> {
            self.gets@
        }

        spec fn gets_in_file(gets: Seq<VerifiedGet>, file_blocks: u32) -> bool {
            forall|i: int| #![trigger gets[i]]
                0 <= i < gets.len() ==> gets[i].start < gets[i].end && gets[i].end <= file_blocks
        }

        spec fn gets_ordered_disjoint(gets: Seq<VerifiedGet>) -> bool {
            forall|i: int, j: int| #![trigger gets[i], gets[j]]
                0 <= i < j < gets.len() ==> gets[i].end <= gets[j].start
        }

        spec fn remote_blocks_covered(
            gets: Seq<VerifiedGet>,
            first: u32,
            sources: Seq<BlockSource>,
        ) -> bool {
            forall|idx: int| #![trigger sources[idx]]
                0 <= idx < sources.len() && sources[idx] == BlockSource::Remote ==> exists|k: int|
                    #![trigger gets[k]]
                    0 <= k < gets.len() && gets[k].start <= first + idx < gets[k].end
        }

        spec fn in_flight_blocks_raced(
            gets: Seq<VerifiedGet>,
            first: u32,
            sources: Seq<BlockSource>,
        ) -> bool {
            forall|idx: int, k: int| #![trigger sources[idx], gets[k]]
                0 <= idx < sources.len() && 0 <= k < gets.len()
                    && gets[k].start <= first + idx < gets[k].end ==> match sources[idx] {
                    BlockSource::InFlight { requests } => requests < gets[k].race,
                    _ => true,
                }
        }
    }

    #[cfg_attr(verus_only, verifier::loop_isolation(false))]
    #[cfg_attr(verus_only, verus_spec(plan =>
        ensures
            plan is Some ==> {
                let validated = plan->0;
                &&& validated.spec_gets() == gets@
                &&& Self::gets_in_file(validated.spec_gets(), file_blocks)
                &&& Self::gets_ordered_disjoint(validated.spec_gets())
                &&& Self::remote_blocks_covered(validated.spec_gets(), first, sources@)
                &&& Self::in_flight_blocks_raced(validated.spec_gets(), first, sources@)
            },
    ))]
    #[expect(
        clippy::cast_possible_truncation,
        reason = "The file size limit bounds the block count to u32."
    )]
    fn validate(
        gets: Vec<VerifiedGet>,
        first: u32,
        sources: &[BlockSource],
        file_blocks: u32,
    ) -> Option<Self> {
        if sources.len() > u32::MAX as usize {
            return None;
        }
        let source_count = sources.len() as u32;
        first.checked_add(source_count)?;

        let mut i: usize = 0;
        let mut prev_end: u32 = 0;
        #[cfg_attr(verus_only, verus_spec(
            invariant
                i <= gets@.len(),
                i == 0 ==> prev_end == 0,
                i > 0 ==> prev_end == gets@[i - 1].end,
                forall|a: int| #![trigger gets@[a]]
                    0 <= a < i ==> gets@[a].start < gets@[a].end && gets@[a].end <= file_blocks,
                forall|a: int, b: int| #![trigger gets@[a], gets@[b]]
                    0 <= a < b < i ==> gets@[a].end <= gets@[b].start,
            decreases gets@.len() - i,
        ))]
        while i < gets.len() {
            let get = gets[i];
            if get.start >= get.end || get.end > file_blocks {
                return None;
            }
            if i > 0 && prev_end > get.start {
                return None;
            }
            prev_end = get.end;
            i += 1;
        }

        let mut idx: usize = 0;
        let mut get_idx: usize = 0;
        #[cfg_attr(verus_only, verus_spec(
            invariant
                idx <= sources@.len(),
                get_idx <= gets@.len(),
                forall|k: int| #![trigger gets@[k]]
                    0 <= k < get_idx ==> gets@[k].end <= first + idx,
                forall|s: int| #![trigger sources@[s]]
                    0 <= s < idx && sources@[s] == BlockSource::Remote ==> exists|k: int|
                        #![trigger gets@[k]]
                        0 <= k < gets@.len() && gets@[k].start <= first + s < gets@[k].end,
                forall|s: int, k: int| #![trigger sources@[s], gets@[k]]
                    0 <= s < idx && 0 <= k < gets@.len()
                        && gets@[k].start <= first + s < gets@[k].end ==> match sources@[s] {
                        BlockSource::InFlight { requests } => requests < gets@[k].race,
                        _ => true,
                    },
            decreases sources@.len() - idx,
        ))]
        while idx < sources.len() {
            let block = first + idx as u32;
            #[cfg_attr(verus_only, verus_spec(
                invariant
                    get_idx <= gets@.len(),
                    forall|k: int| #![trigger gets@[k]]
                        0 <= k < get_idx ==> gets@[k].end <= block,
                decreases gets@.len() - get_idx,
            ))]
            while get_idx < gets.len() && gets[get_idx].end <= block {
                get_idx += 1;
            }
            let covered = get_idx < gets.len() && gets[get_idx].start <= block;
            match sources[idx] {
                BlockSource::Remote => {
                    if !covered {
                        return None;
                    }
                }
                BlockSource::InFlight { requests } => {
                    if covered && requests >= gets[get_idx].race {
                        return None;
                    }
                }
                BlockSource::Memory | BlockSource::Disk => {}
            }
            idx += 1;
        }

        Some(Self { gets })
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ReadPlan {
    gets: Vec<PlannedGet>,
}

impl ReadPlan {
    pub fn new(gets: Vec<PlannedGet>) -> Self {
        Self { gets }
    }

    pub fn gets(&self) -> &[PlannedGet] {
        &self.gets
    }

    pub(super) fn gets_mut(&mut self) -> &mut [PlannedGet] {
        &mut self.gets
    }
}

/// Its blocks fetched by `race` identical requests at once, the first answer taken.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PlannedGet {
    blocks: Range<u32>,
    race: NonZeroU8,
    late: Option<Duration>,
}

impl PlannedGet {
    pub fn new(blocks: Range<u32>, race: NonZeroU8) -> Self {
        Self {
            blocks,
            race,
            late: None,
        }
    }

    /// One more request for the bytes not in `after` since it was sent; sent only if the cache
    /// has a timer ([`crate::CacheBuilder::with_sleep`]).
    #[must_use]
    pub fn with_late_race(mut self, after: Duration) -> Self {
        self.set_late_race(after);
        self
    }

    pub(super) fn set_late_race(&mut self, after: Duration) {
        self.late = Some(after);
    }

    pub fn once(blocks: Range<u32>) -> Self {
        Self::new(blocks, NonZeroU8::MIN)
    }

    pub fn blocks(&self) -> Range<u32> {
        self.blocks.clone()
    }

    pub fn race(&self) -> NonZeroU8 {
        self.race
    }

    pub fn late_race(&self) -> Option<Duration> {
        self.late
    }
}

/// Splits each remote run into GETs and sends each GET once by default.
/// Normal reads and [`ReadIntent::Latency`] reads use [`Self::NORMAL_GET_MOST`] as the limit.
/// [`ReadIntent::Throughput`] and [`ReadIntent::Warm`] reads use [`Self::BULK_GET_MOST`].
/// [`Self::racing_footers`] enables duplicate footer requests only for normal and latency reads.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FetchRuns {
    footer_race: NonZeroU8,
}

impl Default for FetchRuns {
    fn default() -> Self {
        Self::racing_footers(NonZeroU8::MIN)
    }
}

impl FetchRuns {
    pub const NORMAL_GET_MOST: u64 = 4 << 20;
    /// Each bulk GET can request at most 32 MiB.
    /// This limit lets several GETs share the default network budget.
    pub const BULK_GET_MOST: u64 = 32 << 20;
    pub const FOOTER_BYTES: u64 = 2 << 20;
    /// Typical request count when opting in to [`Self::racing_footers`].
    pub const FOOTER_RACE: NonZeroU8 = NonZeroU8::new(2).unwrap();
    const FOOTED: [&[u8]; 2] = [b".parquet", b".vortex"];

    /// Races `race` requests for a Parquet or Vortex file's last [`Self::FOOTER_BYTES`] in a GET
    /// of their own on reads with no intent or [`ReadIntent::Latency`]; with 1, footers are
    /// fetched as ordinary runs without splitting.
    pub fn racing_footers(race: NonZeroU8) -> Self {
        Self { footer_race: race }
    }

    #[expect(
        clippy::expect_used,
        reason = "The file size limit bounds the block count to u32."
    )]
    fn footer_start(&self, read: &LocatedRead<'_>) -> u32 {
        if self.footer_race == NonZeroU8::MIN
            || read.is_bulk()
            || !Self::FOOTED
                .iter()
                .any(|ending| read.path().ends_with(ending))
        {
            return read.file_blocks();
        }
        let footer = read.file_size().saturating_sub(Self::FOOTER_BYTES);
        u32::try_from(footer / BLOCK_SIZE_U64).expect("a file's block numbers fit a u32")
    }
}

impl ReadPolicy for FetchRuns {
    #[expect(
        clippy::expect_used,
        reason = "The file size limit bounds the block count to u32."
    )]
    fn plan(&self, read: &LocatedRead<'_>) -> ReadPlan {
        let most_bytes = if read.is_bulk() {
            Self::BULK_GET_MOST
        } else {
            Self::NORMAL_GET_MOST
        };
        let most =
            u32::try_from((most_bytes / BLOCK_SIZE_U64).max(1)).expect("a GET's blocks fit a u32");
        let footer_start = self.footer_start(read);
        ReadPlan::new(
            read.remote_runs()
                .flat_map(|run| {
                    let body_end = footer_start.clamp(run.start, run.end);
                    let body = (run.start..body_end)
                        .step_by(most as usize)
                        .map(move |start| {
                            PlannedGet::once(start..start.saturating_add(most).min(body_end))
                        });
                    let footer = (body_end < run.end)
                        .then(|| PlannedGet::new(body_end..run.end, self.footer_race));
                    body.chain(footer)
                })
                .collect(),
        )
    }

    fn on_io(&self, _event: &IoEvent<'_>) {}
}

#[derive(Clone, Debug)]
pub struct IoEvent<'e> {
    io: Io<'e>,
    phase: IoPhase,
}

impl<'e> IoEvent<'e> {
    pub(in crate::cache) fn new(io: Io<'e>, phase: IoPhase) -> Self {
        Self { io, phase }
    }

    pub fn io(&self) -> &Io<'e> {
        &self.io
    }

    pub fn phase(&self) -> IoPhase {
        self.phase
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Io<'e> {
    Get {
        path: &'e [u8],
        bytes: Range<u64>,
        racer: u8,
    },
    /// `drive` numbers the cache's files in the order they were given.
    DiskRead { drive: u32, bytes: u32 },
}

impl Io<'_> {
    pub fn bytes(&self) -> u64 {
        match self {
            Self::Get { bytes, .. } => bytes.end - bytes.start,
            Self::DiskRead { bytes, .. } => u64::from(*bytes),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum IoPhase {
    Started,
    Answered {
        after: Duration,
    },
    Finished {
        bytes: u64,
        after: Duration,
    },
    /// A GET's blocks cached. Of `received`, `landing` went to caching its pieces as they came;
    /// `waited` is its time queued for the cap on bytes in flight, before it started.
    Landed {
        answered: Duration,
        received: Duration,
        landing: Duration,
        after: Duration,
        waited: Duration,
    },
    Failed {
        after: Duration,
    },
    /// Given up on before it ended, as a race's losers are.
    Cancelled {
        after: Duration,
    },
}

#[cfg(test)]
#[expect(
    clippy::cast_possible_truncation,
    reason = "The test fixtures use bounded ranges and low bytes for data patterns."
)]
mod tests {
    use super::*;

    const MIB: u64 = BLOCK_SIZE_U64;

    fn read(sources: &[BlockSource], first: u32) -> LocatedRead<'_> {
        let size = 10 * MIB + MIB / 2;
        LocatedRead::new(b"f", size, 0..size, None, first, sources)
    }

    #[test]
    fn remote_runs_are_the_reads_adjacent_remote_blocks() {
        use BlockSource::Disk;
        use BlockSource::Memory;
        use BlockSource::Remote;
        let sources = [Remote, Remote, Memory, Remote, Disk, Remote, Remote];
        assert_eq!(
            read(&sources, 3).remote_runs().collect::<Vec<_>>(),
            [3..5, 6..7, 8..10]
        );
        assert_eq!(read(&[Memory, Disk], 0).remote_runs().count(), 0);
    }

    #[test]
    fn the_default_fetches_each_run_once() {
        use BlockSource::Memory;
        use BlockSource::Remote;
        let sources = [Remote, Memory, Remote, Remote];
        let plan = FetchRuns::default().plan(&read(&sources, 0));
        assert_eq!(
            plan.gets(),
            [PlannedGet::once(0..1), PlannedGet::once(2..4)]
        );
    }

    #[allow(clippy::single_range_in_vec_init)]
    #[test]
    fn the_default_splits_a_normal_reads_long_run() {
        let sources = [BlockSource::Remote; 10];
        let split = [
            PlannedGet::once(0..4),
            PlannedGet::once(4..8),
            PlannedGet::once(8..10),
        ];
        assert_eq!(FetchRuns::default().plan(&read(&sources, 0)).gets(), split);
        let size = 10 * MIB + MIB / 2;
        let latency = LocatedRead::new(b"f", size, 0..size, Some(ReadIntent::Latency), 0, &sources);
        assert_eq!(FetchRuns::default().plan(&latency).gets(), split);
        for intent in [ReadIntent::Throughput, ReadIntent::Warm] {
            let bulk = LocatedRead::new(b"f", size, 0..size, Some(intent), 0, &sources);
            assert_eq!(
                FetchRuns::default().plan(&bulk).gets(),
                [PlannedGet::once(0..10)]
            );
        }
    }

    fn plan_by(
        fetches: FetchRuns,
        path: &[u8],
        size: u64,
        intent: Option<ReadIntent>,
        first: u32,
        sources: &[BlockSource],
    ) -> Vec<PlannedGet> {
        let read = LocatedRead::new(path, size, 0..size, intent, first, sources);
        fetches.plan(&read).gets().to_vec()
    }

    #[test]
    fn bulk_gets_split_at_32_mib_without_footer_races() {
        let sources = [BlockSource::Remote; 70];
        for fetches in [
            FetchRuns::default(),
            FetchRuns::racing_footers(FetchRuns::FOOTER_RACE),
        ] {
            for intent in [Some(ReadIntent::Throughput), Some(ReadIntent::Warm)] {
                let plan = |blocks: usize| {
                    plan_by(
                        fetches,
                        b"data.parquet",
                        blocks as u64 * MIB,
                        intent,
                        0,
                        &sources[..blocks],
                    )
                };
                assert_eq!(plan(10), [PlannedGet::once(0..10)]);
                assert_eq!(plan(32), [PlannedGet::once(0..32)]);
                assert_eq!(
                    plan(70),
                    [
                        PlannedGet::once(0..32),
                        PlannedGet::once(32..64),
                        PlannedGet::once(64..70),
                    ]
                );
            }
        }
    }

    #[test]
    fn the_default_fetches_a_footer_once_without_splitting() {
        let size = 9 * MIB + MIB / 2;
        let whole = [BlockSource::Remote; 10];
        let across_footer = [BlockSource::Remote; 4];
        let fetches = FetchRuns::default();
        assert_eq!(fetches, FetchRuns::racing_footers(NonZeroU8::MIN));
        for path in [b"t/a.parquet".as_slice(), b"t/a.vortex".as_slice()] {
            for intent in [None, Some(ReadIntent::Latency)] {
                assert_eq!(
                    plan_by(fetches, path, size, intent, 0, &whole),
                    [
                        PlannedGet::once(0..4),
                        PlannedGet::once(4..8),
                        PlannedGet::once(8..10)
                    ],
                    "runs split only by NORMAL_GET_MOST, not at footer_start"
                );
                assert_eq!(
                    plan_by(fetches, path, size, intent, 5, &across_footer),
                    [PlannedGet::once(5..9)],
                    "a run crossing file_size - 2 MiB stays one GET"
                );
                assert_eq!(
                    plan_by(fetches, path, size, intent, 9, &[BlockSource::Remote]),
                    [PlannedGet::once(9..10)],
                    "a cold tail read sends one GET"
                );
                assert_eq!(
                    plan_by(fetches, path, MIB, intent, 0, &[BlockSource::Remote]),
                    [PlannedGet::once(0..1)],
                    "a small file sends one GET"
                );
                assert_eq!(
                    plan_by(fetches, path, 3 * MIB + MIB / 2, intent, 0, &across_footer),
                    [PlannedGet::once(0..4)],
                    "a 3.5 MiB file stays one GET without splitting at footer_start"
                );
            }
            for intent in [Some(ReadIntent::Throughput), Some(ReadIntent::Warm)] {
                assert_eq!(
                    plan_by(fetches, path, size, intent, 0, &whole),
                    [PlannedGet::once(0..10)]
                );
            }
        }
    }

    #[test]
    fn racing_footers_races_a_footer_when_opted_in() {
        let raced = |blocks| PlannedGet::new(blocks, FetchRuns::FOOTER_RACE);
        let fetches = FetchRuns::racing_footers(FetchRuns::FOOTER_RACE);
        let plan = |path, size, intent, first, sources: &[BlockSource]| {
            plan_by(fetches, path, size, intent, first, sources)
        };
        let size = 9 * MIB + MIB / 2;
        let whole = [BlockSource::Remote; 10];
        for intent in [None, Some(ReadIntent::Latency)] {
            assert_eq!(
                plan(b"t/a.parquet", size, intent, 0, &whole),
                [PlannedGet::once(0..4), PlannedGet::once(4..7), raced(7..10)],
                "the blocks holding the last 2 MiB, 7.5 MiB on"
            );
            assert_eq!(
                plan(b"t/a.vortex", size, intent, 9, &[BlockSource::Remote]),
                [raced(9..10)]
            );
            assert_eq!(
                plan(b"t/a.vortex", MIB, intent, 0, &[BlockSource::Remote]),
                [raced(0..1)],
                "a file smaller than its footer"
            );
            assert_eq!(
                plan(b"t/a.csv", size, intent, 0, &whole),
                [
                    PlannedGet::once(0..4),
                    PlannedGet::once(4..8),
                    PlannedGet::once(8..10)
                ]
            );
        }
        for intent in [Some(ReadIntent::Throughput), Some(ReadIntent::Warm)] {
            assert_eq!(
                plan(b"t/a.parquet", size, intent, 0, &whole),
                [PlannedGet::once(0..10)]
            );
            assert_eq!(
                plan(b"t/a.vortex", size, intent, 9, &[BlockSource::Remote]),
                [PlannedGet::once(9..10)]
            );
        }
    }

    // `[4..7]` is a plan of one GET, not the GET's blocks.
    #[allow(clippy::single_range_in_vec_init)]
    #[test]
    fn a_plan_must_cover_every_remote_block_once_within_the_file() {
        use BlockSource::Memory;
        use BlockSource::Remote;
        let sources = [Remote, Memory, Remote];
        let located = read(&sources, 4);
        let accepts = |gets: &[Range<u32>]| {
            let gets = gets.iter().cloned().map(PlannedGet::once).collect();
            located.accepts(&ReadPlan::new(gets))
        };
        assert!(accepts(&[4..5, 6..7]), "the runs");
        assert!(accepts(&[4..7]), "merged over the hit");
        assert!(accepts(&[0..5, 6..11]), "widened to the file's ends");
        assert!(accepts(&[6..7, 4..5]), "in any order");
        assert!(!accepts(&[4..5]), "a remote block left out");
        assert!(!accepts(&[4..6, 5..7]), "a block fetched twice");
        assert!(!accepts(&[4..5, 6..12]), "past the file");
        assert!(
            !accepts(&[4..5, 6..u32::MAX]),
            "past it by billions of blocks, at once"
        );
        assert!(!accepts(&[4..5, 5..5, 6..7]), "an empty GET");
    }

    #[test]
    fn a_plan_covers_a_block_in_flight_only_racing_it() {
        use BlockSource::InFlight;
        use BlockSource::Remote;
        let sources = [Remote, InFlight { requests: 1 }, Remote];
        let located = read(&sources, 0);
        let accepts = |gets: &[(Range<u32>, u8)]| {
            let gets = gets
                .iter()
                .map(|(blocks, race)| {
                    PlannedGet::new(blocks.clone(), NonZeroU8::new(*race).unwrap())
                })
                .collect();
            located.accepts(&ReadPlan::new(gets))
        };
        assert!(accepts(&[(0..1, 1), (2..3, 1)]), "the remote runs, waiting");
        assert!(!accepts(&[(0..3, 1)]), "merged over it, a second request");
        assert!(!accepts(&[(1..2, 1)]), "a remote block left out");
        assert!(accepts(&[(0..1, 1), (1..2, 2), (2..3, 1)]), "raced");
        assert!(!accepts(&[(0..1, 1), (1..3, 1)]), "as many as in flight");
        assert_eq!(
            FetchRuns::default().plan(&located).gets().len(),
            2,
            "the default waits"
        );
    }

    #[test]
    fn the_last_block_is_the_files_rest() {
        let located = read(&[BlockSource::Remote], 10);
        assert_eq!(located.file_blocks(), 11);
        assert_eq!(located.block_bytes(10), 10 * MIB..10 * MIB + MIB / 2);
        assert_eq!(located.source(10), Some(BlockSource::Remote));
        assert_eq!(located.source(9), None);
    }

    #[test]
    fn accepts_matches_bitmap_oracle_directly() {
        arbtest::arbtest(|u| {
            let total_blocks = u.int_in_range(0u32..=12)?;
            let file_size = if total_blocks == 0 {
                0
            } else {
                u64::from(total_blocks - 1) * MIB + u.int_in_range(1..=MIB)?
            };
            let first = if total_blocks == 0 {
                0
            } else {
                u.int_in_range(0..=total_blocks - 1)?
            };
            let len = if total_blocks == 0 {
                0
            } else {
                u.int_in_range(0..=total_blocks - first)? as usize
            };
            let mut sources = Vec::with_capacity(len);
            for _ in 0..len {
                sources.push(match u.choose_index(4)? {
                    0 => BlockSource::Memory,
                    1 => BlockSource::Disk,
                    2 => BlockSource::Remote,
                    _ => BlockSource::InFlight {
                        requests: u.int_in_range(1..=4)?,
                    },
                });
            }
            // Start with exact coverage or a blank plan. Mix in arbitrary intervals
            // to test overlap, races, invalid bounds and incomplete coverage.
            let mut gets = Vec::new();
            if u.arbitrary()? {
                for (block, source) in (first..).zip(&sources) {
                    if *source == BlockSource::Remote {
                        gets.push(PlannedGet::new(block..block + 1, NonZeroU8::MIN));
                    }
                }
                gets.reverse();
            }
            for _ in 0..u.int_in_range(0..=4)? {
                let start = u.int_in_range(0..=total_blocks)?;
                let end = if u.ratio(1, 10)? {
                    u32::MAX
                } else {
                    u.int_in_range(0..=total_blocks + 1)?
                };
                let race = NonZeroU8::new(u.int_in_range(1..=5)?).unwrap();
                gets.push(PlannedGet::new(start..end, race));
            }
            let mut covered = vec![false; total_blocks as usize];
            let expected = gets.iter().all(|get| {
                let blocks = get.blocks();
                if blocks.is_empty() || blocks.end > total_blocks {
                    return false;
                }
                for block in blocks {
                    if std::mem::replace(&mut covered[block as usize], true) {
                        return false;
                    }
                    let source = block
                        .checked_sub(first)
                        .and_then(|i| sources.get(i as usize));
                    if let Some(BlockSource::InFlight { requests }) = source
                        && *requests >= u32::from(get.race().get())
                    {
                        return false;
                    }
                }
                true
            }) && sources
                .iter()
                .enumerate()
                .all(|(i, source)| *source != BlockSource::Remote || covered[first as usize + i]);

            let range_start = (u64::from(first) * MIB).min(file_size);
            let range_end = (u64::from(first + len as u32) * MIB).min(file_size);
            let located = LocatedRead::new(
                b"f",
                file_size,
                range_start..range_end,
                None,
                first,
                &sources,
            );
            let plan = ReadPlan::new(gets);
            assert_eq!(located.accepts(&plan), expected, "{sources:?} {plan:?}");
            Ok(())
        })
        .budget_ms(100);
    }

    #[test]
    fn fetch_runs_default_and_racing_plans_always_validate() {
        const PATHS: [&[u8]; 4] = [b"", b"dir/data.bin", b"t/part.parquet", b"t/part.vortex"];
        const INTENTS: [Option<ReadIntent>; 4] = [
            None,
            Some(ReadIntent::Latency),
            Some(ReadIntent::Throughput),
            Some(ReadIntent::Warm),
        ];

        arbtest::arbtest(|u| {
            let total_blocks = u.int_in_range(0u32..=100)?;
            let file_size = if total_blocks == 0 {
                0
            } else {
                u64::from(total_blocks - 1) * MIB + u.int_in_range(1..=MIB)?
            };
            let first = if total_blocks == 0 {
                0
            } else {
                u.int_in_range(0..=total_blocks - 1)?
            };
            let len = if total_blocks == 0 {
                0
            } else {
                u.int_in_range(0..=total_blocks - first)? as usize
            };
            let mut sources = Vec::with_capacity(len);
            if u.arbitrary()? {
                sources.resize(len, BlockSource::Remote);
            }
            while sources.len() < len {
                let source = match u.choose_index(4)? {
                    0 => BlockSource::Memory,
                    1 => BlockSource::Disk,
                    2 => BlockSource::Remote,
                    _ => BlockSource::InFlight {
                        requests: u.int_in_range(1u32..=4)?,
                    },
                };
                sources.push(source);
            }

            let max_asked_start = (u64::from(first) * MIB).min(file_size);
            let min_asked_end = (u64::from(first + len as u32) * MIB).min(file_size);
            let asked_start = u.int_in_range(max_asked_start..=min_asked_end)?;
            let asked_end = u.int_in_range(asked_start..=min_asked_end)?;
            let path = PATHS[u.choose_index(PATHS.len())?];
            let intent = INTENTS[u.choose_index(INTENTS.len())?];
            let located =
                LocatedRead::new(path, file_size, asked_start..asked_end, intent, first, &sources);

            let default_plan = FetchRuns::default().plan(&located);
            assert!(
                located.accepts(&default_plan),
                "FetchRuns::default() produced an invalid plan {default_plan:?} for {located:?}"
            );

            let race = NonZeroU8::new(u.int_in_range(1u8..=4)?).unwrap();
            let raced_plan = FetchRuns::racing_footers(race).plan(&located);
            if located.is_bulk() {
                assert_eq!(raced_plan, default_plan);
                for get in default_plan.gets() {
                    assert_eq!(get.race(), NonZeroU8::MIN);
                    assert!(get.blocks().len() as u64 * MIB <= FetchRuns::BULK_GET_MOST);
                }
            }
            assert!(
                located.accepts(&raced_plan),
                "FetchRuns::racing_footers({race}) produced an invalid plan {raced_plan:?} for {located:?}"
            );
            Ok(())
        })
        .budget_ms(100);
    }
}
