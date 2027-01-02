#![expect(
    clippy::cast_possible_truncation,
    reason = "The test fixtures use bounded ranges and low bytes for data patterns."
)]
#![expect(
    clippy::expect_used,
    clippy::panic,
    clippy::unwrap_used,
    reason = "An unexpected result fails the scenario."
)]
//! An owner and its clients in one process, driven by a script, on the simulated socket and
//! clock; shuttle's PCT picks the interleaving. The multi-process counterpart of the
//! `cache_equivalence` fuzz target (`fuzz/README.md`).

use crate::cache::cache_stores::CacheStore;
use crate::io::sync::atomic::AtomicUsize;
use crate::io::test_schedule::TestSchedule;
mod fetches;
mod generate;
mod model;
#[cfg(test)]
mod oracle_tests;
mod remote;
mod run;
#[cfg(test)]
mod tests;
mod ticker;

use std::collections::BTreeMap;
use std::ops::Range;
use std::sync::Arc;
use std::sync::Mutex;
use std::time::Duration;

use futures_util::TryStreamExt;
use model::Answer;
use model::Model;
use object_store::GetOptions;
use object_store::GetRange;
use object_store::ObjectMeta;
use object_store::ObjectStore;
use object_store::ObjectStoreExt;
use remote::ListFormat;
use remote::Remote;
use run::ScenarioRun;

use super::known_files::KnownFiles;
use crate::cache::FileHandle;
use crate::cache::T4Caching;
use crate::cache::policy::BlockSource;
use crate::cache::policy::FetchRuns;
use crate::cache::policy::IoEvent;
use crate::cache::policy::LocatedRead;
use crate::cache::policy::PlannedGet;
use crate::cache::policy::ReadIntent;
use crate::cache::policy::ReadPlan;
use crate::cache::policy::ReadPolicy;
use crate::io::sync::thread;

/// A script of what each process does; a schedule's seed picks how their threads interleave.
#[doc(hidden)]
#[derive(Clone, Debug)]
pub struct SharedScenario {
    settings: SharedSettings,
    operations: Vec<SharedOperation>,
}

/// Every process's: the owner's rule, and a client's count once it takes over.
#[derive(Clone, Debug)]
struct SharedSettings {
    processes: usize,
    max_tracked_paths: Option<usize>,
    memory_blocks: u64,
    /// With fixed disk placement, each bit disables memory for one process.
    disk_only_slots: u8,
    zero_copy_min_bytes: usize,
    disk_blocks: u64,
    /// The GETs' bytes in flight, so that more wait in the queue.
    network_blocks: u64,
    /// Every fetched block to disk, so the owner serves its clients from disk.
    on_disk: bool,
    loses_wakeups: bool,
    // Zero makes ClientRegion::with_bytes fail before the handshake.
    region_bytes: Option<u64>,
    list: ListFormat,
    coalesces_frames: bool,
    congested_ipc: bool,
    write_through: bool,
    poll_lock_executor: bool,
    custom_reads: bool,
    bypass_below: u64,
    merged_up_to: u64,
    in_flight_wait_timeout: Option<Duration>,
}

/// Each aimed at a process by its index, of a file by its index, both taken modulo their count; a
/// process dropped does nothing till restarted.
#[derive(Clone, Debug)]
enum SharedOperation {
    /// Reads one file or range to completion on the script's thread.
    Read { process: usize, read: ScenarioRead },
    /// Retains a slice of a client read until the next `CheckHeld`.
    Hold { process: usize, read: ScenarioRead },
    ListedRanges {
        process: usize,
        file: usize,
        mode: BatchMode,
    },
    /// Checks and releases the retained slices.
    CheckHeld,
    /// Cancels a metadata probe at its barrier and issues a warm HEAD.
    CancelMetadata { process: usize, file: usize },
    /// Joined on the script's thread, so they interleave at each await.
    ReadAtOnce {
        process: usize,
        reads: Vec<ScenarioRead>,
    },
    /// On a thread of its own, answered by the next `Join`.
    Spawn { process: usize, action: SpawnAction },
    /// Clears this process's metadata and retires all versions of one file.
    Invalidate { process: usize, file: usize },
    /// Clears this process's metadata and retires every file.
    InvalidateAll { process: usize },
    /// Queues a local or client retirement without waiting for an IPC barrier.
    ForgetUnsynced {
        process: usize,
        file: usize,
        all: bool,
    },
    /// Lists the store through the process, draining and confirming queued retirements.
    List { process: usize, delimiter: bool },
    /// Queries cached metadata size, confirming any queued retirements first.
    KnownSize { process: usize, file: usize },
    /// Keeps a nonempty, tagged file from a store listing or a path open.
    Retain {
        process: usize,
        file: usize,
        listed: bool,
    },
    /// Reads the handle that this process retained for the file.
    ReadRetained {
        process: usize,
        file: usize,
        range: Range<u64>,
    },
    /// Reads through `open_listed` using either a current or older listed `ObjectMeta`.
    ReadListed {
        process: usize,
        file: usize,
        stale: bool,
        range: Range<u64>,
    },
    /// Issues a conditional or historical GET or HEAD against the cache.
    ConditionalRead {
        process: usize,
        file: usize,
        kind: Condition,
        head: bool,
    },
    /// Shuts down the process's cache handle cleanly.
    Shutdown { process: usize },
    /// Polls `shutdown()` `polls` times and then drops the shutdown future.
    CancelShutdown { process: usize, polls: u8 },
    /// Arms a single I/O failure or changes the free space on the drive.
    DiskFault(SharedDiskFault),
    /// All processes lose volatile state and reopen the same files on a new boot.
    RebootHost,
    /// Injects one listener-bind error on the next local takeover attempt.
    FailNextListen,
    /// Holds incoming client socket handshakes until released or synced.
    HoldHandshakes,
    /// Joins all currently spawned actions in order.
    Join,
    /// Polled a few times, then dropped.
    GiveUp {
        process: usize,
        read: ScenarioRead,
        polls: u8,
    },
    /// Straight to the store, behind every cache's back; `None` deletes.
    WriteBehind { file: usize, size: Option<u64> },
    /// Straight to the store without an ETag, behind every cache's back.
    WriteBehindUntagged { file: usize, size: u64 },
    /// Writes directly to the store with a weak ETag.
    WriteBehindWeak { file: usize, size: u64 },
    /// A put or delete through the process also retires its cached metadata.
    Write {
        process: usize,
        file: usize,
        size: Option<u64>,
    },
    /// Copies `from` to `to` (or `copy_if_not_exists` when `if_not_exists` is true).
    Copy {
        process: usize,
        from: usize,
        to: usize,
        if_not_exists: bool,
    },
    /// Renames `from` to `to` (or `rename_if_not_exists` when `if_not_exists` is true).
    Rename {
        process: usize,
        from: usize,
        to: usize,
        if_not_exists: bool,
    },
    /// Deletes a batch of files through `ObjectStore::delete_stream`.
    DeleteStream { process: usize, files: Vec<usize> },
    /// Uploads (or aborts) a multi-part write through `ObjectStore::put_multipart`.
    PutMultipart {
        process: usize,
        file: usize,
        size: u64,
        abort: bool,
    },
    /// Retires one file's cached metadata and waits for confirmation.
    Forget { process: usize, file: usize },
    /// The owner's files go to the next to try them.
    Drop { process: usize },
    /// Gone as a kill goes: its log keeps what it appended, less the last batch's adds.
    Kill { process: usize },
    /// Drops the process handle after polling an in-flight read `polls` times.
    DropMidRead {
        process: usize,
        read: ScenarioRead,
        polls: u8,
    },
    /// Dropped, and built again on the same files.
    Restart { process: usize },
    /// Every process dropped, once the reads on threads of their own are answered, and built
    /// again on these cache files, by number modulo three, in order: a machine whose config
    /// drops a drive and later adds it back. A file named twice counts once; none names file 0.
    MoveFiles { files: Vec<usize> },
    /// The process's GETs wait until `ReleaseGets`, or until the script waits on a read.
    HoldGets { process: usize },
    /// Releases all held backing-store GETs across every process.
    ReleaseGets,
    /// A second passes: a client tries for the cache again, a waiting thread looks again.
    Tick,
    /// The script's thread steps aside, so the others run till they wait.
    Settle,
}

#[derive(Clone, Copy, Debug)]
enum BatchMode {
    Hold,
    GiveUp(u8),
    DropMidRead(u8),
}

#[derive(Clone, Copy, Debug)]
enum SharedDiskFault {
    Read,
    Write,
    Log,
    LowSpace,
    RestoreSpace,
}

#[derive(Clone, Debug)]
enum SpawnAction {
    Read(ScenarioRead),
    Head {
        file: usize,
    },
    GetRanges {
        handle: bool,
        file: usize,
        gap: u64,
    },
    ReadRetained {
        file: usize,
        range: Range<u64>,
    },
    ReadListed {
        file: usize,
        stale: bool,
        range: Range<u64>,
    },
    Write {
        file: usize,
        size: Option<u64>,
    },
    List {
        delimiter: bool,
    },
    KnownSize {
        file: usize,
    },
    Invalidate {
        file: usize,
    },
    InvalidateAll,
    ForgetUnsynced {
        file: usize,
        all: bool,
    },
    Shutdown,
}

#[derive(Clone, Copy, Debug)]
enum Condition {
    Match,
    Mismatch,
    NoneMatch,
    NoneMismatch,
    MatchAny,
    MatchList,
    NoneMatchAny,
    NoneMatchList,
    UnmodifiedSince,
    ModifiedAfter,
    Historical,
}

#[derive(Clone, Debug)]
struct ScenarioRead {
    file: usize,
    range: Option<GetRange>,
    pin: Option<usize>,
    intent: Option<ReadIntent>,
}

impl SharedScenario {
    fn new(settings: SharedSettings, operations: Vec<SharedOperation>) -> Self {
        Self {
            settings,
            operations,
        }
    }

    /// Runs the one schedule `seed` picks: an input replays exactly.
    #[cfg(t4_simulated)]
    pub fn run(self, seed: u64) {
        TestSchedule::fuzzed(seed, move || self.play());
    }

    /// Under the checked-in schedule corpus.
    #[cfg(test)]
    fn check(self) {
        TestSchedule::check(move || self.play());
    }

    /// Each schedule on a disk of its own: one schedule's log would warm the next.
    fn play(&self) {
        self.run_operations().finish(self.operations.len() + 1);
    }

    fn operations(&self) -> &[SharedOperation] {
        &self.operations
    }

    fn run_operations(&self) -> ScenarioRun<'_> {
        let mut run = ScenarioRun::start(&self.settings);
        for (index, operation) in self.operations().iter().enumerate() {
            run.apply(index + 1, operation);
        }
        run
    }
}

impl SharedSettings {
    /// One to four processes, the first the owner; tiers of a block each, one block's GETs in
    /// flight, blocks placed by CLOCK.
    fn new(processes: usize) -> Self {
        Self {
            processes: processes.clamp(1, 4),
            max_tracked_paths: None,
            memory_blocks: 1,
            disk_only_slots: 0,
            zero_copy_min_bytes: 0,
            disk_blocks: 1,
            network_blocks: 1,
            on_disk: false,
            loses_wakeups: false,
            region_bytes: None,
            list: ListFormat::default(),
            coalesces_frames: false,
            congested_ipc: false,
            write_through: false,
            poll_lock_executor: false,
            custom_reads: false,
            bypass_below: 0,
            merged_up_to: crate::cache::CacheBuilder::<T4Caching>::DEFAULT_MERGED_UP_TO,
            in_flight_wait_timeout: None,
        }
    }

    fn with_max_tracked_paths(mut self, paths: usize) -> Self {
        self.max_tracked_paths = Some(paths.max(1));
        self
    }

    fn with_tiers(mut self, memory_blocks: u64, disk_blocks: u64) -> Self {
        self.memory_blocks = memory_blocks;
        self.disk_blocks = disk_blocks.max(1);
        self
    }

    fn with_network_blocks(mut self, blocks: u64) -> Self {
        self.network_blocks = blocks.max(1);
        self
    }

    fn on_disk(mut self) -> Self {
        self.on_disk = true;
        self
    }

    /// A socket's shutdown wakes no thread waiting to read its own end, as on macOS.
    fn losing_wakeups(mut self) -> Self {
        self.loses_wakeups = true;
        self
    }

    /// Overrides each simulated client's shared region capacity (`ClientRegion::BYTES` by default)
    /// so smaller regions exercise overflow onto chunked inline `Land` and heap-output frames.
    fn with_region_bytes(mut self, bytes: u64) -> Self {
        assert!(
            bytes > 0 && bytes.is_multiple_of(crate::PAGE_SIZE_U64),
            "simulated region size {bytes} must be non-zero and page-aligned"
        );
        self.region_bytes = Some(bytes);
        self
    }

    /// Splits simulated socket reads across sub-header/mid-frame boundaries and coalesces
    /// back-to-back queued frames into single bursts.
    fn coalescing_frames(mut self) -> Self {
        self.coalesces_frames = true;
        self
    }

    fn congested_ipc(mut self) -> Self {
        self.congested_ipc = true;
        self
    }

    #[cfg(test)]
    fn write_through(mut self) -> Self {
        self.write_through = true;
        self
    }

    #[cfg(test)]
    fn with_poll_lock_executor(mut self) -> Self {
        self.poll_lock_executor = true;
        self
    }

    #[cfg(test)]
    fn with_custom_reads(mut self) -> Self {
        self.custom_reads = true;
        self
    }

    fn with_in_flight_wait_timeout(mut self, timeout: Duration) -> Self {
        self.in_flight_wait_timeout = Some(timeout);
        self
    }

    pub(super) fn region_bytes(&self) -> Option<u64> {
        self.region_bytes
    }

    pub(super) fn coalesces_frames(&self) -> bool {
        self.coalesces_frames
    }

    pub(super) fn is_congested_ipc(&self) -> bool {
        self.congested_ipc
    }

    pub(super) fn is_write_through(&self) -> bool {
        self.write_through
    }

    pub(super) fn uses_poll_lock_executor(&self) -> bool {
        self.poll_lock_executor
    }

    pub(super) fn uses_custom_reads(&self) -> bool {
        self.custom_reads
    }

    pub(super) fn in_flight_wait_timeout(&self) -> Option<Duration> {
        self.in_flight_wait_timeout
    }

    fn max_merge_blocks(&self) -> u64 {
        let limit = self.merged_up_to;
        self.network_blocks
            .min(limit / crate::cache::BLOCK_SIZE_U64)
    }

    fn memory_blocks(&self, slot: usize) -> u64 {
        if self.on_disk && self.disk_only_slots & (1 << slot) != 0 {
            0
        } else {
            self.memory_blocks
        }
    }

    fn admits_only_to_disk(&self) -> bool {
        self.on_disk || self.memory_blocks == 0
    }

    /// Disk fills use separate pages. Only the destination tier limits the resident set.
    fn tier_blocks(&self) -> u64 {
        if self.admits_only_to_disk() {
            self.disk_blocks
        } else {
            self.memory_blocks
        }
    }
}

impl ScenarioRead {
    fn new(file: usize, range: Option<GetRange>) -> Self {
        Self {
            file,
            range,
            pin: None,
            intent: None,
        }
    }

    fn pinned(file: usize, range: Range<u64>, step: usize) -> Self {
        Self {
            file,
            range: Some(GetRange::Bounded(range)),
            pin: Some(step),
            intent: None,
        }
    }

    fn pin(&self) -> Option<usize> {
        self.pin
    }

    fn file(&self) -> usize {
        self.file % Model::FILES
    }

    fn range(&self) -> Option<&GetRange> {
        self.range.as_ref()
    }

    async fn answer(&self, store: &dyn ObjectStore) -> Answer {
        let mut options = GetOptions {
            range: self.range.clone(),
            ..GetOptions::default()
        };
        if let Some(intent) = self.intent {
            remote::RequestMarker::attach(&mut options, self.file(), intent);
        }
        let got = match store.get_opts(&Remote::path(self.file()), options).await {
            Ok(got) => got,
            Err(error) => return Answer::classify_error(&error),
        };
        let size = got.meta.size;
        let e_tag = got.meta.e_tag.clone();
        let range = got.range.clone();
        // Keep a single chunk intact. Hold needs the original region span.
        let mut stream = got.into_stream();
        let mut bytes = bytes::Bytes::new();
        loop {
            match stream.try_next().await {
                Ok(Some(chunk)) if bytes.is_empty() => bytes = chunk,
                Ok(Some(chunk)) => {
                    let mut joined = bytes::BytesMut::with_capacity(bytes.len() + chunk.len());
                    joined.extend_from_slice(&bytes);
                    joined.extend_from_slice(&chunk);
                    bytes = joined.freeze();
                }
                Ok(None) => {
                    return Answer::Bytes {
                        size,
                        range,
                        bytes,
                        e_tag,
                    };
                }
                Err(object_store::Error::Precondition { .. }) => {
                    return Answer::StreamPrecondition {
                        size,
                        range,
                        e_tag,
                        prefix: bytes,
                    };
                }
                Err(error) => return Answer::classify_error(&error),
            }
        }
    }
}

enum PinnedFile {
    Listed(ObjectMeta),
    Retained(FileHandle),
}

enum Outcome {
    Read(ScenarioRead, Answer),
    Head(usize, object_store::Result<ObjectMeta>),
    Ranges(usize, u64, object_store::Result<Vec<bytes::Bytes>>),
    Unpinned(usize, Range<u64>, object_store::Result<bytes::Bytes>),
    InvalidPinnedRange,
    Rejected {
        file: usize,
        version: usize,
    },
    Size(usize, Option<u64>),
    List(Vec<ObjectMeta>),
    Write(usize),
    Invalidate {
        affected: [bool; Model::FILES],
        confirmed: bool,
    },
    Forget {
        affected: [bool; Model::FILES],
        connected: bool,
    },
    Shutdown(crate::Result<()>, Option<T4Caching>),
}

impl Outcome {
    fn invalidated(cache: &T4Caching, affected: [bool; Model::FILES]) -> Self {
        // A Kill or a slot replacement can precede Join. Sample the outbox now.
        let store = cache.cache_store();
        Self::Invalidate {
            affected,
            confirmed: store.shared_role().unwrap().unconfirmed_retirements() == 0,
        }
    }
}

fn connected(store: &CacheStore) -> bool {
    store.local_cache().is_some() || store.owner_connection().is_some_and(|o| !o.owner_gone())
}

impl PinnedFile {
    fn intent(start: u64) -> Option<ReadIntent> {
        [
            None,
            Some(ReadIntent::Warm),
            Some(ReadIntent::Throughput),
            Some(ReadIntent::Latency),
            Some(ReadIntent::Bypass),
        ][start as usize % 5]
    }

    async fn read(
        self,
        cache: &T4Caching,
        store: &remote::ProcessStore,
        file: usize,
        version: model::Version,
        range: Range<u64>,
    ) -> Outcome {
        let handle = match self {
            PinnedFile::Listed(meta) => cache.open_listed(meta),
            PinnedFile::Retained(handle) => handle,
        };
        let strong = handle
            .meta()
            .e_tag
            .as_deref()
            .is_some_and(|tag| !tag.starts_with("W/"));
        let extent = GetRange::Bounded(range.clone()).as_range(version.content().size());
        if let Some(hit) = handle.try_read_memory(range.clone()) {
            assert!(strong, "a weak or absent ETag cannot pin blocks");
            let span = extent.as_ref().unwrap();
            assert_eq!(
                hit,
                &version.bytes()[span.start as usize..span.end as usize]
            );
        }
        let result = handle.read(range.clone(), Self::intent(range.start)).await;
        if let Ok(bytes) = &result
            && !bytes.is_empty()
        {
            assert_eq!(
                bytes.as_ptr() as u64 % crate::PAGE_SIZE_U64,
                range.start % crate::PAGE_SIZE_U64,
                "pinned read of {version:?} at {range:?}"
            );
        }
        let Ok(range) = extent else {
            assert_eq!(
                Answer::classify_error(&result.unwrap_err()),
                Answer::InvalidRange,
                "invalid range for {version:?}"
            );
            return Outcome::InvalidPinnedRange;
        };
        if !strong {
            return Outcome::Unpinned(file, range, result);
        }
        match result {
            Ok(bytes) => Outcome::Read(
                ScenarioRead::pinned(file, range.clone(), version.step()),
                Answer::Bytes {
                    size: handle.meta().size,
                    range,
                    bytes,
                    e_tag: handle.meta().e_tag.clone(),
                },
            ),
            Err(
                object_store::Error::Precondition { .. } | object_store::Error::NotFound { .. },
            ) => {
                store
                    .check_rejection(file, handle.meta().e_tag.as_deref())
                    .await;
                Outcome::Rejected {
                    file,
                    version: version.step(),
                }
            }
            Err(error) => panic!("pinned read of {version:?}: {error}"),
        }
    }
}

impl SpawnAction {
    async fn ranges(cache: &T4Caching, file: usize, gap: u64, handle: bool) -> Outcome {
        let file = file % Model::FILES;
        let spans = [gap..gap + 1, 0..1, 0..1];
        let path = Remote::path(file);
        let result = if handle {
            match cache.open(&path).await {
                Ok(file) if KnownFiles::single_etag(file.meta().e_tag.as_deref()).is_some() => {
                    file.read_ranges(&spans, None).await
                }
                // Unpinned handles can observe a different version per span.
                // The path oracle checks one version for the complete batch.
                Ok(_) => cache.get_ranges(&path, &spans).await,
                Err(error) => Err(error),
            }
        } else {
            cache.get_ranges(&path, &spans).await
        };
        if let Ok(parts) = &result {
            for (part, span) in parts.iter().zip(spans) {
                assert_eq!(
                    part.as_ptr() as u64 % crate::PAGE_SIZE_U64,
                    span.start % crate::PAGE_SIZE_U64
                );
            }
        }
        Outcome::Ranges(file, gap, result)
    }

    async fn execute(
        self,
        cache: &T4Caching,
        store: &remote::ProcessStore,
        pin: Option<(model::Version, PinnedFile)>,
        version: Option<model::Version>,
    ) -> Outcome {
        match self {
            Self::Head { file } => {
                let file = file % Model::FILES;
                Outcome::Head(file, cache.head(&Remote::path(file)).await)
            }
            Self::GetRanges { file, gap, handle } => Self::ranges(cache, file, gap, handle).await,
            Self::Read(read) => {
                let answer = read.answer(cache).await;
                if matches!(answer, Answer::StreamPrecondition { .. }) {
                    store.check_rejection(read.file(), answer.e_tag()).await;
                }
                Outcome::Read(read, answer)
            }
            Self::Write { file, .. } => {
                Remote::apply(cache, file % Model::FILES, version.as_ref()).await;
                Outcome::Write(file % Model::FILES)
            }
            Self::ReadListed { file, range, .. } | Self::ReadRetained { file, range } => {
                let (version, pin) = pin.unwrap();
                let file = file % Model::FILES;
                pin.read(cache, store, file, version, range).await
            }
            Self::List { delimiter } => {
                let objects = if delimiter {
                    let result = cache.list_with_delimiter(None).await.unwrap();
                    assert!(result.common_prefixes.is_empty(), "scenario paths are flat");
                    result.objects
                } else {
                    cache.list(None).try_collect().await.unwrap()
                };
                Outcome::List(objects)
            }
            Self::KnownSize { file } => {
                let file = file % Model::FILES;
                Outcome::Size(file, cache.known_size(&Remote::path(file)).await)
            }
            Self::Invalidate { file } => {
                let file = file % Model::FILES;
                cache.invalidate(&Remote::path(file)).await;
                Outcome::invalidated(cache, std::array::from_fn(|i| i == file))
            }
            Self::InvalidateAll => {
                cache.invalidate_all().await;
                Outcome::invalidated(cache, [true; Model::FILES])
            }
            Self::ForgetUnsynced { file, all } => {
                let file = file % Model::FILES;
                let store = cache.cache_store();
                if all {
                    store.forget_all_paths();
                } else {
                    store.forget_path(
                        Remote::path(file).as_ref().as_bytes(),
                        crate::cache::storage::PathRetirement::All,
                    );
                }
                // The script can drop or reuse this slot before Join.
                Outcome::Forget {
                    affected: std::array::from_fn(|i| all || i == file),
                    connected: connected(&store),
                }
            }
            Self::Shutdown => {
                let result = cache.shutdown().await;
                // Keep a closed client's receipts until Join. Never prolong an owner's file locks.
                let client = cache
                    .cache_store()
                    .shared_role()
                    .unwrap()
                    .client_closed()
                    .then(|| cache.clone());
                Outcome::Shutdown(result, client)
            }
        }
    }
}

// A whole-file GET can cross a cached block or reach past the requested range.
// Count each extra block and each extra racer once per accepted plan.
#[derive(Clone, Default)]
struct WideGets(Arc<Mutex<BTreeMap<(usize, u64), usize>>>);

impl WideGets {
    fn record(&self, read: &LocatedRead<'_>, plan: &ReadPlan) {
        let file = (0..Model::FILES)
            .find(|&file| Remote::path(file).as_ref().as_bytes() == read.path())
            .unwrap();
        let mut counts = self.0.lock().unwrap();
        for get in plan.gets() {
            for block in get.blocks() {
                let initial = usize::from(read.source(block) == Some(BlockSource::Remote));
                let extra = usize::from(get.race().get()) - initial;
                if extra > 0 {
                    *counts.entry((file, u64::from(block))).or_default() += extra;
                }
            }
        }
    }

    fn take(&self) -> BTreeMap<(usize, u64), usize> {
        std::mem::take(&mut self.0.lock().unwrap())
    }
}

struct ScriptedReads {
    wide: Option<WideGets>,
    next: AtomicUsize,
}

impl ScriptedReads {
    fn new(wide: Option<WideGets>) -> Self {
        Self {
            wide,
            next: AtomicUsize::default(),
        }
    }
}

impl ReadPolicy for ScriptedReads {
    fn plan(&self, read: &LocatedRead<'_>) -> ReadPlan {
        use crate::io::sync::atomic::Ordering;
        let Some(counts) = &self.wide else {
            return FetchRuns::default().plan(read);
        };
        let plan = match self.next.fetch_add(1, Ordering::Relaxed) % 3 {
            0 => ReadPlan::new(vec![PlannedGet::once(0..read.file_blocks())]),
            1 => ReadPlan::new(
                read.remote_runs()
                    .map(|run| PlannedGet::new(run, 2u8.try_into().unwrap()))
                    .collect(),
            ),
            _ => return ReadPlan::new(vec![PlannedGet::once(0..0)]),
        };
        if !read.accepts(&plan) {
            return FetchRuns::default().plan(read);
        }
        counts.record(read, &plan);
        plan
    }

    fn on_io(&self, _: &IoEvent<'_>) {
        assert!(!matches!(
            thread::current().name(),
            Some("t4-client-reader" | "t4-client-writer")
        ));
    }
}
