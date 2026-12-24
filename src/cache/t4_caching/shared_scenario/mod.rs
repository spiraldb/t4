//! An owner and its clients in one process, driven by a script, on the simulated socket and
//! clock; shuttle's PCT picks the interleaving. The multi-process counterpart of the
//! `cache_equivalence` fuzz target (`fuzz/README.md`).

mod model;
mod remote;
mod run;
#[cfg(test)]
mod tests;
mod ticker;

use object_store::{GetOptions, GetRange, ObjectStore};

use crate::cache::BLOCK_SIZE_U64;
use model::{Answer, Model};
use remote::Remote;
use run::ScenarioRun;

/// A script of what each process does; a schedule's seed picks how their threads interleave.
#[derive(Clone, Debug)]
pub struct SharedScenario {
    settings: SharedSettings,
    operations: Vec<SharedOperation>,
}

/// Every process's: the owner's rule, and a client's count once it takes over.
#[derive(Clone, Debug)]
pub struct SharedSettings {
    processes: usize,
    max_tracked_paths: Option<usize>,
    memory_blocks: u64,
    disk_blocks: u64,
    /// The GETs' bytes in flight, so that more wait in the queue.
    network_blocks: u64,
    /// Every fetched block to disk, so the owner serves its clients from disk.
    on_disk: bool,
    loses_wakeups: bool,
    region_bytes: Option<u64>,
    coalesces_frames: bool,
}

/// Each aimed at a process by its index, of a file by its index, both taken modulo their count; a
/// process dropped does nothing till restarted.
#[derive(Clone, Debug)]
pub enum SharedOperation {
    Read {
        process: usize,
        read: ScenarioRead,
    },
    /// Joined on the script's thread, so they interleave at each await.
    ReadAtOnce {
        process: usize,
        reads: Vec<ScenarioRead>,
    },
    /// On a thread of its own, answered by the next `Join`.
    Spawn {
        process: usize,
        read: ScenarioRead,
    },
    Join,
    /// Polled a few times, then dropped.
    GiveUp {
        process: usize,
        read: ScenarioRead,
        polls: u8,
    },
    /// Straight to the store, behind every cache's back; `None` deletes.
    WriteBehind {
        file: usize,
        size: Option<u64>,
    },
    /// A put or delete through the process also retires its cached metadata.
    Write {
        process: usize,
        file: usize,
        size: Option<u64>,
    },
    Forget {
        process: usize,
        file: usize,
    },
    /// The owner's files go to the next to try them.
    Drop {
        process: usize,
    },
    /// Gone as a kill goes: its log keeps what it appended, less the last batch's adds.
    Kill {
        process: usize,
    },
    DropMidRead {
        process: usize,
        read: ScenarioRead,
        polls: u8,
    },
    /// Dropped, and built again on the same files.
    Restart {
        process: usize,
    },
    /// Every process dropped, once the reads on threads of their own are answered, and built
    /// again on these cache files, by number modulo three, in order: a machine whose config
    /// drops a drive and later adds it back. A file named twice counts once; none names file 0.
    MoveFiles {
        files: Vec<usize>,
    },
    /// The process's GETs wait until `ReleaseGets`, or until the script waits on a read.
    HoldGets {
        process: usize,
    },
    ReleaseGets,
    /// A second passes: a client tries for the cache again, a waiting thread looks again.
    Tick,
    /// The script's thread steps aside, so the others run till they wait.
    Settle,
}

#[derive(Clone, Debug)]
pub struct ScenarioRead {
    file: usize,
    range: Option<GetRange>,
}

impl SharedScenario {
    /// A file is eight blocks at most: whole reads of two make a disk batch, which a memory tier
    /// of 16 chunks or more writes only once full.
    const MOST_FILE_BYTES: u64 = 8 * BLOCK_SIZE_U64;

    pub fn new(settings: SharedSettings, operations: Vec<SharedOperation>) -> Self {
        Self {
            settings,
            operations,
        }
    }

    /// Runs the one schedule `seed` picks: an input replays exactly.
    #[cfg(t4_simulated)]
    pub fn run(self, seed: u64) {
        crate::io::test_schedule::TestSchedule::fuzzed(seed, move || self.play());
    }

    /// Under the checked-in schedule corpus.
    #[cfg(test)]
    fn check(self) {
        crate::io::test_schedule::TestSchedule::check(move || self.play());
    }

    /// Each schedule on a disk of its own: one schedule's log would warm the next.
    fn play(&self) {
        let mut run = ScenarioRun::start(&self.settings);
        for (index, operation) in self.operations.iter().enumerate() {
            run.apply(index + 1, operation);
        }
        run.finish(self.operations.len() + 1);
    }
}

impl SharedSettings {
    /// One to four processes, the first the owner; tiers of a block each, one block's GETs in
    /// flight, blocks placed by CLOCK.
    pub fn new(processes: usize) -> Self {
        Self {
            processes: processes.clamp(1, 4),
            max_tracked_paths: None,
            memory_blocks: 1,
            disk_blocks: 1,
            network_blocks: 1,
            on_disk: false,
            loses_wakeups: false,
            region_bytes: None,
            coalesces_frames: false,
        }
    }

    pub fn with_max_tracked_paths(mut self, paths: usize) -> Self {
        self.max_tracked_paths = Some(paths.max(1));
        self
    }

    pub fn with_tiers(mut self, memory_blocks: u64, disk_blocks: u64) -> Self {
        self.memory_blocks = memory_blocks.max(1);
        self.disk_blocks = disk_blocks.max(1);
        self
    }

    pub fn with_network_blocks(mut self, blocks: u64) -> Self {
        self.network_blocks = blocks.max(1);
        self
    }

    pub fn on_disk(mut self) -> Self {
        self.on_disk = true;
        self
    }

    /// A socket's shutdown wakes no thread waiting to read its own end, as on macOS.
    pub fn losing_wakeups(mut self) -> Self {
        self.loses_wakeups = true;
        self
    }

    /// Overrides each simulated client's shared region capacity (`ClientRegion::BYTES` by default)
    /// so smaller regions exercise overflow onto chunked inline `Land` and heap-output frames.
    pub fn with_region_bytes(mut self, bytes: u64) -> Self {
        assert!(
            bytes > 0 && bytes.is_multiple_of(crate::PAGE_SIZE_U64),
            "simulated region size {bytes} must be non-zero and page-aligned"
        );
        self.region_bytes = Some(bytes);
        self
    }

    /// Splits simulated socket reads across sub-header/mid-frame boundaries and coalesces
    /// back-to-back queued frames into single bursts.
    pub fn coalescing_frames(mut self) -> Self {
        self.coalesces_frames = true;
        self
    }

    pub(super) fn region_bytes(&self) -> Option<u64> {
        self.region_bytes
    }

    pub(super) fn coalesces_frames(&self) -> bool {
        self.coalesces_frames
    }

    /// Blocks the placement policy keeps in one tier: fetched no more than that, none was evicted
    /// or found no room. A block bound for disk waits in memory till written, and goes uncached
    /// if memory has no free chunk (`doc/13-persistence.md`, decision 9).
    fn tier_blocks(&self) -> u64 {
        match self.on_disk {
            true => self.disk_blocks.min(self.memory_blocks),
            false => self.memory_blocks,
        }
    }
}

impl ScenarioRead {
    pub fn new(file: usize, range: Option<GetRange>) -> Self {
        Self { file, range }
    }

    fn file(&self) -> usize {
        self.file % Model::FILES
    }

    fn range(&self) -> Option<&GetRange> {
        self.range.as_ref()
    }

    fn is_invalid_get_range(error: &(dyn std::error::Error + 'static)) -> bool {
        fn has_cause<T: std::error::Error + 'static>(
            _: &T,
            mut current: Option<&(dyn std::error::Error + 'static)>,
        ) -> bool {
            while let Some(source) = current {
                if source.is::<T>() {
                    return true;
                }
                current = source.source();
            }
            false
        }
        let invalid = std::ops::Range { start: 1, end: 0 };
        has_cause(
            &GetRange::Bounded(invalid).is_valid().unwrap_err(),
            Some(error),
        )
    }

    fn classify_error(error: &object_store::Error) -> Answer {
        match error {
            object_store::Error::NotFound { .. } => Answer::NotFound,
            object_store::Error::Generic { source, .. }
                if Self::is_invalid_get_range(&**source) =>
            {
                Answer::InvalidRange
            }
            _ => Answer::Other,
        }
    }

    async fn answer(&self, store: &dyn ObjectStore) -> Answer {
        let options = GetOptions {
            range: self.range.clone(),
            ..GetOptions::default()
        };
        let got = match store.get_opts(&Remote::path(self.file()), options).await {
            Ok(got) => got,
            Err(error) => return Self::classify_error(&error),
        };
        let e_tag = got.meta.e_tag.clone();
        let range = got.range.clone();
        match got.bytes().await {
            Ok(bytes) => Answer::Bytes {
                range,
                bytes,
                e_tag,
            },
            Err(error) => Self::classify_error(&error),
        }
    }
}
