#![expect(
    clippy::cast_possible_truncation,
    reason = "The test fixtures use bounded ranges and low bytes for data patterns."
)]
use std::path::Path;

use shuttle::future::block_on;

use super::locate::HeldBlock;
use super::located_run::LocatedRun;
use super::test_policy::Heard;
use super::test_policy::RacesInFlight;
use super::test_policy::TestPolicy;
use super::*;
use crate::cache::BLOCK_SIZE_U64;
use crate::cache::BlockKey;
use crate::cache::ChunkId;
use crate::cache::policy::Admit;
use crate::cache::policy::BlockRead;
use crate::cache::policy::BlockSource;
use crate::cache::policy::ClockPolicy;
use crate::cache::policy::DiskHit;
use crate::cache::policy::FetchRuns;
use crate::cache::policy::FixedPlacementPolicy;
use crate::cache::policy::IoEvent;
use crate::cache::policy::LocatedRead;
use crate::cache::policy::MemoryVictim;
use crate::cache::policy::PlannedGet;
use crate::cache::policy::ReadPlan;
use crate::cache::policy::Tier;
use crate::cache::policy::TierSizes;
use crate::cache::policy::VictimAction;
use crate::cache::read_output::ReadOutput;
use crate::cache::storage::DiskFile;
use crate::cache::storage::cache_file_owner::CacheFileOwner;
use crate::cache::storage::index::Location;
use crate::cache::storage::index::{self};
use crate::io::file_system::FileSystem;
use crate::io::io_worker::IoWorker;
use crate::io::sync::Arc;
use crate::io::sync::Mutex;
use crate::io::time::Clock;

mod fetches;
mod multi_range;
mod persistence;
mod placement;
mod reads;
mod victims;

const MIB: u64 = BLOCK_SIZE_U64;

fn cache(memory_chunks: u32, disk_chunks: u32) -> (ObjectCache, Arc<TestPolicy>) {
    let policy = Arc::new(TestPolicy::new());
    let cache = cache_with_policy(
        memory_chunks,
        disk_chunks,
        Arc::clone(&policy) as Arc<dyn PlacementPolicy>,
    );
    (cache, policy)
}

fn cache_with_policy(
    memory_chunks: u32,
    disk_chunks: u32,
    policy: Arc<dyn PlacementPolicy>,
) -> ObjectCache {
    let file = DiskFile::new("cache".into(), u64::from(disk_chunks) * MIB);
    let disk = CacheFiles::open(
        &FileSystem::default(),
        &[file],
        Some(Path::new("cache.log")),
        NonZeroU32::new(8),
        true,
    )
    .unwrap();
    ObjectCache::new(NonZeroU32::new(memory_chunks).unwrap(), disk, policy).unwrap()
}

fn file_bytes(size: u64) -> Vec<u8> {
    (0..size).map(|offset| (offset % 251) as u8).collect()
}

fn read_through(
    cache: &ObjectCache,
    file: &CacheableFile<'_>,
    data: &[u8],
    range: Range<u64>,
) -> (Vec<u8>, Vec<Range<u64>>) {
    let mut read = block_on(cache.read(file, range, None, &FetchRuns::default())).unwrap();
    let fetches = read.fetches().to_vec();
    for fetch in &fetches {
        let fetched = &data[fetch.start as usize..fetch.end as usize];
        block_on(cache.take_fetched(&mut read, fetch.clone(), fetched)).unwrap();
    }
    cache.wait_for_disk_writes();
    (read.into_bytes().unwrap().to_vec(), fetches)
}

fn location(cache: &ObjectCache, file: &CacheableFile<'_>, index: u32) -> Option<Location> {
    cache
        .tiers
        .blocks
        .get(BlockKey::new(file.version().id(), index))
}

fn memory_chunk(cache: &ObjectCache, file: &CacheableFile<'_>, index: u32) -> ChunkId {
    let Some(Location::Memory(chunk)) = location(cache, file, index) else {
        panic!("block {index} is in memory");
    };
    chunk
}

fn disk_chunk(cache: &ObjectCache, file: &CacheableFile<'_>, index: u32) -> ChunkId {
    let Some(Location::Disk(chunk)) = location(cache, file, index) else {
        panic!("block {index} is on disk");
    };
    chunk
}

fn key(file: &CacheableFile<'_>, index: u32) -> BlockKey {
    BlockKey::new(file.version().id(), index)
}

struct TruncationFixture {
    file_system: FileSystem,
    disk_chunks: u32,
    max_paths: Option<NonZeroUsize>,
}

impl TruncationFixture {
    const OWNER_PAGE: u64 = CacheFileOwner::PAGE;
    #[cfg(all(unix, feature = "object-store"))]
    const RESTART_MODES: &[bool] = &[false, true];
    #[cfg(not(all(unix, feature = "object-store")))]
    const RESTART_MODES: &[bool] = &[false];

    fn new(disk_chunks: u32) -> Self {
        Self {
            file_system: FileSystem::default(),
            disk_chunks,
            max_paths: None,
        }
    }

    fn try_open(
        &self,
        names: &[&str],
        memory_chunks: u32,
        max_log_bytes: Option<u64>,
        admit: Admit,
    ) -> Result<(ObjectCache, Arc<TestPolicy>)> {
        let files: Vec<_> = names
            .iter()
            .map(|name| DiskFile::new((*name).into(), u64::from(self.disk_chunks) * MIB))
            .collect();
        let mut disk = CacheFiles::open(
            &self.file_system,
            &files,
            Some(Path::new("cache.log")),
            NonZeroU32::new(8),
            true,
        )?
        .keeping_free(0);
        if let Some(limit) = max_log_bytes {
            disk = disk.with_max_log_bytes(std::num::NonZeroU64::new(limit).unwrap());
        }
        let policy = Arc::new(TestPolicy::new());
        policy.set_admit(admit);
        let cache = ObjectCache::open(
            memory_chunks,
            Some(disk),
            Arc::clone(&policy) as Arc<dyn PlacementPolicy>,
            self.max_paths,
            Clock::default(),
            #[cfg(feature = "simulation")]
            None,
        )?;
        Ok((cache, policy))
    }

    fn open_drives(&self, names: &[&str]) -> (ObjectCache, Arc<TestPolicy>) {
        self.try_open(names, 1, None, Admit::Disk).unwrap()
    }

    fn open_with_max_log_bytes(
        &self,
        memory_chunks: u32,
        max_log_bytes: u64,
        admit: Admit,
    ) -> (ObjectCache, Arc<TestPolicy>) {
        self.try_open(&["cache"], memory_chunks, Some(max_log_bytes), admit)
            .unwrap()
    }

    /// Seeds `blocks` of `path` onto disk chunks `0..blocks` and flushes the log.
    fn seed_blocks(&self, path: &[u8], data: &[u8], blocks: u32) -> (ObjectCache, Arc<TestPolicy>) {
        let (cache, policy) = self.open_drives(&["cache"]);
        let file = cache.resolve(path, Some("v1"), data.len() as u64).unwrap();
        for index in 0..blocks {
            let start = u64::from(index) * MIB;
            let (out, _) = read_through(&cache, &file, data, start..start + MIB);
            assert_eq!(out, data[start as usize..(start + MIB) as usize]);
            assert_eq!(disk_chunk(&cache, &file, index), ChunkId::new(index));
        }
        cache.tiers.disk().files.flush_log();
        (cache, policy)
    }

    fn set_size(&self, name: &str, size: u64) {
        self.file_system
            .open_existing(Path::new(name), true)
            .unwrap()
            .set_size(size)
            .unwrap();
    }

    fn size(&self, name: &str) -> u64 {
        self.file_system
            .open_existing(Path::new(name), false)
            .unwrap()
            .size()
            .unwrap()
    }

    fn close_for_restart(cache: ObjectCache, abandon_on_restart: bool) {
        #[cfg(all(unix, feature = "object-store"))]
        if abandon_on_restart {
            cache.abandon_persistence();
        }
        let _ = abandon_on_restart;
        drop(cache);
    }

    fn assert_cold_restart_refetch(
        &self,
        drives: &[&str],
        path: &[u8],
        data: &[u8],
        range: Range<u64>,
        context: &str,
    ) {
        let (cache, policy) = self.open_drives(drives);
        assert!(
            policy.queued(Tier::Disk).is_empty(),
            "{context}: restart must start cold"
        );
        let file = cache.resolve(path, Some("v1"), data.len() as u64).unwrap();
        for index in 0..(data.len() as u64).div_ceil(MIB) as u32 {
            assert_eq!(location(&cache, &file, index), None);
        }
        let (out, fetches) = read_through(&cache, &file, data, range.clone());
        assert_eq!(
            fetches.as_slice(),
            std::slice::from_ref(&range),
            "{context}"
        );
        assert_eq!(out, data[range.start as usize..range.end as usize]);
        cache.check_at_rest().unwrap();
    }
}
