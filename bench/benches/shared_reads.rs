//! One file, hot in three caches in this process: an unshared one, and a shared one's owner and
//! its client, built on the owner's file (plus a disk-resident shared owner served to its client).
//! The file leaves the store, so a read the cache didn't serve fails rather than times the store.

use std::cell::Cell;
use std::io::Write;
use std::path::{Path as FsPath, PathBuf};
use std::sync::Arc;

use bytes::Bytes;
use divan::Bencher;
use object_store::memory::InMemory;
use object_store::path::Path;
use object_store::{ObjectStore, ObjectStoreExt};
use pollster::block_on;
use t4::policy::{Admit, FixedPlacementPolicy};
use t4::{FileHandle, T4Caching, T4CachingBuilder};

#[cfg(feature = "mimalloc")]
#[global_allocator]
static ALLOCATOR: mimalloc::MiMalloc = mimalloc::MiMalloc;

fn main() {
    divan::main();
}

/// Within memory's chunks for RAM cases.
const FILE_BYTES: u64 = 4 << 20;
/// 24 logical 1 MiB blocks rotated across every 24-iteration Divan sample.
/// Pre-writing the active `PAGE_SIZE + 24 MiB` prefix sequentially asks delayed allocation for one
/// contiguous extent so 3-drive `md` RAID-0 stripes (`4 KiB..8 MiB` chunks) balance `8 + 8 + 8`.
const WARM_DISK_BLOCKS: u64 = 24;
const WARM_DISK_BYTES: u64 = WARM_DISK_BLOCKS << 20;

const READ_BYTES: [u64; 2] = [4 << 10, 1 << 20];
/// Pool 5 live `HotFile` fixtures and run 64 single-block hits per sample (~11 µs, >350× ARM
/// `CNTVCT_EL0` 30 ns timer precision), matching `cache_paths::warm_ram_read` so `owner_reads_hot`
/// and `unshared_reads_hot` rotate across independent `mimalloc`/L2 physical-page placements
/// instead of locking all 100 samples onto a single post-`WarmDiskFile` fixture layout.
const HOT_RAM_FIXTURES: usize = 5;
const HOT_RAM_SAMPLE_SIZE: u32 = 64;
const WARM_DISK_SAMPLE_SIZE: u32 = WARM_DISK_BLOCKS as u32;

struct BenchTempDir;

impl BenchTempDir {
    /// Uses `T4_BENCH_DISK_DIR` when provided by `run-suite.py` so disk-tier shared benchmarks
    /// measure real local NVMe instead of `/tmp`, falling back to `tempfile::tempdir()`.
    fn create() -> tempfile::TempDir {
        if let Some(root) = std::env::var_os("T4_BENCH_DISK_DIR") {
            let path = PathBuf::from(root);
            if path.is_dir() {
                return tempfile::tempdir_in(path).unwrap();
            }
        }
        tempfile::tempdir().unwrap()
    }
}

struct HotFile {
    _dir: tempfile::TempDir,
    _caches: [T4Caching; 3],
    unshared: FileHandle,
    through_owner: FileHandle,
    through_client: FileHandle,
}

impl HotFile {
    fn new() -> Self {
        let dir = BenchTempDir::create();
        let store = Arc::new(InMemory::new());
        let path = Path::from("hot");
        let data: Bytes = (0..FILE_BYTES).map(|byte| (byte % 251) as u8).collect();
        block_on(store.put(&path, data.into())).unwrap();
        let meta = block_on(store.head(&path)).unwrap();

        let shared_file = dir.path().join("t4.cache");
        let plain =
            Self::build_with_direct_fallback(&store, dir.path().join("unshared.cache"), false);
        let owner = Self::build_with_direct_fallback(&store, shared_file.clone(), true);
        let client = Self::build_with_direct_fallback(&store, shared_file, true);
        let unshared = plain.open_listed(meta.clone());
        let through_owner = owner.open_listed(meta.clone());
        block_on(unshared.read(0..FILE_BYTES, None)).unwrap();
        block_on(through_owner.read(0..FILE_BYTES, None)).unwrap();
        block_on(store.delete(&path)).unwrap();
        Self {
            through_client: client.open_listed(meta),
            unshared,
            through_owner,
            _dir: dir,
            _caches: [plain, owner, client],
        }
    }

    fn builder(store: &Arc<InMemory>, cache_file: PathBuf, shared: bool) -> T4CachingBuilder {
        let builder = T4Caching::builder(Arc::clone(store) as Arc<dyn ObjectStore>)
            .with_memory_capacity(64 << 20)
            .with_disk_file(cache_file, 64 << 20);
        if shared {
            builder.with_multiprocess_sharing()
        } else {
            builder
        }
    }

    fn build_with_direct_fallback(
        store: &Arc<InMemory>,
        cache_file: PathBuf,
        shared: bool,
    ) -> T4Caching {
        match Self::builder(store, cache_file.clone(), shared).build() {
            Ok(cache) => cache,
            Err(_) => Self::builder(store, cache_file, shared)
                .with_direct_io(false)
                .build()
                .unwrap(),
        }
    }

    /// Drops the bytes inside the timed call: a client's read ends then, with a frame to its owner.
    fn read(file: &FileHandle, len: u64) {
        let bytes: Bytes = block_on(file.read(0..len, None)).unwrap();
        assert_eq!(bytes.len() as u64, len);
        divan::black_box(bytes);
    }
}

/// Shared-mode owner with every block persisted strictly on disk (`FixedPlacementPolicy(Admit::Disk)`,
/// `DiskHit::Stay`, reopened after `shutdown()` so zero blocks sit in RAM or `PendingDisk`) served
/// over `OwnerRegion` shared memory to a connected shared client.
struct WarmDiskFile {
    _dir: tempfile::TempDir,
    _caches: [T4Caching; 2],
    through_client: FileHandle,
    next_block: Cell<u64>,
}

impl WarmDiskFile {
    fn new() -> Self {
        let dir = BenchTempDir::create();
        let store = Arc::new(InMemory::new());
        let path = Path::from("warm-disk");
        let data: Bytes = (0..WARM_DISK_BYTES)
            .map(|byte| (byte % 251) as u8)
            .collect();
        block_on(store.put(&path, data.into())).unwrap();
        let meta = block_on(store.head(&path)).unwrap();

        let shared_file = dir.path().join("t4-disk.cache");
        let log_file = dir.path().join("t4-disk.cache.log");
        let direct_io = Self::probe_direct_io(&store, &shared_file, &log_file);
        Self::prewrite_disk_prefix(&shared_file);

        let initial_owner = Self::build_owner(&store, &shared_file, &log_file, direct_io);
        let warm_handle = initial_owner.open_listed(meta.clone());
        for block in 0..WARM_DISK_BLOCKS {
            let offset = block << 20;
            block_on(warm_handle.read(offset..offset + (1 << 20), None)).unwrap();
        }
        drop(warm_handle);
        block_on(initial_owner.shutdown()).unwrap();
        drop(initial_owner);
        block_on(store.delete(&path)).unwrap();

        let owner = Self::build_owner(&store, &shared_file, &log_file, direct_io);
        let client = T4Caching::builder(Arc::clone(&store) as Arc<dyn ObjectStore>)
            .with_memory_capacity(64 << 20)
            .with_disk_file(shared_file, 64 << 20)
            .with_log_file(log_file)
            .with_direct_io(direct_io)
            .with_multiprocess_sharing()
            .build()
            .unwrap();
        let through_client = client.open_listed(meta);
        let disk = Self {
            through_client,
            next_block: Cell::new(0),
            _dir: dir,
            _caches: [owner, client],
        };
        // Verify every disk block hits cleanly with the backing store deleted before timing begins.
        for _ in 0..WARM_DISK_BLOCKS {
            disk.read(4 << 10);
        }
        disk
    }

    fn read(&self, len: u64) {
        let block = self.next_block.get();
        self.next_block.set((block + 1) % WARM_DISK_BLOCKS);
        let start = block << 20;
        let bytes: Bytes = block_on(self.through_client.read(start..start + len, None)).unwrap();
        assert_eq!(bytes.len() as u64, len);
        divan::black_box(bytes);
    }

    fn prewrite_disk_prefix(cache_file: &FsPath) {
        let mut file = std::fs::File::create(cache_file).unwrap();
        let zeros = vec![0_u8; t4::PAGE_SIZE + WARM_DISK_BYTES as usize];
        file.write_all(&zeros).unwrap();
        file.sync_all().unwrap();
    }

    fn probe_direct_io(store: &Arc<InMemory>, cache_file: &PathBuf, log_file: &PathBuf) -> bool {
        let probe = T4Caching::builder(Arc::clone(store) as Arc<dyn ObjectStore>)
            .with_memory_capacity(16 << 20)
            .with_disk_file(cache_file, 64 << 20)
            .with_log_file(log_file)
            .build();
        match probe {
            Ok(cache) => {
                block_on(cache.shutdown()).unwrap();
                drop(cache);
                let _ = std::fs::remove_file(cache_file);
                let _ = std::fs::remove_file(log_file);
                true
            }
            Err(_) => {
                let _ = std::fs::remove_file(cache_file);
                let _ = std::fs::remove_file(log_file);
                false
            }
        }
    }

    fn build_owner(
        store: &Arc<InMemory>,
        cache_file: &PathBuf,
        log_file: &PathBuf,
        direct_io: bool,
    ) -> T4Caching {
        T4Caching::builder(Arc::clone(store) as Arc<dyn ObjectStore>)
            .with_memory_capacity(64 << 20)
            .with_disk_file(cache_file, 64 << 20)
            .with_log_file(log_file)
            .with_direct_io(direct_io)
            .with_placement_policy(|sizes| FixedPlacementPolicy::new(sizes, Admit::Disk))
            .with_multiprocess_sharing()
            .build()
            .unwrap()
    }
}

struct HotFilePool {
    fixtures: [HotFile; HOT_RAM_FIXTURES],
    next: Cell<usize>,
}

impl HotFilePool {
    fn new() -> Self {
        Self {
            fixtures: std::array::from_fn(|_| HotFile::new()),
            next: Cell::new(0),
        }
    }

    fn next(&self) -> &HotFile {
        let index = self.next.get();
        self.next.set((index + 1) % self.fixtures.len());
        &self.fixtures[index]
    }
}

#[divan::bench(args = READ_BYTES, sample_size = HOT_RAM_SAMPLE_SIZE)]
fn unshared_reads_hot(bencher: Bencher, len: u64) {
    let pool = HotFilePool::new();
    bencher
        .with_inputs(|| &pool.next().unshared)
        .bench_local_values(|file| HotFile::read(file, len));
}

#[divan::bench(args = READ_BYTES, sample_size = HOT_RAM_SAMPLE_SIZE)]
fn owner_reads_hot(bencher: Bencher, len: u64) {
    let pool = HotFilePool::new();
    bencher
        .with_inputs(|| &pool.next().through_owner)
        .bench_local_values(|file| HotFile::read(file, len));
}

#[divan::bench(args = READ_BYTES)]
fn client_reads_hot(bencher: Bencher, len: u64) {
    let hot = HotFile::new();
    bencher.bench_local(|| HotFile::read(&hot.through_client, len));
}

#[divan::bench(threads = [4], args = READ_BYTES, sample_size = 32)]
fn client_reads_hot_contended(bencher: Bencher, len: u64) {
    let hot = HotFile::new();
    bencher.bench(|| HotFile::read(&hot.through_client, len));
}

#[divan::bench(args = READ_BYTES, sample_size = WARM_DISK_SAMPLE_SIZE)]
fn client_reads_warm_disk(bencher: Bencher, len: u64) {
    let disk = WarmDiskFile::new();
    bencher.bench_local(|| disk.read(len));
}
