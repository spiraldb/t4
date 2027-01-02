#![expect(
    clippy::panic,
    clippy::unwrap_used,
    reason = "The benchmark must stop if a fixture or measurement fails."
)]
#![expect(
    clippy::cast_possible_truncation,
    reason = "The workload uses bounded sizes and low bits for sample data."
)]
//! One file, hot in three caches in this process: an unshared one, and a shared one's owner and
//! its client, built on the owner's file (plus a disk-resident shared owner served to its client).
//! Warm fixtures remove the source file. The cold client reads each source block once.

use std::cell::Cell;
use std::io::Write;
use std::path::Path as FsPath;
use std::path::PathBuf;
use std::sync::Arc;

use bytes::Bytes;
use divan::Bencher;
use object_store::ObjectStore;
use object_store::ObjectStoreExt;
use object_store::memory::InMemory;
use object_store::path::Path;
use pollster::block_on;
use t4::__internal::policy::Admit;
use t4::__internal::policy::FixedPlacementPolicy;
use t4::CacheBuilder;
use t4::FileHandle;
use t4::T4Caching;
use t4_bench::fixture_pool::FixturePool;
use t4_bench::fixture_pool::RoundLifecycle;
use t4_bench::sparse_ranges::SparseGap;
use t4_bench::synthetic_objects::SyntheticObjects;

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

const BLOCK_BYTES: u64 = 1 << 20;
const READ_BYTES: [u64; 2] = [4 << 10, BLOCK_BYTES];
/// Unshared and owner reads use 16 fixtures for eight rounds each to vary cache placement.
const HOT_RAM_FIXTURES: usize = 16;
const HOT_RAM_CAPACITY_BYTES: u64 = 16 << 20;
const HOT_RAM_SAMPLE_COUNT: u32 = (HOT_RAM_FIXTURES * 8) as u32;
const HOT_RAM_SAMPLE_SIZE: u32 = 64;
/// Each reader thread alternates between two client spans while `Ended` is in flight:
/// single-thread `client_reads_hot` touches `5 × (1 + 2) = 15 MiB`, and four-thread
/// `client_reads_hot_contended` touches `3 × (1 + 8) = 27 MiB` (below the 36 MiB Graviton4 SLC).
const CLIENT_HOT_FIXTURES: usize = 5;
const CLIENT_HOT_ROUNDS_PER_FIXTURE: usize = 20;
const CLIENT_HOT_SAMPLE_COUNT: u32 = (CLIENT_HOT_FIXTURES * CLIENT_HOT_ROUNDS_PER_FIXTURE) as u32;
const CLIENT_HOT_SAMPLE_SIZE: u32 = 16;
const CLIENT_CONTENDED_THREADS: usize = 4;
const CLIENT_WARMED_SPANS: usize = 2 * CLIENT_CONTENDED_THREADS;
const CLIENT_CONTENDED_FIXTURES: usize = 3;
const CLIENT_CONTENDED_ROUNDS_PER_FIXTURE: usize = 8;
const CLIENT_CONTENDED_SAMPLE_COUNT: u32 = (CLIENT_CONTENDED_FIXTURES
    * CLIENT_CONTENDED_ROUNDS_PER_FIXTURE
    * CLIENT_CONTENDED_THREADS) as u32;
const CLIENT_CONTENDED_SAMPLE_SIZE: u32 = 32;
const WARM_DISK_SAMPLE_SIZE: u32 = WARM_DISK_BLOCKS as u32;
const COLD_BLOCKS: u32 = 64;
const COLD_RAM_BLOCKS: u64 = COLD_BLOCKS as u64 + 16;

struct BenchCache;

impl BenchCache {
    /// Uses `T4_BENCH_DISK_DIR` when provided by `run-suite.py` so disk-tier shared benchmarks
    /// measure real local NVMe instead of `/tmp`, falling back to `tempfile::tempdir()`.
    fn create() -> tempfile::TempDir {
        if let Some(root) = std::env::var_os("T4_BENCH_DISK_DIR") {
            return tempfile::tempdir_in(root).unwrap();
        }
        tempfile::tempdir().unwrap()
    }

    fn build(builder: CacheBuilder<T4Caching>) -> T4Caching {
        if std::env::var("T4_BENCH_ALLOW_BUFFERED_IO").as_deref() == Ok("1") {
            eprintln!("Buffered I/O is active. Exclude this run from comparisons.");
            return builder.with_direct_io(false).build().unwrap();
        }
        builder.with_direct_io(true).build().unwrap_or_else(|error| {
            panic!("Cannot open the benchmark cache with direct I/O (O_DIRECT or F_NOCACHE): {error}. For local tests only, set T4_BENCH_ALLOW_BUFFERED_IO=1.")
        })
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
    fn pattern_bytes(len: u64) -> Bytes {
        (0..len).map(|byte| (byte % 251) as u8).collect()
    }

    fn with_payload(data: &Bytes) -> Self {
        let dir = BenchCache::create();
        let store = Arc::new(InMemory::new());
        let path = Path::from("hot");
        block_on(store.put(&path, data.clone().into())).unwrap();
        let meta = block_on(store.head(&path)).unwrap();

        let shared_file = dir.path().join("t4.cache");
        let plain = Self::build_cache(&store, dir.path().join("unshared.cache"), false);
        let owner = Self::build_cache(&store, shared_file.clone(), true);
        let client = Self::build_cache(&store, shared_file, true);
        let unshared = plain.open_listed(meta.clone());
        let through_owner = owner.open_listed(meta.clone());
        block_on(unshared.read(0..FILE_BYTES, None)).unwrap();
        block_on(through_owner.read(0..FILE_BYTES, None)).unwrap();
        block_on(store.delete(&path)).unwrap();
        let through_client = client.open_listed(meta);

        // Each contended reader alternates between two spans before `Ended` arrives, so hold
        // `2 * CLIENT_CONTENDED_THREADS` results alive to pre-fault all eight 1 MiB spans.
        let mut held_client_spans: Vec<Bytes> = Vec::with_capacity(CLIENT_WARMED_SPANS);
        for _ in 0..CLIENT_WARMED_SPANS {
            let bytes = block_on(through_client.read(0..1 << 20, None)).unwrap();
            assert_eq!(bytes.len(), 1 << 20);
            for held in &held_client_spans {
                assert_ne!(bytes.as_ptr(), held.as_ptr());
            }
            held_client_spans.push(bytes);
        }
        drop(held_client_spans);
        // A short round trip lets the owner process the previous EndRead frames.
        Self::read(&through_client, 4 << 10);

        Self {
            through_client,
            unshared,
            through_owner,
            _dir: dir,
            _caches: [plain, owner, client],
        }
    }

    fn build_cache(store: &Arc<InMemory>, cache_file: PathBuf, shared: bool) -> T4Caching {
        let builder = T4Caching::builder(Arc::clone(store) as Arc<dyn ObjectStore>)
            .with_memory_capacity(HOT_RAM_CAPACITY_BYTES)
            .with_disk_file(cache_file, HOT_RAM_CAPACITY_BYTES);
        BenchCache::build(if shared {
            builder.with_multiprocess_sharing()
        } else {
            builder
        })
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

impl RoundLifecycle for WarmDiskFile {}

impl WarmDiskFile {
    fn new(data: &Bytes) -> Self {
        let dir = BenchCache::create();
        let store = Arc::new(InMemory::new());
        let path = Path::from("warm-disk");
        block_on(store.put(&path, data.clone().into())).unwrap();
        let meta = block_on(store.head(&path)).unwrap();

        let shared_file = dir.path().join("t4-disk.cache");
        let log_file = dir.path().join("t4-disk.cache.log");
        Self::prewrite_disk_prefix(&shared_file);

        let initial_owner = Self::build_cache(&store, &shared_file, &log_file);
        let warm_handle = initial_owner.open_listed(meta.clone());
        for block in 0..WARM_DISK_BLOCKS {
            let offset = block << 20;
            block_on(warm_handle.read(offset..offset + (1 << 20), None)).unwrap();
        }
        drop(warm_handle);
        block_on(initial_owner.shutdown()).unwrap();
        drop(initial_owner);
        block_on(store.delete(&path)).unwrap();

        let owner = Self::build_cache(&store, &shared_file, &log_file);
        let client = Self::build_cache(&store, &shared_file, &log_file);
        let through_client = client.open_listed(meta);
        let disk = Self {
            through_client,
            next_block: Cell::new(0),
            _dir: dir,
            _caches: [owner, client],
        };
        // Verify every disk block hits cleanly with the backing store deleted before timing begins.
        for _ in 0..WARM_DISK_BLOCKS {
            disk.read(BLOCK_BYTES);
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
        let zeros = vec![0_u8; t4::__internal::PAGE_SIZE + WARM_DISK_BYTES as usize];
        file.write_all(&zeros).unwrap();
        file.sync_all().unwrap();
    }

    fn build_cache(store: &Arc<InMemory>, cache_file: &FsPath, log_file: &FsPath) -> T4Caching {
        BenchCache::build(
            T4Caching::builder(Arc::clone(store) as Arc<dyn ObjectStore>)
                .with_memory_capacity(64 << 20)
                .with_disk_file(cache_file, 64 << 20)
                .with_log_file(log_file)
                .with_placement_policy(|sizes| FixedPlacementPolicy::new(sizes, Admit::Disk))
                .with_multiprocess_sharing(),
        )
    }
}

impl RoundLifecycle for HotFile {}

#[divan::bench(
    args = READ_BYTES,
    sample_count = HOT_RAM_SAMPLE_COUNT,
    sample_size = HOT_RAM_SAMPLE_SIZE,
)]
fn unshared_reads_hot(bencher: Bencher, len: u64) {
    let payload = HotFile::pattern_bytes(FILE_BYTES);
    let pool = FixturePool::pooled(HOT_RAM_FIXTURES, || HotFile::with_payload(&payload));
    bencher
        .with_inputs(|| pool.acquire())
        .bench_local_refs(|lease| HotFile::read(&lease.fixture().unshared, len));
}

#[divan::bench(
    args = READ_BYTES,
    sample_count = HOT_RAM_SAMPLE_COUNT,
    sample_size = HOT_RAM_SAMPLE_SIZE,
)]
fn owner_reads_hot(bencher: Bencher, len: u64) {
    let payload = HotFile::pattern_bytes(FILE_BYTES);
    let pool = FixturePool::pooled(HOT_RAM_FIXTURES, || HotFile::with_payload(&payload));
    bencher
        .with_inputs(|| pool.acquire())
        .bench_local_refs(|lease| HotFile::read(&lease.fixture().through_owner, len));
}

#[divan::bench(
    // Even the 2 MiB read fits inside the 8 MiB prefix that Linux leaves intact.
    args = [4 << 10, BLOCK_BYTES, 2 * BLOCK_BYTES],
    sample_count = CLIENT_HOT_SAMPLE_COUNT,
    sample_size = CLIENT_HOT_SAMPLE_SIZE,
)]
fn client_reads_hot(bencher: Bencher, len: u64) {
    let payload = HotFile::pattern_bytes(FILE_BYTES);
    let pool = FixturePool::pooled(CLIENT_HOT_FIXTURES, || HotFile::with_payload(&payload));
    bencher
        .with_inputs(|| pool.acquire())
        .bench_local_refs(|lease| HotFile::read(&lease.fixture().through_client, len));
}

struct SparseClientFixture {
    client: T4Caching,
    path: Path,
    _owner: T4Caching,
    _dir: tempfile::TempDir,
}

impl SparseClientFixture {
    fn new(payload: &Bytes, gap: SparseGap) -> Self {
        let dir = BenchCache::create();
        let store = Arc::new(InMemory::new());
        let path = Path::from("sparse");
        block_on(store.put(&path, payload.clone().into())).unwrap();
        let file = dir.path().join("sparse.cache");
        let owner = HotFile::build_cache(&store, file.clone(), true);
        let client = HotFile::build_cache(&store, file, true);
        block_on(owner.get_range(&path, 0..SparseGap::SPAN_BYTES)).unwrap();
        block_on(client.head(&path)).unwrap();
        block_on(store.delete(&path)).unwrap();
        let ranges = gap.ranges(0);
        let pages = block_on(client.get_ranges(&path, &ranges)).unwrap();
        gap.check_pages(payload, &pages);
        Self {
            client,
            path,
            _owner: owner,
            _dir: dir,
        }
    }

    fn read(&self, ranges: &[std::ops::Range<u64>]) {
        divan::black_box(block_on(self.client.get_ranges(&self.path, ranges)).unwrap());
    }
}

impl RoundLifecycle for SparseClientFixture {}

/// The client requests eight pages from a hot owner on either side of the gap threshold.
#[divan::bench(
    args = SparseGap::BOTH,
    sample_count = CLIENT_HOT_SAMPLE_COUNT,
    sample_size = CLIENT_HOT_SAMPLE_SIZE,
)]
fn client_get_ranges_hot(bencher: Bencher, gap: SparseGap) {
    let payload = HotFile::pattern_bytes(SparseGap::SPAN_BYTES);
    let ranges = gap.ranges(0);
    let pool = FixturePool::pooled(CLIENT_HOT_FIXTURES, || {
        SparseClientFixture::new(&payload, gap)
    });
    bencher
        .with_inputs(|| pool.acquire())
        .bench_local_refs(|lease| lease.fixture().read(&ranges));
}

#[divan::bench(
    threads = [CLIENT_CONTENDED_THREADS],
    args = READ_BYTES,
    sample_count = CLIENT_CONTENDED_SAMPLE_COUNT,
    sample_size = CLIENT_CONTENDED_SAMPLE_SIZE,
)]
fn client_reads_hot_contended(bencher: Bencher, len: u64) {
    let payload = HotFile::pattern_bytes(FILE_BYTES);
    let pool = FixturePool::pooled(CLIENT_CONTENDED_FIXTURES, || {
        HotFile::with_payload(&payload)
    });
    bencher
        .with_inputs(|| pool.acquire())
        .bench_refs(|lease| HotFile::read(&lease.fixture().through_client, len));
}

#[divan::bench(args = READ_BYTES, sample_size = WARM_DISK_SAMPLE_SIZE)]
fn client_reads_warm_disk(bencher: Bencher, len: u64) {
    let payload = HotFile::pattern_bytes(WARM_DISK_BYTES);
    let pool = FixturePool::pooled(4, || WarmDiskFile::new(&payload));
    bencher
        .with_inputs(|| pool.acquire())
        .bench_local_refs(|lease| lease.fixture().read(len));
}

/// A fresh block forces a client GET and `LandStaged` on the owner.
#[divan::bench(sample_count = COLD_BLOCKS, sample_size = 1)]
fn client_reads_cold_staged(bencher: Bencher) {
    let dir = BenchCache::create();
    let path = Path::from("cold");
    let scratch = Path::from("scratch");
    let capacity = COLD_RAM_BLOCKS * BLOCK_BYTES;
    let store = Arc::new(SyntheticObjects::new([
        (path.clone(), 16 << 30),
        (scratch.clone(), capacity),
    ]));
    let meta = block_on(store.head(&path)).unwrap();
    let file = dir.path().join("cold.cache");
    // Only the client has the source. Keep the full sample in RAM to exclude disk spills.
    let shared = |source: Arc<dyn ObjectStore>| {
        BenchCache::build(
            T4Caching::builder(source)
                .with_memory_capacity(capacity)
                .with_disk_file(&file, HOT_RAM_CAPACITY_BYTES)
                .with_multiprocess_sharing(),
        )
    };
    let owner = shared(Arc::new(InMemory::new()));
    let client = shared(Arc::<SyntheticObjects>::clone(&store));

    // The scratch reads touch every chunk of the owner pool. Two live outputs
    // force distinct spans for output and staging. Linux retains each 1 MiB span.
    let setup = client.open_listed(block_on(store.head(&scratch)).unwrap());
    let mut held = Vec::new();
    for block in 0..COLD_RAM_BLOCKS {
        let start = block * BLOCK_BYTES;
        let bytes = block_on(setup.read(start..start + BLOCK_BYTES, None)).unwrap();
        if block < 2 {
            held.push(bytes);
        }
    }
    drop(held);
    let resident = owner.open_listed(setup.meta().clone());
    for block in 0..COLD_RAM_BLOCKS {
        let start = block * BLOCK_BYTES;
        assert!(resident.try_read_memory(start..start + 1).is_some());
    }
    // A write through the owner retires all scratch chunks without a pool remap.
    block_on(owner.put(&scratch, Bytes::new().into())).unwrap();
    assert_eq!(block_on(owner.known_size(&scratch)), None);

    let handle = client.open_listed(meta.clone());
    // Keep the timed reads within the first 64 MiB of zero-copy synthetic data.
    let warmup = u64::from(COLD_BLOCKS) * BLOCK_BYTES;
    block_on(handle.read(warmup..warmup + BLOCK_BYTES, None)).unwrap();
    let next = Cell::new(0);
    bencher
        .with_inputs(|| {
            let start = next.get();
            assert!(start < warmup, "the sample exceeds the cold block count");
            next.set(start + BLOCK_BYTES);
            start..start + BLOCK_BYTES
        })
        .bench_local_refs(|range| {
            let bytes = block_on(handle.read(range.clone(), None)).unwrap();
            assert_eq!(bytes.len() as u64, BLOCK_BYTES);
            divan::black_box(bytes);
        });
    let resident = owner.open_listed(meta);
    for start in (0..next.get())
        .step_by(BLOCK_BYTES as usize)
        .chain([warmup])
    {
        let range = start..start + BLOCK_BYTES;
        let landed = resident.try_read_memory(range.clone()).unwrap();
        assert!(store.matches_range(&path, range, &landed, true));
    }
}

/// Retain seven eighths of the 1 GiB client region. Each new output must detach
/// so the next read can reuse the transport reserve.
#[divan::bench(sample_count = 64, sample_size = 4)]
fn client_reads_hot_retained(bencher: Bencher) {
    let payload = HotFile::pattern_bytes(FILE_BYTES);
    let hot = HotFile::with_payload(&payload);
    let client = &hot.through_client;
    const RETAINED_BYTES: u64 = (1 << 30) * 7 / 8;
    let held: Vec<_> = (0..RETAINED_BYTES / FILE_BYTES)
        .map(|_| block_on(client.read(0..FILE_BYTES, None)).unwrap())
        .collect();
    bencher.bench_local(|| HotFile::read(client, BLOCK_BYTES));
    for bytes in held {
        assert_eq!(bytes, payload);
    }
}
