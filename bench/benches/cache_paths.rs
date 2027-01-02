#![expect(
    clippy::expect_used,
    clippy::unwrap_used,
    reason = "The benchmark must stop if a fixture or measurement fails."
)]
#![expect(
    clippy::cast_possible_truncation,
    reason = "The workload uses bounded sizes and low bits for sample data."
)]
//! Hot RAM paths (`FileHandle::read`, `FileHandle::try_read_memory`, `RemoteFile`,
//! `T4Caching` `ObjectStore::get_range`, `CallerPins` copy fallback, and multi-thread hot-block
//! contention) and cold point-read bypass (`Admit::Bypass` vs `Admit::Discard`) measured with
//! divan.

use std::cell::Cell;
use std::collections::HashMap;
use std::ops::Range;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::OnceLock;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::thread::ThreadId;

use async_trait::async_trait;
use bytes::Bytes;
use chrono::DateTime;
use chrono::Utc;
use divan::Bencher;
use divan::counter::BytesCount;
use futures_util::future::ready;
use futures_util::stream::BoxStream;
use futures_util::stream::StreamExt;
use futures_util::stream::{self};
use object_store::CopyOptions;
use object_store::GetOptions;
use object_store::GetResult;
use object_store::GetResultPayload;
use object_store::ListResult;
use object_store::MultipartUpload;
use object_store::ObjectMeta;
use object_store::ObjectStore;
use object_store::ObjectStoreExt;
use object_store::PutMultipartOptions;
use object_store::PutOptions;
use object_store::PutPayload;
use object_store::PutResult;
use object_store::memory::InMemory;
use object_store::path::Path;
use pollster::block_on;
use t4::__internal::PAGE_SIZE_U64;
use t4::__internal::policy::Admit;
use t4::__internal::policy::BlockKey;
use t4::__internal::policy::BlockRead;
use t4::__internal::policy::ChunkId;
use t4::__internal::policy::ClockPolicy;
use t4::__internal::policy::DiskHit;
use t4::__internal::policy::FixedPlacementPolicy;
use t4::__internal::policy::MemoryVictim;
use t4::__internal::policy::PlacementPolicy;
use t4::__internal::policy::Tier;
use t4::FileHandle;
use t4::RemoteByteStream;
use t4::RemoteCache;
use t4::RemoteFile;
use t4::RemoteResult;
use t4::RemoteStorage;
use t4::T4Caching;
use t4_bench::fixture_pool::FixturePool;
use t4_bench::fixture_pool::RoundLifecycle;
use t4_bench::request_cost::CountedStore;
use t4_bench::request_cost::RequestCounter;
use t4_bench::sparse_ranges::SparseGap;
use t4_bench::synthetic_objects::SyntheticObjects;

#[cfg(feature = "mimalloc")]
#[global_allocator]
static ALLOCATOR: mimalloc::MiMalloc = mimalloc::MiMalloc;

fn main() {
    divan::main();
}

const BLOCK_BYTES: u64 = 1 << 20;
const FILE_BYTES: u64 = 4 << 20;
const COLD_FILE_BYTES: u64 = 16 << 30;
const UNALIGNED_OFFSET: u64 = 137;

const COLD_POINT_SIZES: [u64; 2] = [4 << 10, 64 << 10];
const REMOTE_TRY_READ_SIZES: [u64; 3] = [64, 4 << 10, 1 << 20];
const SINGLE_BLOCK_READ_SIZES: [u64; 2] = [4 << 10, 1 << 20];
const WARM_POOL_FIXTURES: usize = 32;
const WARM_POOL_ROUNDS_PER_FIXTURE: usize = 4;
const WARM_POOL_SAMPLE_COUNT: u32 = (WARM_POOL_FIXTURES * WARM_POOL_ROUNDS_PER_FIXTURE) as u32;
const WARM_FIXTURE_CAPACITY_BYTES: u64 = 8 << 20;
const COPY_POOL_FIXTURES: usize = 16;
const COPY_POOL_ROUNDS_PER_FIXTURE: usize = 8;
const COPY_POOL_SAMPLE_COUNT: u32 = (COPY_POOL_FIXTURES * COPY_POOL_ROUNDS_PER_FIXTURE) as u32;
const POOLED_FIXTURE_CAPACITY_BYTES: u64 = 16 << 20;
const SINGLE_BLOCK_SAMPLE_SIZE: u32 = 64;
const COLD_POINT_SAMPLE_SIZE: u32 = 8;
const MULTI_BLOCK_COPY_FIXTURES: usize = 8;
const MULTI_BLOCK_COPY_ROUNDS_PER_FIXTURE: usize = 16;
const MULTI_BLOCK_COPY_SAMPLE_COUNT: u32 =
    (MULTI_BLOCK_COPY_FIXTURES * MULTI_BLOCK_COPY_ROUNDS_PER_FIXTURE) as u32;
const MULTI_BLOCK_COPY_SAMPLE_SIZE: u32 = 1;
const TRY_READ_MISS_SAMPLE_SIZE: u32 = 128;
const PINS_EXHAUSTED_FIXTURES: usize = 32;
const PINS_EXHAUSTED_ROUNDS_PER_FIXTURE: usize = 4;
const PINS_EXHAUSTED_SAMPLE_COUNT: u32 =
    (PINS_EXHAUSTED_FIXTURES * PINS_EXHAUSTED_ROUNDS_PER_FIXTURE) as u32;
const CONTENDED_FIXTURES: usize = 32;
const CONTENDED_FIXTURE_CAPACITY_BYTES: u64 = 8 << 20;
const CONTENDED_MAX_THREADS: usize = 16;
const CONTENDED_ROUNDS_PER_FIXTURE: usize = 1;
const CONTENDED_SAMPLE_SIZE: u32 = 1024;
const CONTENDED_SAMPLE_COUNT: u32 =
    (CONTENDED_FIXTURES * CONTENDED_ROUNDS_PER_FIXTURE * CONTENDED_MAX_THREADS) as u32;
// Match `CONTENDED_FIXTURES` (32 independent placements) so 16-thread shared `PathTable`
// `BBTreeMap` leaf-latch contention averages across 32 CMN-700 `HN-F` home-node slices on
// Graviton4 rather than 8 (halving placement sampling error from ~4.1% SD at 8 fixtures).
const DISTINCT_FIXTURES: usize = CONTENDED_FIXTURES;
const DISTINCT_BLOCKS: u64 = CONTENDED_MAX_THREADS as u64;
const DISTINCT_SAMPLE_COUNT: u32 = (DISTINCT_FIXTURES * CONTENDED_MAX_THREADS) as u32;
const KNOWN_FILES_POPULATION: usize = 64_536;
const KNOWN_FILES_TRACKED_CAP: usize = 65_536;
const KNOWN_FILES_OBJECT_BYTES: u64 = 64;
const KNOWN_FILES_STRIDE: usize = 7_919;

struct WarmFixture {
    _dir: tempfile::TempDir,
    cache: T4Caching,
    hot_path: Path,
    hot: FileHandle,
    cold: FileHandle,
}

impl WarmFixture {
    fn with_capacity_and_payload(capacity_bytes: u64, data: &Bytes) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let store = Arc::new(InMemory::new());
        let hot_path = Path::from("hot");
        let cold_path = Path::from("cold");
        block_on(store.put(&hot_path, data.clone().into())).unwrap();
        block_on(store.put(&cold_path, data.clone().into())).unwrap();
        let hot_meta = block_on(store.head(&hot_path)).unwrap();
        let cold_meta = block_on(store.head(&cold_path)).unwrap();

        let cache = T4Caching::builder(Arc::clone(&store) as Arc<dyn ObjectStore>)
            .with_memory_capacity(capacity_bytes)
            .with_disk_file(dir.path().join("t4.cache"), capacity_bytes)
            .build()
            .unwrap();
        let hot = cache.open_listed(hot_meta);
        block_on(hot.read(0..data.len() as u64, None)).unwrap();
        // Remove the hot file from the backing store so any unexpected cache miss fails.
        block_on(store.delete(&hot_path)).unwrap();
        let cold = cache.open_listed(cold_meta);
        Self {
            _dir: dir,
            cache,
            hot_path,
            hot,
            cold,
        }
    }

    fn pattern_bytes(len: u64) -> Bytes {
        (0..len).map(|byte| (byte % 251) as u8).collect()
    }

    #[inline]
    fn offset_for(len: u64) -> u64 {
        if len == BLOCK_BYTES {
            0
        } else {
            UNALIGNED_OFFSET
        }
    }

    #[inline]
    fn assert_aligned(bytes: &Bytes, offset: u64, len: u64) {
        assert_eq!(bytes.len() as u64, len);
        assert_eq!(
            bytes.as_ptr() as u64 % PAGE_SIZE_U64,
            offset % PAGE_SIZE_U64
        );
    }

    #[inline]
    fn read_hot(&self, len: u64) {
        let offset = Self::offset_for(len);
        let bytes = block_on(self.hot.read(offset..offset + len, None)).unwrap();
        Self::assert_aligned(&bytes, offset, len);
        divan::black_box(bytes);
    }

    #[inline]
    fn try_read_hot(&self, len: u64) {
        let offset = Self::offset_for(len);
        let bytes = self.hot.try_read_memory(offset..offset + len).unwrap();
        Self::assert_aligned(&bytes, offset, len);
        divan::black_box(bytes);
    }

    #[inline]
    fn try_read_cold(&self) {
        let hit = self
            .cold
            .try_read_memory(UNALIGNED_OFFSET..UNALIGNED_OFFSET + 4096);
        assert!(hit.is_none());
        divan::black_box(hit);
    }

    #[inline]
    fn get_range_hot(&self, len: u64) {
        let offset = Self::offset_for(len);
        let bytes = block_on(self.cache.get_range(&self.hot_path, offset..offset + len)).unwrap();
        Self::assert_aligned(&bytes, offset, len);
        divan::black_box(bytes);
    }

    #[inline]
    fn get_ranges_hot(&self) {
        let ranges = [
            UNALIGNED_OFFSET..UNALIGNED_OFFSET + (4 << 10),
            (16 << 10)..(20 << 10),
            (2 * BLOCK_BYTES + UNALIGNED_OFFSET)..(2 * BLOCK_BYTES + UNALIGNED_OFFSET + (4 << 10)),
            (2 * BLOCK_BYTES + (16 << 10))..(2 * BLOCK_BYTES + (20 << 10)),
        ];
        let slices = block_on(ObjectStore::get_ranges(
            &self.cache,
            &self.hot_path,
            &ranges,
        ))
        .unwrap();
        assert_eq!(slices.len(), ranges.len());
        for (bytes, range) in slices.iter().zip(&ranges) {
            Self::assert_aligned(bytes, range.start, range.end - range.start);
        }
        divan::black_box(slices);
    }
}

struct StaticRemoteStorage {
    data: Bytes,
    sealed: AtomicBool,
    gets: AtomicUsize,
    post_seal_gets: AtomicUsize,
}

impl StaticRemoteStorage {
    fn new(data: Bytes) -> Self {
        Self {
            data,
            sealed: AtomicBool::new(false),
            gets: AtomicUsize::new(0),
            post_seal_gets: AtomicUsize::new(0),
        }
    }

    fn seal(&self) {
        self.sealed.store(true, Ordering::Release);
    }

    fn get_count(&self) -> usize {
        self.gets.load(Ordering::Acquire)
    }

    fn post_seal_gets(&self) -> usize {
        self.post_seal_gets.load(Ordering::Acquire)
    }
}

#[async_trait]
impl RemoteStorage for StaticRemoteStorage {
    async fn get(
        &self,
        _path: &str,
        _version: Option<&str>,
        range: Range<u64>,
    ) -> RemoteResult<RemoteByteStream> {
        self.gets.fetch_add(1, Ordering::Relaxed);
        if self.sealed.load(Ordering::Acquire) {
            self.post_seal_gets.fetch_add(1, Ordering::Relaxed);
            return Err("unexpected backing-store GET after warmup".into());
        }
        let slice = self.data.slice(range.start as usize..range.end as usize);
        Ok(Box::pin(stream::iter([Ok(slice)])))
    }
}

struct RemoteWarmFixture {
    _dir: tempfile::TempDir,
    _cache: RemoteCache,
    storage: Arc<StaticRemoteStorage>,
    versioned: RemoteFile,
    immutable: RemoteFile,
}

impl RemoteWarmFixture {
    fn with_payload(payload: &Bytes) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let storage = Arc::new(StaticRemoteStorage::new(payload.clone()));
        // Both `versioned` (4 MiB) and `immutable` (4 MiB) stay resident concurrently (8 MiB), so
        // 16 MiB keeps 50% memory-pool headroom across all 32 pooled fixtures.
        let cache = RemoteCache::builder(Arc::clone(&storage) as Arc<dyn RemoteStorage>)
            .with_memory_capacity(POOLED_FIXTURE_CAPACITY_BYTES)
            .with_disk_file(dir.path().join("t4.cache"), POOLED_FIXTURE_CAPACITY_BYTES)
            .build()
            .unwrap();
        let versioned = cache.open("hot", "v1", FILE_BYTES);
        let immutable = cache.open("hot", t4::ObjectVersion::Immutable, FILE_BYTES);
        block_on(versioned.read(0..FILE_BYTES, None)).unwrap();
        block_on(immutable.read(0..FILE_BYTES, None)).unwrap();
        assert!(
            storage.get_count() >= 2,
            "warmup must populate both versioned and immutable keys from backing storage"
        );
        // Seal backing storage so any unexpected cache miss after warmup fails immediately.
        storage.seal();
        Self {
            _dir: dir,
            _cache: cache,
            storage,
            versioned,
            immutable,
        }
    }

    fn try_read_versioned(&self, len: u64) {
        Self::try_read_file(&self.versioned, len);
    }

    fn try_read_immutable(&self, len: u64) {
        Self::try_read_file(&self.immutable, len);
    }

    fn read_versioned(&self, len: u64) {
        Self::read_file(&self.versioned, len);
    }

    fn read_immutable(&self, len: u64) {
        Self::read_file(&self.immutable, len);
    }

    fn try_read_file(file: &RemoteFile, len: u64) {
        let offset = WarmFixture::offset_for(len);
        let bytes = file.try_read_memory(offset..offset + len).unwrap();
        WarmFixture::assert_aligned(&bytes, offset, len);
        divan::black_box(bytes);
    }

    fn read_file(file: &RemoteFile, len: u64) {
        let offset = WarmFixture::offset_for(len);
        let bytes = block_on(file.read(offset..offset + len, None)).unwrap();
        WarmFixture::assert_aligned(&bytes, offset, len);
        divan::black_box(bytes);
    }
}

impl Drop for RemoteWarmFixture {
    fn drop(&mut self) {
        assert_eq!(
            self.storage.post_seal_gets(),
            0,
            "backing store must not be hit after warmup"
        );
    }
}

/// Exhausts the `CallerPins` budget on a 4-chunk (4 MiB) memory pool by holding zero-copy `Bytes`
/// on 3 distinct chunks, forcing single-block reads of the 4th resident chunk onto the
/// `ReadOutput` page-aligned copy fallback.
///
/// Each pooled fixture keeps its own pre-faulted `ReadOutput` buffer parked across idle rounds and
/// releases it to `mimalloc`'s thread-local LIFO cache only while its round is active, so all 32
/// rounds rotate across 32 distinct `(source_chunk, dest_buffer)` physical-page pairings while
/// preserving single-buffer L2 reuse within each round's timed loop.
struct PinsExhaustedFixture {
    _pins: [Bytes; 3],
    hot: FileHandle,
    len: u64,
    parked_output: Mutex<Option<Bytes>>,
    _cache: T4Caching,
}

impl PinsExhaustedFixture {
    const UNPINNED_BLOCK_START: u64 = 3 * BLOCK_BYTES;

    fn new(len: u64, data: &Bytes) -> Self {
        let store = Arc::new(InMemory::new());
        let hot_path = Path::from("hot");
        block_on(store.put(&hot_path, data.clone().into())).unwrap();
        let hot_meta = block_on(store.head(&hot_path)).unwrap();

        let cache = T4Caching::builder(Arc::clone(&store) as Arc<dyn ObjectStore>)
            .with_memory_capacity(FILE_BYTES)
            .build()
            .unwrap();
        let hot = cache.open_listed(hot_meta);
        block_on(hot.read(0..FILE_BYTES, None)).unwrap();
        // Remove the file from the backing store so any eviction or miss fails immediately.
        block_on(store.delete(&hot_path)).unwrap();

        let pins = [
            hot.try_read_memory(0..64).unwrap(),
            hot.try_read_memory(BLOCK_BYTES..BLOCK_BYTES + 64).unwrap(),
            hot.try_read_memory(2 * BLOCK_BYTES..2 * BLOCK_BYTES + 64)
                .unwrap(),
        ];

        // Confirm all 3 held chunks remain zero-copy pinned and the 4th falls back to copying
        // on both `try_read_memory` and `FileHandle::read`.
        for (block_idx, held) in pins.iter().enumerate() {
            let start = block_idx as u64 * BLOCK_BYTES;
            let same_pin = hot.try_read_memory(start..start + 64).unwrap();
            assert_eq!(same_pin.as_ptr(), held.as_ptr());
        }
        let probe_range = Self::UNPINNED_BLOCK_START..Self::UNPINNED_BLOCK_START + 64;
        let copy_a = hot.try_read_memory(probe_range.clone()).unwrap();
        let copy_b = block_on(hot.read(probe_range.clone(), None)).unwrap();
        let copy_c = block_on(hot.read(probe_range, None)).unwrap();
        assert_ne!(
            copy_a.as_ptr(),
            copy_b.as_ptr(),
            "4th chunk must take the ReadOutput copy fallback when CallerPins is exhausted"
        );
        assert_ne!(
            copy_b.as_ptr(),
            copy_c.as_ptr(),
            "async FileHandle::read on 4th chunk must allocate fresh ReadOutput copies"
        );
        drop((copy_a, copy_b, copy_c));

        let fixture = Self {
            _pins: pins,
            hot,
            len,
            parked_output: Mutex::new(None),
            _cache: cache,
        };
        let initial_output = fixture.read_unpinned_bytes(len);
        *fixture.parked_output.lock().unwrap() = Some(initial_output);
        fixture
    }

    #[inline]
    fn read_unpinned_bytes(&self, len: u64) -> Bytes {
        let offset = Self::UNPINNED_BLOCK_START + WarmFixture::offset_for(len);
        let bytes = block_on(self.hot.read(offset..offset + len, None)).unwrap();
        WarmFixture::assert_aligned(&bytes, offset, len);
        bytes
    }

    fn read_unpinned_block(&self, len: u64) {
        divan::black_box(self.read_unpinned_bytes(len));
    }
}

struct ColdFixture {
    _dir: tempfile::TempDir,
    _cache: T4Caching,
    file: FileHandle,
}

impl ColdFixture {
    fn pool(admit: Admit) -> FixturePool<Self> {
        let path = Path::from("cold.vortex");
        let store = Arc::new(SyntheticObjects::new([(path.clone(), COLD_FILE_BYTES)]));
        let meta = block_on(store.head(&path)).unwrap();
        FixturePool::pooled(COPY_POOL_FIXTURES, move || {
            Self::with_objects(&store, meta.clone(), admit, WARM_FIXTURE_CAPACITY_BYTES)
        })
    }

    fn with_objects(
        store: &Arc<SyntheticObjects>,
        meta: ObjectMeta,
        admit: Admit,
        capacity_bytes: u64,
    ) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let cache = T4Caching::builder(Arc::clone(store) as Arc<dyn ObjectStore>)
            .with_memory_capacity(capacity_bytes)
            .with_disk_file(dir.path().join("t4.cache"), capacity_bytes)
            .with_placement_policy(move |sizes| FixedPlacementPolicy::new(sizes, admit))
            .build()
            .unwrap();
        let fixture = Self {
            _dir: dir,
            file: cache.open_listed(meta),
            _cache: cache,
        };
        // Both policies leave the block cold. Pay for first use of the index and pages here.
        fixture.read(64 << 10);
        assert!(fixture.file.try_read_memory(0..4096).is_none());
        fixture
    }

    fn read(&self, len: u64) {
        let bytes = block_on(
            self.file
                .read(UNALIGNED_OFFSET..UNALIGNED_OFFSET + len, None),
        )
        .unwrap();
        WarmFixture::assert_aligned(&bytes, UNALIGNED_OFFSET, len);
        divan::black_box(bytes);
    }
}

// Single-block reads use 32 fixtures to vary page alignment and Graviton4 home nodes.
// Each sample includes 64 reads so that a first-page fault cannot set the sample size to one.
//
// Both 2 MiB copy benchmarks rotate through eight fixtures for 16 rounds each.
// One copy per sample keeps the active data near 18 MiB, half of the 36 MiB Graviton4 SLC.
// The smoke test overrides both sample sizes.
mod warm_ram_read {
    use super::*;

    fn run_pooled(bencher: Bencher, fixtures: usize, capacity_bytes: u64, len: u64) {
        let payload = WarmFixture::pattern_bytes(FILE_BYTES);
        let pool = FixturePool::pooled(fixtures, || {
            WarmFixture::with_capacity_and_payload(capacity_bytes, &payload)
        });
        bencher
            .counter(BytesCount::new(len))
            .with_inputs(|| pool.acquire())
            .bench_local_refs(|lease| lease.fixture().read_hot(len));
    }

    #[divan::bench(
        name = "4096",
        sample_count = WARM_POOL_SAMPLE_COUNT,
        sample_size = SINGLE_BLOCK_SAMPLE_SIZE,
    )]
    fn zero_copy_4k(bencher: Bencher) {
        run_pooled(
            bencher,
            WARM_POOL_FIXTURES,
            WARM_FIXTURE_CAPACITY_BYTES,
            4 << 10,
        );
    }

    #[divan::bench(
        name = "65536",
        sample_count = WARM_POOL_SAMPLE_COUNT,
        sample_size = SINGLE_BLOCK_SAMPLE_SIZE,
    )]
    fn zero_copy_64k(bencher: Bencher) {
        run_pooled(
            bencher,
            WARM_POOL_FIXTURES,
            WARM_FIXTURE_CAPACITY_BYTES,
            64 << 10,
        );
    }

    #[divan::bench(
        name = "1048576",
        sample_count = WARM_POOL_SAMPLE_COUNT,
        sample_size = SINGLE_BLOCK_SAMPLE_SIZE,
    )]
    fn zero_copy_1m(bencher: Bencher) {
        run_pooled(
            bencher,
            WARM_POOL_FIXTURES,
            WARM_FIXTURE_CAPACITY_BYTES,
            1 << 20,
        );
    }

    #[divan::bench(
        name = "2097152",
        sample_count = MULTI_BLOCK_COPY_SAMPLE_COUNT,
        sample_size = MULTI_BLOCK_COPY_SAMPLE_SIZE,
    )]
    fn multi_block_copy_2m(bencher: Bencher) {
        run_pooled(
            bencher,
            MULTI_BLOCK_COPY_FIXTURES,
            POOLED_FIXTURE_CAPACITY_BYTES,
            2 << 20,
        );
    }
}

mod try_read_memory_hit {
    use super::*;

    fn run_pooled(bencher: Bencher, fixtures: usize, capacity_bytes: u64, len: u64) {
        let payload = WarmFixture::pattern_bytes(FILE_BYTES);
        let pool = FixturePool::pooled(fixtures, || {
            WarmFixture::with_capacity_and_payload(capacity_bytes, &payload)
        });
        bencher
            .counter(BytesCount::new(len))
            .with_inputs(|| pool.acquire())
            .bench_local_refs(|lease| lease.fixture().try_read_hot(len));
    }

    #[divan::bench(
        name = "64",
        sample_count = WARM_POOL_SAMPLE_COUNT,
        sample_size = SINGLE_BLOCK_SAMPLE_SIZE,
    )]
    fn zero_copy_64b(bencher: Bencher) {
        run_pooled(bencher, WARM_POOL_FIXTURES, WARM_FIXTURE_CAPACITY_BYTES, 64);
    }

    #[divan::bench(
        name = "4096",
        sample_count = WARM_POOL_SAMPLE_COUNT,
        sample_size = SINGLE_BLOCK_SAMPLE_SIZE,
    )]
    fn zero_copy_4k(bencher: Bencher) {
        run_pooled(
            bencher,
            WARM_POOL_FIXTURES,
            WARM_FIXTURE_CAPACITY_BYTES,
            4 << 10,
        );
    }

    #[divan::bench(
        name = "1048576",
        sample_count = WARM_POOL_SAMPLE_COUNT,
        sample_size = SINGLE_BLOCK_SAMPLE_SIZE,
    )]
    fn zero_copy_1m(bencher: Bencher) {
        run_pooled(
            bencher,
            WARM_POOL_FIXTURES,
            WARM_FIXTURE_CAPACITY_BYTES,
            1 << 20,
        );
    }

    #[divan::bench(
        name = "2097152",
        sample_count = MULTI_BLOCK_COPY_SAMPLE_COUNT,
        sample_size = MULTI_BLOCK_COPY_SAMPLE_SIZE,
    )]
    fn multi_block_copy_2m(bencher: Bencher) {
        run_pooled(
            bencher,
            MULTI_BLOCK_COPY_FIXTURES,
            POOLED_FIXTURE_CAPACITY_BYTES,
            2 << 20,
        );
    }
}

#[divan::bench(
    sample_count = WARM_POOL_SAMPLE_COUNT,
    sample_size = TRY_READ_MISS_SAMPLE_SIZE,
)]
fn try_read_memory_miss(bencher: Bencher) {
    let payload = WarmFixture::pattern_bytes(FILE_BYTES);
    let pool = FixturePool::pooled(WARM_POOL_FIXTURES, || {
        WarmFixture::with_capacity_and_payload(WARM_FIXTURE_CAPACITY_BYTES, &payload)
    });
    bencher
        .with_inputs(|| pool.acquire())
        .bench_local_refs(|lease| lease.fixture().try_read_cold());
}

#[divan::bench(
    args = COLD_POINT_SIZES,
    sample_count = COPY_POOL_SAMPLE_COUNT,
    sample_size = COLD_POINT_SAMPLE_SIZE,
)]
fn cold_point_read_bypass(bencher: Bencher, len: u64) {
    let pool = ColdFixture::pool(Admit::Bypass);
    bencher
        .counter(BytesCount::new(len))
        .with_inputs(|| pool.acquire())
        .bench_local_refs(|lease| lease.fixture().read(len));
}

#[divan::bench(
    args = COLD_POINT_SIZES,
    sample_count = COPY_POOL_SAMPLE_COUNT,
    sample_size = COLD_POINT_SAMPLE_SIZE,
)]
fn cold_point_read_discard(bencher: Bencher, len: u64) {
    let pool = ColdFixture::pool(Admit::Discard);
    bencher
        .counter(BytesCount::new(len))
        .with_inputs(|| pool.acquire())
        .bench_local_refs(|lease| lease.fixture().read(len));
}

#[divan::bench(
    args = REMOTE_TRY_READ_SIZES,
    sample_count = WARM_POOL_SAMPLE_COUNT,
    sample_size = SINGLE_BLOCK_SAMPLE_SIZE,
)]
fn remote_try_read_memory_hit(bencher: Bencher, len: u64) {
    let payload = WarmFixture::pattern_bytes(FILE_BYTES);
    let pool = FixturePool::pooled(WARM_POOL_FIXTURES, || {
        RemoteWarmFixture::with_payload(&payload)
    });
    bencher
        .counter(BytesCount::new(len))
        .with_inputs(|| pool.acquire())
        .bench_local_refs(|lease| lease.fixture().try_read_versioned(len));
}

#[divan::bench(
    args = REMOTE_TRY_READ_SIZES,
    sample_count = WARM_POOL_SAMPLE_COUNT,
    sample_size = SINGLE_BLOCK_SAMPLE_SIZE,
)]
fn remote_immutable_try_read_memory_hit(bencher: Bencher, len: u64) {
    let payload = WarmFixture::pattern_bytes(FILE_BYTES);
    let pool = FixturePool::pooled(WARM_POOL_FIXTURES, || {
        RemoteWarmFixture::with_payload(&payload)
    });
    bencher
        .counter(BytesCount::new(len))
        .with_inputs(|| pool.acquire())
        .bench_local_refs(|lease| lease.fixture().try_read_immutable(len));
}

#[divan::bench(
    args = SINGLE_BLOCK_READ_SIZES,
    sample_count = WARM_POOL_SAMPLE_COUNT,
    sample_size = SINGLE_BLOCK_SAMPLE_SIZE,
)]
fn remote_warm_ram_read(bencher: Bencher, len: u64) {
    let payload = WarmFixture::pattern_bytes(FILE_BYTES);
    let pool = FixturePool::pooled(WARM_POOL_FIXTURES, || {
        RemoteWarmFixture::with_payload(&payload)
    });
    bencher
        .counter(BytesCount::new(len))
        .with_inputs(|| pool.acquire())
        .bench_local_refs(|lease| lease.fixture().read_versioned(len));
}

#[divan::bench(
    args = SINGLE_BLOCK_READ_SIZES,
    sample_count = WARM_POOL_SAMPLE_COUNT,
    sample_size = SINGLE_BLOCK_SAMPLE_SIZE,
)]
fn remote_immutable_warm_ram_read(bencher: Bencher, len: u64) {
    let payload = WarmFixture::pattern_bytes(FILE_BYTES);
    let pool = FixturePool::pooled(WARM_POOL_FIXTURES, || {
        RemoteWarmFixture::with_payload(&payload)
    });
    bencher
        .counter(BytesCount::new(len))
        .with_inputs(|| pool.acquire())
        .bench_local_refs(|lease| lease.fixture().read_immutable(len));
}

#[divan::bench(
    args = SINGLE_BLOCK_READ_SIZES,
    sample_count = WARM_POOL_SAMPLE_COUNT,
    sample_size = SINGLE_BLOCK_SAMPLE_SIZE,
)]
fn object_store_get_range_warm(bencher: Bencher, len: u64) {
    let payload = WarmFixture::pattern_bytes(FILE_BYTES);
    let pool = FixturePool::pooled(WARM_POOL_FIXTURES, || {
        WarmFixture::with_capacity_and_payload(WARM_FIXTURE_CAPACITY_BYTES, &payload)
    });
    bencher
        .counter(BytesCount::new(len))
        .with_inputs(|| pool.acquire())
        .bench_local_refs(|lease| lease.fixture().get_range_hot(len));
}

#[divan::bench(
    args = SINGLE_BLOCK_READ_SIZES,
    sample_count = WARM_POOL_SAMPLE_COUNT,
    sample_size = SINGLE_BLOCK_SAMPLE_SIZE,
)]
fn object_store_trait_get_range_warm(bencher: Bencher, len: u64) {
    let payload = WarmFixture::pattern_bytes(FILE_BYTES);
    let pool = FixturePool::pooled(WARM_POOL_FIXTURES, || {
        WarmFixture::with_capacity_and_payload(WARM_FIXTURE_CAPACITY_BYTES, &payload)
    });
    let offset = WarmFixture::offset_for(len);
    bencher
        .counter(BytesCount::new(len))
        .with_inputs(|| pool.acquire())
        .bench_local_refs(|lease| {
            let fixture = lease.fixture();
            let store = divan::black_box(&fixture.cache as &dyn ObjectStore);
            let bytes = block_on(ObjectStoreExt::get_range(
                store,
                &fixture.hot_path,
                offset..offset + len,
            ))
            .unwrap();
            WarmFixture::assert_aligned(&bytes, offset, len);
            divan::black_box(bytes);
        });
}

#[divan::bench(
    sample_count = WARM_POOL_SAMPLE_COUNT,
    sample_size = SINGLE_BLOCK_SAMPLE_SIZE,
)]
fn object_store_get_ranges_warm(bencher: Bencher) {
    let payload = WarmFixture::pattern_bytes(FILE_BYTES);
    let pool = FixturePool::pooled(WARM_POOL_FIXTURES, || {
        WarmFixture::with_capacity_and_payload(WARM_FIXTURE_CAPACITY_BYTES, &payload)
    });
    bencher
        .counter(BytesCount::new(4u64 * (4 << 10)))
        .with_inputs(|| pool.acquire())
        .bench_local_refs(|lease| lease.fixture().get_ranges_hot());
}

impl RoundLifecycle for WarmFixture {}
impl RoundLifecycle for RemoteWarmFixture {}
impl RoundLifecycle for ColdFixture {}
impl RoundLifecycle for RemoteWriteThroughFixture {}
impl RoundLifecycle for T4WriteThroughFixture {}
impl RoundLifecycle for DistinctBlocksFixture {}

impl RoundLifecycle for PinsExhaustedFixture {
    fn enter_round(&self) {
        let parked = self.parked_output.lock().unwrap().take();
        drop(parked);
    }

    fn leave_round(&self) {
        let parked = self.read_unpinned_bytes(self.len);
        *self.parked_output.lock().unwrap() = Some(parked);
    }
}

// Pool 32 live memory-only PinsExhaustedFixture instances across 128 rounds (4 rounds per fixture)
// instead of 5 so the 1 MiB -> 1 MiB copy fallback averages across 32 independent physical-page
// pairings on Graviton4's 2 MiB 8-way L2 cache boundary (shrinking median page-coloring jitter
// below the 10% gate without shifting the baseline regime). Pin sample_size=SINGLE_BLOCK_SAMPLE_SIZE
// (64) so an occasional first-sample allocation fault cannot freeze Divan's auto-tuner at
// sample_size=1 on the 4 KiB case (CLI `--sample-count` / `--sample-size` still override in `--smoke`).
#[divan::bench(
    args = SINGLE_BLOCK_READ_SIZES,
    sample_count = PINS_EXHAUSTED_SAMPLE_COUNT,
    sample_size = SINGLE_BLOCK_SAMPLE_SIZE,
)]
fn warm_ram_read_pins_exhausted(bencher: Bencher, len: u64) {
    let payload = WarmFixture::pattern_bytes(FILE_BYTES);
    let pool = FixturePool::pooled(PINS_EXHAUSTED_FIXTURES, || {
        PinsExhaustedFixture::new(len, &payload)
    });
    bencher
        .counter(BytesCount::new(len))
        .with_inputs(|| pool.acquire())
        .bench_local_refs(|lease| lease.fixture().read_unpinned_block(len));
}

// Divan's auto-tuner stops as soon as any single thread exceeds 100× timer precision (~3 µs),
// which leaves t=16 at sample_size=1..4 (dominated by barrier wakeup skew). Pin sample_size=1024
// and sample_count=512 (1 round × 16 threads per fixture across 32 live fixtures) so each round
// measures steady-state contention (~3.5 ms) while averaging across enough independent physical
// placements on CMN-700 hosts; CLI `--sample-count` / `--sample-size` still override in `--smoke`.
#[divan::bench(
    threads = [1, CONTENDED_MAX_THREADS],
    args = SINGLE_BLOCK_READ_SIZES,
    sample_count = CONTENDED_SAMPLE_COUNT,
    sample_size = CONTENDED_SAMPLE_SIZE,
)]
fn contended_try_read_memory_hit(bencher: Bencher, len: u64) {
    let payload = WarmFixture::pattern_bytes(FILE_BYTES);
    let pool = FixturePool::pooled(CONTENDED_FIXTURES, || {
        WarmFixture::with_capacity_and_payload(CONTENDED_FIXTURE_CAPACITY_BYTES, &payload)
    });
    bencher
        .counter(BytesCount::new(len))
        .with_inputs(|| pool.acquire())
        .bench_refs(|lease| lease.fixture().try_read_hot(len));
}

#[divan::bench(
    threads = [1, CONTENDED_MAX_THREADS],
    args = SINGLE_BLOCK_READ_SIZES,
    sample_count = CONTENDED_SAMPLE_COUNT,
    sample_size = CONTENDED_SAMPLE_SIZE,
)]
fn contended_warm_ram_read(bencher: Bencher, len: u64) {
    let payload = WarmFixture::pattern_bytes(FILE_BYTES);
    let pool = FixturePool::pooled(CONTENDED_FIXTURES, || {
        WarmFixture::with_capacity_and_payload(CONTENDED_FIXTURE_CAPACITY_BYTES, &payload)
    });
    bencher
        .counter(BytesCount::new(len))
        .with_inputs(|| pool.acquire())
        .bench_refs(|lease| lease.fixture().read_hot(len));
}

struct RemoteWriteThroughFixture {
    cache: RemoteCache,
    storage: Arc<StaticRemoteStorage>,
    payload: Bytes,
    next_version: AtomicUsize,
}

impl RemoteWriteThroughFixture {
    fn new(len: u64) -> Self {
        let payload = WarmFixture::pattern_bytes(len);
        let storage = Arc::new(StaticRemoteStorage::new(payload.clone()));
        storage.seal();
        let cache = RemoteCache::builder(Arc::clone(&storage) as Arc<dyn RemoteStorage>)
            .with_memory_capacity(POOLED_FIXTURE_CAPACITY_BYTES)
            .build()
            .unwrap();
        let fixture = Self {
            cache,
            storage,
            payload,
            next_version: AtomicUsize::new(0),
        };
        // Pre-fault all memory chunks and enter steady-state Clock eviction before Divan starts
        // timing so samples do not hit virgin 2 MiB THP page faults or the fill-to-eviction cliff.
        let warmup_ops = usize::try_from(POOLED_FIXTURE_CAPACITY_BYTES / BLOCK_BYTES).unwrap();
        for _ in 0..warmup_ops {
            fixture.admit_and_try_read(fixture.next_version());
        }
        fixture
    }

    fn next_version(&self) -> String {
        let id = self.next_version.fetch_add(1, Ordering::Relaxed);
        format!("v{id}")
    }

    fn admit_and_try_read(&self, version: String) {
        let len = self.payload.len() as u64;
        let file = block_on(
            self.cache
                .admit_committed("wt", version, [self.payload.clone()]),
        );
        let bytes = file.try_read_memory(0..len).unwrap();
        WarmFixture::assert_aligned(&bytes, 0, len);
        divan::black_box(bytes);
    }
}

impl Drop for RemoteWriteThroughFixture {
    fn drop(&mut self) {
        assert_eq!(
            self.storage.get_count(),
            0,
            "admit_committed + try_read_memory must not hit backing storage"
        );
    }
}

struct T4WriteThroughFixture {
    counter: Arc<RequestCounter>,
    cache: T4Caching,
    path: Path,
    payload: Bytes,
}

impl T4WriteThroughFixture {
    fn new(len: u64) -> Self {
        let counter = Arc::new(RequestCounter::default());
        let store = Arc::new(CountedStore::new(
            Arc::new(InMemory::new()),
            Arc::clone(&counter),
        ));
        let cache = T4Caching::builder(store)
            .with_memory_capacity(POOLED_FIXTURE_CAPACITY_BYTES)
            .with_write_through(64 << 20)
            .build()
            .unwrap();
        let fixture = Self {
            counter,
            cache,
            path: Path::from("wt"),
            payload: WarmFixture::pattern_bytes(len),
        };
        // Pre-fault all memory chunks and enter steady-state Clock eviction before Divan starts
        // timing so samples do not hit virgin 2 MiB THP page faults or the fill-to-eviction cliff.
        let warmup_ops = usize::try_from(POOLED_FIXTURE_CAPACITY_BYTES / BLOCK_BYTES).unwrap();
        for _ in 0..warmup_ops {
            fixture.put_and_read();
        }
        fixture
    }

    fn put_and_read(&self) {
        let len = self.payload.len() as u64;
        block_on(self.cache.put(&self.path, self.payload.clone().into())).unwrap();
        let bytes = block_on(self.cache.get_range(&self.path, 0..len)).unwrap();
        WarmFixture::assert_aligned(&bytes, 0, len);
        divan::black_box(bytes);
    }
}

impl Drop for T4WriteThroughFixture {
    fn drop(&mut self) {
        assert_eq!(
            self.counter.counts().gets(),
            0,
            "write-through put + read-after-write must issue zero body GETs"
        );
    }
}

// Pool 16 live write-through fixtures (16 × 16 MiB across 128 balanced rounds) so the 1 MiB copy
// path rotates across distinct source payloads and physical-page / L2-cache layouts instead of
// locking onto one buffer's THP or L2-set placement. Pin sample_size=SINGLE_BLOCK_SAMPLE_SIZE (64)
// so Divan's auto-tuner cannot freeze at sample_size=1 on 4 KiB writes (overridden by `--smoke`).
#[divan::bench(
    args = SINGLE_BLOCK_READ_SIZES,
    sample_count = COPY_POOL_SAMPLE_COUNT,
    sample_size = SINGLE_BLOCK_SAMPLE_SIZE,
)]
fn remote_admit_committed_try_read(bencher: Bencher, len: u64) {
    let pool = FixturePool::pooled(COPY_POOL_FIXTURES, || RemoteWriteThroughFixture::new(len));
    bencher
        .counter(BytesCount::new(len))
        .with_inputs(|| {
            let lease = pool.acquire();
            let version = lease.fixture().next_version();
            (lease, Some(version))
        })
        .bench_local_refs(|(lease, version)| {
            lease
                .fixture()
                .admit_and_try_read(version.take().expect("version generated once per input"));
        });
}

#[divan::bench(
    args = SINGLE_BLOCK_READ_SIZES,
    sample_count = COPY_POOL_SAMPLE_COUNT,
    sample_size = SINGLE_BLOCK_SAMPLE_SIZE,
)]
fn t4_caching_write_through_put_read(bencher: Bencher, len: u64) {
    let pool = FixturePool::pooled(COPY_POOL_FIXTURES, || T4WriteThroughFixture::new(len));
    bencher
        .counter(BytesCount::new(len))
        .with_inputs(|| pool.acquire())
        .bench_local_refs(|lease| lease.fixture().put_and_read());
}

/// Warms `DISTINCT_BLOCKS` (16) independent 1 MiB blocks in memory so 16 concurrent threads each
/// read their own disjoint chunk, exercising `0 -> 1 -> 0` `CallerPins` contention and adjacent
/// chunk-slot cache-line sharing without same-block refcount overlap.
struct DistinctBlocksFixture {
    _cache: T4Caching,
    hot: FileHandle,
}

impl DistinctBlocksFixture {
    const TOTAL_BYTES: u64 = DISTINCT_BLOCKS * BLOCK_BYTES;
    const CAPACITY_BYTES: u64 = 2 * Self::TOTAL_BYTES;

    fn with_payload(payload: &Bytes, capacity: u64) -> Self {
        let store = Arc::new(InMemory::new());
        let hot_path = Path::from("distinct-hot");
        block_on(store.put(&hot_path, payload.clone().into())).unwrap();
        let meta = block_on(store.head(&hot_path)).unwrap();

        let cache = T4Caching::builder(Arc::clone(&store) as Arc<dyn ObjectStore>)
            .with_memory_capacity(capacity)
            .build()
            .unwrap();
        let hot = cache.open_listed(meta);
        block_on(hot.read(0..payload.len() as u64, None)).unwrap();
        block_on(store.delete(&hot_path)).unwrap();

        for slot in 0..payload.len() as u64 / BLOCK_BYTES {
            let start = slot * BLOCK_BYTES;
            // A resident copy also returns Some. Two live pins must share one address.
            let range = start..start + 64;
            let bytes = hot.try_read_memory(range.clone()).unwrap();
            assert_eq!(bytes.as_ptr(), hot.try_read_memory(range).unwrap().as_ptr());
        }
        Self { _cache: cache, hot }
    }

    fn try_read_slot(&self, slot: usize, len: u64) {
        let block_start = (slot as u64 % DISTINCT_BLOCKS) * BLOCK_BYTES;
        let offset = block_start + WarmFixture::offset_for(len);
        let bytes = self.hot.try_read_memory(offset..offset + len).unwrap();
        WarmFixture::assert_aligned(&bytes, offset, len);
        divan::black_box(bytes);
    }
}

struct ThreadSlotMap {
    slots: Mutex<HashMap<ThreadId, usize>>,
}

impl ThreadSlotMap {
    fn new() -> Self {
        Self {
            slots: Mutex::new(HashMap::new()),
        }
    }

    fn slot_for_current_thread(&self) -> usize {
        let id = std::thread::current().id();
        let mut guard = self.slots.lock().unwrap();
        let next = guard.len();
        *guard.entry(id).or_insert(next % CONTENDED_MAX_THREADS)
    }
}

#[divan::bench(
    threads = [1, CONTENDED_MAX_THREADS],
    args = SINGLE_BLOCK_READ_SIZES,
    sample_count = DISTINCT_SAMPLE_COUNT,
    sample_size = CONTENDED_SAMPLE_SIZE,
)]
fn distinct_try_read_memory_hit(bencher: Bencher, len: u64) {
    let payload = WarmFixture::pattern_bytes(DistinctBlocksFixture::TOTAL_BYTES);
    let pool = FixturePool::pooled(DISTINCT_FIXTURES, || {
        DistinctBlocksFixture::with_payload(&payload, DistinctBlocksFixture::CAPACITY_BYTES)
    });
    let thread_slots = ThreadSlotMap::new();
    bencher
        .counter(BytesCount::new(len))
        .with_inputs(|| (pool.acquire(), thread_slots.slot_for_current_thread()))
        .bench_refs(|(lease, slot)| lease.fixture().try_read_slot(*slot, len));
}

/// The distinct case uses 16 of 32 chunks, below both the 7/8 pin cap and a 5/8 reserve.
/// A sweep of all 64 resident chunks forces cold promotions and donor reclaims.
struct FullPoolFixture {
    resident: DistinctBlocksFixture,
    cursors: [AtomicUsize; CONTENDED_MAX_THREADS],
}

impl RoundLifecycle for FullPoolFixture {
    fn enter_round(&self) {
        let phase_step = Self::BLOCKS / CONTENDED_MAX_THREADS;
        for (slot, cursor) in self.cursors.iter().enumerate() {
            cursor.store(slot * phase_step, Ordering::Relaxed);
        }
    }
}

impl FullPoolFixture {
    const BLOCKS: usize = 64;
    const FIXTURES: usize = 4;
    const TOTAL_BYTES: u64 = Self::BLOCKS as u64 * BLOCK_BYTES;

    fn with_payload(payload: &Bytes) -> Self {
        let resident = DistinctBlocksFixture::with_payload(payload, Self::TOTAL_BYTES);
        let phase_step = Self::BLOCKS / CONTENDED_MAX_THREADS;
        let cursors = std::array::from_fn(|slot| AtomicUsize::new(slot * phase_step));
        Self { resident, cursors }
    }

    fn next_block(&self, slot: usize) -> u64 {
        let index = self.cursors[slot].fetch_add(1, Ordering::Relaxed) % Self::BLOCKS;
        index as u64 * BLOCK_BYTES
    }
}

#[divan::bench(
    threads = [1, CONTENDED_MAX_THREADS],
    args = [4096],
    sample_count = DISTINCT_SAMPLE_COUNT,
    sample_size = CONTENDED_SAMPLE_SIZE,
)]
fn full_pool_try_read_memory_hit(bencher: Bencher, len: u64) {
    let payload = WarmFixture::pattern_bytes(FullPoolFixture::TOTAL_BYTES);
    let pool = FixturePool::pooled(FullPoolFixture::FIXTURES, || {
        FullPoolFixture::with_payload(&payload)
    });
    let thread_slots = ThreadSlotMap::new();
    bencher
        .counter(BytesCount::new(len))
        .with_inputs(|| {
            let slot = thread_slots.slot_for_current_thread();
            let lease = pool.acquire();
            let block = lease.fixture().next_block(slot);
            (lease, block)
        })
        .bench_refs(|(lease, start)| {
            // Concurrent pin transitions can force a copy. Include its cost in the gate.
            let bytes = lease
                .fixture()
                .resident
                .hot
                .try_read_memory(*start..*start + len)
                .unwrap();
            assert_eq!(bytes.len() as u64, len);
            divan::black_box(bytes);
        });
}

struct FastIndexedStore {
    payload: Bytes,
    sealed: AtomicBool,
}

impl FastIndexedStore {
    const ETAG: &'static str = "etag-64k";

    fn new(len: u64) -> Self {
        Self {
            payload: WarmFixture::pattern_bytes(len),
            sealed: AtomicBool::new(false),
        }
    }

    fn seal(&self) {
        self.sealed.store(true, Ordering::Release);
    }

    fn meta_for(&self, location: &Path) -> ObjectMeta {
        ObjectMeta {
            location: location.clone(),
            last_modified: DateTime::<Utc>::default(),
            size: self.payload.len() as u64,
            e_tag: Some(Self::ETAG.to_owned()),
            version: None,
        }
    }

    fn unsupported<T>() -> object_store::Result<T> {
        Err(object_store::Error::NotSupported {
            source: "FastIndexedStore does not support this operation".into(),
        })
    }
}

impl std::fmt::Debug for FastIndexedStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("FastIndexedStore").finish()
    }
}

impl std::fmt::Display for FastIndexedStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("FastIndexedStore")
    }
}

#[async_trait]
impl ObjectStore for FastIndexedStore {
    async fn get_opts(
        &self,
        location: &Path,
        options: GetOptions,
    ) -> object_store::Result<GetResult> {
        if self.sealed.load(Ordering::Acquire) {
            return Err(object_store::Error::Generic {
                store: "FastIndexedStore",
                source: "unexpected backing store request after warmup".into(),
            });
        }
        let meta = self.meta_for(location);
        options.check_preconditions(&meta)?;
        let range = match &options.range {
            Some(r) => r
                .as_range(meta.size)
                .map_err(|s| object_store::Error::Generic {
                    store: "FastIndexedStore",
                    source: Box::new(s),
                })?,
            None => 0..meta.size,
        };
        let bytes = if options.head {
            Bytes::new()
        } else {
            self.payload.slice(range.start as usize..range.end as usize)
        };
        Ok(GetResult {
            payload: GetResultPayload::Stream(stream::once(ready(Ok(bytes))).boxed()),
            meta,
            range,
            attributes: Default::default(),
            extensions: Default::default(),
        })
    }

    async fn put_opts(
        &self,
        _: &Path,
        _: PutPayload,
        _: PutOptions,
    ) -> object_store::Result<PutResult> {
        Ok(PutResult {
            e_tag: Some(Self::ETAG.to_owned()),
            version: None,
            extensions: Default::default(),
        })
    }

    async fn put_multipart_opts(
        &self,
        _: &Path,
        _: PutMultipartOptions,
    ) -> object_store::Result<Box<dyn MultipartUpload>> {
        Self::unsupported()
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, object_store::Result<Path>>,
    ) -> BoxStream<'static, object_store::Result<Path>> {
        locations.map(|_| Self::unsupported()).boxed()
    }

    fn list(&self, _: Option<&Path>) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        stream::empty().boxed()
    }

    async fn list_with_delimiter(&self, _: Option<&Path>) -> object_store::Result<ListResult> {
        Self::unsupported()
    }

    async fn copy_opts(&self, _: &Path, _: &Path, _: CopyOptions) -> object_store::Result<()> {
        Self::unsupported()
    }
}

/// Only the cache can construct a `BlockKey`. The seed captures one admission before the timer starts.
struct ClockSeed(Arc<OnceLock<BlockKey>>);

impl ClockSeed {
    fn block() -> BlockKey {
        let key = Arc::new(OnceLock::new());
        let seed = Self(Arc::clone(&key));
        let cache = T4Caching::builder(Arc::new(FastIndexedStore::new(64)))
            .with_memory_capacity(BLOCK_BYTES)
            .with_placement_policy(move |_| seed)
            .build()
            .unwrap();
        block_on(cache.get_range(&Path::from("seed"), 0..64)).unwrap();
        *key.get().unwrap()
    }
}

impl PlacementPolicy for ClockSeed {
    fn on_remote_read(&self, _: &BlockRead<'_>) -> Admit {
        Admit::Memory
    }

    fn on_admit(&self, _: Tier, _: ChunkId, block: BlockKey) {
        self.0.set(block).unwrap();
    }

    fn on_memory_hit(&self, _: ChunkId, _: &BlockRead<'_>) {
        unreachable!()
    }

    fn on_disk_hit(&self, _: ChunkId, _: &BlockRead<'_>) -> DiskHit {
        unreachable!()
    }

    fn pick_memory_victims(&self, _: usize) -> Vec<MemoryVictim> {
        unreachable!()
    }

    fn pick_disk_victims(&self, _: usize) -> Vec<ChunkId> {
        unreachable!()
    }
}

/// One eviction batch crosses eight words at sparse occupancy and one at full occupancy.
#[divan::bench(args = ["sparse", "dense"], sample_size = 32)]
fn clock_evict(bencher: Bencher, density: &str) {
    const VICTIMS: usize = 8;
    const CHUNKS: u32 = u64::BITS * VICTIMS as u32;
    let stride = if density == "sparse" { u64::BITS } else { 1 };
    let key = ClockSeed::block();
    bencher
        .with_inputs(|| {
            let clock = ClockPolicy::new(CHUNKS, None);
            // CLOCK tracks occupancy by chunk and ignores the block identity.
            for index in (0..CHUNKS).step_by(stride as usize) {
                clock.on_admit(Tier::Memory, ChunkId::new(index), key);
            }
            clock
        })
        .bench_local_refs(|clock| {
            let victims = clock.pick_memory_victims(VICTIMS);
            assert_eq!(victims.len(), VICTIMS);
            assert_eq!(
                victims[VICTIMS - 1].chunk().index(),
                (VICTIMS as u32 - 1) * stride
            );
            victims
        });
}

#[divan::bench(
    args = SparseGap::BOTH,
    sample_count = COPY_POOL_SAMPLE_COUNT,
    sample_size = SINGLE_BLOCK_SAMPLE_SIZE,
)]
fn object_store_get_ranges_sparse_warm(bencher: Bencher, gap: SparseGap) {
    let payload = WarmFixture::pattern_bytes(SparseGap::SPAN_BYTES);
    let ranges = gap.ranges(0);
    let read = |fixture: &WarmFixture| {
        block_on(fixture.cache.get_ranges(&fixture.hot_path, &ranges)).unwrap()
    };
    let pool = FixturePool::pooled(COPY_POOL_FIXTURES, || {
        let fixture =
            WarmFixture::with_capacity_and_payload(POOLED_FIXTURE_CAPACITY_BYTES, &payload);
        gap.check_pages(&payload, &read(&fixture));
        fixture
    });
    bencher
        .with_inputs(|| pool.acquire())
        .bench_local_refs(|lease| {
            divan::black_box(read(lease.fixture()));
        });
}

// A fresh path per request keeps every block cold. The HEAD stays outside the timer.
#[divan::bench(args = SparseGap::BOTH, sample_count = 32, sample_size = 1)]
fn object_store_get_ranges_sparse_cold(bencher: Bencher, gap: SparseGap) {
    let store = Arc::new(FastIndexedStore::new(SparseGap::SPAN_BYTES));
    let cache = T4Caching::builder(Arc::clone(&store) as Arc<dyn ObjectStore>)
        .with_memory_capacity(POOLED_FIXTURE_CAPACITY_BYTES)
        .build()
        .unwrap();
    let ranges = gap.ranges(0);
    let read = |path: &Path| block_on(cache.get_ranges(path, &ranges)).unwrap();
    gap.check_pages(&store.payload, &read(&Path::from("check")));
    let next = Cell::new(0);
    bencher
        .with_inputs(|| {
            let index = next.get();
            next.set(index + 1);
            let path = Path::from(format!("cold-{index}"));
            block_on(cache.head(&path)).unwrap();
            path
        })
        .bench_local_refs(|path| {
            divan::black_box(read(path));
        });
}

#[divan::bench(sample_count = 16, sample_size = 1)]
fn object_store_get_stream_warm_33m(bencher: Bencher) {
    const SIZE: u64 = 33 * BLOCK_BYTES;
    let store = Arc::new(FastIndexedStore::new(SIZE));
    let cache = T4Caching::builder(Arc::clone(&store) as Arc<dyn ObjectStore>)
        .with_memory_capacity(40 * BLOCK_BYTES)
        .build()
        .unwrap();
    let path = Path::from("stream");
    let drain = || {
        block_on(async {
            let mut body = cache.get(&path).await.unwrap().into_stream();
            for len in [32 * BLOCK_BYTES, BLOCK_BYTES] {
                let bytes = body.next().await.unwrap().unwrap();
                assert_eq!(bytes.len() as u64, len);
                divan::black_box(bytes);
            }
            assert!(body.next().await.is_none());
        })
    };
    drain();
    store.seal();
    bencher.counter(BytesCount::new(SIZE)).bench_local(drain);
}

/// Each path table holds 64,536 of its 65,536 entries. Only `known_files_open_64k`
/// needs a second index of verified object metadata.
struct KnownFilesScaleFixture {
    cache: T4Caching,
}

impl RoundLifecycle for KnownFilesScaleFixture {}

impl KnownFilesScaleFixture {
    fn paths(count: usize) -> Vec<Path> {
        (0..count)
            .map(|idx| Path::from(format!("index-scale/part-{idx:05}.parquet")))
            .collect()
    }

    fn new(paths: &[Path]) -> Self {
        let store = Arc::new(FastIndexedStore::new(KNOWN_FILES_OBJECT_BYTES));
        let cache = T4Caching::builder(Arc::clone(&store) as Arc<dyn ObjectStore>)
            .with_memory_capacity(BLOCK_BYTES)
            .with_max_tracked_paths(KNOWN_FILES_TRACKED_CAP)
            .with_write_through(64 << 20)
            .with_placement_policy(|sizes| FixedPlacementPolicy::new(sizes, Admit::Discard))
            .build()
            .unwrap();
        // Write-through registers the path and size. All paths share one source payload.
        block_on(async {
            for path in paths {
                cache.put(path, store.payload.clone().into()).await.unwrap();
            }
        });
        store.seal();
        assert_eq!(
            block_on(cache.known_size(&paths[0])),
            Some(KNOWN_FILES_OBJECT_BYTES),
            "oldest of 64,536 populated paths must remain resident below 65,536 cap"
        );
        assert_eq!(
            block_on(cache.known_size(&paths[KNOWN_FILES_POPULATION - 1])),
            Some(KNOWN_FILES_OBJECT_BYTES),
        );
        Self { cache }
    }

    fn lookup(&self, path: &Path) {
        let size = block_on(self.cache.known_size(path));
        assert_eq!(size, Some(KNOWN_FILES_OBJECT_BYTES));
        divan::black_box(size);
    }
}

#[divan::bench(sample_count = 1024, sample_size = SINGLE_BLOCK_SAMPLE_SIZE)]
fn known_files_lookup_64k(bencher: Bencher) {
    let paths = KnownFilesScaleFixture::paths(KNOWN_FILES_POPULATION);
    let pool = FixturePool::pooled(2, || KnownFilesScaleFixture::new(&paths));
    let cursor = Cell::new(0);
    bencher
        .with_inputs(|| {
            let index = cursor.get();
            cursor.set((index + KNOWN_FILES_STRIDE) % paths.len());
            (pool.acquire(), &paths[index])
        })
        .bench_local_refs(|(lease, path)| lease.fixture().lookup(path));
}

/// Each cache has its own index of verified metadata and its own sealed store.
struct KnownFilesOpenFixture {
    cache: T4Caching,
}

impl RoundLifecycle for KnownFilesOpenFixture {}

impl KnownFilesOpenFixture {
    fn new(paths: &[Path]) -> Self {
        let store = Arc::new(FastIndexedStore::new(KNOWN_FILES_OBJECT_BYTES));
        let cache = T4Caching::builder(Arc::clone(&store) as Arc<dyn ObjectStore>)
            .with_memory_capacity(WARM_FIXTURE_CAPACITY_BYTES)
            .with_max_tracked_paths(paths.len())
            .build()
            .unwrap();
        block_on(async {
            for path in paths {
                cache.open(path).await.unwrap();
            }
        });
        // A miss after warmup fails the benchmark.
        store.seal();
        Self { cache }
    }

    fn open(&self, path: &Path) {
        let file = block_on(self.cache.open(path)).unwrap();
        assert_eq!(file.meta().size, KNOWN_FILES_OBJECT_BYTES);
        divan::black_box(file);
    }
}

/// `open` reuses verified metadata in `KnownFiles`. `known_size` queries the block cache's path table.
#[divan::bench(sample_count = 1024, sample_size = SINGLE_BLOCK_SAMPLE_SIZE)]
fn known_files_open_64k(bencher: Bencher) {
    let paths = KnownFilesScaleFixture::paths(KNOWN_FILES_TRACKED_CAP);
    // Rotate allocator layouts each round. The odd stride visits every path across the pool.
    let pool = FixturePool::pooled(4, || KnownFilesOpenFixture::new(&paths));
    let cursor = Cell::new(0);
    bencher
        .with_inputs(|| {
            let index = cursor.get();
            cursor.set((index + KNOWN_FILES_STRIDE) % paths.len());
            (pool.acquire(), &paths[index])
        })
        .bench_local_refs(|(lease, path)| lease.fixture().open(path));
}
