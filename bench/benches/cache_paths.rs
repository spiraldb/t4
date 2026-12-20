//! Hot RAM paths (`FileHandle::read`, `FileHandle::try_read_memory`, `RemoteFile`,
//! `T4Caching` `ObjectStore::get_range`, `CallerPins` copy fallback, and multi-thread hot-block
//! contention) and cold point-read bypass (`Admit::Bypass` vs `Admit::Discard`) measured with
//! divan.

use std::fmt;
use std::ops::Range;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use async_trait::async_trait;
use bytes::Bytes;
use divan::Bencher;
use divan::counter::BytesCount;
use futures_util::stream::{self, BoxStream};
use object_store::memory::InMemory;
use object_store::path::Path;
use object_store::{
    CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore,
    ObjectStoreExt, PutMultipartOptions, PutOptions, PutPayload, PutResult,
};
use pollster::block_on;
use t4::policy::{Admit, FixedPlacementPolicy};
use t4::{
    FileHandle, PAGE_SIZE_U64, RemoteByteStream, RemoteCache, RemoteFile, RemoteResult,
    RemoteStorage, T4Caching,
};
use t4_bench::synthetic_objects::SyntheticObjects;

fn main() {
    divan::main();
}

const BLOCK_BYTES: u64 = 1 << 20;
const FILE_BYTES: u64 = 4 << 20;
const COLD_FILE_BYTES: u64 = 16 << 30;
const UNALIGNED_OFFSET: u64 = 137;

const WARM_READ_SIZES: [u64; 4] = [4 << 10, 64 << 10, 1 << 20, 2 << 20];
const TRY_READ_SIZES: [u64; 4] = [64, 4 << 10, 1 << 20, 2 << 20];
const COLD_POINT_SIZES: [u64; 2] = [4 << 10, 64 << 10];
const REMOTE_TRY_READ_SIZES: [u64; 3] = [64, 4 << 10, 1 << 20];
const SINGLE_BLOCK_READ_SIZES: [u64; 2] = [4 << 10, 1 << 20];

struct WarmFixture {
    _dir: tempfile::TempDir,
    cache: T4Caching,
    hot_path: Path,
    hot: FileHandle,
    cold: FileHandle,
}

impl WarmFixture {
    fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let store = Arc::new(InMemory::new());
        let hot_path = Path::from("hot");
        let cold_path = Path::from("cold");
        let data = Self::pattern_bytes(FILE_BYTES);
        block_on(store.put(&hot_path, data.clone().into())).unwrap();
        block_on(store.put(&cold_path, data.into())).unwrap();
        let hot_meta = block_on(store.head(&hot_path)).unwrap();
        let cold_meta = block_on(store.head(&cold_path)).unwrap();

        let cache = T4Caching::builder(Arc::clone(&store) as Arc<dyn ObjectStore>)
            .with_memory_capacity(64 << 20)
            .with_disk_file(dir.path().join("t4.cache"), 64 << 20)
            .build()
            .unwrap();
        let hot = cache.open_listed(hot_meta);
        block_on(hot.read(0..FILE_BYTES, None)).unwrap();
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

    fn offset_for(len: u64) -> u64 {
        if len == BLOCK_BYTES {
            0
        } else {
            UNALIGNED_OFFSET
        }
    }

    fn assert_aligned(bytes: &Bytes, offset: u64, len: u64) {
        assert_eq!(bytes.len() as u64, len);
        assert_eq!(
            bytes.as_ptr() as u64 % PAGE_SIZE_U64,
            offset % PAGE_SIZE_U64
        );
    }

    fn read_hot(&self, len: u64) {
        let offset = Self::offset_for(len);
        let bytes = block_on(self.hot.read(offset..offset + len, None)).unwrap();
        Self::assert_aligned(&bytes, offset, len);
        divan::black_box(bytes);
    }

    fn try_read_hot(&self, len: u64) {
        let offset = Self::offset_for(len);
        let bytes = self.hot.try_read_memory(offset..offset + len).unwrap();
        Self::assert_aligned(&bytes, offset, len);
        divan::black_box(bytes);
    }

    fn try_read_cold(&self) {
        let hit = self
            .cold
            .try_read_memory(UNALIGNED_OFFSET..UNALIGNED_OFFSET + 4096);
        assert!(hit.is_none());
        divan::black_box(hit);
    }

    fn get_range_hot(&self, len: u64) {
        let offset = Self::offset_for(len);
        let bytes = block_on(self.cache.get_range(&self.hot_path, offset..offset + len)).unwrap();
        Self::assert_aligned(&bytes, offset, len);
        divan::black_box(bytes);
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
    fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let storage = Arc::new(StaticRemoteStorage::new(WarmFixture::pattern_bytes(
            FILE_BYTES,
        )));
        let cache = RemoteCache::builder(Arc::clone(&storage) as Arc<dyn RemoteStorage>)
            .with_memory_capacity(64 << 20)
            .with_disk_file(dir.path().join("t4.cache"), 64 << 20)
            .build()
            .unwrap();
        let versioned = cache.open("hot", Some("v1".into()), FILE_BYTES);
        let immutable = cache.open("hot", None, FILE_BYTES);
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
struct PinsExhaustedFixture {
    _pins: [Bytes; 3],
    hot: FileHandle,
    _cache: T4Caching,
    _dir: tempfile::TempDir,
}

impl PinsExhaustedFixture {
    const UNPINNED_BLOCK_START: u64 = 3 * BLOCK_BYTES;

    fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let store = Arc::new(InMemory::new());
        let hot_path = Path::from("hot");
        let data = WarmFixture::pattern_bytes(FILE_BYTES);
        block_on(store.put(&hot_path, data.into())).unwrap();
        let hot_meta = block_on(store.head(&hot_path)).unwrap();

        let cache = T4Caching::builder(Arc::clone(&store) as Arc<dyn ObjectStore>)
            .with_memory_capacity(FILE_BYTES)
            .with_disk_file(dir.path().join("t4.cache"), 64 << 20)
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

        Self {
            _pins: pins,
            hot,
            _cache: cache,
            _dir: dir,
        }
    }

    fn read_unpinned_block(&self, len: u64) {
        let offset = Self::UNPINNED_BLOCK_START + WarmFixture::offset_for(len);
        let bytes = block_on(self.hot.read(offset..offset + len, None)).unwrap();
        WarmFixture::assert_aligned(&bytes, offset, len);
        divan::black_box(bytes);
    }
}

struct ColdFixture {
    _dir: tempfile::TempDir,
    _cache: T4Caching,
    file: FileHandle,
}

impl ColdFixture {
    fn new(admit: Admit) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let path = Path::from("cold.vortex");
        let store = Arc::new(SyntheticObjects::new([(path.clone(), COLD_FILE_BYTES)]));
        let meta = block_on(store.head(&path)).unwrap();
        let cache = T4Caching::builder(store as Arc<dyn ObjectStore>)
            .with_memory_capacity(64 << 20)
            .with_disk_file(dir.path().join("t4.cache"), 64 << 20)
            .with_placement_policy(move |sizes| FixedPlacementPolicy::new(sizes, admit))
            .build()
            .unwrap();
        let file = cache.open_listed(meta);
        Self {
            _dir: dir,
            _cache: cache,
            file,
        }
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

#[divan::bench(args = WARM_READ_SIZES)]
fn warm_ram_read(bencher: Bencher, len: u64) {
    let fixture = WarmFixture::new();
    bencher
        .counter(BytesCount::new(len))
        .bench_local(|| fixture.read_hot(len));
}

#[divan::bench(args = TRY_READ_SIZES)]
fn try_read_memory_hit(bencher: Bencher, len: u64) {
    let fixture = WarmFixture::new();
    bencher
        .counter(BytesCount::new(len))
        .bench_local(|| fixture.try_read_hot(len));
}

#[divan::bench]
fn try_read_memory_miss(bencher: Bencher) {
    let fixture = WarmFixture::new();
    bencher.bench_local(|| fixture.try_read_cold());
}

#[divan::bench(args = COLD_POINT_SIZES)]
fn cold_point_read_bypass(bencher: Bencher, len: u64) {
    let fixture = ColdFixture::new(Admit::Bypass);
    bencher
        .counter(BytesCount::new(len))
        .bench_local(|| fixture.read(len));
}

#[divan::bench(args = COLD_POINT_SIZES)]
fn cold_point_read_discard(bencher: Bencher, len: u64) {
    let fixture = ColdFixture::new(Admit::Discard);
    bencher
        .counter(BytesCount::new(len))
        .bench_local(|| fixture.read(len));
}

#[divan::bench(args = REMOTE_TRY_READ_SIZES)]
fn remote_try_read_memory_hit(bencher: Bencher, len: u64) {
    let fixture = RemoteWarmFixture::new();
    bencher
        .counter(BytesCount::new(len))
        .bench_local(|| fixture.try_read_versioned(len));
}

#[divan::bench(args = REMOTE_TRY_READ_SIZES)]
fn remote_immutable_try_read_memory_hit(bencher: Bencher, len: u64) {
    let fixture = RemoteWarmFixture::new();
    bencher
        .counter(BytesCount::new(len))
        .bench_local(|| fixture.try_read_immutable(len));
}

#[divan::bench(args = SINGLE_BLOCK_READ_SIZES)]
fn remote_warm_ram_read(bencher: Bencher, len: u64) {
    let fixture = RemoteWarmFixture::new();
    bencher
        .counter(BytesCount::new(len))
        .bench_local(|| fixture.read_versioned(len));
}

#[divan::bench(args = SINGLE_BLOCK_READ_SIZES)]
fn remote_immutable_warm_ram_read(bencher: Bencher, len: u64) {
    let fixture = RemoteWarmFixture::new();
    bencher
        .counter(BytesCount::new(len))
        .bench_local(|| fixture.read_immutable(len));
}

#[divan::bench(args = SINGLE_BLOCK_READ_SIZES)]
fn object_store_get_range_warm(bencher: Bencher, len: u64) {
    let fixture = WarmFixture::new();
    bencher
        .counter(BytesCount::new(len))
        .bench_local(|| fixture.get_range_hot(len));
}

#[divan::bench(args = SINGLE_BLOCK_READ_SIZES)]
fn warm_ram_read_pins_exhausted(bencher: Bencher, len: u64) {
    let fixture = PinsExhaustedFixture::new();
    bencher
        .counter(BytesCount::new(len))
        .bench_local(|| fixture.read_unpinned_block(len));
}

#[divan::bench(threads = [1, 16], args = SINGLE_BLOCK_READ_SIZES)]
fn contended_try_read_memory_hit(bencher: Bencher, len: u64) {
    let fixture = WarmFixture::new();
    bencher
        .counter(BytesCount::new(len))
        .bench(|| fixture.try_read_hot(len));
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
            .with_memory_capacity(64 << 20)
            .build()
            .unwrap();
        Self {
            cache,
            storage,
            payload,
            next_version: AtomicUsize::new(0),
        }
    }

    fn next_version(&self) -> String {
        let id = self.next_version.fetch_add(1, Ordering::Relaxed);
        format!("v{id}")
    }

    fn admit_and_try_read(&self, version: String) {
        let len = self.payload.len() as u64;
        let file = block_on(
            self.cache
                .admit_committed("wt", Some(version), self.payload.clone()),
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

#[derive(Debug, Default)]
struct NoBodyGetStore {
    inner: InMemory,
    body_gets: AtomicUsize,
}

impl NoBodyGetStore {
    fn body_gets(&self) -> usize {
        self.body_gets.load(Ordering::Acquire)
    }
}

impl fmt::Display for NoBodyGetStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "no-body-get {}", self.inner)
    }
}

#[async_trait]
impl ObjectStore for NoBodyGetStore {
    async fn put_opts(
        &self,
        location: &Path,
        payload: PutPayload,
        opts: PutOptions,
    ) -> object_store::Result<PutResult> {
        self.inner.put_opts(location, payload, opts).await
    }

    async fn put_multipart_opts(
        &self,
        location: &Path,
        opts: PutMultipartOptions,
    ) -> object_store::Result<Box<dyn MultipartUpload>> {
        self.inner.put_multipart_opts(location, opts).await
    }

    async fn get_opts(
        &self,
        location: &Path,
        options: GetOptions,
    ) -> object_store::Result<GetResult> {
        if !options.head {
            self.body_gets.fetch_add(1, Ordering::Relaxed);
        }
        self.inner.get_opts(location, options).await
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, object_store::Result<Path>>,
    ) -> BoxStream<'static, object_store::Result<Path>> {
        self.inner.delete_stream(locations)
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        self.inner.list(prefix)
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> object_store::Result<ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy_opts(
        &self,
        from: &Path,
        to: &Path,
        options: CopyOptions,
    ) -> object_store::Result<()> {
        self.inner.copy_opts(from, to, options).await
    }
}

struct T4WriteThroughFixture {
    store: Arc<NoBodyGetStore>,
    cache: T4Caching,
    path: Path,
    payload: Bytes,
}

impl T4WriteThroughFixture {
    fn new(len: u64) -> Self {
        let store = Arc::new(NoBodyGetStore::default());
        let cache = T4Caching::builder(Arc::clone(&store) as Arc<dyn ObjectStore>)
            .with_memory_capacity(64 << 20)
            .with_write_through()
            .build()
            .unwrap();
        Self {
            store,
            cache,
            path: Path::from("wt"),
            payload: WarmFixture::pattern_bytes(len),
        }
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
            self.store.body_gets(),
            0,
            "write-through put + read-after-write must issue zero body GETs"
        );
    }
}

#[divan::bench(threads = [1, 16], args = SINGLE_BLOCK_READ_SIZES)]
fn contended_warm_ram_read(bencher: Bencher, len: u64) {
    let fixture = WarmFixture::new();
    bencher
        .counter(BytesCount::new(len))
        .bench(|| fixture.read_hot(len));
}

#[divan::bench(args = SINGLE_BLOCK_READ_SIZES)]
fn remote_admit_committed_try_read(bencher: Bencher, len: u64) {
    let fixture = RemoteWriteThroughFixture::new(len);
    bencher
        .counter(BytesCount::new(len))
        .with_inputs(|| fixture.next_version())
        .bench_local_values(|version| fixture.admit_and_try_read(version));
}

#[divan::bench(args = SINGLE_BLOCK_READ_SIZES)]
fn t4_caching_write_through_put_read(bencher: Bencher, len: u64) {
    let fixture = T4WriteThroughFixture::new(len);
    bencher
        .counter(BytesCount::new(len))
        .bench_local(|| fixture.put_and_read());
}
