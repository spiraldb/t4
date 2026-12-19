//! Hot RAM paths (`FileHandle::read`, `FileHandle::try_read_memory`) and cold point-read bypass
//! (`Admit::Bypass` vs `Admit::Discard`) measured with divan.

use std::sync::Arc;

use bytes::Bytes;
use divan::Bencher;
use divan::counter::BytesCount;
use object_store::memory::InMemory;
use object_store::path::Path;
use object_store::{ObjectStore, ObjectStoreExt};
use pollster::block_on;
use t4::policy::{Admit, FixedPlacementPolicy};
use t4::{FileHandle, PAGE_SIZE_U64, T4Caching};
use t4_bench::synthetic_objects::SyntheticObjects;

fn main() {
    divan::main();
}

const FILE_BYTES: u64 = 4 << 20;
const COLD_FILE_BYTES: u64 = 16 << 30;
const UNALIGNED_OFFSET: u64 = 137;

const WARM_READ_SIZES: [u64; 4] = [4 << 10, 64 << 10, 1 << 20, 2 << 20];
const TRY_READ_SIZES: [u64; 4] = [64, 4 << 10, 1 << 20, 2 << 20];
const COLD_POINT_SIZES: [u64; 2] = [4 << 10, 64 << 10];

struct WarmFixture {
    _dir: tempfile::TempDir,
    _cache: T4Caching,
    hot: FileHandle,
    cold: FileHandle,
}

impl WarmFixture {
    fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let store = Arc::new(InMemory::new());
        let hot_path = Path::from("hot");
        let cold_path = Path::from("cold");
        let data: Bytes = (0..FILE_BYTES).map(|byte| (byte % 251) as u8).collect();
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
            _cache: cache,
            hot,
            cold,
        }
    }

    fn offset_for(len: u64) -> u64 {
        if len == (1 << 20) {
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
