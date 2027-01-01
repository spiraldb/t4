#![expect(
    clippy::cast_possible_truncation,
    reason = "The test fixtures use bounded ranges and low bytes for data patterns."
)]
#![cfg(test)]
use std::ops::Range;
use std::sync::Arc;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;

use async_trait::async_trait;
use bytes::Bytes;
use futures_util::stream;
use t4::Error;
use t4::PAGE_SIZE;
use t4::RemoteByteStream;
use t4::RemoteCache;
use t4::RemoteResult;
use t4::RemoteStorage;
use t4::policy::Admit;
use t4::policy::FixedPlacementPolicy;

const BLOCK: u64 = 1 << 20;

struct MemorySource {
    data: Bytes,
    gets: AtomicUsize,
}

impl MemorySource {
    fn new(data: Bytes) -> Arc<Self> {
        Arc::new(Self {
            data,
            gets: AtomicUsize::new(0),
        })
    }

    fn gets(&self) -> usize {
        self.gets.load(Ordering::Relaxed)
    }
}

#[async_trait]
impl RemoteStorage for MemorySource {
    async fn get(
        &self,
        _path: &str,
        _version: Option<&str>,
        range: Range<u64>,
    ) -> RemoteResult<RemoteByteStream> {
        self.gets.fetch_add(1, Ordering::Relaxed);
        let slice = self.data.slice(range.start as usize..range.end as usize);
        Ok(Box::pin(stream::iter([Ok(slice)])))
    }
}

#[test]
fn remote_cache_memory_only_reuses_its_single_block() {
    pollster::block_on(async {
        let mut data = vec![1u8; BLOCK as usize];
        data.extend_from_slice(b"tail");
        let source = MemorySource::new(Bytes::from(data));

        let cache = RemoteCache::builder(Arc::<MemorySource>::clone(&source))
            .with_memory_capacity(BLOCK)
            .build()
            .unwrap();
        let file = cache.open("frames", "v1", BLOCK + 4);
        let first = 17..23;
        let last = BLOCK..BLOCK + 4;
        assert_eq!(file.read(first.clone(), None).await.unwrap(), &[1; 6][..]);
        assert_eq!(file.try_read_memory(first.clone()).unwrap(), &[1; 6][..]);
        assert_eq!(source.gets(), 1);

        assert_eq!(file.read(last.clone(), None).await.unwrap(), "tail");
        assert!(file.try_read_memory(first.clone()).is_none());
        assert_eq!(file.try_read_memory(last).unwrap(), "tail");
        assert_eq!(file.read(first, None).await.unwrap(), &[1; 6][..]);
        assert_eq!(source.gets(), 3);
    });
}

#[test]
fn remote_cache_disk_admission_without_disk_serves_uncached() {
    pollster::block_on(async {
        let source = MemorySource::new(Bytes::from_static(b"data"));
        let cache = RemoteCache::builder(source)
            .with_memory_capacity(BLOCK)
            .with_placement_policy(|sizes| {
                assert_eq!(sizes.disk_chunks(), None);
                FixedPlacementPolicy::new(sizes, Admit::Disk)
            })
            .build()
            .unwrap();
        let file = cache.open("frames", t4::ObjectVersion::Immutable, 4);
        assert_eq!(file.read(0..4, None).await.unwrap(), "data");
        assert!(file.try_read_memory(0..4).is_none());
    });
}

#[test]
fn memory_only_multi_block_uses_zero_copy_aligned_slices() {
    pollster::block_on(async {
        let len = (2 * BLOCK + 8192) as usize;
        let data: Vec<u8> = (0..len).map(|i| (i % 251) as u8).collect();
        let source = MemorySource::new(Bytes::from(data.clone()));

        let cache = RemoteCache::builder(Arc::<MemorySource>::clone(&source))
            .with_memory_capacity(2 * BLOCK)
            .build()
            .unwrap();
        let file = cache.open("frames", "v1", len as u64);

        // Two-chunk pool allows zero-copy PinnedMemorySlice (limit = 1 chunk) over mmap/VirtualAlloc.
        let offset_a = 137u64;
        let range_a = offset_a..offset_a + 4096;
        let cold_a = file.read(range_a.clone(), None).await.unwrap();
        assert_eq!(cold_a, &data[range_a.start as usize..range_a.end as usize]);
        assert_eq!(cold_a.as_ptr() as usize % PAGE_SIZE, offset_a as usize);

        let pinned_a1 = file.try_read_memory(range_a.clone()).unwrap();
        let pinned_a2 = file.try_read_memory(range_a.clone()).unwrap();
        assert_eq!(
            pinned_a1,
            &data[range_a.start as usize..range_a.end as usize]
        );
        assert_eq!(pinned_a1.as_ptr() as usize % PAGE_SIZE, offset_a as usize);
        assert_eq!(
            pinned_a1.as_ptr(),
            pinned_a2.as_ptr(),
            "zero-copy hits share the same mapped chunk memory"
        );
        assert_eq!(source.gets(), 1);

        // Second block lands in the other chunk while block 0 stays caller-pinned.
        let offset_b = BLOCK + 509;
        let range_b = offset_b..offset_b + 5000;
        let cold_b = file.read(range_b.clone(), None).await.unwrap();
        assert_eq!(cold_b, &data[range_b.start as usize..range_b.end as usize]);
        assert_eq!(
            cold_b.as_ptr() as usize % PAGE_SIZE,
            (offset_b as usize) % PAGE_SIZE
        );

        let hit_b = file.try_read_memory(range_b.clone()).unwrap();
        assert_eq!(hit_b, &data[range_b.start as usize..range_b.end as usize]);
        assert_eq!(
            hit_b.as_ptr() as usize % PAGE_SIZE,
            (offset_b as usize) % PAGE_SIZE
        );
        assert_eq!(source.gets(), 2);

        // Releasing block 0's caller pins frees the zero-copy budget for block 1.
        drop((pinned_a1, pinned_a2));
        let pinned_b1 = file.try_read_memory(range_b.clone()).unwrap();
        let pinned_b2 = file.try_read_memory(range_b).unwrap();
        assert_eq!(pinned_b1.as_ptr(), pinned_b2.as_ptr());
        assert_eq!(
            pinned_b1.as_ptr() as usize % PAGE_SIZE,
            (offset_b as usize) % PAGE_SIZE
        );
    });
}

#[test]
fn diskless_builder_rejects_log_and_multiprocess_sharing() {
    let source = MemorySource::new(Bytes::new());
    let log_err = RemoteCache::builder(Arc::<MemorySource>::clone(&source))
        .with_memory_capacity(BLOCK)
        .with_log_file("t4.log")
        .build()
        .unwrap_err();
    assert!(matches!(log_err, Error::InvalidArgument(_)), "{log_err:?}");

    let share_err = RemoteCache::builder(source)
        .with_memory_capacity(BLOCK)
        .with_multiprocess_sharing()
        .build()
        .unwrap_err();
    assert!(
        matches!(share_err, Error::InvalidArgument(_)),
        "{share_err:?}"
    );
}

#[cfg(not(unix))]
#[test]
fn non_unix_builder_rejects_disk_and_log_files() {
    let source = MemorySource::new(Bytes::new());
    let disk_err = RemoteCache::builder(Arc::<MemorySource>::clone(&source))
        .with_memory_capacity(BLOCK)
        .with_disk_file("t4.cache", BLOCK)
        .build()
        .unwrap_err();
    assert!(
        matches!(disk_err, Error::InvalidArgument(msg) if msg.contains("Unix")),
        "{disk_err:?}"
    );

    let log_err = RemoteCache::builder(source)
        .with_memory_capacity(BLOCK)
        .with_log_file("t4.log")
        .build()
        .unwrap_err();
    assert!(matches!(log_err, Error::InvalidArgument(_)), "{log_err:?}");
}

#[test]
fn stats_count_whole_chunks_and_distinct_caller_pins() {
    pollster::block_on(async {
        let source = MemorySource::new(Bytes::from(vec![7; 3 * BLOCK as usize]));
        let cache = RemoteCache::builder(source)
            .with_memory_capacity(2 * BLOCK)
            .with_max_tracked_paths(3)
            .build()
            .unwrap();
        let empty: t4::CacheStats = cache.stats();
        assert_eq!(empty.mode(), t4::CacheMode::InProcess);
        assert_eq!(empty.memory_capacity_bytes(), 2 * BLOCK);
        assert_eq!(empty.memory_used_bytes(), 0);
        assert_eq!(empty.disk_capacity_bytes(), 0);
        assert_eq!(empty.disk_used_bytes(), 0);
        assert!(empty.disk_healthy());
        assert!(empty.persistence_healthy());
        assert!(!empty.persistence_throttled());
        assert_eq!(empty.tracked_paths_capacity(), 3);
        assert_eq!(empty.tracked_paths(), 0);
        assert_eq!(empty.metadata_capacity(), 0);
        assert_eq!(empty.metadata_entries(), 0);

        let file = cache.open("data", "v1", 3 * BLOCK);
        drop(file.read(0..16, None).await.unwrap());
        let cold = cache.stats();
        assert_eq!(cold.tracked_paths(), 1);
        assert_eq!(cold.memory_used_bytes(), BLOCK);
        assert_eq!(cold.remote_gets(), 1);
        assert_eq!(cold.remote_bytes_read(), BLOCK);
        let first = file.try_read_memory(0..8192).unwrap();
        let second = file.read(4096..16384, None).await.unwrap();
        assert_eq!(cache.stats().memory_pinned_bytes(), BLOCK);
        drop(first);
        assert_eq!(cache.stats().memory_pinned_bytes(), BLOCK);
        drop(second);
        assert_eq!(cache.stats(), cold);

        drop(file.read(BLOCK..3 * BLOCK, None).await.unwrap());
        let full = cache.stats();
        assert_eq!(full.memory_used_bytes(), 2 * BLOCK);
        assert_eq!(full.evicted_blocks(), 1);
        assert_eq!(full.remote_bytes_read(), 3 * BLOCK);
    });
}
