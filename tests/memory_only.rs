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
use t4::RemoteByteStream;
use t4::RemoteCache;
use t4::RemoteResult;
use t4::RemoteStorage;

const PAGE_SIZE: usize = 4096;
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

#[cfg(feature = "__internal")]
#[test]
fn remote_cache_disk_admission_without_disk_serves_uncached() {
    use t4::__internal::policy::Admit;
    use t4::__internal::policy::FixedPlacementPolicy;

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
        assert_eq!(empty.tracked_paths(), 0);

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

#[test]
fn builder_rejects_invalid_read_settings() {
    let builder =
        || RemoteCache::builder(MemorySource::new(Bytes::new())).with_memory_capacity(BLOCK);
    for q in [
        0.0,
        1.0,
        -0.1,
        1.1,
        f64::NAN,
        f64::INFINITY,
        f64::NEG_INFINITY,
    ] {
        let result = builder()
            .with_sleep(|_| Box::pin(std::future::pending()))
            .with_straggler_quantile(Some(q))
            .build();
        assert!(
            matches!(
                result,
                Err(Error::InvalidArgument(
                    "straggler quantile must be strictly between 0 and 1"
                ))
            ),
            "{q}"
        );
    }
    assert!(matches!(
        builder().with_straggler_quantile(Some(0.9)).build(),
        Err(Error::InvalidArgument(
            "straggler racing requires with_sleep or with_simulation"
        ))
    ));
    assert!(matches!(
        builder().with_network_bytes_in_flight(0).build(),
        Err(Error::InvalidArgument(
            "the network's bytes in flight must be > 0"
        ))
    ));
}

#[derive(Default)]
struct PendingGets {
    started: AtomicUsize,
    retry: Option<Bytes>,
}

#[async_trait]
impl RemoteStorage for PendingGets {
    async fn get(
        &self,
        _path: &str,
        _version: Option<&str>,
        _range: Range<u64>,
    ) -> RemoteResult<RemoteByteStream> {
        if self.started.fetch_add(1, Ordering::Relaxed) > 0
            && let Some(bytes) = &self.retry
        {
            return Ok(Box::pin(stream::iter([Ok(bytes.clone())])));
        }
        std::future::pending().await
    }
}

impl PendingGets {
    // Keep all requests open so an immediate winner cannot cancel the other GETs before the first poll.
    fn count(
        &self,
        cache: &RemoteCache,
        path: &str,
        offset: u64,
        intent: Option<t4::ReadIntent>,
    ) -> usize {
        use futures_util::FutureExt;

        let file = cache.open(path, "v1", 4 * BLOCK);
        assert!(
            file.read(offset..offset + 1, intent)
                .now_or_never()
                .is_none()
        );
        self.started.swap(0, Ordering::Relaxed)
    }
}

#[test]
fn explicit_none_keeps_wait_timeouts_without_late_gets() {
    use std::time::Duration;

    use futures_util::FutureExt;
    use futures_util::lock::Mutex;

    let timeout = Duration::from_secs(10);
    let timer = Arc::new(Mutex::new(()));
    let gate = timer.try_lock().unwrap();
    let builder = |source: &Arc<PendingGets>| {
        let timer = Arc::clone(&timer);
        RemoteCache::builder(Arc::<PendingGets>::clone(source))
            .with_memory_capacity(BLOCK)
            .with_sleep(move |delay| {
                if delay < Duration::from_secs(1) {
                    return Box::pin(std::future::ready(()));
                }
                assert_eq!(delay, timeout);
                Box::pin(Arc::clone(&timer).lock_owned().map(drop))
            })
            .with_in_flight_wait_timeout(timeout)
    };
    let default = Arc::new(PendingGets::default());
    let cache = builder(&default).build().unwrap();
    assert_eq!(default.count(&cache, "data", 0, None), 2);

    let source = Arc::new(PendingGets {
        retry: Some(Bytes::from_static(b"data")),
        ..PendingGets::default()
    });
    let disabled = builder(&source)
        .with_straggler_quantile(None)
        .build()
        .unwrap();
    let file = disabled.open("data", "v1", 4);
    let mut first = std::pin::pin!(file.read(0..4, None));
    let mut waiter = std::pin::pin!(file.read(0..4, None));
    assert!(first.as_mut().now_or_never().is_none());
    assert!(waiter.as_mut().now_or_never().is_none());
    assert_eq!(source.started.load(Ordering::Relaxed), 1);

    drop(gate);
    assert_eq!(waiter.now_or_never().unwrap().unwrap(), "data");
    assert_eq!(source.started.load(Ordering::Relaxed), 2);
    assert_eq!(file.try_read_memory(0..4).unwrap(), "data");
}

#[test]
fn footer_races_respect_intent_and_compose_with_late_gets() {
    use t4::ReadIntent;

    let source = Arc::new(PendingGets::default());
    for late in [false, true] {
        let mut builder = RemoteCache::builder(Arc::<PendingGets>::clone(&source))
            .with_memory_capacity(BLOCK)
            .with_footer_racing(true);
        if late {
            builder = builder
                .with_straggler_quantile(Some(0.9))
                .with_sleep(|_| Box::pin(std::future::ready(())));
        }
        let cache = builder.build().unwrap();
        for path in ["data.parquet", "data.vortex", "data.bin"] {
            for intent in [
                None,
                Some(ReadIntent::Latency),
                Some(ReadIntent::Throughput),
                Some(ReadIntent::Warm),
                Some(ReadIntent::Bypass),
            ] {
                let normal = matches!(intent, None | Some(ReadIntent::Latency));
                for offset in [2 * BLOCK - 1, 2 * BLOCK, 4 * BLOCK - 1] {
                    let footer = path != "data.bin" && offset >= 2 * BLOCK;
                    let expected = 1 + usize::from(normal && footer) + usize::from(normal && late);
                    assert_eq!(
                        source.count(&cache, path, offset, intent),
                        expected,
                        "{path} {offset} {intent:?} {late}"
                    );
                }
            }
        }
    }
}

#[cfg(feature = "object-store")]
#[test]
fn write_through_budget_controls_admission_across_clones() {
    use object_store::ObjectStoreExt;
    use object_store::memory::InMemory;
    use object_store::path::Path;
    use t4::T4Caching;

    pollster::block_on(async {
        for budget in [0, 64 << 20] {
            let cache = T4Caching::builder(Arc::new(InMemory::new()))
                .with_memory_capacity(BLOCK)
                .with_write_through(budget)
                .build()
                .unwrap();
            let path = Path::from("data");
            cache
                .clone()
                .put(&path, Bytes::from_static(b"data").into())
                .await
                .unwrap();
            assert_eq!(cache.get_range(&path, 0..4).await.unwrap(), "data");
            assert_eq!(cache.stats().remote_gets(), u64::from(budget == 0));
        }
    });
}
