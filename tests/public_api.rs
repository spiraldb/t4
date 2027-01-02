#![cfg(test)]
//! These tests use only the API that applications can call.

use std::fmt::Debug;
use std::future::pending;
use std::ops::Range;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use bytes::Bytes;
use futures_util::stream;
use pollster::block_on;
use t4::CacheBuilder;
use t4::CacheMode;
use t4::CacheStats;
use t4::Error;
use t4::ObjectVersion;
use t4::ReadIntent;
use t4::RemoteByteStream;
use t4::RemoteCache;
use t4::RemoteError;
use t4::RemoteFile;
use t4::RemoteResult;
use t4::RemoteStorage;
use t4::Result;

const BLOCK: u64 = 1 << 20;

struct Source;

#[async_trait]
impl RemoteStorage for Source {
    async fn get(
        &self,
        path: &str,
        version: Option<&str>,
        range: Range<u64>,
    ) -> RemoteResult<RemoteByteStream> {
        assert_eq!(path, "file");
        assert!(version.is_none() || version == Some("v1"));
        let bytes = Bytes::from_static(b"data")
            .slice(usize::try_from(range.start).unwrap()..usize::try_from(range.end).unwrap());
        Ok(Box::pin(stream::iter([Ok(bytes)])))
    }
}

#[test]
fn remote_reads_and_retirement() {
    fn assert_same<T: Eq + Debug>(left: T, right: T) {
        assert_eq!(left, right);
    }

    block_on(async {
        let builder: CacheBuilder<RemoteCache> = RemoteCache::builder(Arc::new(Source))
            .with_memory_capacity(BLOCK)
            .with_zero_copy_min_bytes(4096)
            .with_max_tracked_paths(8)
            .with_direct_io(false)
            .with_bypass_below(2)
            .with_sleep(|_| Box::pin(pending()))
            .with_in_flight_wait_timeout(Duration::from_secs(5))
            .with_network_bytes_in_flight(BLOCK)
            .with_straggler_quantile(Some(0.9))
            .with_footer_racing(false);
        let cache = builder.build().unwrap();
        let tag = ObjectVersion::Tag("v1".to_owned());
        let file: RemoteFile = cache.open("file", tag.clone(), 4);
        assert_eq!(file.path(), "file");
        assert_eq!(file.object_version(), &tag);
        assert_eq!(tag.as_tag(), Some("v1"));
        assert_eq!(file.size(), 4);
        assert_eq!(
            file.read(0..4, Some(ReadIntent::Latency)).await.unwrap(),
            "data"
        );
        assert_eq!(file.try_read_memory(1..3).unwrap(), "at");
        assert_eq!(cache.known_size("file", &tag).await, Some(4));

        let stats: CacheStats = cache.stats();
        assert_same(stats, cache.stats());
        assert_eq!(stats.mode(), CacheMode::InProcess);
        assert!(stats.disk_healthy());
        assert!(stats.persistence_healthy());
        assert_eq!(stats.memory_capacity_bytes(), BLOCK);
        assert_eq!(stats.memory_used_bytes(), BLOCK);
        assert_eq!(stats.memory_pinned_bytes(), 0);
        assert_eq!(stats.disk_capacity_bytes(), 0);
        assert_eq!(stats.disk_used_bytes(), 0);
        assert_eq!(stats.tracked_paths(), 1);
        assert_eq!(stats.remote_gets(), 1);
        assert_eq!(stats.remote_bytes_read(), 4);
        assert_eq!(stats.evicted_blocks(), 0);

        cache.invalidate("file").await;
        assert_eq!(cache.known_size("file", &tag).await, None);
        let committed = cache
            .admit_committed(
                "file",
                ObjectVersion::Immutable,
                [Bytes::from_static(b"data")],
            )
            .await;
        assert_eq!(
            committed.read(0..4, Some(ReadIntent::Warm)).await.unwrap(),
            "data"
        );
        assert_eq!(cache.stats().remote_gets(), 1);
        cache.invalidate_all().await;
        assert_eq!(
            cache.known_size("file", &ObjectVersion::Immutable).await,
            None
        );
        let direct = cache.open("file", ObjectVersion::Uncached, 4);
        assert_eq!(
            direct
                .read(1..3, Some(ReadIntent::Throughput))
                .await
                .unwrap(),
            "at"
        );
        let error: RemoteError = direct.read(4..5, None).await.unwrap_err();
        assert!(matches!(
            error.downcast_ref::<Error>(),
            Some(Error::RangeOutOfBounds)
        ));
        cache.shutdown().await.unwrap();
    });
}

#[test]
fn sharing_requires_a_disk_file() {
    let result: Result<RemoteCache> = RemoteCache::builder(Arc::new(Source))
        .with_memory_capacity(BLOCK)
        .with_multiprocess_sharing()
        .build();
    assert!(matches!(result, Err(Error::InvalidArgument(_))));
}

#[test]
fn disk_and_log_configuration() {
    let directory = tempfile::tempdir().unwrap();
    let result = RemoteCache::builder(Arc::new(Source))
        .with_memory_capacity(0)
        .with_disk_file(directory.path().join("data"), 2 * BLOCK)
        .with_disk_queue_depth(64)
        .with_log_file(directory.path().join("log"))
        .with_direct_io(false)
        .build();
    #[cfg(unix)]
    {
        let cache = result.unwrap();
        assert_eq!(cache.stats().disk_capacity_bytes(), 2 * BLOCK);
        block_on(cache.shutdown()).unwrap();
    }
    #[cfg(not(unix))]
    assert!(matches!(result, Err(Error::InvalidArgument(_))));
}

#[cfg(feature = "object-store")]
#[test]
fn object_handles_share_the_cached_range() {
    use object_store::ObjectStoreExt;
    use object_store::memory::InMemory;
    use object_store::path::Path;
    use t4::FileHandle;
    use t4::T4Caching;

    block_on(async {
        let path = Path::from("file");
        let cache = T4Caching::builder(Arc::new(InMemory::new()))
            .with_memory_capacity(BLOCK)
            .with_write_through(BLOCK)
            .build()
            .unwrap();
        cache.put(&path, "data".into()).await.unwrap();
        let file: FileHandle = cache.open(&path).await.unwrap();
        assert_eq!(file.meta().location, path);
        assert_eq!(cache.known_size(&path).await, Some(4));
        assert_eq!(file.try_read_memory(1..3).unwrap(), "at");
        let listed = cache.open_listed(file.meta().clone());
        assert_eq!(listed.read(0..4, None).await.unwrap(), "data");
        assert_eq!(cache.get_range(&path, 2..4).await.unwrap(), "ta");
        assert_eq!(cache.stats().remote_gets(), 0);
        cache.invalidate(&path).await;
        assert_eq!(cache.known_size(&path).await, None);
        assert!(file.try_read_memory(0..4).is_none());
        assert_eq!(cache.get_range(&path, 0..4).await.unwrap(), "data");
        cache.invalidate_all().await;
        assert!(listed.try_read_memory(0..4).is_none());
        cache.shutdown().await.unwrap();
    });
}

#[cfg(feature = "simulation")]
#[test]
fn virtual_time_and_manual_disk_progress() {
    use std::task::Context;
    use std::task::Waker;

    use t4::sim::IoCompletionOrder;
    use t4::sim::Simulation;

    let clock = Simulation::new(7);
    assert_eq!(clock.seed(), 7);
    let delay = Duration::from_secs(1);
    let mut timer = clock.sleep(delay);
    let mut cx = Context::from_waker(Waker::noop());
    assert!(timer.as_mut().poll(&mut cx).is_pending());
    assert_eq!(clock.next_timer_deadline(), Some(delay));
    assert_eq!(clock.advance_time(delay), 1);
    assert_eq!(clock.now(), delay);
    assert!(timer.as_mut().poll(&mut cx).is_ready());

    let sim = Simulation::manual(9);
    assert_eq!(sim.completion_order(), IoCompletionOrder::Fifo);
    sim.set_completion_order(IoCompletionOrder::SeededRandom);
    assert_eq!(sim.completion_order(), IoCompletionOrder::SeededRandom);
    let build = || {
        RemoteCache::builder(Arc::new(Source))
            .with_memory_capacity(0)
            .with_disk_file("data", 2 * BLOCK)
            .with_log_file("log")
            .with_simulation(&sim)
            .build()
            .unwrap()
    };
    let mut read_disk = |cache: &RemoteCache, range| {
        let file = cache.open("file", "v1", 4);
        let mut read = std::pin::pin!(file.read(range, None));
        assert!(read.as_mut().poll(&mut cx).is_pending());
        assert!(sim.run_until_idle() > 0);
        block_on(read).unwrap()
    };
    let cache = build();
    let file = cache.open("file", "v1", 4);
    assert_eq!(block_on(file.read(0..4, None)).unwrap(), "data");
    drop(file);
    assert!(sim.has_pending_work());
    assert!(sim.step());
    sim.run_until_idle();
    assert!(!sim.has_pending_work());
    assert_eq!(cache.stats().disk_used_bytes(), BLOCK);

    sim.set_completion_order(IoCompletionOrder::Lifo);
    assert_eq!(read_disk(&cache, 1..3), "at");
    assert_eq!(cache.stats().remote_gets(), 1);

    // The next batch flushes the first block's log entry before it submits its own write.
    block_on(cache.admit_committed("other", "v1", [Bytes::from_static(b"next")]));
    assert!(sim.step());
    assert!(sim.has_pending_work());
    sim.crash_process();
    drop(cache);

    let cache = build();
    assert_eq!(block_on(cache.known_size("file", &"v1".into())), Some(4));
    assert_eq!(read_disk(&cache, 0..4), "data");
    assert_eq!(cache.stats().remote_gets(), 0);
    sim.reboot_host();
    drop(cache);
    let cache = build();
    assert_eq!(block_on(cache.known_size("file", &"v1".into())), None);
}
