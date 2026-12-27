use super::*;

#[test]
fn immutable_and_versioned_reads_use_distinct_keys() {
    let source = TestStorage::versioned_table();
    let builder = source.builder();
    assert!(format!("{builder:?}").starts_with("RemoteCacheBuilder"));
    let cache = builder.build().unwrap();
    assert!(format!("{cache:?}").starts_with("RemoteCache"));
    let immutable = cache.open("file", None, 4);
    assert_eq!(immutable.path(), "file");
    assert_eq!(immutable.version(), None);
    assert_eq!(immutable.size(), 4);
    assert!(format!("{immutable:?}").contains("RemoteFile"));
    let empty = cache.open("file", Some(String::new()), 4);
    let nul = cache.open("file", Some("\0".into()), 4);
    let v1 = cache.open("file", Some("v1".into()), 4);
    let empty_path_immutable = cache.open("", None, 4);
    let empty_path_versioned = cache.open("", Some(String::new()), 4);
    assert_eq!(source.get_count(), 0);
    assert!(block_on(immutable.read(4..5, None)).is_err());
    for (file, expected) in [
        (&immutable, "abcd"),
        (&empty, "efgh"),
        (&nul, "mnop"),
        (&v1, "ijkl"),
        (&empty_path_immutable, "qrst"),
        (&empty_path_versioned, "uvwx"),
    ] {
        assert_eq!(file.try_read_memory(0..4), None);
        assert_eq!(block_on(file.read(0..4, None)).unwrap(), expected);
        assert_eq!(file.try_read_memory(1..9).unwrap(), &expected[1..]);
        assert_eq!(block_on(file.read(0..4, None)).unwrap(), expected);
    }
    assert_eq!(immutable.try_read_memory(0..4).unwrap(), "abcd");
    assert_eq!(
        source.recorded_versions(),
        [
            ("file".into(), None),
            ("file".into(), Some(String::new())),
            ("file".into(), Some("\0".into())),
            ("file".into(), Some("v1".into())),
            (String::new(), None),
            (String::new(), Some(String::new())),
        ]
    );
    assert!(
        block_on(
            cache
                .open("file", Some("unknown".into()), 4)
                .read(0..4, None)
        )
        .is_err()
    );
}

#[test]
fn failed_stale_read_preserves_warm_newer_version() {
    let v2 = Bytes::from(vec![0x22u8; 200]);
    let v2_for_source = v2.clone();
    let source = TestStorage::new(move |_, version, range| {
        if version != Some("v2") {
            return Err("version mismatch".into());
        }
        let slice = v2_for_source.slice(range.start as usize..range.end as usize);
        Ok(Box::pin(stream::iter([Ok(slice)])))
    });
    let cache = RemoteCache::builder(Arc::clone(&source) as Arc<dyn RemoteStorage>)
        .with_memory_capacity(2 << 20)
        .build()
        .unwrap();

    let rf_v2 = cache.open("obj", Some("v2".into()), 200);
    assert_eq!(block_on(rf_v2.read(0..200, None)).unwrap(), v2);
    assert_eq!(source.get_count(), 1);

    let rf_v1 = cache.open("obj", Some("v1".into()), 100);
    assert!(block_on(rf_v1.read(0..50, None)).is_err());
    assert_eq!(source.get_count(), 2);

    assert_eq!(rf_v2.try_read_memory(0..200), Some(v2.clone()));
    assert_eq!(block_on(rf_v2.read(0..200, None)).unwrap(), v2);
    assert_eq!(source.get_count(), 2);
}

#[cfg(unix)]
#[test]
fn shared_cache_preserves_immutable_keys_across_restart() {
    let dir = tempfile::tempdir().unwrap();
    let source = TestStorage::versioned_table();
    let build = || {
        source
            .disk_builder(&dir)
            .with_multiprocess_sharing()
            .with_placement_policy(|sizes| FixedPlacementPolicy::new(sizes, Admit::Disk))
            .build()
            .unwrap()
    };
    let cases = [
        ("file", None, "abcd"),
        ("file", Some(String::new()), "efgh"),
        ("other", None, "1234"),
        ("other", Some("\0".into()), "5678"),
        ("", None, "qrst"),
        ("", Some(String::new()), "uvwx"),
    ];
    {
        let owner = build();
        let client = build();
        let connection = client.inner.cache_store().owner_connection().unwrap();
        for (path, version, expected) in &cases {
            assert_eq!(
                block_on(client.open(*path, version.clone(), 4).read(0..4, None)).unwrap(),
                *expected
            );
        }
        assert!(connection.socket_bytes().0 > 0);
        let store = owner.inner.cache_store();
        let cache = store.owned().unwrap();
        cache.wait_for_disk_writes();
        assert_eq!(cache.waiting_reads(), 0);
    }
    let again = build();
    for (path, version, expected) in &cases {
        assert_eq!(
            block_on(again.open(*path, version.clone(), 4).read(0..4, None)).unwrap(),
            *expected
        );
    }
    assert_eq!(source.get_count(), cases.len());
}

#[test]
fn reads_preserve_page_offset_alignment_on_cached_and_fallback_paths() {
    let data = Bytes::from((0u32..8192).map(|i| (i % 251) as u8).collect::<Vec<_>>());
    let source = TestStorage::bytes(data.clone());
    let cache = RemoteCache::builder(source.clone())
        .with_memory_capacity(4 << 20)
        .build()
        .unwrap();
    let offset = 13u64;
    let range = offset..5000;
    let expected = data.slice(range.start as usize..range.end as usize);

    // Cached immutable path: cold miss, warm hit, and try_read_memory.
    let cached = cache.open("aligned", None, data.len() as u64);
    let cold = block_on(cached.read(range.clone(), None)).unwrap();
    assert_eq!(cold, expected);
    assert_eq!(cold.as_ptr() as usize % crate::PAGE_SIZE, offset as usize);
    let warm = block_on(cached.read(range.clone(), None)).unwrap();
    assert_eq!(warm, expected);
    assert_eq!(warm.as_ptr() as usize % crate::PAGE_SIZE, offset as usize);
    let mem = cached.try_read_memory(range.clone()).unwrap();
    assert_eq!(mem, expected);
    assert_eq!(mem.as_ptr() as usize % crate::PAGE_SIZE, offset as usize);
    assert_eq!(source.get_count(), 1);

    // 1024-byte immutable path exceeds the 1023-byte limit and falls back cleanly.
    let long_path = "a".repeat(1024);
    let uncacheable = cache.open(long_path.clone(), None, data.len() as u64);
    let fallback = block_on(uncacheable.read(range.clone(), None)).unwrap();
    assert_eq!(fallback, expected);
    assert_eq!(
        fallback.as_ptr() as usize % crate::PAGE_SIZE,
        offset as usize
    );
    assert_eq!(uncacheable.try_read_memory(range.clone()), None);
    assert_eq!(source.get_count(), 2);

    // Same 1024-byte path WITH a version still caches.
    let versioned_long = cache.open(long_path, Some("v1".into()), data.len() as u64);
    let first = block_on(versioned_long.read(range.clone(), None)).unwrap();
    assert_eq!(first, expected);
    assert_eq!(first.as_ptr() as usize % crate::PAGE_SIZE, offset as usize);
    assert_eq!(
        versioned_long.try_read_memory(range.clone()),
        Some(expected.clone())
    );
    assert_eq!(source.get_count(), 3);

    // Admit::Bypass path also preserves page-offset alignment.
    let bypass_cache = RemoteCache::builder(source.clone())
        .with_memory_capacity(4 << 20)
        .with_placement_policy(|sizes| FixedPlacementPolicy::new(sizes, Admit::Bypass))
        .build()
        .unwrap();
    let bypassed = bypass_cache.open("bypassed", None, data.len() as u64);
    let bytes = block_on(bypassed.read(range, None)).unwrap();
    assert_eq!(bytes, expected);
    assert_eq!(bytes.as_ptr() as usize % crate::PAGE_SIZE, offset as usize);
    assert_eq!(source.get_count(), 4);
}

#[test]
fn short_and_oversized_remote_bodies_fail_fast() {
    let polls = Arc::new(AtomicUsize::new(0));
    let chunks = Arc::new(Mutex::new(vec![Bytes::from_static(b"ab")]));
    let source = TestStorage::scripted_chunks(Arc::clone(&chunks), Arc::clone(&polls));
    let cache = RemoteCache::builder(source)
        .with_memory_capacity(4 << 20)
        .build()
        .unwrap();
    // Force ReadOutput::collect_range fallback using a >1023-byte immutable path.
    let file = cache.open("x".repeat(1024), None, 4);
    assert!(block_on(file.read(0..4, None)).is_err());
    assert_eq!(polls.load(Ordering::Relaxed), 1);

    // Oversized first chunk must fail without polling the trailing chunk.
    polls.store(0, Ordering::Relaxed);
    *chunks.lock().unwrap() = vec![
        Bytes::from_static(b"abcde"),
        Bytes::from_static(b"never-polled"),
    ];
    assert!(block_on(file.read(0..4, None)).is_err());
    assert_eq!(polls.load(Ordering::Relaxed), 1);
}

struct RecordingPlacement {
    inner: FixedPlacementPolicy,
    paths: Arc<Mutex<Vec<Vec<u8>>>>,
}

impl PlacementPolicy for RecordingPlacement {
    fn on_memory_hit(&self, chunk: ChunkId, read: &BlockRead<'_>) {
        self.paths.lock().unwrap().push(read.path().to_vec());
        self.inner.on_memory_hit(chunk, read);
    }

    fn on_disk_hit(&self, chunk: ChunkId, read: &BlockRead<'_>) -> DiskHit {
        self.paths.lock().unwrap().push(read.path().to_vec());
        self.inner.on_disk_hit(chunk, read)
    }

    fn on_remote_read(&self, read: &BlockRead<'_>) -> Admit {
        self.paths.lock().unwrap().push(read.path().to_vec());
        self.inner.on_remote_read(read)
    }

    fn on_admit(&self, tier: Tier, chunk: ChunkId, block: crate::cache::BlockKey) {
        self.inner.on_admit(tier, chunk, block)
    }

    fn pick_memory_victims(&self, count: usize) -> Vec<MemoryVictim> {
        self.inner.pick_memory_victims(count)
    }

    fn pick_disk_victims(&self, count: usize) -> Vec<ChunkId> {
        self.inner.pick_disk_victims(count)
    }
}

struct RecordingReads {
    inner: FetchRuns,
    plan_paths: Arc<Mutex<Vec<Vec<u8>>>>,
    io_paths: Arc<Mutex<Vec<Vec<u8>>>>,
}

impl ReadPolicy for RecordingReads {
    fn plan(&self, read: &LocatedRead<'_>) -> ReadPlan {
        self.plan_paths.lock().unwrap().push(read.path().to_vec());
        self.inner.plan(read)
    }

    fn on_io(&self, event: &IoEvent<'_>) {
        if let Io::Get { path, .. } = event.io() {
            self.io_paths.lock().unwrap().push(path.to_vec());
        }
        self.inner.on_io(event);
    }
}

#[test]
fn policies_observe_unprefixed_path_for_immutable_files() {
    let data = Bytes::from_static(b"hello world");
    let source = TestStorage::bytes(data.clone());
    let placement_paths = Arc::new(Mutex::new(Vec::new()));
    let plan_paths = Arc::new(Mutex::new(Vec::new()));
    let io_paths = Arc::new(Mutex::new(Vec::new()));
    let cache = RemoteCache::builder(source)
        .with_memory_capacity(4 << 20)
        .with_placement_policy({
            let paths = Arc::clone(&placement_paths);
            move |sizes| RecordingPlacement {
                inner: FixedPlacementPolicy::new(sizes, Admit::Memory),
                paths,
            }
        })
        .with_read_policy(RecordingReads {
            inner: FetchRuns::default(),
            plan_paths: Arc::clone(&plan_paths),
            io_paths: Arc::clone(&io_paths),
        })
        .build()
        .unwrap();

    let file = cache.open("dir/file.parquet", None, data.len() as u64);
    assert_eq!(
        block_on(file.read(0..data.len() as u64, None)).unwrap(),
        data
    );
    // Second read exercises on_hit path as well.
    assert_eq!(
        block_on(file.read(0..data.len() as u64, None)).unwrap(),
        data
    );

    let expected = b"dir/file.parquet".to_vec();
    let placement = placement_paths.lock().unwrap();
    assert!(!placement.is_empty());
    assert!(placement.iter().all(|path| path == &expected));
    let plans = plan_paths.lock().unwrap();
    assert!(!plans.is_empty());
    assert!(plans.iter().all(|path| path == &expected));
    let ios = io_paths.lock().unwrap();
    assert!(!ios.is_empty());
    assert!(ios.iter().all(|path| path == &expected));
}

#[test]
fn discarded_multi_piece_waiter_receives_aligned_bytes_from_single_get() {
    let mib = crate::cache::BLOCK_SIZE_U64;
    let data = Bytes::from((0..mib).map(|i| (i % 251) as u8).collect::<Vec<_>>());
    let (first_landed_tx, first_landed_rx) = std::sync::mpsc::channel();
    let (release_tx, release_rx) = std::sync::mpsc::channel();
    let source = TestStorage::multi_piece_gated(data.clone(), (first_landed_tx, release_rx));
    let cache = RemoteCache::builder(source.clone())
        .with_memory_capacity(4 << 20)
        .with_placement_policy(|sizes| FixedPlacementPolicy::new(sizes, Admit::Discard))
        .build()
        .unwrap();

    let first_file = cache.open("discarded", Some("v1".into()), mib);
    let first_handle = std::thread::spawn(move || block_on(first_file.read(0..10, None)));

    // Piece 1 has landed into Landing::Passing; now join a waiter needing bytes across all pieces.
    first_landed_rx.recv().unwrap();
    let waiter_offset = 4109u64;
    let waiter_range = waiter_offset..mib;
    let waiter_file = cache.open("discarded", Some("v1".into()), mib);
    let waiter_range_for_thread = waiter_range.clone();
    let waiter_handle =
        std::thread::spawn(move || block_on(waiter_file.read(waiter_range_for_thread, None)));

    let store = cache.inner.cache_store();
    let owned = store.owned().unwrap();
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
    while owned.waiting_reads() == 0 {
        assert!(
            std::time::Instant::now() < deadline,
            "timed out waiting for discarded waiter to join in-flight fetch"
        );
        std::thread::yield_now();
    }
    release_tx.send(()).unwrap();

    let first = first_handle.join().unwrap().unwrap();
    let waiter = waiter_handle.join().unwrap().unwrap();
    assert_eq!(first, data.slice(0..10));
    assert_eq!(first.as_ptr() as usize % crate::PAGE_SIZE, 0);
    assert_eq!(
        waiter,
        data.slice(waiter_range.start as usize..waiter_range.end as usize)
    );
    assert_eq!(
        waiter.as_ptr() as usize % crate::PAGE_SIZE,
        (waiter_offset % crate::PAGE_SIZE_U64) as usize
    );
    assert_eq!(source.get_count(), 1);

    // Discarded blocks are never cached: a subsequent read issues a new GET.
    let again = cache.open("discarded", Some("v1".into()), mib);
    assert_eq!(
        block_on(again.read(0..10, None)).unwrap(),
        data.slice(0..10)
    );
    assert_eq!(source.get_count(), 2);
}

#[test]
fn bounded_remote_cache_validates_zero_and_caps_tracked_paths() {
    let data = Bytes::from_static(b"0123456789abcdef");
    let source = TestStorage::bytes(data.clone());

    let zero_builder = RemoteCache::builder(source.clone())
        .with_memory_capacity(4 << 20)
        .with_max_tracked_paths(0);
    assert!(format!("{zero_builder:?}").contains("max_tracked_paths: Some(0)"));
    assert!(matches!(
        zero_builder.build(),
        Err(crate::Error::InvalidArgument(
            "max tracked paths must be > 0"
        ))
    ));

    let default_cache = RemoteCache::builder(source.clone())
        .with_memory_capacity(4 << 20)
        .build()
        .unwrap();
    assert_eq!(
        default_cache
            .inner
            .cache_store()
            .owned()
            .unwrap()
            .tracked_paths_capacity(),
        CacheBuilder::<RemoteCache>::DEFAULT_MIN_TRACKED_PATHS
    );

    let cache = RemoteCache::builder(source)
        .with_memory_capacity(4 << 20)
        .with_max_tracked_paths(3)
        .build()
        .unwrap();
    let store = cache.inner.cache_store();
    let owned = store.owned().unwrap();
    assert_eq!(owned.tracked_paths_capacity(), 3);

    for i in 0..20 {
        let file = cache.open(format!("obj-{i}"), Some("v1".into()), data.len() as u64);
        assert_eq!(block_on(file.read(0..16, None)).unwrap(), data);
        assert!(owned.tracked_paths_len() <= 3);
    }
}

#[cfg(unix)]
#[test]
fn shared_client_shutdown_disconnects_cleanly_while_owner_flushes_log() {
    let mib = crate::cache::BLOCK_SIZE_U64;
    let dir = tempfile::tempdir().unwrap();
    let cache_path = dir.path().join("shared.cache");
    let log_path = dir.path().join("shared.log");
    let data = Bytes::from(vec![0x7Cu8; mib as usize]);
    let source = TestStorage::bytes(data.clone());

    let build = || {
        RemoteCache::builder(source.clone())
            .with_memory_capacity(mib)
            .with_disk_file(&cache_path, 4 * mib)
            .with_log_file(&log_path)
            .with_direct_io(false)
            .with_multiprocess_sharing()
            .with_placement_policy(|sizes| FixedPlacementPolicy::new(sizes, Admit::Disk))
            .build()
            .unwrap()
    };

    let owner = build();
    let client = build();

    let cf = client.open("shared-obj", Some("v1".into()), mib);
    assert_eq!(
        block_on(cf.read(0..4096, None)).unwrap(),
        data.slice(0..4096)
    );

    block_on(client.shutdown()).expect("shared client shutdown disconnects cleanly");

    let len_before = std::fs::metadata(&log_path).unwrap().len();
    block_on(owner.shutdown()).unwrap();
    let len_after = std::fs::metadata(&log_path).unwrap().len();
    assert!(
        len_after > len_before,
        "owner shutdown must flush pending persistence log entries ({len_before} -> {len_after})"
    );
}

#[test]
fn only_a_timer_enables_the_default_late_race() {
    use crate::cache::policy::{BlockSource, RaceStragglers};

    let source = TestStorage::bytes(Bytes::new());
    let read = LocatedRead::new(b"f", 4, 0..4, None, 0, &[BlockSource::Remote]);
    let plan = |builder: RemoteCacheBuilder| builder.build().unwrap().inner.reads.plan(&read);
    assert_eq!(plan(source.builder()), FetchRuns::default().plan(&read));
    let timed = source
        .builder()
        .with_sleep(|_| Box::pin(std::future::pending()));
    assert_eq!(
        plan(timed).gets()[0].late_race(),
        Some(RaceStragglers::START)
    );
}

#[derive(Clone, Default)]
struct GetEvents(Arc<Mutex<Vec<(u8, crate::cache::policy::IoPhase)>>>);

impl ReadPolicy for GetEvents {
    fn plan(&self, read: &LocatedRead<'_>) -> ReadPlan {
        FetchRuns::default().plan(read)
    }

    fn on_io(&self, event: &IoEvent<'_>) {
        if let Io::Get { racer, .. } = event.io() {
            self.0.lock().unwrap().push((*racer, event.phase()));
        }
    }
}

#[test]
fn uncached_reads_hold_the_cap_until_body_completion_or_drop() {
    use crate::cache::policy::IoPhase::*;
    let events = GetEvents::default();
    let source = TestStorage::stall_first(Bytes::from_static(b"abcdefgh"), Arc::default());
    let cache = source
        .builder()
        .with_network_rate(4, std::time::Duration::from_secs(1))
        .with_read_policy(events.clone())
        .build()
        .unwrap();
    let file = cache.open("x".repeat(1024), None, 8);
    let mut first = Box::pin(file.read(0..4, None));
    let mut second = Box::pin(file.read(4..6, None));
    let mut third = Box::pin(file.read(6..8, None));
    let mut cx = std::task::Context::from_waker(futures_util::task::noop_waker_ref());
    assert!(first.as_mut().poll(&mut cx).is_pending());
    assert!(second.as_mut().poll(&mut cx).is_pending());
    assert!(third.as_mut().poll(&mut cx).is_pending());
    assert_eq!(cache.inner.network.bytes_in_flight(), 4);
    assert_eq!(source.get_count(), 1);
    drop(first);
    let bytes = block_on(second).unwrap();
    assert_eq!(bytes, "ef");
    assert_eq!(bytes.as_ptr() as usize % crate::PAGE_SIZE, 4);
    let tail = block_on(third).unwrap();
    assert_eq!(tail, "gh");
    assert_eq!(tail.as_ptr() as usize % crate::PAGE_SIZE, 6);
    assert_eq!(source.get_count(), 3, "uncached waiters must not merge");
    assert_eq!(cache.inner.network.bytes_in_flight(), 0);
    assert!(matches!(
        events.0.lock().unwrap().as_slice(),
        [
            (0, Started),
            (0, Answered { .. }),
            (0, Cancelled { .. }),
            (0, Started),
            (0, Answered { .. }),
            (0, Finished { bytes: 2, .. }),
            (0, Landed { .. }),
            (0, Started),
            (0, Answered { .. }),
            (0, Finished { bytes: 2, .. }),
            (0, Landed { .. })
        ]
    ));
}

#[test]
fn arbtest_mixed_cached_and_uncached_reads_respect_cap_and_release_on_drop() {
    use crate::cache::policy::IoPhase::*;
    use futures_util::StreamExt;
    use std::sync::atomic::AtomicBool;

    arbtest::arbtest(|u| {
        let cap = u.int_in_range(6u64..=18)?;
        let oversized_len = cap + 4;
        let file_len = 32usize;
        let data = Bytes::from(
            (0..file_len)
                .map(|i| b'A' + (i as u8 % 26))
                .collect::<Vec<_>>(),
        );
        let gates: Arc<Mutex<Vec<Arc<AtomicBool>>>> = Arc::default();
        let queue = Arc::clone(&gates);
        let body = data.clone();
        let source = TestStorage::new(move |_, _, range| {
            let slice = body.slice(range.start as usize..range.end as usize);
            let mid = slice.len() / 2;
            let (head, tail) = (slice.slice(..mid), slice.slice(mid..));
            let released = Arc::new(AtomicBool::new(false));
            queue.lock().unwrap().push(Arc::clone(&released));
            let tail_stream = stream::once(std::future::poll_fn(move |_| {
                if released.load(Ordering::Relaxed) {
                    std::task::Poll::Ready(Ok(tail.clone()))
                } else {
                    std::task::Poll::Pending
                }
            }));
            Ok(Box::pin(stream::iter([Ok(head)]).chain(tail_stream)))
        });
        let events = GetEvents::default();
        let cache = source
            .builder()
            .with_network_rate(cap, std::time::Duration::from_secs(1))
            .with_placement_policy(|sizes| FixedPlacementPolicy::new(sizes, Admit::Discard))
            .with_read_policy(events.clone())
            .build()
            .unwrap();
        let cached = [
            cache.open("c0", None, 6),
            cache.open("c1", None, 6),
            cache.open("c2", None, 6),
            cache.open("c3", None, 6),
        ];
        let oversized = cache.open("big", None, oversized_len);
        let uncached = cache.open("u".repeat(1025), None, file_len as u64);

        let count = u.int_in_range(1usize..=8)?;
        let mut active: Vec<(BoxFuture<'_, Bytes>, Bytes, bool)> = Vec::with_capacity(count);
        for _ in 0..count {
            let cancel = u.ratio(1, 3)?;
            let kind = u.int_in_range(0u8..=5)?;
            let (file, limit) = match kind {
                0..=3 => (&cached[kind as usize], 6),
                4 => (&oversized, oversized_len),
                _ => (&uncached, file_len as u64),
            };
            let start = u.int_in_range(0u64..=(limit - 1))?;
            let max_len = if kind == 5 {
                cap.min(limit - start)
            } else {
                limit - start
            };
            let len = u.int_in_range(1u64..=max_len)?;
            let range = start..(start + len);
            let expected = data.slice(range.start as usize..range.end as usize);
            let fut: BoxFuture<'_, Bytes> =
                Box::pin(async move { file.read(range, None).await.unwrap() });
            active.push((fut, expected, cancel));
        }

        let check_cap = || {
            let in_flight = cache.inner.network.bytes_in_flight();
            assert!(
                in_flight <= cap || in_flight == oversized_len,
                "in_flight {in_flight} violated cap {cap} (oversized={oversized_len})",
            );
        };
        let mut cx = std::task::Context::from_waker(futures_util::task::noop_waker_ref());
        while !active.is_empty() {
            let mut idx = 0;
            while idx < active.len() {
                match active[idx].0.as_mut().poll(&mut cx) {
                    std::task::Poll::Ready(got) => {
                        let (_, expected, _) = active.remove(idx);
                        assert_eq!(got, expected);
                    }
                    std::task::Poll::Pending => {
                        check_cap();
                        if active[idx].2 {
                            let _ = active.remove(idx);
                        } else {
                            idx += 1;
                        }
                    }
                }
                check_cap();
            }
            let pending_gates: Vec<_> = gates.lock().unwrap().drain(..).collect();
            for gate in pending_gates {
                gate.store(true, Ordering::Relaxed);
            }
        }

        assert_eq!(cache.inner.network.bytes_in_flight(), 0);
        let recorded = events.0.lock().unwrap();
        let starts = recorded
            .iter()
            .filter(|(_, p)| matches!(p, Started))
            .count();
        let terminals = recorded
            .iter()
            .filter(|(_, p)| matches!(p, Landed { .. } | Failed { .. } | Cancelled { .. }))
            .count();
        assert_eq!(
            starts, terminals,
            "every Started GET must emit one terminal phase"
        );
        Ok(())
    })
    .budget_ms(200)
    .run();
}

#[test]
fn a_late_winner_reports_the_outcome_of_its_block_writes() {
    use crate::cache::FileVersionId;
    use crate::cache::cache_stores::{CacheStoreFetch, FileVersionKey, VersionIdSource};
    use crate::cache::policy::IoPhase::*;
    use std::num::NonZeroU8;
    use std::time::Duration;

    #[derive(Clone, Copy)]
    enum Stop {
        RejectPiece,
        RejectFinish,
        StallPiece,
        StallFinish,
    }

    impl CacheStoreFetch<'static> for Stop {
        fn range(&self) -> Range<u64> {
            0..4
        }
        fn file(&self) -> FileVersionKey {
            FileVersionKey::new(VersionIdSource::OwnCache, FileVersionId::new(1))
        }
        fn race(&self) -> NonZeroU8 {
            NonZeroU8::MIN
        }
        fn late_race(&self) -> Option<Duration> {
            Some(Duration::ZERO)
        }
        fn land(&mut self, piece: Bytes) -> BoxFuture<'_, crate::Result<()>> {
            assert_eq!(piece, "abcd");
            Box::pin(async move {
                match self {
                    Self::RejectPiece => Err(crate::Error::RangeOutOfBounds),
                    Self::StallPiece => std::future::pending().await,
                    _ => Ok(()),
                }
            })
        }
        fn finish(self: Box<Self>) -> BoxFuture<'static, crate::Result<()>> {
            Box::pin(async move {
                match *self {
                    Self::RejectFinish => Err(crate::Error::RangeOutOfBounds),
                    Self::StallFinish => std::future::pending().await,
                    _ => unreachable!(),
                }
            })
        }
    }

    for stop in [
        Stop::RejectPiece,
        Stop::RejectFinish,
        Stop::StallPiece,
        Stop::StallFinish,
    ] {
        let source = TestStorage::stall_first(Bytes::from_static(b"abcd"), Arc::default());
        let events = GetEvents::default();
        let cache = source
            .builder()
            .with_read_policy(events.clone())
            .with_sleep(|_| panic!("the deadline already passed"))
            .build()
            .unwrap();
        let file = cache.open("f", None, 4);
        let mut fetch = Box::pin(cache.inner.network.fetch(&file, Box::new(stop)));
        let mut cx = std::task::Context::from_waker(futures_util::task::noop_waker_ref());
        let result = fetch.as_mut().poll(&mut cx);
        let stalls = matches!(stop, Stop::StallPiece | Stop::StallFinish);
        assert_eq!(result.is_pending(), stalls);
        assert!(!matches!(result, std::task::Poll::Ready(Ok(()))));
        drop(fetch);
        let phases: Vec<_> = events
            .0
            .lock()
            .unwrap()
            .iter()
            .filter_map(|&(racer, phase)| (racer == 1).then_some(phase))
            .collect();
        assert!(
            matches!(phases.as_slice(), [Started, Answered { .. }, Cancelled { .. }] if stalls)
                || matches!(phases.as_slice(), [Started, Answered { .. }, Failed { .. }] if !stalls),
            "{phases:?}"
        );
        assert_eq!(cache.inner.network.bytes_in_flight(), 0);
    }
}

#[cfg(feature = "simulation")]
#[test]
fn healthy_large_gets_survive_a_footer_burst_and_both_sizes_race_on_stalls() {
    use crate::cache::policy::RaceStragglers;
    use std::time::Duration;

    let sim = crate::sim::Simulation::new(9);
    let large = 4 << 20;
    let small = 4096;
    let data = Bytes::from(vec![7; large]);
    let clock = sim.clone();
    let stall = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let stall_next = Arc::clone(&stall);
    let source = TestStorage::new(move |_, _, range| {
        clock.advance_time(Duration::from_millis(30));
        if stall_next.swap(false, Ordering::Relaxed) {
            return Ok(Box::pin(stream::pending()));
        }
        let bytes = data.slice(range.start as usize..range.end as usize);
        let clock = clock.clone();
        Ok(Box::pin(stream::once(async move {
            if bytes.len() == large {
                clock.sleep(Duration::from_millis(80)).await;
            }
            Ok(bytes)
        })))
    });
    let cache = source
        .builder()
        .with_simulation(&sim)
        .with_placement_policy(|sizes| FixedPlacementPolicy::new(sizes, Admit::Discard))
        .build()
        .unwrap();
    let footer = cache.open("footer", None, small);
    let body = cache.open("body", None, large as u64);
    let mut cx = std::task::Context::from_waker(futures_util::task::noop_waker_ref());
    let healthy = |cx: &mut std::task::Context<'_>| {
        let mut read = Box::pin(body.read(0..body.size(), None));
        assert!(read.as_mut().poll(cx).is_pending());
        sim.advance_time(Duration::from_millis(80));
        assert!(matches!(
            read.as_mut().poll(cx),
            std::task::Poll::Ready(Ok(_))
        ));
    };
    for _ in 0..RaceStragglers::HEARD {
        healthy(&mut cx);
    }
    for _ in 0..RaceStragglers::HEARD {
        block_on(footer.read(0..small, None)).unwrap();
    }
    healthy(&mut cx);
    assert_eq!(source.get_count(), 2 * RaceStragglers::HEARD + 1);

    for (file, delay_us) in [(&footer, 30_078), (&body, 110_000)] {
        stall.store(true, Ordering::Relaxed);
        let before = source.get_count();
        let deadline = sim.now() + Duration::from_micros(delay_us);
        let mut read = Box::pin(file.read(0..file.size(), None));
        assert!(read.as_mut().poll(&mut cx).is_pending());
        assert_eq!(sim.next_timer_deadline(), Some(deadline));
        assert_eq!(source.get_count(), before + 1);
        sim.advance_time(deadline - sim.now());
        let mut result = read.as_mut().poll(&mut cx);
        assert_eq!(source.get_count(), before + 2);
        if result.is_pending() {
            sim.advance_time(Duration::from_millis(80));
            result = read.as_mut().poll(&mut cx);
        }
        assert!(matches!(result, std::task::Poll::Ready(Ok(_))));
    }
}

#[cfg(feature = "simulation")]
#[test]
fn streaming_late_racer_keeps_hung_primary_place_unfrozen() {
    use crate::cache::policy::{IoEvent, LocatedRead, PlannedGet, ReadPlan, ReadPolicy};
    use futures_util::StreamExt;
    use std::time::Duration;

    struct QuickLateRace;
    impl ReadPolicy for QuickLateRace {
        fn plan(&self, read: &LocatedRead<'_>) -> ReadPlan {
            ReadPlan::new(vec![
                PlannedGet::once(read.blocks()).with_late_race(Duration::from_millis(10)),
            ])
        }
        fn on_io(&self, _: &IoEvent<'_>) {}
    }

    let sim = crate::sim::Simulation::new(11);
    let mib = crate::cache::BLOCK_SIZE_U64;
    let half = (mib / 2) as usize;
    let data = Bytes::from(vec![9; mib as usize]);
    let clock = sim.clone();
    let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let call_count = Arc::clone(&calls);
    let source_data = data.clone();
    let source = TestStorage::new(move |path, _, range| {
        let n = call_count.fetch_add(1, Ordering::Relaxed);
        if path == "a" && n == 0 {
            // Primary racer 0 hangs indefinitely without delivering body bytes.
            return Ok(Box::pin(stream::pending()));
        }
        let bytes = source_data.slice(range.start as usize..range.end as usize);
        if path == "a" {
            // Late racer 1 streams two 512 KiB chunks at +15 ms and +45 ms.
            let first = bytes.slice(..half);
            let second = bytes.slice(half..);
            let c1 = clock.clone();
            let c2 = clock.clone();
            return Ok(Box::pin(
                stream::once(async move {
                    c1.sleep(Duration::from_millis(15)).await;
                    Ok(first)
                })
                .chain(stream::once(async move {
                    c2.sleep(Duration::from_millis(30)).await;
                    Ok(second)
                })),
            ));
        }
        Ok(Box::pin(stream::once(async move { Ok(bytes) })))
    });

    let cache = source
        .builder()
        .with_simulation(&sim)
        .with_network_rate(mib, Duration::from_secs(1))
        .with_in_flight_wait_timeout(Duration::from_millis(40))
        .with_read_policy(QuickLateRace)
        .build()
        .unwrap();

    let file_a = cache.open("a", Some("v1".into()), mib);
    let file_b = cache.open("b", Some("v1".into()), mib);
    let mut cx = std::task::Context::from_waker(futures_util::task::noop_waker_ref());

    // t = 0 ms: `a` starts racer 0 (1 MiB in flight) and schedules its 10 ms late-race timer.
    let mut read_a = Box::pin(file_a.read(0..mib, None));
    assert!(read_a.as_mut().poll(&mut cx).is_pending());
    assert_eq!(source.get_count(), 1);

    // t = 5 ms: `b` queues behind `a` and starts its 40 ms stall window [5 ms, 45 ms].
    sim.advance_time(Duration::from_millis(5));
    let mut read_b = Box::pin(file_b.read(0..mib, None));
    assert!(read_b.as_mut().poll(&mut cx).is_pending());

    // t = 10 ms: `a`'s late racer fires (GET #2).
    sim.advance_time(Duration::from_millis(5));
    assert!(read_a.as_mut().poll(&mut cx).is_pending());
    assert_eq!(source.get_count(), 2);

    // t = 25 ms: late racer streams its first 512 KiB chunk, recording progress on `a`'s place.
    sim.advance_time(Duration::from_millis(15));
    assert!(read_a.as_mut().poll(&mut cx).is_pending());

    // t = 45 ms: `b`'s 40 ms stall timer fires; because `a`'s late racer streamed at 25 ms,
    // `a` must NOT be frozen as stalled and `b` must remain queued under the 1 MiB cap.
    sim.advance_time(Duration::from_millis(20));
    assert!(read_b.as_mut().poll(&mut cx).is_pending());
    assert_eq!(cache.inner.network.stalled_bytes_in_flight(), 0);
    assert_eq!(cache.inner.network.bytes_in_flight(), mib);
    assert_eq!(source.get_count(), 2);

    // t = 55 ms: late racer finishes `a`, releasing the 1 MiB permit and admitting `b`.
    sim.advance_time(Duration::from_millis(10));
    assert!(matches!(
        read_a.as_mut().poll(&mut cx),
        std::task::Poll::Ready(Ok(ref got)) if got == &data
    ));
    assert!(matches!(
        read_b.as_mut().poll(&mut cx),
        std::task::Poll::Ready(Ok(ref got)) if got == &data
    ));
    assert_eq!(cache.inner.network.bytes_in_flight(), 0);
    assert_eq!(cache.inner.network.stalled_bytes_in_flight(), 0);
}
