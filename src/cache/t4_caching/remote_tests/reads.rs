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
fn shared_client_shutdown_returns_invalid_argument_while_owner_flushes_log() {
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

    let client_res = block_on(client.shutdown());
    assert!(
        matches!(client_res, Err(crate::Error::InvalidArgument(_))),
        "shared client shutdown must return InvalidArgument, got {client_res:?}"
    );

    let len_before = std::fs::metadata(&log_path).unwrap().len();
    block_on(owner.shutdown()).unwrap();
    let len_after = std::fs::metadata(&log_path).unwrap().len();
    assert!(
        len_after > len_before,
        "owner shutdown must flush pending persistence log entries ({len_before} -> {len_after})"
    );
}
