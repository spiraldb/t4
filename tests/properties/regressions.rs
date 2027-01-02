use std::ops::Range;
use std::sync::Arc;

use async_trait::async_trait;
use bytes::Bytes;
use futures_util::stream;
use pollster::block_on;
use t4::RemoteByteStream;
use t4::RemoteCache;
use t4::RemoteResult;
use t4::RemoteStorage;
use t4_models::BLOCK_SIZE;
use t4_models::ByteRange;
use t4_models::ModelPlannedGet;
use t4_models::ObjectContent;
use t4_models::PAGE_SIZE;
use t4_models::PageAlignment;
use t4_models::ReadPlanOracle;

struct SingleObjectSource {
    content: ObjectContent,
}

impl SingleObjectSource {
    fn new(content: ObjectContent) -> Arc<Self> {
        Arc::new(Self { content })
    }
}

#[async_trait]
impl RemoteStorage for SingleObjectSource {
    async fn get(
        &self,
        _path: &str,
        _version: Option<&str>,
        range: Range<u64>,
    ) -> RemoteResult<RemoteByteStream> {
        let bytes = Bytes::from(self.content.bytes(range));
        Ok(Box::pin(stream::iter([Ok(bytes)])))
    }
}

struct RegressionRunner;

impl RegressionRunner {
    fn build_remote_caches(
        source: Arc<dyn RemoteStorage>,
        memory_blocks: u64,
    ) -> Vec<(Option<tempfile::TempDir>, RemoteCache)> {
        let mut caches = Vec::with_capacity(2);
        let mem_only = RemoteCache::builder(Arc::clone(&source))
            .with_memory_capacity(memory_blocks * BLOCK_SIZE)
            .build()
            .expect("memory-only RemoteCache builds");
        caches.push((None, mem_only));

        #[cfg(unix)]
        {
            let dir = tempfile::tempdir().expect("tempdir");
            let cache = RemoteCache::builder(source)
                .with_memory_capacity(memory_blocks * BLOCK_SIZE)
                .with_disk_file(dir.path().join("reg.cache"), 4 * BLOCK_SIZE)
                .with_direct_io(false)
                .build()
                .unwrap();
            caches.push((Some(dir), cache));
        }
        caches
    }

    #[cfg(feature = "object-store")]
    fn build_t4_caches(
        memory_blocks: u64,
    ) -> Vec<(
        Option<tempfile::TempDir>,
        Arc<object_store::memory::InMemory>,
        t4::T4Caching,
    )> {
        use object_store::ObjectStore;
        use object_store::memory::InMemory;
        use t4::T4Caching;

        let mut caches = Vec::with_capacity(2);
        let mem_store = Arc::new(InMemory::new());
        let mem_cache = T4Caching::builder(Arc::clone(&mem_store) as Arc<dyn ObjectStore>)
            .with_memory_capacity(memory_blocks * BLOCK_SIZE)
            .with_direct_io(false)
            .build()
            .expect("memory-only T4Caching builds");
        caches.push((None, mem_store, mem_cache));

        #[cfg(unix)]
        {
            let dir = tempfile::tempdir().expect("tempdir");
            let disk_store = Arc::new(InMemory::new());
            let cache = T4Caching::builder(Arc::clone(&disk_store) as Arc<dyn ObjectStore>)
                .with_memory_capacity(memory_blocks * BLOCK_SIZE)
                .with_disk_file(dir.path().join("reg.cache"), 4 * BLOCK_SIZE)
                .with_log_file(dir.path().join("reg.log"))
                .with_direct_io(false)
                .build()
                .unwrap();
            caches.push((Some(dir), disk_store, cache));
        }
        caches
    }
}

#[cfg(unix)]
#[test]
fn disk_only_remote_cache_evicts_and_replays_committed_bytes() {
    let dir = tempfile::tempdir().unwrap();
    let content = ObjectContent::new(17, 37);
    let build = || {
        RemoteCache::builder(SingleObjectSource::new(content))
            .with_memory_capacity(0)
            .with_disk_file(dir.path().join("cache"), BLOCK_SIZE)
            .with_log_file(dir.path().join("cache.log"))
            .with_disk_queue_depth(1)
            .with_direct_io(false)
            .build()
            .unwrap()
    };
    block_on(async {
        let cache = build();
        for path in ["first", "second"] {
            let file = cache.open(path, "v1", content.size());
            let range = 0..content.size();
            assert_eq!(
                file.read(range.clone(), None).await.unwrap(),
                content.bytes(range)
            );
        }
        cache.shutdown().await.unwrap();
        assert_eq!(cache.stats().memory_capacity_bytes(), 0);
        assert_eq!(cache.stats().remote_gets(), 2);
        assert_eq!(cache.stats().evicted_blocks(), 1);
        drop(cache);

        let cache = build();
        assert_eq!(cache.stats().disk_used_bytes(), BLOCK_SIZE);
        let bytes = Bytes::from_static(b"committed");
        let file = cache.admit_committed("third", "v1", [bytes.clone()]).await;
        let range = 0..file.size();
        assert!(file.try_read_memory(range.clone()).is_none());
        assert_eq!(file.read(range.clone(), None).await.unwrap(), bytes);
        drop(file);
        cache.shutdown().await.unwrap();
        assert_eq!(cache.stats().evicted_blocks(), 1);
        assert_eq!(cache.stats().remote_gets(), 0);
        drop(cache);

        let cache = build();
        let file = cache.open("third", "v1", range.end);
        assert_eq!(file.read(range, None).await.unwrap(), bytes);
        assert_eq!(cache.stats().remote_gets(), 0);
    });
}

#[test]
fn regression_zero_byte_object() {
    // ReadPlanOracle on 0-byte file.
    let oracle = ReadPlanOracle::new(0, 0, Vec::new());
    assert_eq!(oracle.file_blocks(), 0);
    assert!(oracle.accepts_bitmap(&[]));
    assert!(!oracle.accepts_bitmap(&[ModelPlannedGet::once(0..1)]));

    // RemoteCache (memory-only & disk-backed).
    let source = SingleObjectSource::new(ObjectContent::new(1, 0));
    for (_dir, cache) in RegressionRunner::build_remote_caches(source, 1) {
        let file = cache.open("empty", "v0", 0);
        assert!(file.try_read_memory(0..0).is_none());
        assert!(file.try_read_memory(0..1).is_none());
        block_on(async {
            assert!(file.read(0..0, None).await.is_err());
            assert!(file.read(0..1, None).await.is_err());
        });
    }

    // T4Caching (memory-only & disk-backed) under object-store feature.
    #[cfg(feature = "object-store")]
    {
        use object_store::GetOptions;
        use object_store::GetRange;
        use object_store::ObjectStore;
        use object_store::ObjectStoreExt;
        use object_store::path::Path;

        let path = Path::from("zero");
        for (_dir, store, cache) in RegressionRunner::build_t4_caches(1) {
            block_on(async {
                store.put(&path, Bytes::new().into()).await.unwrap();
                let meta = cache.head(&path).await.unwrap();
                assert_eq!(meta.size, 0);
                let got = cache.get(&path).await.unwrap();
                assert_eq!(got.range, 0..0);
                assert!(got.bytes().await.unwrap().is_empty());

                let suffix_zero = cache
                    .get_opts(
                        &path,
                        GetOptions {
                            range: Some(GetRange::Suffix(0)),
                            ..Default::default()
                        },
                    )
                    .await
                    .unwrap();
                assert_eq!(suffix_zero.range, 0..0);
                assert!(suffix_zero.bytes().await.unwrap().is_empty());

                assert!(cache.get_range(&path, 0..1).await.is_err());

                let handle = cache.open_listed(meta);
                assert!(handle.try_read_memory(0..1).is_none());
                assert!(handle.read(0..1, None).await.is_err());
            });
        }
    }
}

#[test]
fn regression_exact_1mib_block_boundaries() {
    for (id, size) in [
        (10u64, BLOCK_SIZE),
        (11, 2 * BLOCK_SIZE),
        (12, 2 * BLOCK_SIZE + 1),
    ] {
        let content = ObjectContent::new(id, size);
        let source = SingleObjectSource::new(content);
        let probe_ranges = [
            0..1,
            PAGE_SIZE - 1..PAGE_SIZE + 1,
            BLOCK_SIZE - 1..BLOCK_SIZE,
            BLOCK_SIZE - PAGE_SIZE..BLOCK_SIZE,
            BLOCK_SIZE - 1..BLOCK_SIZE + 1,
            BLOCK_SIZE..2 * BLOCK_SIZE,
            BLOCK_SIZE..3 * BLOCK_SIZE,
        ];

        for (_dir, cache) in RegressionRunner::build_remote_caches(source, 2) {
            let file = cache.open("boundary", "v1", size);
            block_on(async {
                for range in &probe_ranges {
                    let expected = ByteRange::Bounded(range.clone()).resolve(size);
                    let actual = file.read(range.clone(), None).await;
                    match (actual, expected) {
                        (Ok(bytes), Some(resolved)) => {
                            assert_eq!(bytes.as_ref(), &content.bytes(resolved.clone())[..]);
                            PageAlignment::assert_offset(
                                &bytes,
                                resolved.start,
                                "boundary cold/warm read",
                            );
                            if let Some(mem) = file.try_read_memory(range.clone()) {
                                assert_eq!(mem.as_ref(), &content.bytes(resolved.clone())[..]);
                                PageAlignment::assert_offset(
                                    &mem,
                                    resolved.start,
                                    "boundary try_read_memory",
                                );
                            }
                        }
                        (Err(_), None) => {
                            assert!(file.try_read_memory(range.clone()).is_none());
                        }
                        (actual, expected) => panic!(
                            "boundary mismatch for size={size} range={range:?}: actual={actual:?}, expected={expected:?}"
                        ),
                    }
                }
            });
        }
    }
}

#[test]
fn regression_caller_pins_exhaustion_and_interleaved_reads() {
    let size = 3 * BLOCK_SIZE + 777;
    let content = ObjectContent::new(99, size);
    let source = SingleObjectSource::new(content);

    for memory_blocks in [1u64, 2] {
        for (_dir, cache) in RegressionRunner::build_remote_caches(
            Arc::<SingleObjectSource>::clone(&source),
            memory_blocks,
        ) {
            let file = cache.open("pins", "v1", size);
            block_on(async {
                let r0 = 137..(PAGE_SIZE + 513);
                let r1 = (BLOCK_SIZE + 509)..(BLOCK_SIZE + PAGE_SIZE + 1001);
                let r2 = (2 * BLOCK_SIZE + 19)..(2 * BLOCK_SIZE + 4096 + 77);
                let r_cross = (BLOCK_SIZE - 257)..(2 * BLOCK_SIZE + 257);

                // Pin block 0 across multiple returned slices to exhaust CallerPins.
                let pin_a = file.read(r0.clone(), None).await.unwrap();
                let pin_b = file.read(r0.clone(), None).await.unwrap();
                let pin_c = file.try_read_memory(r0.clone());
                assert_eq!(pin_a.as_ref(), &content.bytes(r0.clone())[..]);
                assert_eq!(pin_b.as_ref(), &content.bytes(r0.clone())[..]);
                PageAlignment::assert_offset(&pin_a, r0.start, "pin_a");
                PageAlignment::assert_offset(&pin_b, r0.start, "pin_b");
                if let Some(hit) = &pin_c {
                    assert_eq!(hit.as_ref(), &content.bytes(r0.clone())[..]);
                    PageAlignment::assert_offset(hit, r0.start, "pin_c");
                }

                // Interleaved & concurrent reads while pins remain held force copy fallback
                // and disk spillover (when disk is present).
                let (b1, b2, bc, b0_again) = futures_util::future::join4(
                    file.read(r1.clone(), None),
                    file.read(r2.clone(), None),
                    file.read(r_cross.clone(), None),
                    file.read(r0.clone(), None),
                )
                .await;

                for (got, range, label) in [
                    (b1.unwrap(), &r1, "b1"),
                    (b2.unwrap(), &r2, "b2"),
                    (bc.unwrap(), &r_cross, "bc"),
                    (b0_again.unwrap(), &r0, "b0_again"),
                ] {
                    assert_eq!(got.as_ref(), &content.bytes(range.clone())[..], "{label}");
                    PageAlignment::assert_offset(&got, range.start, label);
                }

                // Verify retained pins were never overwritten or corrupted.
                assert_eq!(pin_a.as_ref(), &content.bytes(r0.clone())[..]);
                assert_eq!(pin_b.as_ref(), &content.bytes(r0.clone())[..]);
                if let Some(hit) = pin_c {
                    assert_eq!(hit.as_ref(), &content.bytes(r0.clone())[..]);
                }
                drop((pin_a, pin_b));

                // Post-release reads continue to work cleanly.
                let after = file.read(r2.clone(), None).await.unwrap();
                assert_eq!(after.as_ref(), &content.bytes(r2.clone())[..]);
                PageAlignment::assert_offset(&after, r2.start, "after pin release");
            });
        }
    }
}

#[cfg(unix)]
#[test]
fn a_stopped_writer_counts_only_live_queued_victims() {
    use std::sync::Mutex;
    use std::sync::mpsc;
    use std::time::Duration;

    use t4::__internal::policy::Admit;
    use t4::__internal::policy::BlockKey;
    use t4::__internal::policy::BlockRead;
    use t4::__internal::policy::ChunkId;
    use t4::__internal::policy::ClockPolicy;
    use t4::__internal::policy::DiskHit;
    use t4::__internal::policy::MemoryVictim;
    use t4::__internal::policy::PlacementPolicy;
    use t4::__internal::policy::Tier;
    use t4::CacheMode;
    use t4::ObjectVersion;

    #[derive(Clone, Copy)]
    enum Mode {
        Local,
        Shared,
        Takeover,
    }

    struct PausedWriter {
        clock: ClockPolicy,
        entered: mpsc::Sender<()>,
        release: Mutex<mpsc::Receiver<()>>,
    }

    const TIMEOUT: Duration = Duration::from_secs(5);

    impl PlacementPolicy for PausedWriter {
        fn on_memory_hit(&self, _: ChunkId, _: &BlockRead<'_>) {}

        fn on_disk_hit(&self, _: ChunkId, _: &BlockRead<'_>) -> DiskHit {
            DiskHit::Stay
        }

        fn on_remote_read(&self, _: &BlockRead<'_>) -> Admit {
            Admit::Disk
        }

        fn on_admit(&self, tier: Tier, chunk: ChunkId, block: BlockKey) {
            if tier == Tier::Disk {
                self.entered.send(()).unwrap();
                self.release.lock().unwrap().recv_timeout(TIMEOUT).unwrap();
                panic!("stop the writer with a queued victim");
            }
            self.clock.on_admit(tier, chunk, block);
        }

        fn pick_memory_victims(&self, count: usize) -> Vec<MemoryVictim> {
            self.clock.pick_memory_victims(count)
        }

        fn pick_disk_victims(&self, _: usize) -> Vec<ChunkId> {
            Vec::new()
        }
    }

    let check = |mode: Mode, slots: u32, retired: u8| {
        let dir = tempfile::tempdir().unwrap();
        let builder = || {
            let source = SingleObjectSource::new(ObjectContent::new(1, 17));
            let builder = RemoteCache::builder(source)
                .with_memory_capacity(u64::from(slots) * BLOCK_SIZE)
                .with_disk_file(dir.path().join("cache"), 2 * BLOCK_SIZE)
                .with_direct_io(false)
                .with_disk_queue_depth(slots);
            match mode {
                Mode::Local => builder,
                Mode::Shared | Mode::Takeover => builder.with_multiprocess_sharing(),
            }
        };
        let former = matches!(mode, Mode::Takeover).then(|| builder().build().unwrap());
        let (entered, ready) = mpsc::channel();
        let (release, wait) = mpsc::channel();
        let cache = builder()
            .with_placement_policy(move |sizes| PausedWriter {
                clock: ClockPolicy::new(sizes.memory_chunks(), sizes.disk_chunks()),
                entered,
                release: Mutex::new(wait),
            })
            .build()
            .unwrap();
        if let Some(owner) = former {
            assert_eq!(cache.stats().mode(), CacheMode::SharedClient);
            block_on(owner.shutdown()).unwrap();
            drop(owner);
            for _ in 0..2 {
                block_on(cache.known_size("disk", &ObjectVersion::Immutable));
            }
            assert_eq!(cache.stats().mode(), CacheMode::SharedOwner);
        }
        let client = matches!(mode, Mode::Shared).then(|| builder().build().unwrap());
        block_on(cache.open("disk", "v1", 17).read(0..17, None)).unwrap();
        ready.recv_timeout(TIMEOUT).unwrap();
        // Fill every slot, then queue each victim behind the paused writer.
        for index in 0..2 * slots {
            block_on(cache.admit_committed(
                format!("file-{index}"),
                "v1",
                [Bytes::from_static(b"x")],
            ));
        }
        assert_eq!(
            cache.stats().memory_used_bytes(),
            u64::from(slots) * BLOCK_SIZE
        );
        assert_eq!(cache.stats().evicted_blocks(), 0);
        let mut live = u64::from(slots);
        for index in 0..slots {
            if retired & (1 << index) != 0 {
                let actor = client.as_ref().unwrap_or(&cache);
                block_on(actor.admit_committed(
                    format!("file-{index}"),
                    ObjectVersion::Uncached,
                    [],
                ));
                live -= 1;
            }
        }
        assert_eq!(cache.stats().memory_used_bytes(), live * BLOCK_SIZE);
        assert_eq!(cache.stats().evicted_blocks(), 0);
        if let Some(client) = client {
            assert_eq!(client.stats().evicted_blocks(), 0);
            block_on(client.shutdown()).unwrap();
        }
        release.send(()).unwrap();
        assert!(block_on(cache.shutdown()).is_err());
        assert_eq!(cache.stats().memory_used_bytes(), 0);
        assert_eq!(cache.stats().evicted_blocks(), live);
    };

    check(Mode::Local, 1, 0);
    check(Mode::Local, 1, 1);
    check(Mode::Shared, 3, 5);
    check(Mode::Takeover, 2, 1);
    arbtest::arbtest(|u| {
        let mode = *u.choose(&[Mode::Local, Mode::Shared, Mode::Takeover])?;
        check(mode, u.int_in_range(1..=4)?, u.arbitrary()?);
        Ok(())
    });
}

#[cfg(feature = "object-store")]
#[test]
fn regression_alternating_v1_v2_path_replacements() {
    use object_store::ObjectStoreExt;
    use object_store::path::Path;
    use t4_models::FileName;
    use t4_models::FileSize;
    use t4_models::ReadOutcome;
    use t4_models::ReadRequest;
    use t4_models::ReferenceStore;

    for (_dir, store, cache) in RegressionRunner::build_t4_caches(2) {
        let f0 = FileName::new(0);
        let path = Path::from(f0.path_str());
        let mut model = ReferenceStore::new();
        let range = 73..(PAGE_SIZE + 901);

        block_on(async {
            // 1. Adapter write v1 -> read and pin handle_v1.
            let v1 = model.next_content(FileSize::new(BLOCK_SIZE + 4096));
            cache
                .put(&path, Bytes::from(v1.whole_bytes()).into())
                .await
                .unwrap();
            model.write_through(f0, Some(v1));
            let meta_v1 = store.head(&path).await.unwrap();
            let etag_v1 = meta_v1.e_tag.clone().unwrap();
            model.bind_current_etag(f0, etag_v1.clone());

            let handle_v1 = cache.open_listed(meta_v1.clone());
            let bytes_v1 = handle_v1.read(range.clone(), None).await.unwrap();
            assert_eq!(bytes_v1.as_ref(), &v1.bytes(range.clone())[..]);
            PageAlignment::assert_offset(&bytes_v1, range.start, "handle_v1 initial");
            model.observe_refresh(f0, &etag_v1);

            // 2. External write v2 behind the cache's back.
            let v2 = model.next_content(FileSize::new(BLOCK_SIZE + 8192));
            store
                .put(&path, Bytes::from(v2.whole_bytes()).into())
                .await
                .unwrap();
            model.write_behind(f0, Some(v2));
            let meta_v2 = store.head(&path).await.unwrap();
            let etag_v2 = meta_v2.e_tag.clone().unwrap();
            assert_ne!(etag_v1, etag_v2);
            model.bind_current_etag(f0, etag_v2.clone());

            // Path-based read may answer cached v1 OR v2, per ReferenceStore.
            let path_bytes = cache.get_range(&path, range.clone()).await.unwrap();
            let path_outcome = ReadOutcome::Bytes {
                range: range.clone(),
                bytes: path_bytes,
            };
            assert!(model.allows_path_read(
                &ReadRequest::new(f0, ByteRange::Bounded(range.clone())),
                &path_outcome
            ));

            // handle_v1 MUST still read v1 (cached) or fail (uncached block) — NEVER v2!
            let h1_outcome = match handle_v1.read(range.clone(), None).await {
                Ok(bytes) => {
                    PageAlignment::assert_offset(&bytes, range.start, "handle_v1 cached");
                    ReadOutcome::Bytes {
                        range: range.clone(),
                        bytes,
                    }
                }
                Err(object_store::Error::Precondition { .. }) => ReadOutcome::Precondition,
                Err(object_store::Error::NotFound { .. }) => ReadOutcome::NotFound,
                Err(_) => ReadOutcome::Other,
            };
            assert!(model.allows_pinned_read(
                f0,
                &etag_v1,
                &ByteRange::Bounded(range.clone()),
                &h1_outcome
            ));

            // Uncached block 1 on handle_v1 must fail with Precondition or NotFound rather
            // than mix v2.
            let block1_range = BLOCK_SIZE..(BLOCK_SIZE + 256);
            let h1_uncached = handle_v1.read(block1_range.clone(), None).await;
            assert!(
                matches!(
                    h1_uncached,
                    Err(object_store::Error::Precondition { .. }
                        | object_store::Error::NotFound { .. })
                ),
                "uncached block on stale pinned handle must fail with Precondition or NotFound, got {h1_uncached:?}"
            );

            // The Precondition above forgets stale v1 from KnownFiles; a path-based get now
            // witnesses v2, retiring v1 for both path reads and cached block hits on handle_v1.
            let refreshed_v2 = cache.get(&path).await.unwrap();
            let refreshed_etag = refreshed_v2.meta.e_tag.clone().unwrap();
            assert_eq!(refreshed_etag, etag_v2);
            assert_eq!(
                refreshed_v2.bytes().await.unwrap().as_ref(),
                &v2.whole_bytes()[..]
            );
            model.observe_refresh(f0, &refreshed_etag);
            assert!(!model.allows_path_read(
                &ReadRequest::new(f0, ByteRange::Bounded(range.clone())),
                &ReadOutcome::of(Some(v1), &ByteRange::Bounded(range.clone())),
            ));
            assert!(!model.allows_pinned_read(
                f0,
                &etag_v1,
                &ByteRange::Bounded(range.clone()),
                &ReadOutcome::of(Some(v1), &ByteRange::Bounded(range.clone())),
            ));
            assert!(handle_v1.try_read_memory(range.clone()).is_none());
            assert!(matches!(
                handle_v1.read(range.clone(), None).await,
                Err(object_store::Error::Precondition { .. })
            ));

            // 3. Adapter write v3 invalidates KnownFiles immediately: path reads must see v3.
            let v3 = model.next_content(FileSize::new(BLOCK_SIZE + 2048));
            cache
                .put(&path, Bytes::from(v3.whole_bytes()).into())
                .await
                .unwrap();
            model.write_through(f0, Some(v3));
            let meta_v3 = store.head(&path).await.unwrap();
            let etag_v3 = meta_v3.e_tag.clone().unwrap();
            model.bind_current_etag(f0, etag_v3.clone());

            let got_v3 = cache.get_range(&path, range.clone()).await.unwrap();
            assert_eq!(got_v3.as_ref(), &v3.bytes(range.clone())[..]);
            PageAlignment::assert_offset(&got_v3, range.start, "adapter write v3");

            // open_listed with meta_v3 opens v3 and reads aligned bytes from memory.
            let handle_v3 = cache.open_listed(meta_v3);
            assert_eq!(handle_v3.meta().e_tag.as_deref(), Some(etag_v3.as_str()));
            if let Some(mem_v3) = handle_v3.try_read_memory(range.clone()) {
                assert_eq!(mem_v3.as_ref(), &v3.bytes(range.clone())[..]);
                PageAlignment::assert_offset(&mem_v3, range.start, "handle_v3 mem hit");
            }

            // 4. Adapter delete invalidates KnownFiles immediately: path reads must fail.
            cache.delete(&path).await.unwrap();
            model.write_through(f0, None);
            assert!(matches!(
                cache.get(&path).await,
                Err(object_store::Error::NotFound { .. })
            ));
            assert!(matches!(
                cache.head(&path).await,
                Err(object_store::Error::NotFound { .. })
            ));

            // handle_v3 was locally retired by `cache.delete`: stale hits are forbidden and
            // reads must fail with NotFound / Precondition.
            assert!(
                handle_v3.try_read_memory(range.clone()).is_none(),
                "locally retired handle_v3 must not hit try_read_memory after delete"
            );
            let h3_outcome = match handle_v3.read(range.clone(), None).await {
                Ok(bytes) => ReadOutcome::Bytes {
                    range: range.clone(),
                    bytes,
                },
                Err(object_store::Error::NotFound { .. }) => ReadOutcome::NotFound,
                Err(object_store::Error::Precondition { .. }) => ReadOutcome::Precondition,
                Err(_) => ReadOutcome::Other,
            };
            assert!(model.allows_pinned_read(
                f0,
                &etag_v3,
                &ByteRange::Bounded(range),
                &h3_outcome
            ));
        });
    }
}

#[cfg(feature = "object-store")]
#[test]
fn regression_repeated_copy_invalidates_prior_etag() {
    use object_store::ObjectStoreExt;
    use object_store::path::Path;
    use t4_models::FileName;
    use t4_models::FileSize;
    use t4_models::ReadOutcome;
    use t4_models::ReferenceStore;

    for (_dir, store, cache) in RegressionRunner::build_t4_caches(2) {
        let src = FileName::new(0);
        let dst = FileName::new(1);
        let path_src = Path::from(src.path_str());
        let path_dst = Path::from(dst.path_str());
        let mut model = ReferenceStore::new();
        let block0 = 91..(PAGE_SIZE + 511);
        let block1 = BLOCK_SIZE..(BLOCK_SIZE + 512);

        block_on(async {
            let content = model.next_content(FileSize::new(BLOCK_SIZE + 4096));
            cache
                .put(&path_src, Bytes::from(content.whole_bytes()).into())
                .await
                .unwrap();
            model.write_through(src, Some(content));
            let src_etag = store.head(&path_src).await.unwrap().e_tag.unwrap();
            model.bind_current_etag(src, src_etag);

            // First copy(src, dst): populate block 0 on dst under its first ETag.
            cache.copy(&path_src, &path_dst).await.unwrap();
            assert!(model.apply_copy(src, dst, true));
            let etag_b1 = store.head(&path_dst).await.unwrap().e_tag.unwrap();
            model.bind_current_etag(dst, etag_b1.clone());
            assert!(model.allows_opened_etag(dst, &etag_b1));

            let handle_b1 = cache.open(&path_dst).await.unwrap();
            assert_eq!(handle_b1.meta().e_tag.as_deref(), Some(etag_b1.as_str()));
            let b0 = handle_b1.read(block0.clone(), None).await.unwrap();
            assert_eq!(b0.as_ref(), &content.bytes(block0.clone())[..]);
            PageAlignment::assert_offset(&b0, block0.start, "copy #1 block 0");

            // Second copy(src, dst): same ObjectContent, fresh ETag invalidating `etag_b1`.
            cache.copy(&path_src, &path_dst).await.unwrap();
            assert!(model.apply_copy(src, dst, true));
            let etag_b2 = store.head(&path_dst).await.unwrap().e_tag.unwrap();
            assert_ne!(etag_b1, etag_b2);
            model.bind_current_etag(dst, etag_b2.clone());

            assert!(
                !model.allows_opened_etag(dst, &etag_b1),
                "second copy must invalidate prior ETag even when ObjectContent is unchanged"
            );
            assert!(model.allows_opened_etag(dst, &etag_b2));

            // Opening dst now must yield `etag_b2` (never stale `etag_b1`).
            let handle_b2 = cache.open(&path_dst).await.unwrap();
            let opened_etag = handle_b2.meta().e_tag.as_deref().unwrap();
            assert_eq!(opened_etag, etag_b2.as_str());
            assert!(model.allows_opened_etag(dst, opened_etag));

            // Already-pinned `handle_b1` fails on uncached block 1 (Precondition), which the
            // model permits only because `etag_b1` is no longer current.
            let b1_stale = handle_b1.read(block1.clone(), None).await;
            assert!(
                matches!(
                    b1_stale,
                    Err(object_store::Error::Precondition { .. }
                        | object_store::Error::NotFound { .. })
                ),
                "uncached read on handle pinned to invalidated copy ETag must fail with Precondition or NotFound, got {b1_stale:?}"
            );
            assert!(model.allows_pinned_read(
                dst,
                &etag_b1,
                &ByteRange::Bounded(block1.clone()),
                &ReadOutcome::precondition(),
            ));

            // Previously cached block 0 on `handle_b1` was locally retired by the second
            // adapter `copy`, so it must reject stale hits and fail with Precondition.
            assert!(
                handle_b1.try_read_memory(block0.clone()).is_none(),
                "locally retired handle_b1 must not hit try_read_memory after second copy"
            );
            let b0_stale_outcome = match handle_b1.read(block0.clone(), None).await {
                Ok(bytes) => ReadOutcome::Bytes {
                    range: block0.clone(),
                    bytes,
                },
                Err(object_store::Error::Precondition { .. }) => ReadOutcome::Precondition,
                Err(object_store::Error::NotFound { .. }) => ReadOutcome::NotFound,
                Err(_) => ReadOutcome::Other,
            };
            assert!(model.allows_pinned_read(
                dst,
                &etag_b1,
                &ByteRange::Bounded(block0.clone()),
                &b0_stale_outcome,
            ));

            // Fresh `handle_b2` must succeed on both block 0 and block 1.
            for range in [block0, block1] {
                let bytes = handle_b2.read(range.clone(), None).await.unwrap();
                PageAlignment::assert_offset(&bytes, range.start, "copy #2 read");
                let outcome = ReadOutcome::Bytes {
                    range: range.clone(),
                    bytes,
                };
                assert!(model.allows_pinned_read(
                    dst,
                    &etag_b2,
                    &ByteRange::Bounded(range.clone()),
                    &outcome,
                ));
                assert!(!model.allows_pinned_read(
                    dst,
                    &etag_b2,
                    &ByteRange::Bounded(range),
                    &ReadOutcome::precondition(),
                ));
            }
        });
    }
}
