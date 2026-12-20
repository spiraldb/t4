use super::*;

#[derive(Debug, Default)]
struct RewritingGetOnlyRouter {
    first: InMemory,
    second: InMemory,
    gets: AtomicUsize,
}

impl RewritingGetOnlyRouter {
    fn unsupported(what: &'static str) -> object_store::Error {
        object_store::Error::NotSupported {
            source: what.into(),
        }
    }
}

impl fmt::Display for RewritingGetOnlyRouter {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "rewriting-get-only-router")
    }
}

#[async_trait]
impl ObjectStore for RewritingGetOnlyRouter {
    async fn put_opts(
        &self,
        _: &Path,
        _: PutPayload,
        _: PutOptions,
    ) -> object_store::Result<PutResult> {
        Err(Self::unsupported("put"))
    }
    async fn put_multipart_opts(
        &self,
        _: &Path,
        _: PutMultipartOptions,
    ) -> object_store::Result<Box<dyn MultipartUpload>> {
        Err(Self::unsupported("multipart"))
    }
    async fn get_opts(
        &self,
        location: &Path,
        options: GetOptions,
    ) -> object_store::Result<GetResult> {
        if options.head {
            return Err(Self::unsupported("HEAD"));
        }
        self.gets.fetch_add(1, Ordering::Relaxed);
        let raw = Path::from("table");
        let store = if location.as_ref().starts_with("digest1/") {
            &self.first
        } else {
            &self.second
        };
        store.get_opts(&raw, options).await
    }
    fn delete_stream(
        &self,
        _: BoxStream<'static, object_store::Result<Path>>,
    ) -> BoxStream<'static, object_store::Result<Path>> {
        stream::once(async { Err(Self::unsupported("delete")) }).boxed()
    }
    fn list(&self, _: Option<&Path>) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        stream::once(async { Err(Self::unsupported("list")) }).boxed()
    }
    async fn list_with_delimiter(&self, _: Option<&Path>) -> object_store::Result<ListResult> {
        Err(Self::unsupported("list_with_delimiter"))
    }
    async fn copy_opts(&self, _: &Path, _: &Path, _: CopyOptions) -> object_store::Result<()> {
        Err(Self::unsupported("copy"))
    }
}

#[test]
fn bounded_path_table_known_files_capacity_eviction_and_read_plan() {
    crate::io::test_schedule::TestSchedule::check(|| {
        let dir = CacheDirectory::new();
        let inner = Arc::new(CountingStore::default());

        let zero_builder = dir.builder(&inner).with_max_tracked_paths(0);
        assert!(format!("{zero_builder:?}").contains("max_tracked_paths: Some(0)"));
        assert!(matches!(
            zero_builder.build(),
            Err(crate::Error::InvalidArgument(
                "max tracked paths must be > 0"
            ))
        ));

        let default_store = T4Caching::builder(Arc::clone(&inner) as Arc<dyn ObjectStore>)
            .with_memory_capacity(2 * MIB)
            .build()
            .unwrap();
        assert_eq!(
            default_store.known_files_capacity(),
            T4CachingBuilder::DEFAULT_MIN_TRACKED_PATHS
        );
        assert_eq!(
            default_store
                .cache_store()
                .owned()
                .unwrap()
                .tracked_paths_capacity(),
            T4CachingBuilder::DEFAULT_MIN_TRACKED_PATHS
        );
        assert_eq!(
            crate::cache::storage::ObjectCache::default_tracked_paths(
                std::num::NonZeroU32::new(2).unwrap(),
                20_000,
            )
            .get(),
            4 * 20_002
        );

        let store = dir
            .holding(T4Caching::builder(
                Arc::clone(&inner) as Arc<dyn ObjectStore>
            ))
            .with_memory_capacity(2 * MIB)
            .with_disk_file(dir.path().join("cache"), 6 * MIB)
            .with_log_file(dir.log())
            .with_max_tracked_paths(4)
            .with_direct_io(false)
            .with_read_policy(ScriptedReads::one_per_block())
            .with_placement_policy(|sizes| FixedPlacementPolicy::new(sizes, Admit::Discard))
            .build()
            .unwrap();

        let payload = file_bytes(2 * MIB, 17);
        for i in 0..32usize {
            let path = Path::from(format!("churn/object-{i:04}.parquet"));
            put(inner.as_ref(), &path, &payload);
            assert_eq!(get_range(&store, &path, 0..128), payload.slice(0..128));
            assert!(store.known_files_len() <= 4);
            assert!(store.known_files_queue_len() <= 16);
            assert!(store.cache_store().owned().unwrap().tracked_paths_len() <= 4);
        }

        // Re-reading an evicted multi-block path re-plans per block via the custom `ReadPolicy`.
        let evicted = Path::from("churn/object-0000.parquet");
        let evicted_meta = block_on(inner.head(&evicted)).unwrap();
        inner.take_asked();
        let handle = store.open_listed(evicted_meta);
        assert_eq!(block_on(handle.read(0..2 * MIB, None)).unwrap(), payload);
        assert_eq!(inner.take_asked(), [bounded(0..MIB), bounded(MIB..2 * MIB)]);

        let cache_store = store.cache_store();
        let owned = cache_store.owned().unwrap();
        owned.wait_for_disk_writes();
        let (pending_len, known_versions_len) = owned.pending_log_metadata_counts();
        assert!(
            pending_len < 68 && known_versions_len < 68,
            "unreferenced discarded paths must prune in RAM: pending={pending_len}, known={known_versions_len}"
        );
    });
}

#[test]
fn bounded_open_listed_reverification_after_write_overflow_and_router_rewrite() {
    crate::io::test_schedule::TestSchedule::check(|| {
        let dir = CacheDirectory::new();
        let inner = Arc::new(CountingStore::default());
        let store = dir
            .builder(&inner)
            .with_max_tracked_paths(1)
            .with_direct_io(false)
            .build()
            .unwrap();

        let (path_a, path_b, path_c) = (Path::from("a"), Path::from("b"), Path::from("c"));
        let (a1, a2, b1) = (
            file_bytes(4096, 1),
            file_bytes(4096, 2),
            file_bytes(4096, 3),
        );
        let (c1, c2) = (file_bytes(4096, 4), file_bytes(4096, 5));

        put(inner.as_ref(), &path_a, &a1);
        let meta_a1 = block_on(inner.head(&path_a)).unwrap();
        put(inner.as_ref(), &path_b, &b1);
        assert_eq!(get_range(&store, &path_a, 0..4096), a1);

        // Local overwrite `a` -> `a2`: stale `open_listed(meta_a1)` fails `Precondition` and
        // never promotes or serves `a1` from RAM.
        block_on(store.put(&path_a, a2.clone().into())).unwrap();
        let meta_a2 = block_on(inner.head(&path_a)).unwrap();
        assert_ne!(meta_a1.e_tag, meta_a2.e_tag);
        inner.take_asked();

        let stale = store.open_listed(meta_a1);
        assert_eq!(stale.try_read_memory(0..64), None);
        assert!(matches!(
            block_on(stale.read(0..64, None)),
            Err(object_store::Error::Precondition { .. })
        ));
        assert!(!inner.take_asked().contains(&Asked::Head));

        // Concurrent write bumping the epoch during an in-flight GET blocks promotion.
        let (entered_rx, release_tx) = inner.gate_next_get_signaled();
        let racing = store.open_listed(meta_a2.clone());
        let reader = thread::spawn(move || block_on(racing.read(0..64, None)).unwrap());
        entered_rx.recv().unwrap();
        block_on(store.put(&path_b, file_bytes(4096, 6).into())).unwrap(); // overflows WriteState
        drop(release_tx);
        assert_eq!(reader.join().unwrap(), a2.slice(0..64));
        inner.take_asked();
        assert_eq!(block_on(store.head(&path_a)).unwrap(), meta_a2);
        assert_eq!(inner.take_asked(), [Asked::Head]);

        // Even after local write and `WriteState` overflow, a store-confirmed GET on fresh
        // `open_listed(meta_a2)` re-establishes `Verified` so subsequent handles hit warm.
        block_on(store.head(&path_b)).unwrap(); // evict `a2`
        inner.take_asked();
        let verify_a2 = store.open_listed(meta_a2.clone());
        assert_eq!(verify_a2.try_read_memory(0..64), None);
        assert_eq!(
            block_on(verify_a2.read(0..64, None)).unwrap(),
            a2.slice(0..64)
        );
        assert_eq!(inner.take_asked(), [bounded(0..64)]);

        let warm_a2 = store.open_listed(meta_a2);
        assert_eq!(
            block_on(warm_a2.read(0..64, None)).unwrap(),
            a2.slice(0..64)
        );
        assert_eq!(inner.take_asked(), [bounded(0..4096)]);
        assert_eq!(warm_a2.try_read_memory(0..64), Some(a2.slice(0..64)));
        assert_eq!(
            block_on(warm_a2.read(0..64, None)).unwrap(),
            a2.slice(0..64)
        );
        assert_eq!(inner.take_asked(), Vec::<Asked>::new());

        // Post-overflow unwritten path `c` overwritten externally: stale `meta_c1` fails
        // `Precondition`, while fresh `meta_c2` reverifies via conditional GET.
        put(inner.as_ref(), &path_c, &c1);
        let meta_c1 = block_on(inner.head(&path_c)).unwrap();
        assert_eq!(get_range(&store, &path_c, 0..64), c1.slice(0..64));
        put(inner.as_ref(), &path_c, &c2);
        let meta_c2 = block_on(inner.head(&path_c)).unwrap();
        block_on(store.head(&path_b)).unwrap();
        inner.take_asked();

        let stale_c = store.open_listed(meta_c1);
        assert_eq!(stale_c.try_read_memory(0..64), None);
        assert!(matches!(
            block_on(stale_c.read(0..64, None)),
            Err(object_store::Error::Precondition { .. })
        ));
        assert_eq!(
            block_on(store.open_listed(meta_c2.clone()).read(0..64, None)).unwrap(),
            c2.slice(0..64)
        );
        let cached_c = store.open_listed(meta_c2);
        assert_eq!(
            block_on(cached_c.read(0..64, None)).unwrap(),
            c2.slice(0..64)
        );
        inner.take_asked();
        assert_eq!(cached_c.try_read_memory(0..64), Some(c2.slice(0..64)));
        assert_eq!(inner.take_asked(), Vec::<Asked>::new());

        // Scoped-path preservation on GET promotion with a rewriting GET-only router.
        let router = Arc::new(RewritingGetOnlyRouter::default());
        let raw = Path::from("table");
        block_on(router.first.put(&raw, Bytes::from_static(b"AAA").into())).unwrap();
        block_on(router.second.put(&raw, Bytes::from_static(b"BBB").into())).unwrap();
        let template = block_on(router.first.head(&raw)).unwrap();
        let tag = template.e_tag.clone().unwrap();
        let routed = T4Caching::builder(Arc::clone(&router) as Arc<dyn ObjectStore>)
            .with_memory_capacity(4 * MIB)
            .with_max_tracked_paths(4)
            .build()
            .unwrap();

        for (scoped, expected, want_gets) in [
            ("digest1/table", b"AAA".as_slice(), 1usize),
            ("digest2/table", b"BBB".as_slice(), 2),
            ("digest1/table", b"AAA".as_slice(), 2),
        ] {
            let path = Path::from(scoped);
            let mut listed = template.clone();
            listed.location = path.clone();
            let handle = routed.open_listed(listed);
            let answer = block_on(routed.get_opts(
                &path,
                GetOptions {
                    if_match: Some(tag.clone()),
                    range: Some(GetRange::Bounded(0..3)),
                    ..GetOptions::default()
                },
            ))
            .unwrap();
            assert_eq!(answer.meta.location, path);
            assert_eq!(block_on(answer.bytes()).unwrap().as_ref(), expected);
            assert_eq!(handle.try_read_memory(0..3).unwrap().as_ref(), expected);
            assert_eq!(router.gets.load(Ordering::Relaxed), want_gets);
        }
    });
}

#[test]
fn bounded_evicted_replacement_retires_spilling_older_memory_victim_across_restart() {
    crate::io::test_schedule::TestSchedule::once(|| {
        let dir = CacheDirectory::new();
        let inner = Arc::new(CountingStore::default());
        let build = |cap: usize| {
            dir.holding(T4Caching::builder(
                Arc::clone(&inner) as Arc<dyn ObjectStore>
            ))
            .with_memory_capacity(2 * MIB)
            .with_disk_file(dir.path().join("victim-retire.cache"), 8 * MIB)
            .with_log_file(dir.log())
            .with_direct_io(false)
            .with_max_tracked_paths(cap)
            .build()
            .unwrap()
        };

        let (path_a, path_b, path_c) = (Path::from("a"), Path::from("b"), Path::from("c"));
        put(inner.as_ref(), &path_a, &Bytes::from_static(b"old"));
        put(inner.as_ref(), &path_b, &Bytes::from_static(b"bbb"));
        put(inner.as_ref(), &path_c, &Bytes::from_static(b"ccc"));

        let meta_old = block_on(inner.head(&path_a)).unwrap();
        let etag_old = meta_old.e_tag.clone().unwrap();

        {
            let first = build(1);
            assert_eq!(get_range(&first, &path_a, 0..3), Bytes::from_static(b"old"));

            put(inner.as_ref(), &path_a, &Bytes::from_static(b"new"));
            let meta_new = block_on(inner.head(&path_a)).unwrap();
            assert_ne!(meta_old.e_tag, meta_new.e_tag);
            assert_eq!(
                first.open_listed(meta_new.clone()).meta().e_tag,
                meta_old.e_tag
            );

            // Evict `a` from capacity-1 `KnownFiles`, read `v1` into memory while `v0` is still
            // in memory, then spill `v0` to disk while `v1` is evicted from `PathTable`.
            block_on(first.head(&path_b)).unwrap();
            assert_eq!(
                block_on(first.open_listed(meta_new).read(0..3, None)).unwrap(),
                Bytes::from_static(b"new")
            );
            assert_eq!(get_range(&first, &path_b, 0..3), Bytes::from_static(b"bbb"));
            assert_eq!(get_range(&first, &path_c, 0..3), Bytes::from_static(b"ccc"));
            first.cache_store().owned().unwrap().wait_for_disk_writes();
        }

        // Restart with larger path capacity (8): `v1`'s replacement `LogEntry::Path` survived
        // pending-path pruning so `v0` is retired on replay.
        let restarted = build(8);
        restarted.open_listed(meta_old);
        let stale_if_match = block_on(restarted.get_opts(
            &path_a,
            GetOptions {
                if_match: Some(etag_old),
                range: Some(GetRange::Bounded(0..3)),
                ..GetOptions::default()
            },
        ));
        assert!(matches!(
            stale_if_match,
            Err(object_store::Error::Precondition { .. })
        ));
        assert_eq!(
            get_range(&restarted, &path_a, 0..3),
            Bytes::from_static(b"new")
        );
    });
}

#[test]
fn bounded_if_match_get_opts_promotes_after_write_overflow_and_concurrent_put() {
    crate::io::test_schedule::TestSchedule::check(|| {
        let dir = CacheDirectory::new();
        let inner = Arc::new(CountingStore::default());
        let store = dir
            .builder(&inner)
            .with_max_tracked_paths(2)
            .with_direct_io(false)
            .build()
            .unwrap();

        let if_match_range =
            |store: &T4Caching, path: &Path, etag: &str, range: std::ops::Range<u64>| {
                block_on(async {
                    store
                        .get_opts(
                            path,
                            GetOptions {
                                if_match: Some(etag.to_owned()),
                                range: Some(GetRange::Bounded(range)),
                                ..GetOptions::default()
                            },
                        )
                        .await?
                        .bytes()
                        .await
                })
            };

        let (path_a, path_b, path_c, path_d) = (
            Path::from("if-match/a"),
            Path::from("if-match/b"),
            Path::from("if-match/c"),
            Path::from("if-match/d"),
        );
        let (a1, a2, a3) = (
            file_bytes(4096, 11),
            file_bytes(4096, 12),
            file_bytes(4096, 13),
        );
        let (b1, c1, d1) = (
            file_bytes(4096, 14),
            file_bytes(4096, 15),
            file_bytes(4096, 16),
        );

        put(inner.as_ref(), &path_a, &a1);
        let meta_a1 = block_on(inner.head(&path_a)).unwrap();
        let tag_a1 = meta_a1.e_tag.clone().unwrap();
        assert_eq!(get_range(&store, &path_a, 0..4096), a1);

        // (a) Local overwrite of `path_a`: stale `open_listed(meta_a1)` + `get_opts(If-Match)`
        // fails `Precondition` without promoting, while fresh `open_listed(meta_a2)` promotes on
        // the 1st conditional GET, fills `CacheStore` on the 2nd, and serves the 3rd, 4th, and
        // subsequent `head()` from cache with 0 HEADs.
        block_on(store.put(&path_a, a2.clone().into())).unwrap();
        let meta_a2 = block_on(inner.head(&path_a)).unwrap();
        let tag_a2 = meta_a2.e_tag.clone().unwrap();
        assert_ne!(tag_a1, tag_a2);
        inner.take_asked();

        let _ = store.open_listed(meta_a1);
        assert!(matches!(
            if_match_range(&store, &path_a, &tag_a1, 0..64),
            Err(object_store::Error::Precondition { .. })
        ));
        assert_eq!(inner.take_asked(), [bounded(0..64)]);

        let _ = store.open_listed(meta_a2.clone());
        for range in [0..64, 64..128, 128..192, 192..256] {
            assert_eq!(
                if_match_range(&store, &path_a, &tag_a2, range.clone()).unwrap(),
                a2.slice(range.start as usize..range.end as usize)
            );
        }
        assert_eq!(inner.take_asked(), [bounded(0..64), bounded(0..4096)]);
        assert_eq!(block_on(store.head(&path_a)).unwrap(), meta_a2);
        assert_eq!(inner.take_asked(), Vec::<Asked>::new());

        // A stale `If-Match` against a path with fresh `Verified` metadata fails `Precondition`
        // without evicting the valid `Verified` entry.
        assert!(matches!(
            if_match_range(&store, &path_a, &tag_a1, 0..64),
            Err(object_store::Error::Precondition { .. })
        ));
        assert_eq!(inner.take_asked(), [bounded(0..64)]);
        assert_eq!(block_on(store.head(&path_a)).unwrap(), meta_a2);
        assert_eq!(inner.take_asked(), Vec::<Asked>::new());

        // (b) Unwritten `open_listed` path after `WriteState::overflowed` (capacity 2 -> 3rd
        // distinct written path latches overflow): promotes and hits cache with 0 HEADs.
        put(inner.as_ref(), &path_d, &d1);
        let meta_d1 = block_on(inner.head(&path_d)).unwrap();
        let tag_d1 = meta_d1.e_tag.clone().unwrap();
        block_on(store.put(&path_b, b1.into())).unwrap();
        block_on(store.put(&path_c, c1.into())).unwrap();
        inner.take_asked();

        let _ = store.open_listed(meta_d1.clone());
        for range in [0..64, 64..128, 128..192, 192..256] {
            assert_eq!(
                if_match_range(&store, &path_d, &tag_d1, range.clone()).unwrap(),
                d1.slice(range.start as usize..range.end as usize)
            );
        }
        assert_eq!(inner.take_asked(), [bounded(0..64), bounded(0..4096)]);
        assert_eq!(block_on(store.head(&path_d)).unwrap(), meta_d1);
        assert_eq!(inner.take_asked(), Vec::<Asked>::new());

        // (c) Concurrent `put` arriving while `get_opts(If-Match)` is in flight (after the store
        // already read pre-write `meta_a2`): epoch advances past `since`, rejecting promotion so
        // subsequent `head()` and `get()` see `a3`, never pre-write `a2`.
        block_on(store.head(&path_b)).unwrap();
        block_on(store.head(&path_c)).unwrap();
        let _ = store.open_listed(meta_a2);
        let (captured_tx, captured_rx) = mpsc::channel();
        let (release_tx, release_rx) = mpsc::channel::<()>();
        inner.next_body(move |bytes| {
            let _ = captured_tx.send(());
            let _ = release_rx.recv();
            stream::once(async move { Ok(bytes) }).boxed()
        });
        let reader_store = store.clone();
        let reader_path = path_a.clone();
        let reader_tag = tag_a2.clone();
        let reader = thread::spawn(move || {
            block_on(async {
                reader_store
                    .get_opts(
                        &reader_path,
                        GetOptions {
                            if_match: Some(reader_tag),
                            range: Some(GetRange::Bounded(0..64)),
                            ..GetOptions::default()
                        },
                    )
                    .await
                    .unwrap()
                    .bytes()
                    .await
                    .unwrap()
            })
        });
        captured_rx.recv().unwrap();
        block_on(store.put(&path_a, a3.clone().into())).unwrap();
        drop(release_tx);
        assert_eq!(reader.join().unwrap(), a2.slice(0..64));

        let meta_a3 = block_on(inner.head(&path_a)).unwrap();
        assert_ne!(meta_a3.e_tag.as_deref(), Some(tag_a2.as_str()));
        inner.take_asked();
        assert_eq!(block_on(store.head(&path_a)).unwrap(), meta_a3);
        assert_eq!(inner.take_asked(), [Asked::Head]);
        assert_eq!(get_range(&store, &path_a, 0..64), a3.slice(0..64));

        // (d) Scoped-path normalization on `forward_if_match_get` promotion with a rewriting
        // GET-only router: promotes under the requested scoped path (not raw `"table"`), serves
        // `head()` without hitting the unsupported `HEAD`, and avoids cross-digest collisions.
        let router = Arc::new(RewritingGetOnlyRouter::default());
        let raw = Path::from("table");
        block_on(router.first.put(&raw, Bytes::from_static(b"AAA").into())).unwrap();
        block_on(router.second.put(&raw, Bytes::from_static(b"BBB").into())).unwrap();
        let tag = block_on(router.first.head(&raw)).unwrap().e_tag.unwrap();
        let routed = T4Caching::builder(Arc::clone(&router) as Arc<dyn ObjectStore>)
            .with_memory_capacity(4 * MIB)
            .with_max_tracked_paths(4)
            .build()
            .unwrap();

        for (scoped, expected, promote_gets, warm_gets) in [
            ("digest1/table", b"AAA".as_slice(), 1usize, 2usize),
            ("digest2/table", b"BBB".as_slice(), 3, 4),
        ] {
            let path = Path::from(scoped);
            assert_eq!(
                if_match_range(&routed, &path, &tag, 0..3).unwrap().as_ref(),
                expected
            );
            assert_eq!(router.gets.load(Ordering::Relaxed), promote_gets);
            let head = block_on(routed.head(&path)).unwrap();
            assert_eq!(head.location, path);

            let second = block_on(routed.get_opts(
                &path,
                GetOptions {
                    if_match: Some(tag.clone()),
                    range: Some(GetRange::Bounded(0..3)),
                    ..GetOptions::default()
                },
            ))
            .unwrap();
            assert_eq!(second.meta.location, path);
            assert_eq!(block_on(second.bytes()).unwrap().as_ref(), expected);
            assert_eq!(router.gets.load(Ordering::Relaxed), warm_gets);

            assert_eq!(
                if_match_range(&routed, &path, &tag, 0..3).unwrap().as_ref(),
                expected
            );
            assert_eq!(router.gets.load(Ordering::Relaxed), warm_gets);
        }
        assert_eq!(
            if_match_range(&routed, &Path::from("digest1/table"), &tag, 0..3)
                .unwrap()
                .as_ref(),
            b"AAA"
        );
        assert_eq!(router.gets.load(Ordering::Relaxed), 4);
    });
}
