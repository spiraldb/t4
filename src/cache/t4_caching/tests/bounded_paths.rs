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

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct SpiralFetchToken(u64);

/// Inner store modeling `SpiralFetchRouter` (`doc/10-spiral-integration.md`): rejects `HEAD` and
/// every non-GET metadata call with `NotSupported`, and records `SpiralFetchToken` on each GET.
#[derive(Debug, Default)]
struct SpiralGetOnlyStore {
    store: InMemory,
    gets: AtomicUsize,
    tokens: Mutex<Vec<Option<SpiralFetchToken>>>,
}

impl SpiralGetOnlyStore {
    fn seed(&self, path: &Path, bytes: &Bytes) -> ObjectMeta {
        block_on(self.store.put(path, bytes.clone().into())).unwrap();
        block_on(self.store.head(path)).unwrap()
    }

    fn take_gets(&self) -> (usize, Vec<Option<SpiralFetchToken>>) {
        let count = self.gets.swap(0, Ordering::Relaxed);
        let tokens = std::mem::take(&mut *self.tokens.lock().unwrap());
        (count, tokens)
    }
}

impl fmt::Display for SpiralGetOnlyStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "spiral-get-only")
    }
}

#[async_trait]
impl ObjectStore for SpiralGetOnlyStore {
    async fn put_opts(
        &self,
        _location: &Path,
        _payload: PutPayload,
        _opts: PutOptions,
    ) -> object_store::Result<PutResult> {
        Err(object_store::Error::NotSupported {
            source: "put not supported".into(),
        })
    }

    async fn put_multipart_opts(
        &self,
        _location: &Path,
        _opts: PutMultipartOptions,
    ) -> object_store::Result<Box<dyn MultipartUpload>> {
        Err(object_store::Error::NotSupported {
            source: "multipart not supported".into(),
        })
    }

    async fn get_opts(
        &self,
        location: &Path,
        options: GetOptions,
    ) -> object_store::Result<GetResult> {
        if options.head {
            return Err(object_store::Error::NotSupported {
                source: "HEAD is forbidden on SpiralFetchRouter".into(),
            });
        }
        self.gets.fetch_add(1, Ordering::Relaxed);
        let token = options.extensions.get::<SpiralFetchToken>().copied();
        self.tokens.lock().unwrap().push(token);
        self.store.get_opts(location, options).await
    }

    fn delete_stream(
        &self,
        _locations: BoxStream<'static, object_store::Result<Path>>,
    ) -> BoxStream<'static, object_store::Result<Path>> {
        stream::once(async {
            Err(object_store::Error::NotSupported {
                source: "delete not supported".into(),
            })
        })
        .boxed()
    }

    fn list(&self, _prefix: Option<&Path>) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        stream::once(async {
            Err(object_store::Error::NotSupported {
                source: "list not supported".into(),
            })
        })
        .boxed()
    }

    async fn list_with_delimiter(
        &self,
        _prefix: Option<&Path>,
    ) -> object_store::Result<ListResult> {
        Err(object_store::Error::NotSupported {
            source: "list_with_delimiter not supported".into(),
        })
    }

    async fn copy_opts(
        &self,
        _from: &Path,
        _to: &Path,
        _options: CopyOptions,
    ) -> object_store::Result<()> {
        Err(object_store::Error::NotSupported {
            source: "copy not supported".into(),
        })
    }
}

fn spiral_get(
    store: &T4Caching,
    path: &Path,
    e_tag: &str,
    range: Option<GetRange>,
    token: u64,
) -> object_store::Result<Bytes> {
    let mut extensions = Extensions::new();
    extensions.insert(SpiralFetchToken(token));
    let opts = GetOptions {
        if_match: Some(e_tag.to_owned()),
        range,
        extensions,
        ..GetOptions::default()
    };
    block_on(async { store.get_opts(path, opts).await?.bytes().await })
}

#[test]
fn bounded_builder_rejects_zero_max_tracked_paths_and_checks_defaults_and_debug() {
    crate::io::test_schedule::TestSchedule::once(|| {
        let dir = CacheDirectory::new();
        let inner = Arc::new(CountingStore::default());
        let builder = dir.builder(&inner).with_max_tracked_paths(0);
        let debug = format!("{builder:?}");
        assert!(
            debug.contains("max_tracked_paths: Some(0)"),
            "Debug output should include max_tracked_paths: {debug}"
        );
        let error = builder.build().unwrap_err();
        assert!(
            matches!(
                error,
                crate::Error::InvalidArgument("max tracked paths must be > 0")
            ),
            "unexpected error: {error}"
        );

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
    });
}

#[test]
fn bounded_path_table_and_known_files_under_churn_and_discard_compaction() {
    crate::io::test_schedule::TestSchedule::check(|| {
        let dir = CacheDirectory::new();
        let inner = Arc::new(CountingStore::default());
        let store = dir
            .holding(T4Caching::builder(
                Arc::clone(&inner) as Arc<dyn ObjectStore>
            ))
            .with_memory_capacity(2 * MIB)
            .with_disk_file(dir.path().join("cache"), 6 * MIB)
            .with_log_file(dir.log())
            .with_max_tracked_paths(4)
            .with_direct_io(false)
            .with_placement_policy(|sizes| FixedPlacementPolicy::new(sizes, Admit::Discard))
            .build()
            .unwrap();

        let payload = file_bytes(4096, 17);

        // 1. High path churn under Admit::Discard (zero disk block writes): PathTable, KnownFiles,
        // and PersistenceLog's pending / known_versions all stay bounded and wake DiskWriter.
        for i in 0..160usize {
            let path = Path::from(format!("discard-churn/object-{i:04}.parquet"));
            put(inner.as_ref(), &path, &payload);
            assert_eq!(get_range(&store, &path, 0..128), payload.slice(0..128));
            assert!(store.known_files_len() <= 4);
            assert!(store.known_files_queue_len() <= 16);
            assert!(store.cache_store().owned().unwrap().tracked_paths_len() <= 4);
        }
        let cache_store = store.cache_store();
        let owned = cache_store.owned().unwrap();
        owned.wait_for_disk_writes();
        let (pending_len, known_versions_len) = owned.pending_log_metadata_counts();
        assert!(
            pending_len < 68 && known_versions_len < 68,
            "unreferenced discarded paths must prune in RAM: pending={pending_len}, known={known_versions_len}"
        );

        // 2. Repeated local put/delete forget churn keeps KnownFiles queue O(capacity).
        let hot = Path::from("forget-churn");
        for step in 0..48u8 {
            let bytes = file_bytes(1024, step);
            block_on(store.put(&hot, bytes.clone().into())).unwrap();
            assert_eq!(get_range(&store, &hot, 0..64), bytes.slice(0..64));
            block_on(store.delete(&hot)).unwrap();
            assert!(store.known_files_queue_len() <= 16);
        }
        drop(store);

        // 3. When compacted base holds more disk chunks (6) than `max_tracked_paths` (2),
        // subsequent reads do not thrash-compact on every read.
        let disk_dir = CacheDirectory::new();
        let disk_inner = Arc::new(CountingStore::default());
        let build_disk = || {
            disk_dir
                .holding(T4Caching::builder(
                    Arc::clone(&disk_inner) as Arc<dyn ObjectStore>
                ))
                .with_memory_capacity(2 * MIB)
                .with_disk_file(disk_dir.path().join("cache"), 6 * MIB)
                .with_log_file(disk_dir.log())
                .with_max_tracked_paths(2)
                .with_direct_io(false)
                .with_placement_policy(|sizes| FixedPlacementPolicy::new(sizes, Admit::Disk))
                .build()
                .unwrap()
        };
        let block = file_bytes(MIB, 23);
        {
            let seed_store = build_disk();
            for i in 0..6usize {
                let p = Path::from(format!("base-{i}"));
                put(disk_inner.as_ref(), &p, &block);
                assert_eq!(get_range(&seed_store, &p, 0..64), block.slice(0..64));
            }
            seed_store
                .cache_store()
                .owned()
                .unwrap()
                .wait_for_disk_writes();
        }
        // Reopening rebases all 6 disk versions into `LogBase` (`base_versions == 6 > 2`).
        let disk_store = build_disk();
        let len_after_base = disk_dir.file_len(&disk_dir.log());

        // Reading one more file appends records rather than thrash-compacting immediately.
        let extra = Path::from("extra-after-base");
        put(disk_inner.as_ref(), &extra, &block);
        assert_eq!(get_range(&disk_store, &extra, 0..64), block.slice(0..64));
        disk_store
            .cache_store()
            .owned()
            .unwrap()
            .wait_for_disk_writes();
        assert!(
            disk_dir.file_len(&disk_dir.log()) > len_after_base,
            "single read above base_versions > paths_capacity must append, not thrash-compact"
        );
    });
}

#[test]
fn bounded_local_overwrite_eviction_stale_open_listed_and_epoch_protection() {
    crate::io::test_schedule::TestSchedule::check(|| {
        let dir = CacheDirectory::new();
        let inner = Arc::new(CountingStore::default());
        let store = dir
            .builder(&inner)
            .with_max_tracked_paths(1)
            .with_direct_io(false)
            .build()
            .unwrap();

        let path_a = Path::from("a");
        let path_b = Path::from("b");
        let a1_bytes = file_bytes(4096, 1);
        let a2_bytes = file_bytes(4096, 2);
        let b_bytes = file_bytes(4096, 3);

        // Cache A1 in memory and record stale `meta_a1`.
        put(inner.as_ref(), &path_a, &a1_bytes);
        let meta_a1 = block_on(inner.head(&path_a)).unwrap();
        put(inner.as_ref(), &path_b, &b_bytes);
        assert_eq!(get_range(&store, &path_a, 0..4096), a1_bytes);

        // Overwrite A -> A2 through `T4Caching`, cache Verified(A2) via HEAD(A), then evict A2
        // from KnownFiles via HEAD(B) under cap 1.
        block_on(store.put(&path_a, a2_bytes.clone().into())).unwrap();
        let meta_a2 = block_on(store.head(&path_a)).unwrap();
        assert_ne!(meta_a1.e_tag, meta_a2.e_tag);
        block_on(store.head(&path_b)).unwrap();
        assert_eq!(store.known_files_len(), 1);
        inner.take_asked();

        // Calling `open_listed(meta_a1)` after local write + eviction records only `Listed(A1)`
        // with `bypass_cache = true`:
        // 1) `FileHandle` from stale `open_listed(meta_a1)` must NOT serve overwritten A1 from RAM.
        let stale_handle = store.open_listed(meta_a1.clone());
        assert_eq!(stale_handle.try_read_memory(0..64), None);
        assert!(matches!(
            block_on(stale_handle.read(0..64, None)),
            Err(object_store::Error::Precondition { .. })
        ));

        // 2) Conditional `get_opts(A, if_match: e_tag_a1)` must bypass unverified `Listed` and fail
        // with `Precondition` on the inner store with zero HEADs.
        inner.take_asked();
        let stale_if_match = GetOptions {
            if_match: meta_a1.e_tag.clone(),
            range: Some(GetRange::Bounded(0..64)),
            ..GetOptions::default()
        };
        assert!(matches!(
            block_on(store.get_opts(&path_a, stale_if_match)),
            Err(object_store::Error::Precondition { .. })
        ));
        assert!(
            !inner.take_asked().contains(&Asked::Head),
            "If-Match passthrough must issue zero HEADs"
        );

        // 3) Unraced store-confirmed GET on fresh `open_listed(meta_a2)` after local write
        // reverifies `Verified(A2)` so subsequent handles hit warm with 0 GETs and 0 HEADs, while
        // a concurrent write bumping the epoch during an in-flight GET rejects promotion.
        inner.take_asked();
        let verify_a2 = store.open_listed(meta_a2.clone());
        assert_eq!(verify_a2.try_read_memory(0..64), None);
        assert_eq!(
            block_on(verify_a2.read(0..64, None)).unwrap(),
            a2_bytes.slice(0..64)
        );
        assert_eq!(inner.take_asked(), [bounded(0..64)]);
        let warm_a2 = store.open_listed(meta_a2.clone());
        assert_eq!(
            block_on(warm_a2.read(0..64, None)).unwrap(),
            a2_bytes.slice(0..64)
        );
        inner.take_asked();
        assert_eq!(warm_a2.try_read_memory(0..64), Some(a2_bytes.slice(0..64)));
        assert_eq!(inner.take_asked(), Vec::<Asked>::new());

        block_on(store.head(&path_b)).unwrap(); // evict A2
        let (entered_rx, release_tx) = inner.gate_next_get_signaled();
        let racing = store.open_listed(meta_a2.clone());
        let reader = thread::spawn(move || block_on(racing.read(0..64, None)).unwrap());
        entered_rx.recv().unwrap();
        block_on(store.put(&path_b, b_bytes.clone().into())).unwrap(); // bumps epoch + overflows WriteState
        drop(release_tx);
        assert_eq!(reader.join().unwrap(), a2_bytes.slice(0..64));
        inner.take_asked();
        let got_a = block_on(async { store.get(&path_a).await?.bytes().await }).unwrap();
        assert_eq!(got_a, a2_bytes);
        assert_eq!(inner.take_asked()[0], Asked::Head);

        // 4) Delayed in-flight HEAD and LIST racing with a concurrent `put` are rejected by epoch.
        block_on(store.head(&path_b)).unwrap(); // evict A2 so next `head(&path_a)` issues HEAD
        let (captured_rx, release_tx) = inner.gate_next_meta();
        let store_for_head = store.clone();
        let path_a_clone = path_a.clone();
        let head_thread =
            thread::spawn(move || block_on(store_for_head.head(&path_a_clone)).unwrap());
        captured_rx.recv().unwrap();

        let delayed_list = store.list(None);
        let a3_bytes = file_bytes(4096, 4);
        block_on(store.put(&path_a, a3_bytes.clone().into())).unwrap();
        release_tx.send(()).unwrap();
        let delayed_meta = head_thread.join().unwrap();
        assert_eq!(delayed_meta.e_tag, meta_a2.e_tag);
        block_on(delayed_list.try_collect::<Vec<_>>()).unwrap();

        // Next `get(&path_a)` must NOT have cached `delayed_meta` or `delayed_list`; it sees A3!
        let got_a3 = block_on(async { store.get(&path_a).await?.bytes().await }).unwrap();
        assert_eq!(got_a3, a3_bytes);

        // 5) Writing more than `capacity` (1) distinct paths triggers conservative overflow:
        // stale `open_listed(meta_c1)` fails `Precondition` without promoting, while fresh
        // `open_listed(meta_c2)` reverifies `Verified` via store-confirmed GET.
        let path_c = Path::from("c");
        let c2_bytes = file_bytes(4096, 9);
        put(inner.as_ref(), &path_c, &file_bytes(4096, 8));
        let meta_c1 = block_on(inner.head(&path_c)).unwrap();
        assert_eq!(
            get_range(&store, &path_c, 0..64),
            file_bytes(4096, 8).slice(0..64)
        );
        put(inner.as_ref(), &path_c, &c2_bytes);
        let meta_c2 = block_on(inner.head(&path_c)).unwrap();
        block_on(store.put(&path_b, file_bytes(4096, 10).into())).unwrap(); // 2nd distinct local write -> overflowed
        block_on(store.head(&path_b)).unwrap(); // evict `c` from `KnownFiles`
        let c1_after_overflow = store.open_listed(meta_c1);
        assert_eq!(c1_after_overflow.try_read_memory(0..64), None);
        assert!(matches!(
            block_on(c1_after_overflow.read(0..64, None)),
            Err(object_store::Error::Precondition { .. })
        ));
        assert_eq!(
            block_on(store.open_listed(meta_c2.clone()).read(0..64, None)).unwrap(),
            c2_bytes.slice(0..64)
        );
        let warm_c2 = store.open_listed(meta_c2);
        assert_eq!(
            block_on(warm_c2.read(0..64, None)).unwrap(),
            c2_bytes.slice(0..64)
        );
        store.cache_store().owned().unwrap().wait_for_disk_writes();
        inner.take_asked();
        assert_eq!(
            block_on(warm_c2.read(0..64, None)).unwrap(),
            c2_bytes.slice(0..64)
        );
        assert_eq!(inner.take_asked(), Vec::<Asked>::new());
    });
}

#[test]
fn bounded_overwritten_zero_byte_object_rejects_old_etag_without_head() {
    crate::io::test_schedule::TestSchedule::once(|| {
        for local_overwrite in [false, true] {
            let inner = Arc::new(CountingStore::default());
            let store = T4Caching::builder(Arc::clone(&inner) as Arc<dyn ObjectStore>)
                .with_memory_capacity(2 * MIB)
                .with_max_tracked_paths(1)
                .build()
                .unwrap();

            let path_a = Path::from("empty-then-nonempty");
            let path_b = Path::from("evictor");
            put(inner.as_ref(), &path_a, &Bytes::new());
            put(inner.as_ref(), &path_b, &Bytes::from_static(b"evict"));
            let meta_a1 = block_on(store.head(&path_a)).unwrap();
            assert_eq!(meta_a1.size, 0);
            let etag_a1 = meta_a1.e_tag.clone().unwrap();
            assert!(
                block_on(async { store.get(&path_a).await?.bytes().await })
                    .unwrap()
                    .is_empty()
            );

            let replacement = Bytes::from_static(b"new");
            if local_overwrite {
                block_on(store.put(&path_a, replacement.clone().into())).unwrap();
                block_on(store.head(&path_b)).unwrap();
            } else {
                block_on(store.head(&path_b)).unwrap();
                put(inner.as_ref(), &path_a, &replacement);
            }
            let meta_a2 = block_on(inner.head(&path_a)).unwrap();
            assert_ne!(meta_a1.e_tag, meta_a2.e_tag);
            inner.take_asked();

            // `open_listed(meta_a1)` has `size == 0` with the actual old ETag `etag_a1`:
            // `get_opts(if_match: etag_a1)` must NOT serve cached empty bytes without checking
            // `If-Match`; it must fail with `Precondition` and 0 `HEAD`s!
            store.open_listed(meta_a1);
            let res = block_on(store.get_opts(
                &path_a,
                GetOptions {
                    if_match: Some(etag_a1),
                    ..GetOptions::default()
                },
            ));
            assert!(
                matches!(res, Err(object_store::Error::Precondition { .. })),
                "local_overwrite={local_overwrite}: expected Precondition, got {res:?}"
            );
            assert!(
                !inner.take_asked().contains(&Asked::Head),
                "local_overwrite={local_overwrite}: If-Match must issue 0 HEADs"
            );

            // Ordinary `get(&path_a)` issues HEAD and returns `b"new"`.
            let got = block_on(async { store.get(&path_a).await?.bytes().await }).unwrap();
            assert_eq!(got, replacement);
        }
    });
}

#[test]
fn bounded_spiral_get_only_store_stays_head_free_across_eviction_and_shared_client() {
    crate::io::test_schedule::TestSchedule::check(|| {
        let dir = CacheDirectory::new();
        let router = Arc::new(SpiralGetOnlyStore::default());

        let path_a = Path::from("digest_a/table_a.vortex");
        let path_b = Path::from("digest_b/table_b.vortex");
        let data_a = file_bytes(4096, 11);
        let data_b = file_bytes(4096, 22);

        let meta_a = router.seed(&path_a, &data_a);
        let meta_b = router.seed(&path_b, &data_b);
        let etag_a = meta_a.e_tag.clone().unwrap();
        let etag_b = meta_b.e_tag.clone().unwrap();

        #[cfg(feature = "shuttle")]
        let transport = crate::cache::cache_stores::TestTransport::default();

        let build_shared = |router: &Arc<SpiralGetOnlyStore>| {
            let builder = dir
                .holding(T4Caching::builder(
                    Arc::clone(router) as Arc<dyn ObjectStore>
                ))
                .with_memory_capacity(8 * MIB)
                .with_disk_file(dir.path().join("cache"), 4 * MIB)
                .with_max_tracked_paths(1)
                .with_direct_io(false)
                .with_multiprocess_sharing();
            #[cfg(feature = "shuttle")]
            let builder = builder.with_test_transport(transport.clone());
            builder.build().unwrap()
        };

        let owner = build_shared(&router);

        // 1. `open_listed(A) -> get_opts(A, if_match)`: cold miss fetches once with token, second
        // read is a warm hit with 0 GETs and 0 HEADs.
        owner.open_listed(meta_a.clone());
        assert_eq!(
            spiral_get(&owner, &path_a, &etag_a, Some(GetRange::Bounded(0..128)), 1).unwrap(),
            data_a.slice(0..128)
        );
        assert_eq!(router.take_gets(), (1, vec![Some(SpiralFetchToken(1))]));
        assert_eq!(
            spiral_get(&owner, &path_a, &etag_a, Some(GetRange::Bounded(0..128)), 2).unwrap(),
            data_a.slice(0..128)
        );
        assert_eq!(router.take_gets(), (0, vec![]));

        // 2. `open_listed(B)` evicts `A` from `KnownFiles` (capacity 1):
        // - `get_opts(A, if_match)` without re-opening misses `KnownFiles` and forwards directly to
        //   `router.get_opts` with 0 HEADs and token intact!
        owner.open_listed(meta_b.clone());
        assert_eq!(
            spiral_get(&owner, &path_a, &etag_a, Some(GetRange::Bounded(10..50)), 3).unwrap(),
            data_a.slice(10..50)
        );
        assert_eq!(router.take_gets(), (1, vec![Some(SpiralFetchToken(3))]));

        // - Re-calling `open_listed(A)` (now recorded as `Listed(A)`) + `get_opts(A, if_match)`
        //   serves the still-resident cached block with 0 HEADs and 0 GETs!
        owner.open_listed(meta_a.clone());
        assert_eq!(
            spiral_get(&owner, &path_a, &etag_a, Some(GetRange::Bounded(0..128)), 4).unwrap(),
            data_a.slice(0..128)
        );
        assert_eq!(router.take_gets(), (0, vec![]));

        // 3. Mismatched `If-Match` and `Suffix(0)` empty range against `Listed(A)` forward
        // directly to `router.get_opts` with 0 HEADs.
        assert!(matches!(
            spiral_get(
                &owner,
                &path_a,
                "wrong-etag",
                Some(GetRange::Bounded(0..64)),
                5
            ),
            Err(object_store::Error::Precondition { .. })
        ));
        assert_eq!(router.take_gets(), (1, vec![Some(SpiralFetchToken(5))]));

        // Evict `Verified(A)` via `open_listed(B)` and re-insert `Listed(A)` so `Suffix(0)`
        // exercises empty-range forwarding against `Listed(A)` (and promotes `Verified(A)`).
        owner.open_listed(meta_b.clone());
        owner.open_listed(meta_a.clone());
        assert!(
            spiral_get(&owner, &path_a, &etag_a, Some(GetRange::Suffix(0)), 6)
                .unwrap()
                .is_empty()
        );
        assert_eq!(router.take_gets(), (1, vec![Some(SpiralFetchToken(6))]));

        // 4. Shared-mode client against `SpiralGetOnlyStore` stays 100% HEAD-free across
        // capacity-1 evictions!
        let client_router = Arc::new(SpiralGetOnlyStore::default());
        client_router.seed(&path_a, &data_a);
        client_router.seed(&path_b, &data_b);
        let client = build_shared(&client_router);
        assert!(client.cache_store().owner_connection().is_some());

        // `A` is already cached in `owner`: client hits `owner` with 0 HEADs and 0 GETs!
        client.open_listed(meta_a.clone());
        assert_eq!(
            spiral_get(
                &client,
                &path_a,
                &etag_a,
                Some(GetRange::Bounded(0..128)),
                8
            )
            .unwrap(),
            data_a.slice(0..128)
        );
        assert_eq!(client_router.take_gets(), (0, vec![]));

        // Evict `A` on client via `B`, fetch `B` once, then re-open `A` as `Listed` on client.
        client.open_listed(meta_b);
        assert_eq!(
            spiral_get(
                &client,
                &path_b,
                &etag_b,
                Some(GetRange::Bounded(0..128)),
                9
            )
            .unwrap(),
            data_b.slice(0..128)
        );
        assert_eq!(
            client_router.take_gets(),
            (1, vec![Some(SpiralFetchToken(9))])
        );

        // Reading `B` evicted `A` from both client's `KnownFiles` and owner's capacity-1
        // `PathTable`, so the first read re-fetches `A` once with 0 HEADs and the next read hits
        // `owner` warm with 0 HEADs and 0 GETs.
        client.open_listed(meta_a);
        assert_eq!(
            spiral_get(
                &client,
                &path_a,
                &etag_a,
                Some(GetRange::Bounded(0..128)),
                10
            )
            .unwrap(),
            data_a.slice(0..128)
        );
        assert_eq!(
            client_router.take_gets(),
            (1, vec![Some(SpiralFetchToken(10))])
        );
        assert_eq!(
            spiral_get(
                &client,
                &path_a,
                &etag_a,
                Some(GetRange::Bounded(0..128)),
                11
            )
            .unwrap(),
            data_a.slice(0..128)
        );
        assert_eq!(client_router.take_gets(), (0, vec![]));
    });
}

#[cfg(not(feature = "shuttle"))]
#[test]
fn bounded_listed_reads_coalesce_under_memory_and_discard_serve_disk_offline_and_honor_bypass() {
    // 1. Concurrent cold `open_listed` reads after eviction coalesce into a single 1 MiB GET via
    // `ObjectCache`'s normal `InFlight` table under both `Admit::Memory` and `Admit::Discard`.
    for admit in [Admit::Memory, Admit::Discard] {
        let inner = Arc::new(CountingStore::default());
        let cache = T4Caching::builder(Arc::clone(&inner) as Arc<dyn ObjectStore>)
            .with_memory_capacity(4 * MIB)
            .with_max_tracked_paths(1)
            .with_placement_policy(move |sizes| FixedPlacementPolicy::new(sizes, admit))
            .build()
            .unwrap();
        let a = Path::from("a");
        let b = Path::from("b");
        let payload = file_bytes(2 * MIB, 1);
        put(inner.as_ref(), &a, &payload);
        put(inner.as_ref(), &b, &Bytes::from_static(b"bbb"));
        let meta_a = block_on(cache.head(&a)).unwrap();
        block_on(cache.head(&b)).unwrap(); // evict `a` from `KnownFiles`
        let file = cache.open_listed(meta_a);
        inner.take_asked();
        inner.answer_gets_late(true);
        let reads = block_on(join_all(
            [0..10, 7..17].into_iter().map(|r| file.read(r, None)),
        ));
        assert_eq!(reads[0].as_ref().unwrap(), &payload.slice(0..10));
        assert_eq!(reads[1].as_ref().unwrap(), &payload.slice(7..17));
        assert_eq!(reads[1].as_ref().unwrap().as_ptr() as usize % 4096, 7);
        assert_eq!(inner.take_asked(), [bounded(0..MIB)], "admit={admit:?}");
    }

    // 2. Resident disk block continues serving offline after `KnownFiles` eviction + `open_listed`.
    {
        let dir = CacheDirectory::new();
        let inner = Arc::new(CountingStore::default());
        let cache = dir
            .builder(&inner)
            .with_max_tracked_paths(1)
            .with_direct_io(false)
            .with_placement_policy(|sizes| FixedPlacementPolicy::new(sizes, Admit::Disk))
            .build()
            .unwrap();
        let path = Path::from("disk-a");
        let other = Path::from("disk-b");
        put(inner.as_ref(), &path, &file_bytes(2 * MIB, 11));
        put(inner.as_ref(), &other, &file_bytes(512, 22));
        let meta = block_on(inner.head(&path)).unwrap();
        block_on(cache.open_listed(meta.clone()).read(7..32, None)).unwrap();
        cache.cache_store().owned().unwrap().wait_for_disk_writes();
        cache.open_listed(block_on(inner.head(&other)).unwrap()); // evict from `KnownFiles` only
        let file = cache.open_listed(meta);
        inner.take_asked();
        inner.script_get_errors([Some(object_store::Error::Generic {
            store: "offline",
            source: "unavailable".into(),
        })]);
        let got = block_on(file.read(7..32, None)).unwrap();
        assert_eq!(got.len(), 25);
        assert_eq!(got.as_ptr() as usize % 4096, 7);
        assert!(inner.take_asked().is_empty());
    }

    // 3. `Admit::Bypass` and `ClockPolicy::with_bypass_below` fetch exact ranges (4 KiB-aligned)
    // both in-process and from a shared-mode client without any extra protocol frames.
    {
        let dir = CacheDirectory::new();
        let inner = Arc::new(CountingStore::default());
        let build = || {
            dir.builder(&inner)
                .with_max_tracked_paths(1)
                .with_direct_io(false)
                .with_multiprocess_sharing()
                .with_placement_policy(|sizes| FixedPlacementPolicy::new(sizes, Admit::Bypass))
                .build()
                .unwrap()
        };
        let owner = build();
        let client = build();
        assert!(client.cache_store().owner_connection().is_some());
        let a = Path::from("bypass-a");
        let b = Path::from("bypass-b");
        put(inner.as_ref(), &a, &file_bytes(2 * MIB, 33));
        put(inner.as_ref(), &b, &file_bytes(512, 44));
        let meta_a = block_on(inner.head(&a)).unwrap();
        let meta_b = block_on(inner.head(&b)).unwrap();

        for store in [&owner, &client] {
            store.open_listed(meta_a.clone());
            store.open_listed(meta_b.clone());
            let file = store.open_listed(meta_a.clone());
            inner.take_asked();
            let bytes = block_on(file.read(7..32, None)).unwrap();
            assert_eq!(bytes.len(), 25);
            assert_eq!(bytes.as_ptr() as usize % 4096, 7);
            assert_eq!(inner.take_asked(), [bounded(7..32)]);
        }

        let clock_cache = T4Caching::builder(Arc::clone(&inner) as Arc<dyn ObjectStore>)
            .with_memory_capacity(4 * MIB)
            .with_max_tracked_paths(1)
            .with_placement_policy(|sizes| {
                ClockPolicy::new(sizes.memory_chunks(), sizes.disk_chunks())
                    .with_bypass_below(64 * 1024)
            })
            .build()
            .unwrap();
        clock_cache.open_listed(meta_a.clone());
        clock_cache.open_listed(meta_b);
        let file = clock_cache.open_listed(meta_a);
        inner.take_asked();
        let small = block_on(file.read(7..32, None)).unwrap();
        assert_eq!(small.len(), 25);
        assert_eq!(small.as_ptr() as usize % 4096, 7);
        assert_eq!(inner.take_asked(), [bounded(7..32)]);
    }
}

#[test]
fn bounded_restart_with_smaller_max_tracked_paths_preserves_warm_blocks_and_version_ids() {
    crate::io::test_schedule::TestSchedule::check(|| {
        let dir = CacheDirectory::new();
        let inner = Arc::new(CountingStore::default());
        let payloads: Vec<Bytes> = (0..5)
            .map(|i| file_bytes(MIB, (i + 1) as u8 * 13))
            .collect();
        let paths: Vec<Path> = (0..5).map(|i| Path::from(format!("persist-{i}"))).collect();
        let mut metas = Vec::new();
        for i in 0..5 {
            put(inner.as_ref(), &paths[i], &payloads[i]);
            metas.push(block_on(inner.head(&paths[i])).unwrap());
        }

        let open_with_cap = |cap: usize| {
            dir.holding(T4Caching::builder(
                Arc::clone(&inner) as Arc<dyn ObjectStore>
            ))
            .with_memory_capacity(2 * MIB)
            .with_disk_file(dir.path().join("cache"), 6 * MIB)
            .with_log_file(dir.log())
            .with_max_log_bytes(64)
            .with_max_tracked_paths(cap)
            .with_direct_io(false)
            .with_placement_policy(|sizes| FixedPlacementPolicy::new(sizes, Admit::Disk))
            .build()
            .unwrap()
        };

        {
            let first = open_with_cap(16);
            let cache_store = first.cache_store();
            let owned = cache_store.owned().unwrap();
            for i in 0..5 {
                let out = block_on(first.open_listed(metas[i].clone()).read(0..MIB, None)).unwrap();
                owned.wait_for_disk_writes();
                assert_eq!(out, payloads[i]);
            }
        }
        inner.take_asked();

        // Reopen on the same 5-version base with a smaller `with_max_tracked_paths(2)` cap.
        {
            let reopened = open_with_cap(2);
            let cache_store = reopened.cache_store();
            let owned = cache_store.owned().unwrap();
            assert_eq!(owned.tracked_paths_capacity(), 2);
            assert_eq!(owned.tracked_paths_len(), 2);

            // Last 2 lexicographic paths (`persist-3`, `persist-4`) remained in `PathTable` and
            // serve warm from disk with 0 GETs!
            for i in [3usize, 4] {
                let out =
                    block_on(reopened.open_listed(metas[i].clone()).read(0..MIB, None)).unwrap();
                assert_eq!(out, payloads[i]);
            }
            assert_eq!(inner.take_asked(), Vec::<Asked>::new());

            // Evicted paths transparently re-resolve with fresh `FileVersionId >= 5`, triggering
            // real online compaction without colliding with restored blocks.
            for i in [1usize, 2, 0] {
                let out =
                    block_on(reopened.open_listed(metas[i].clone()).read(0..MIB, None)).unwrap();
                owned.wait_for_disk_writes();
                assert_eq!(out, payloads[i]);
            }
            #[cfg(feature = "shuttle")]
            owned.check_at_rest().unwrap();
        }

        // Third open still replays warm cleanly.
        inner.take_asked();
        let third = open_with_cap(8);
        let out0 = block_on(third.open_listed(metas[0].clone()).read(0..MIB, None)).unwrap();
        assert_eq!(out0, payloads[0]);
        assert_eq!(inner.take_asked(), Vec::<Asked>::new());
    });
}

#[test]
fn bounded_path_rewriting_router_isolates_identical_etags_across_stores() {
    #[derive(Debug, Default)]
    struct TwoStoreRewritingRouter {
        first: InMemory,
        second: InMemory,
        gets: AtomicUsize,
    }

    impl fmt::Display for TwoStoreRewritingRouter {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            write!(f, "two-store-rewriting-router")
        }
    }

    #[async_trait]
    impl ObjectStore for TwoStoreRewritingRouter {
        async fn put_opts(
            &self,
            _location: &Path,
            _payload: PutPayload,
            _opts: PutOptions,
        ) -> object_store::Result<PutResult> {
            Err(object_store::Error::NotSupported {
                source: "put not supported".into(),
            })
        }

        async fn put_multipart_opts(
            &self,
            _location: &Path,
            _opts: PutMultipartOptions,
        ) -> object_store::Result<Box<dyn MultipartUpload>> {
            Err(object_store::Error::NotSupported {
                source: "multipart not supported".into(),
            })
        }

        async fn get_opts(
            &self,
            location: &Path,
            options: GetOptions,
        ) -> object_store::Result<GetResult> {
            if options.head {
                return Err(object_store::Error::NotSupported {
                    source: "HEAD not supported".into(),
                });
            }
            self.gets.fetch_add(1, Ordering::Relaxed);
            let raw_table = Path::from("table");
            if location.as_ref().starts_with("digest1/") {
                self.first.get_opts(&raw_table, options).await
            } else {
                self.second.get_opts(&raw_table, options).await
            }
        }

        fn delete_stream(
            &self,
            _locations: BoxStream<'static, object_store::Result<Path>>,
        ) -> BoxStream<'static, object_store::Result<Path>> {
            stream::once(async {
                Err(object_store::Error::NotSupported {
                    source: "delete not supported".into(),
                })
            })
            .boxed()
        }

        fn list(
            &self,
            _prefix: Option<&Path>,
        ) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
            stream::once(async {
                Err(object_store::Error::NotSupported {
                    source: "list not supported".into(),
                })
            })
            .boxed()
        }

        async fn list_with_delimiter(
            &self,
            _prefix: Option<&Path>,
        ) -> object_store::Result<ListResult> {
            Err(object_store::Error::NotSupported {
                source: "list_with_delimiter not supported".into(),
            })
        }

        async fn copy_opts(
            &self,
            _from: &Path,
            _to: &Path,
            _options: CopyOptions,
        ) -> object_store::Result<()> {
            Err(object_store::Error::NotSupported {
                source: "copy not supported".into(),
            })
        }
    }

    crate::io::test_schedule::TestSchedule::once(|| {
        let router = Arc::new(TwoStoreRewritingRouter::default());
        let raw_table = Path::from("table");
        block_on(
            router
                .first
                .put(&raw_table, Bytes::from_static(b"AAA").into()),
        )
        .unwrap();
        block_on(
            router
                .second
                .put(&raw_table, Bytes::from_static(b"BBB").into()),
        )
        .unwrap();
        let template_meta = block_on(router.first.head(&raw_table)).unwrap();
        let other_meta = block_on(router.second.head(&raw_table)).unwrap();
        assert_eq!(template_meta.e_tag, other_meta.e_tag);
        assert_eq!(template_meta.size, other_meta.size);
        let tag = template_meta.e_tag.clone().unwrap();

        let cache = T4Caching::builder(Arc::clone(&router) as Arc<dyn ObjectStore>)
            .with_memory_capacity(4 * MIB)
            .with_max_tracked_paths(4)
            .build()
            .unwrap();

        let cases: [(u64, &str, &[u8], usize); 5] = [
            (1, "digest1/table", b"AAA", 1),
            (1, "digest1/table", b"AAA", 1),
            (2, "digest2/table", b"BBB", 2),
            (2, "digest2/table", b"BBB", 2),
            (1, "digest1/table", b"AAA", 2),
        ];
        for (token, scoped, bytes, want_gets) in cases {
            let path = Path::from(scoped);
            let mut listed = template_meta.clone();
            listed.location = path.clone();
            let handle = cache.open_listed(listed);
            assert_eq!(handle.meta().location, path);

            let mut extensions = Extensions::new();
            extensions.insert(SpiralFetchToken(token));
            let answer = block_on(cache.get_opts(
                &path,
                GetOptions {
                    if_match: Some(tag.clone()),
                    range: Some(GetRange::Bounded(0..3)),
                    extensions,
                    ..GetOptions::default()
                },
            ))
            .unwrap();
            assert_eq!(answer.meta.location, path);
            let got = block_on(answer.bytes()).unwrap();
            assert_eq!(got.as_ref(), bytes, "get_opts mismatch for {scoped}");
            assert_eq!(router.gets.load(Ordering::Relaxed), want_gets);

            assert_eq!(handle.try_read_memory(0..3).unwrap().as_ref(), bytes);
            assert_eq!(block_on(handle.read(0..3, None)).unwrap().as_ref(), bytes);
            assert_eq!(router.gets.load(Ordering::Relaxed), want_gets);
        }
    });
}

#[cfg(not(feature = "shuttle"))]
#[test]
fn bounded_discard_churn_over_large_persisted_base_does_not_rewrite_log() {
    use std::os::unix::fs::MetadataExt;

    let dir = CacheDirectory::new();
    let log_path = dir.log();
    let disk_path = dir.path().join("large-base.cache");
    let inner = Arc::new(CountingStore::default());

    let build = |cap: usize, admit: Admit| {
        dir.holding(T4Caching::builder(
            Arc::clone(&inner) as Arc<dyn ObjectStore>
        ))
        .with_memory_capacity(2 * MIB)
        .with_disk_file(&disk_path, 260 * MIB)
        .with_log_file(&log_path)
        .with_direct_io(false)
        .with_max_tracked_paths(cap)
        .with_placement_policy(move |sizes| FixedPlacementPolicy::new(sizes, admit))
        .build()
        .unwrap()
    };

    let long_suffix = "x".repeat(900);
    let persisted_paths: Vec<Path> = (0..256)
        .map(|i| Path::from(format!("{i:03}/{long_suffix}")))
        .collect();
    for path in &persisted_paths {
        put(inner.as_ref(), path, &Bytes::from_static(b"x"));
    }

    {
        let first = build(1024, Admit::Disk);
        let cache_store = first.cache_store();
        let owned = cache_store.owned().unwrap();
        for path in &persisted_paths {
            assert_eq!(get_range(&first, path, 0..1), Bytes::from_static(b"x"));
        }
        owned.wait_for_disk_writes();
    }

    let reopened = build(2, Admit::Discard);
    let initial_meta = std::fs::metadata(&log_path).unwrap();
    let (initial_ino, initial_len) = (initial_meta.ino(), initial_meta.len());
    assert!(
        initial_len > 200_000,
        "expected >200 KiB persisted base, got {initial_len} bytes"
    );

    {
        let cache_store = reopened.cache_store();
        let owned = cache_store.owned().unwrap();
        for i in 0..256usize {
            let churn = Path::from(format!("churn-{i}"));
            put(inner.as_ref(), &churn, &Bytes::from_static(b"y"));
            assert_eq!(get_range(&reopened, &churn, 0..1), Bytes::from_static(b"y"));
            if [62, 63, 127, 255].contains(&i) {
                owned.wait_for_disk_writes();
                let meta = std::fs::metadata(&log_path).unwrap();
                assert_eq!(
                    (meta.ino(), meta.len()),
                    (initial_ino, initial_len),
                    "discarded path churn at step {i} must not rewrite or grow the persisted base"
                );
                let (pending_len, known_len) = owned.pending_log_metadata_counts();
                assert!(
                    pending_len <= 130 && known_len <= 256 + 130,
                    "step {i}: pending={pending_len}, known={known_len}"
                );
            }
        }
    }
    drop(reopened);
    assert_eq!(
        std::fs::metadata(&log_path).unwrap().ino(),
        initial_ino,
        "shutdown after discarded path churn must not rebase the log"
    );

    inner.take_asked();
    let verified = build(1024, Admit::Disk);
    for idx in [0usize, 127, 255] {
        let meta = block_on(inner.head(&persisted_paths[idx])).unwrap();
        inner.take_asked();
        let got = block_on(verified.open_listed(meta).read(0..1, None)).unwrap();
        assert_eq!(got, Bytes::from_static(b"x"));
        assert!(inner.take_asked().is_empty());
    }
}

#[cfg(not(feature = "shuttle"))]
#[test]
fn bounded_mixed_disk_and_discard_after_warm_restart_bounds_prune_scans() {
    struct PrefixDiscardPolicy(FixedPlacementPolicy);

    impl PlacementPolicy for PrefixDiscardPolicy {
        fn on_memory_hit(&self, c: ChunkId, r: &BlockRead<'_>) {
            self.0.on_memory_hit(c, r);
        }
        fn on_disk_hit(&self, c: ChunkId, r: &BlockRead<'_>) -> DiskHit {
            self.0.on_disk_hit(c, r)
        }
        fn on_remote_read(&self, r: &BlockRead<'_>) -> Admit {
            if r.path().starts_with(b"discard-") {
                Admit::Discard
            } else {
                Admit::Disk
            }
        }
        fn on_admit(&self, t: Tier, c: ChunkId, b: BlockKey) {
            self.0.on_admit(t, c, b);
        }
        fn pick_memory_victims(&self, n: usize) -> Vec<MemoryVictim> {
            self.0.pick_memory_victims(n)
        }
        fn pick_disk_victims(&self, n: usize) -> Vec<ChunkId> {
            self.0.pick_disk_victims(n)
        }
    }

    let dir = CacheDirectory::new();
    let inner = Arc::new(CountingStore::default());
    let build = |cap: usize| {
        dir.holding(T4Caching::builder(
            Arc::clone(&inner) as Arc<dyn ObjectStore>
        ))
        .with_memory_capacity(2 * MIB)
        .with_disk_file(dir.path().join("mixed.cache"), 260 * MIB)
        .with_log_file(dir.log())
        .with_direct_io(false)
        .with_max_tracked_paths(cap)
        .with_placement_policy(|sizes| {
            PrefixDiscardPolicy(FixedPlacementPolicy::new(sizes, Admit::Disk))
        })
        .build()
        .unwrap()
    };
    let put_and_read = |cache: &T4Caching, path: Path| {
        put(inner.as_ref(), &path, &Bytes::from_static(b"x"));
        assert_eq!(get_range(cache, &path, 0..1), Bytes::from_static(b"x"));
    };

    {
        let first = build(1024);
        for i in 0..254 {
            put_and_read(&first, Path::from(format!("base-{i:03}")));
        }
        first.cache_store().owned().unwrap().wait_for_disk_writes();
    }
    {
        let second = build(256);
        let cache_store = second.cache_store();
        let owned = cache_store.owned().unwrap();
        assert_eq!(owned.pending_log_metadata_counts(), (0, 254));
        put_and_read(&second, Path::from("disk-new"));
        owned.wait_for_disk_writes();
        let scans_before = owned.pending_log_prune_scans();
        for i in 0..512 {
            put_and_read(&second, Path::from(format!("discard-{i:03}")));
        }
        owned.wait_for_disk_writes();
        let scans_during_discards = owned.pending_log_prune_scans() - scans_before;
        assert_eq!(
            scans_during_discards, 2,
            "expected exactly 2 pending prune scans across 512 discarded reads"
        );
        let (pending_len, known_len) = owned.pending_log_metadata_counts();
        assert_eq!(
            (pending_len, known_len),
            (258, 512),
            "1 pending Add + 256 live Paths + 1 unpruned Path after the 2nd scan at step 510"
        );
    }

    let third = build(1024);
    for path in ["base-000", "base-253", "disk-new"] {
        let meta = block_on(inner.head(&Path::from(path))).unwrap();
        inner.take_asked();
        assert_eq!(
            block_on(third.open_listed(meta).read(0..1, None)).unwrap(),
            Bytes::from_static(b"x")
        );
        assert!(inner.take_asked().is_empty());
    }

    // Near-threshold check on a fresh cold cache: 255 disk writes + 256 discards + 512 additional
    // discards with writer barriers after every read must still scan at most twice.
    let fresh_dir = CacheDirectory::new();
    let live = fresh_dir
        .holding(T4Caching::builder(
            Arc::clone(&inner) as Arc<dyn ObjectStore>
        ))
        .with_memory_capacity(2 * MIB)
        .with_disk_file(fresh_dir.path().join("fresh.cache"), 260 * MIB)
        .with_log_file(fresh_dir.log())
        .with_direct_io(false)
        .with_max_tracked_paths(256)
        .with_placement_policy(|sizes| {
            PrefixDiscardPolicy(FixedPlacementPolicy::new(sizes, Admit::Disk))
        })
        .build()
        .unwrap();
    let live_store = live.cache_store();
    let live_owned = live_store.owned().unwrap();
    for i in 0..255 {
        put_and_read(&live, Path::from(format!("live-disk-{i:03}")));
        live_owned.wait_for_disk_writes();
    }
    for i in 0..256 {
        put_and_read(&live, Path::from(format!("discard-{i:03}")));
        live_owned.wait_for_disk_writes();
    }
    let before_additional = live_owned.pending_log_prune_scans();
    for i in 256..768 {
        put_and_read(&live, Path::from(format!("discard-{i:03}")));
        live_owned.wait_for_disk_writes();
    }
    let additional_scans = live_owned.pending_log_prune_scans() - before_additional;
    assert_eq!(
        additional_scans, 2,
        "expected exactly 2 prune scans across 512 near-threshold discards"
    );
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

        let path_a = Path::from("a");
        let path_b = Path::from("b");
        let path_c = Path::from("c");
        put(inner.as_ref(), &path_a, &Bytes::from_static(b"old"));
        put(inner.as_ref(), &path_b, &Bytes::from_static(b"bbb"));
        put(inner.as_ref(), &path_c, &Bytes::from_static(b"ccc"));

        let meta_old = block_on(inner.head(&path_a)).unwrap();
        let etag_old = meta_old.e_tag.clone().unwrap();

        {
            let first = build(1);
            // 1. Read `a` (`v0` = b"old") into one of the 2 memory chunks (`DiskWriter` idle).
            assert_eq!(get_range(&first, &path_a, 0..3), Bytes::from_static(b"old"));

            // While `Verified(meta_old)` is cached for `a`, `open_listed` keeps the verified entry.
            put(inner.as_ref(), &path_a, &Bytes::from_static(b"new"));
            let meta_new = block_on(inner.head(&path_a)).unwrap();
            assert_ne!(meta_old.e_tag, meta_new.e_tag);
            assert_eq!(
                first.open_listed(meta_new.clone()).meta().e_tag,
                meta_old.e_tag
            );

            // 2. Evict `a` from capacity-1 `KnownFiles` via `head(b)`, then read `a`'s new version
            // (`v1` = b"new") into the second memory chunk while `v0` still resides in memory.
            block_on(first.head(&path_b)).unwrap();
            let handle_new = first.open_listed(meta_new);
            assert_ne!(handle_new.meta().e_tag, meta_old.e_tag);
            assert_eq!(
                block_on(handle_new.read(0..3, None)).unwrap(),
                Bytes::from_static(b"new")
            );

            // 3. Read `b` and `c` to evict `v1` from capacity-1 `PathTable` and spill `v0` from
            // memory to disk (`flush_for_batch` runs with `v0` in `batch_versions` while `v1` is
            // already evicted from `PathTable`).
            assert_eq!(get_range(&first, &path_b, 0..3), Bytes::from_static(b"bbb"));
            assert_eq!(get_range(&first, &path_c, 0..3), Bytes::from_static(b"ccc"));
            first.cache_store().owned().unwrap().wait_for_disk_writes();
        }

        // 4. Restart with larger path capacity (8) so replay does not evict `a` by capacity:
        // `v1`'s `LogEntry::Path` must have survived batch pruning so `v0` is retired on replay,
        // causing stale `open_listed(meta_old)` + `If-Match(etag_old)` to miss the cache and fail
        // with `Precondition` rather than resurrecting `b"old"`.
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
        assert!(
            matches!(
                stale_if_match,
                Err(object_store::Error::Precondition { .. })
            ),
            "expected Precondition after restart, got {stale_if_match:?}"
        );
        assert_eq!(
            get_range(&restarted, &path_a, 0..3),
            Bytes::from_static(b"new")
        );
    });
}

#[cfg(feature = "shuttle")]
#[test]
fn bounded_shuttle_concurrent_reads_and_evictions_under_small_cap() {
    crate::io::test_schedule::TestSchedule::check(|| {
        let dir = CacheDirectory::new();
        let inner = Arc::new(CountingStore::default());
        let payloads: Vec<Bytes> = (0..4).map(|i| file_bytes(8192, (i + 5) as u8)).collect();
        let paths: Vec<Path> = (0..4).map(|i| Path::from(format!("conc-{i}"))).collect();
        for i in 0..4 {
            put(inner.as_ref(), &paths[i], &payloads[i]);
        }

        let store = dir
            .builder(&inner)
            .with_max_tracked_paths(2)
            .with_direct_io(false)
            .build()
            .unwrap();

        let workers: Vec<_> = (0..3)
            .map(|worker| {
                let store = store.clone();
                let paths = paths.clone();
                let payloads = payloads.clone();
                thread::spawn(move || {
                    for step in 0..3 {
                        let idx = (worker + step) % paths.len();
                        let got = get_range(&store, &paths[idx], 0..4096);
                        assert_eq!(got, payloads[idx].slice(0..4096));
                    }
                })
            })
            .collect();
        for worker in workers {
            worker.join().unwrap();
        }

        assert!(store.known_files_len() <= 2);
        let cache_store = store.cache_store();
        let owned = cache_store.owned().unwrap();
        owned.wait_for_disk_writes();
        assert!(owned.tracked_paths_len() <= 2);
        owned.check_at_rest().unwrap();
    });
}

#[cfg(feature = "shuttle")]
#[test]
fn shuttle_first_put_racing_open_listed_never_restores_stale_metadata() {
    shuttle::check_random_with_seed(
        || {
            let inner = Arc::new(CountingStore::default());
            let store = T4Caching::builder(inner.clone())
                .with_memory_capacity(4 * MIB)
                .with_max_tracked_paths(1)
                .build()
                .unwrap();
            let a = Path::from("a");
            put(inner.as_ref(), &a, &Bytes::from_static(b"old"));
            let old = block_on(store.head(&a)).unwrap();
            assert_eq!(get_range(&store, &a, 0..3), Bytes::from_static(b"old"));
            let clone = store.clone();
            let worker = thread::spawn(move || {
                clone.open_listed(old);
            });
            block_on(store.put(&a, Bytes::from_static(b"new").into())).unwrap();
            worker.join().unwrap();
            assert_eq!(get_range(&store, &a, 0..3), Bytes::from_static(b"new"));
        },
        12074813638214461241,
        500,
    );
}

#[cfg(feature = "shuttle")]
#[test]
fn shuttle_put_racing_unverified_hit_never_promotes_overwritten_version() {
    shuttle::check_random_with_seed(
        || {
            let inner = Arc::new(CountingStore::default());
            let store = T4Caching::builder(inner.clone())
                .with_memory_capacity(4 * MIB)
                .with_max_tracked_paths(1)
                .build()
                .unwrap();
            let a = Path::from("a");
            let b = Path::from("b");
            put(inner.as_ref(), &a, &Bytes::from_static(b"old"));
            put(inner.as_ref(), &b, &Bytes::from_static(b"bbb"));
            let old = block_on(store.head(&a)).unwrap();
            assert_eq!(get_range(&store, &a, 0..3), Bytes::from_static(b"old"));
            block_on(store.head(&b)).unwrap();
            let file = store.open_listed(old);
            let worker = thread::spawn(move || {
                let _ = block_on(file.read(0..3, None));
            });
            block_on(store.put(&a, Bytes::from_static(b"new").into())).unwrap();
            worker.join().unwrap();
            assert_eq!(get_range(&store, &a, 0..3), Bytes::from_static(b"new"));
        },
        4661820167612157615,
        1000,
    );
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
