use super::*;

#[test]
fn online_compaction_retires_stalled_provisional_read_below_next_id() {
    TestSchedule::check(|| {
        let dir = CacheDirectory::new();
        let inner = Arc::new(CountingStore::default());
        let build = || {
            dir.builder(&inner)
                .with_direct_io(false)
                .with_max_log_bytes(64)
                .with_placement_policy(|sizes| FixedPlacementPolicy::new(sizes, Admit::Disk))
                .build()
                .unwrap()
        };
        let (stalled, stalled_data) = (Path::from("stalled"), file_bytes(4096, 0x31));
        let (keep, keep_data) = (Path::from("keep"), file_bytes(4096, 0x32));
        put(inner.as_ref(), &stalled, &stalled_data);
        put(inner.as_ref(), &keep, &keep_data);
        let stalled_meta = head(inner.as_ref(), &stalled);
        {
            let store = build();
            let (entered_rx, release_tx) = inner.gate_next_get_signaled();
            let caller = store.clone();
            let job = thread::spawn(move || {
                block_on(caller.open_listed(stalled_meta).read(0..4096, None)).unwrap()
            });
            entered_rx.recv().unwrap();
            for i in 0..8usize {
                let (p, d) = (
                    Path::from(format!("churn-{i:02}-compaction-padding")),
                    file_bytes(4096, i as u8),
                );
                put(inner.as_ref(), &p, &d);
                assert_eq!(get_range(&store, &p, 0..4096), d);
            }
            assert_eq!(get_range(&store, &keep, 0..4096), keep_data);
            release_tx.send(()).unwrap();
            assert_eq!(job.join().unwrap(), stalled_data);
            store
                .cache_store()
                .local_cache()
                .unwrap()
                .wait_for_disk_writes();
        }
        let restarted = build();
        let keep_meta = head(inner.as_ref(), &keep);
        inner.take_asked();
        assert_eq!(
            block_on(restarted.open_listed(keep_meta).read(0..4096, None)).unwrap(),
            keep_data
        );
        assert_eq!(inner.take_asked(), Vec::<Asked>::new());
    });
}

#[test]
fn not_found_invalidates_listed_verified_delayed_list_and_direct_body() {
    TestSchedule::check(|| {
        let dir = CacheDirectory::new();
        let inner = Arc::new(CountingStore::default());
        let build = || {
            dir.builder(&inner)
                .with_max_tracked_paths(1)
                .with_direct_io(false)
                .with_placement_policy(|sizes| FixedPlacementPolicy::new(sizes, Admit::Disk))
                .build()
                .unwrap()
        };
        let (path, other, data) = (
            Path::from("not-found"),
            Path::from("not-found-other"),
            file_bytes(100, 0x55),
        );
        put(inner.as_ref(), &other, &file_bytes(100, 0x56));
        let meta_other = head(inner.as_ref(), &other);

        // 1. Listed + delayed `list()` before `open -> 404` invalidates `KnownFiles` & `PathTable`.
        put(inner.as_ref(), &path, &data);
        let meta = head(inner.as_ref(), &path);
        assert_eq!(get_range(&build(), &path, 0..100), data);
        {
            let s = build();
            let delayed_list = s.list(None);
            s.open_listed(meta.clone());
            block_on(inner.delete(&path)).unwrap();
            assert_not_found(block_on(s.open(&path)));
            block_on(delayed_list.try_collect::<Vec<_>>()).unwrap();
            assert_not_found(block_on(
                s.get_opts(&path, if_match_opts(meta.e_tag, 0..100)),
            ));
            assert_not_found(block_on(s.get_ranges(&path, &[0..50, 50..100])));
        }

        // 2. Delayed `LIST` installing `Verified(v1)` before `HEAD -> 404` is dropped unconditionally.
        put(inner.as_ref(), &path, &data);
        let meta2 = head(inner.as_ref(), &path);
        {
            let s = build();
            assert_eq!(get_range(&s, &path, 0..100), data);
            let stale_list = s.list(None);
            block_on(inner.delete(&path)).unwrap();
            block_on(stale_list.try_collect::<Vec<_>>()).unwrap();
            assert_not_found(block_on(s.head(&path)));
            assert_not_found(block_on(s.open_listed(meta2).read(0..100, None)));
        }

        // 3. `NotFound` racing eviction & replacement of a fresh `Listed` Arc.
        put(inner.as_ref(), &path, &data);
        let meta3 = head(inner.as_ref(), &path);
        assert_eq!(get_range(&build(), &path, 0..100), data);
        block_on(inner.delete(&path)).unwrap();
        let (erx, rtx) = inner.pause_next_not_found();
        {
            let s = build();
            s.open_listed(meta3.clone());
            let (caller, target) = (s.clone(), path.clone());
            let job = thread::spawn(move || block_on(caller.head(&target)));
            erx.recv().unwrap();
            s.open_listed(meta_other);
            s.open_listed(meta3.clone());
            drop(rtx);
            assert_not_found(job.join().unwrap());
            assert_not_found(block_on(
                s.get_opts(&path, if_match_opts(meta3.e_tag, 0..100)),
            ));
        }
        inner.clear_on_get();

        // 4. Direct fallback (`path > MAX_PATH_LEN`) body `NotFound` invalidates `Verified`.
        let long_path = Path::from("d".repeat(PathTable::MAX_PATH_LEN + 8));
        put(inner.as_ref(), &long_path, &file_bytes(4096, 0x71));
        let long_meta = head(inner.as_ref(), &long_path);
        let store = build();
        let (inner_del, path_del) = (Arc::clone(&inner), long_path.clone());
        inner.next_body(move |_| {
            let _ = inner_del.delete(&path_del).now_or_never();
            stream::once(ready(Err(object_store::Error::NotFound {
                path: path_del.to_string(),
                source: "deleted after headers".into(),
            })))
            .boxed()
        });
        assert_not_found(block_on(store.open_listed(long_meta).read(0..64, None)));
        assert_not_found(block_on(store.open(&long_path)));

        // 5. Stale V1 `FileHandle` receiving `404 NotFound` invalidates cached `Verified(V2)` so
        // a subsequent `get_range` fails `NotFound` instead of serving deleted V2 bytes.
        let (stale_path, v1, v2) = (
            Path::from("stale-handle-404"),
            file_bytes(4096, 0x11),
            file_bytes(4096, 0x22),
        );
        put(inner.as_ref(), &stale_path, &v1);
        let v1_handle = block_on(store.open(&stale_path)).unwrap();
        put(inner.as_ref(), &stale_path, &v2);
        let meta_v2 = head(inner.as_ref(), &stale_path);
        assert_eq!(get_range(&store, &stale_path, 0..64), v2.slice(0..64));
        assert_eq!(get_range(&store, &stale_path, 0..64), v2.slice(0..64));
        block_on(inner.delete(&stale_path)).unwrap();
        assert_not_found(block_on(v1_handle.read(0..64, None)));
        assert_not_found(block_on(store.get_range(&stale_path, 0..64)));
        assert_eq!(store.open_listed(meta_v2).try_read_memory(0..64), None);
    });
}

#[test]
fn intra_planned_get_duplicate_and_late_racers_invalidate_on_not_found() {
    TestSchedule::once(|| {
        let transient = || object_store::Error::Generic {
            store: "test",
            source: "transient".into(),
        };
        for late in [false, true] {
            let inner = Arc::new(CountingStore::default());
            if late {
                let (gate, calls) = (
                    Arc::new(ManualGate::default()),
                    Arc::new(AtomicUsize::new(0)),
                );
                inner.on_get(move |mem, loc, opts| {
                    let (gate, calls) = (Arc::clone(&gate), Arc::clone(&calls));
                    Box::pin(async move {
                        if !opts.head && opts.range == Some(GetRange::Bounded(MIB..2 * MIB)) {
                            if calls.fetch_add(1, Ordering::AcqRel) == 0 {
                                gate.wait().await;
                                return Err(transient());
                            }
                            let res = mem.get_opts(loc, opts).await;
                            gate.open();
                            return res;
                        }
                        mem.get_opts(loc, opts).await
                    })
                });
            }
            let policy = ScriptedReads::new(move |read| {
                let get = if late {
                    PlannedGet::once(read.blocks()).with_late_race(Duration::ZERO)
                } else {
                    PlannedGet::new(read.blocks(), NonZeroU8::new(2).unwrap())
                };
                ReadPlan::new(vec![get])
            });
            let store = T4Caching::builder(Arc::clone(&inner) as Arc<dyn ObjectStore>)
                .with_memory_capacity(4 * MIB)
                .with_read_policy(policy)
                .with_sleep(|_| Box::pin(ready(())))
                .build()
                .unwrap();
            let (path, data) = (
                Path::from(if late { "racer-late" } else { "racer-dup" }),
                file_bytes(2 * MIB, 0x81),
            );
            put(inner.as_ref(), &path, &data);
            assert_eq!(get_range(&store, &path, 0..64), data.slice(0..64));
            block_on(inner.delete(&path)).unwrap();
            if !late {
                inner.script_get_errors([None, Some(transient())]);
            }
            assert_generic_err(block_on(store.get_range(&path, MIB..MIB + 64)));
            assert_not_found(block_on(store.get_range(&path, 0..64)));
        }
    });
}

#[test]
fn rejected_etag_retires_stale_version_even_behind_verified_v2() {
    TestSchedule::check(|| {
        let dir = CacheDirectory::new();
        let inner = Arc::new(CountingStore::default());
        let store = dir
            .builder(&inner)
            .with_max_tracked_paths(1)
            .with_direct_io(false)
            .build()
            .unwrap();
        let (path, other, v1, v2) = (
            Path::from("stale-etag"),
            Path::from("stale-etag-evict"),
            file_bytes(4096, 0x91),
            file_bytes(4096, 0x92),
        );
        put(inner.as_ref(), &path, &v1);
        put(inner.as_ref(), &other, &file_bytes(64, 0x93));
        let meta_v1 = head(inner.as_ref(), &path);
        assert_eq!(get_range(&store, &path, 0..4096), v1);

        // Evict v1 from 1-slot `KnownFiles` while keeping v1 warm in `PathTable`, then install
        // `Verified(v2)` via `head`: `KnownFiles::remember` immediately retires contradicted v1
        // from `PathTable`, so even after evicting `Verified(v2)`, `open_listed(v1)` misses RAM
        // and fails `Precondition`.
        head(&store, &other);
        assert_eq!(
            store.open_listed(meta_v1.clone()).try_read_memory(0..64),
            Some(v1.slice(0..64))
        );
        put(inner.as_ref(), &path, &v2);
        let meta_v2 = head(&store, &path);
        assert_ne!(meta_v1.e_tag, meta_v2.e_tag);
        head(&store, &other);
        assert_eq!(
            store.open_listed(meta_v1.clone()).try_read_memory(0..64),
            None
        );
        assert_precondition(block_on(
            store.open_listed(meta_v1.clone()).read(0..64, None),
        ));

        // Reinstall `Verified(v2)` and verify rejected `If-Match: v1` preserves `Verified(v2)`.
        assert_eq!(
            block_on(store.open(&path)).unwrap().meta().e_tag,
            meta_v2.e_tag
        );
        assert_precondition(block_on(
            store.get_opts(&path, if_match_opts(meta_v1.e_tag.clone(), 0..4096)),
        ));
        inner.take_asked();
        assert_eq!(
            block_on(store.open(&path)).unwrap().meta().e_tag,
            meta_v2.e_tag
        );
        assert_eq!(inner.take_asked(), Vec::<Asked>::new());
        head(&store, &other);
        assert_eq!(
            store.open_listed(meta_v1.clone()).try_read_memory(0..64),
            None
        );
        assert_precondition(block_on(
            store.open_listed(meta_v1.clone()).read(0..64, None),
        ));

        // Multi-tag `NotModified` behind `Verified(v3)` also retires warm `v2` from `PathTable`.
        assert_eq!(get_range(&store, &path, 0..4096), v2);
        head(&store, &other);
        put(inner.as_ref(), &path, &file_bytes(4096, 0x94));
        let meta_v3 = block_on(store.open(&path)).unwrap().meta().clone();
        assert_ne!(meta_v2.e_tag, meta_v3.e_tag);
        let multi_tags = format!("{},unrelated-tag", meta_v3.e_tag.as_deref().unwrap());
        assert!(matches!(
            block_on(store.get_opts(
                &path,
                GetOptions {
                    if_none_match: Some(multi_tags),
                    range: Some(GetRange::Bounded(0..4096)),
                    ..GetOptions::default()
                }
            )),
            Err(object_store::Error::NotModified { .. })
        ));
        head(&store, &other);
        assert_eq!(
            store.open_listed(meta_v2.clone()).try_read_memory(0..64),
            None
        );
        assert_precondition(block_on(store.open_listed(meta_v2).read(0..64, None)));
    });
}

#[test]
fn not_found_retires_pre_request_version_across_unrelated_write_and_keeps_newer_write_through() {
    TestSchedule::check(|| {
        let dir = CacheDirectory::new();
        let inner = Arc::new(CountingStore::default());
        let store = dir
            .builder(&inner)
            .with_max_tracked_paths(1)
            .with_direct_io(false)
            .with_write_through()
            .build()
            .unwrap();
        let (pa, pb, pevict) = (
            Path::from("pre-req-a"),
            Path::from("pre-req-b"),
            Path::from("pre-req-evict"),
        );
        let (a1, a2, b1) = (
            file_bytes(4096, 0x11),
            file_bytes(4096, 0x22),
            file_bytes(4096, 0x33),
        );
        put(inner.as_ref(), &pa, &a1);
        put(inner.as_ref(), &pevict, &file_bytes(64, 0x44));
        let meta_a1 = head(inner.as_ref(), &pa);
        assert_eq!(get_range(&store, &pa, 0..4096), a1);
        // Evict A from `KnownFiles` while keeping A/V1 warm in `PathTable` and memory.
        head(&store, &pevict);
        assert_eq!(
            store.open_listed(meta_a1.clone()).try_read_memory(0..64),
            Some(a1.slice(0..64))
        );

        // Part 1: `HEAD(A) start -> PUT(B) -> 404(A) -> open_listed(A/V1).read()` must NOT serve
        // stale A/V1 after the unrelated write.
        block_on(inner.delete(&pa)).unwrap();
        let (erx, rtx) = inner.pause_next_not_found();
        let (caller, target) = (store.clone(), pa.clone());
        let job = thread::spawn(move || block_on(caller.head(&target)));
        erx.recv().unwrap();
        put(&store, &pb, &b1);
        drop(rtx);
        assert_not_found(job.join().unwrap());
        inner.clear_on_get();
        assert_eq!(
            store.open_listed(meta_a1.clone()).try_read_memory(0..64),
            None
        );
        assert_not_found(block_on(store.open_listed(meta_a1).read(0..64, None)));

        // Part 2: `HEAD(A) start -> write-through PUT(A, V2) -> delayed 404(A)` retires
        // `PathRetirement::All` and re-verifies on read, returning V2 bytes and never stale bytes.
        let (erx, rtx) = inner.pause_next_not_found();
        let (caller, target) = (store.clone(), pa.clone());
        let job = thread::spawn(move || block_on(caller.head(&target)));
        erx.recv().unwrap();
        put(&store, &pa, &a2);
        let meta_a2 = head(inner.as_ref(), &pa);
        drop(rtx);
        assert_not_found(job.join().unwrap());
        inner.clear_on_get();
        assert_eq!(
            block_on(store.open_listed(meta_a2.clone()).read(0..64, None)).unwrap(),
            a2.slice(0..64)
        );
        assert_eq!(get_range(&store, &pa, 0..64), a2.slice(0..64));

        // Part 3: `HEAD(A) start -> external PUT(A, V3) + metadata-only HEAD(A, V3) -> delayed 404(A)`
        // conservatively re-verifies `A/V3` on next `HEAD` while still retiring pre-delete `A/V2`
        // from `PathTable`.
        head(&store, &pevict);
        block_on(inner.delete(&pa)).unwrap();
        let (erx, rtx) = inner.pause_next_not_found();
        let (caller, target) = (store.clone(), pa.clone());
        let job = thread::spawn(move || block_on(caller.head(&target)));
        erx.recv().unwrap();
        put(inner.as_ref(), &pa, &file_bytes(4096, 0x55));
        let meta_a3 = head(&store, &pa);
        assert_ne!(meta_a2.e_tag, meta_a3.e_tag);
        drop(rtx);
        assert_not_found(job.join().unwrap());
        inner.clear_on_get();
        assert_eq!(head(&store, &pa).e_tag, meta_a3.e_tag);
        head(&store, &pevict);
        assert_eq!(
            store.open_listed(meta_a2.clone()).try_read_memory(0..64),
            None
        );
        assert_precondition(block_on(store.open_listed(meta_a2).read(0..64, None)));
    });
}

#[test]
fn not_modified_preserves_warm_disk_mappings_after_restart() {
    TestSchedule::check(|| {
        let dir = CacheDirectory::new();
        let inner = Arc::new(CountingStore::default());
        let build = || {
            dir.builder(&inner)
                .with_direct_io(false)
                .with_placement_policy(|sizes| FixedPlacementPolicy::new(sizes, Admit::Disk))
                .build()
                .unwrap()
        };
        let (path, data) = (Path::from("not-modified-restart"), file_bytes(4096, 0x61));
        put(inner.as_ref(), &path, &data);
        let meta = head(inner.as_ref(), &path);
        {
            let store = build();
            assert_eq!(get_range(&store, &path, 0..4096), data);
        }

        // After restart, `KnownFiles` is empty while `PathTable` holds warm disk mappings.
        let restarted = build();
        assert!(matches!(
            block_on(restarted.get_opts(
                &path,
                GetOptions {
                    if_none_match: meta.e_tag.clone(),
                    ..GetOptions::default()
                }
            )),
            Err(object_store::Error::NotModified { .. })
        ));

        inner.take_asked();
        assert_eq!(
            block_on(restarted.open_listed(meta.clone()).read(0..4096, None)).unwrap(),
            data
        );
        assert_eq!(
            inner.take_asked(),
            Vec::<Asked>::new(),
            "If-None-Match 304 NotModified must not evict matching warm disk mappings"
        );

        // A timestamp alone cannot preserve a verified ETag.
        assert_eq!(head(&restarted, &path), meta);
        assert!(matches!(
            block_on(restarted.get_opts(
                &path,
                GetOptions {
                    if_modified_since: Some(meta.last_modified),
                    ..GetOptions::default()
                }
            )),
            Err(object_store::Error::NotModified { .. })
        ));
        inner.take_asked();
        assert_eq!(
            block_on(restarted.open_listed(meta.clone()).read(0..4096, None)).unwrap(),
            data
        );
        assert_eq!(inner.take_asked(), [bounded(0..4096)]);

        // Overwriting remotely to v2 and hitting `If-None-Match: v2 -> 304 NotModified` retires
        // contradicted warm v1 from `PathTable` so `open_listed(v1)` cannot serve stale bytes.
        put(inner.as_ref(), &path, &file_bytes(4096, 0x62));
        let meta_v2 = head(inner.as_ref(), &path);
        assert_ne!(meta.e_tag, meta_v2.e_tag);
        assert!(matches!(
            block_on(restarted.get_opts(
                &path,
                GetOptions {
                    if_none_match: meta_v2.e_tag,
                    ..GetOptions::default()
                }
            )),
            Err(object_store::Error::NotModified { .. })
        ));
        assert_eq!(
            restarted.open_listed(meta.clone()).try_read_memory(0..64),
            None
        );
        assert_precondition(block_on(restarted.open_listed(meta).read(0..64, None)));
    });
}

#[test]
fn missing_copy_source_retires_local_and_shared_bytes() {
    TestSchedule::check(|| {
        let (_dir, inner, owner, client) = shared_pair();
        let dst = Path::from("dst");
        for (name, cache) in [
            ("copy", &owner),
            ("opts", &owner),
            ("create", &owner),
            ("client", &client),
        ] {
            let src = Path::from(name);
            let data = file_bytes(4096, 1);
            put(inner.as_ref(), &src, &data);
            let meta = head(inner.as_ref(), &src);
            assert_eq!(get_range(&owner, &src, 0..4096), data);
            assert_eq!(get_range(cache, &src, 0..4096), data);
            block_on(inner.delete(&src)).unwrap();
            let result = match name {
                "opts" => block_on(cache.copy_opts(&src, &dst, CopyOptions::default())),
                "create" => block_on(cache.copy_if_not_exists(&src, &dst)),
                _ => block_on(cache.copy(&src, &dst)),
            };
            assert_not_found(result);
            assert_eq!(owner.open_listed(meta).try_read_memory(0..64), None);
            assert_not_found(block_on(cache.get_range(&src, 0..64)));
        }
    });
}

#[test]
fn copy_and_rename_already_exists_preserve_path_table_mappings() {
    TestSchedule::check(|| {
        let dir = CacheDirectory::new();
        let inner = Arc::new(CountingStore::default());
        let store = dir.builder(&inner).with_direct_io(false).build().unwrap();
        let (src, dst) = (Path::from("copy-src"), Path::from("copy-dst"));
        let (src_data, dst_data) = (file_bytes(4096, 0x71), file_bytes(4096, 0x72));
        put(inner.as_ref(), &src, &src_data);
        put(inner.as_ref(), &dst, &dst_data);
        let (src_meta, dst_meta) = (head(inner.as_ref(), &src), head(inner.as_ref(), &dst));
        assert_eq!(get_range(&store, &src, 0..4096), src_data);
        assert_eq!(get_range(&store, &dst, 0..4096), dst_data);

        let copy_err = block_on(store.copy_opts(
            &src,
            &dst,
            CopyOptions {
                mode: CopyMode::Create,
                ..CopyOptions::default()
            },
        ))
        .unwrap_err();
        assert!(matches!(
            copy_err,
            object_store::Error::AlreadyExists { .. }
        ));
        assert_eq!(
            store.open_listed(dst_meta.clone()).try_read_memory(0..4096),
            Some(dst_data.clone())
        );

        let rename_err = block_on(store.rename_opts(
            &src,
            &dst,
            RenameOptions {
                target_mode: RenameTargetMode::Create,
                ..RenameOptions::default()
            },
        ))
        .unwrap_err();
        assert!(matches!(
            rename_err,
            object_store::Error::AlreadyExists { .. }
        ));
        assert_eq!(
            store.open_listed(src_meta).try_read_memory(0..4096),
            Some(src_data.clone())
        );
        assert_eq!(
            store.open_listed(dst_meta).try_read_memory(0..4096),
            Some(dst_data.clone())
        );

        inner.take_asked();
        assert_eq!(get_range(&store, &dst, 0..4096), dst_data);
        assert_eq!(
            inner.take_asked(),
            [Asked::Head],
            "KnownFiles refreshed via HEAD, blocks served from preserved PathTable mapping"
        );
    });
}

#[test]
fn mc26_delayed_not_found_retires_concurrent_open_listed_version() {
    TestSchedule::check(|| {
        let (_dir, cache, inner) = t4_caching();
        let path = Path::from("mc26");
        let bytes = file_bytes(4096, 0x26);
        put(inner.as_ref(), &path, &bytes);
        let listed = head(inner.as_ref(), &path);

        let (entered_tx, entered_rx) = mpsc::channel();
        let (release_tx, release_rx) = mpsc::channel::<()>();
        let release = Arc::new(Mutex::new(Some(release_rx)));
        let target = path.clone();
        inner.on_get(move |mem, loc, opts| {
            let release = Arc::clone(&release);
            let entered_tx = entered_tx.clone();
            let target = target.clone();
            Box::pin(async move {
                if opts.head
                    && loc == &target
                    && let Some(rx) = release.lock().unwrap().take()
                {
                    entered_tx.send(()).unwrap();
                    rx.recv().unwrap();
                }
                mem.get_opts(loc, opts).await
            })
        });

        let racing_cache = cache.clone();
        let racing_path = path.clone();
        let pending_head = thread::spawn(move || block_on(racing_cache.open(&racing_path)));
        entered_rx.recv().unwrap();

        // Concurrent `open_listed` read commits V1 at `id == before.next_version_id`.
        assert_eq!(
            block_on(cache.open_listed(listed.clone()).read(0..4096, None)).unwrap(),
            bytes
        );
        block_on(inner.delete(&path)).unwrap();
        release_tx.send(()).unwrap();
        assert_not_found(pending_head.join().unwrap());
        inner.clear_on_get();

        assert_eq!(
            cache.open_listed(listed.clone()).try_read_memory(0..64),
            None
        );
        assert_not_found(block_on(cache.open_listed(listed).read(0..4096, None)));
    });
}

#[test]
fn mc27_forwarded_body_errors_and_short_circuit_fetches_invalidate_cache() {
    TestSchedule::check(|| {
        let (_dir, store, inner) = t4_caching();

        // 1. Forwarded body stream yielding `NotFound` invalidates `KnownFiles` and `PathTable`.
        let p_del = Path::from("mc27-forward-not-found");
        let old = file_bytes(4096, 0x47);
        put(inner.as_ref(), &p_del, &old);
        assert_eq!(get_range(&store, &p_del, 0..4096), old);

        let backend = Arc::clone(&inner);
        let body_path = p_del.clone();
        inner.next_body(move |_| {
            stream::once(async move {
                backend
                    .store
                    .get_opts(&body_path, GetOptions::default())
                    .await?
                    .bytes()
                    .await
            })
            .boxed()
        });
        let response = block_on(store.get_opts(
            &p_del,
            GetOptions {
                if_none_match: Some("a-different-tag".to_owned()),
                ..Default::default()
            },
        ))
        .unwrap();
        block_on(inner.delete(&p_del)).unwrap();
        assert_not_found(block_on(response.bytes()));
        assert_not_found(block_on(store.get_opts(&p_del, GetOptions::default())));

        // 2. Forwarded body stream yielding `Precondition` invalidates `KnownFiles` and `PathTable`.
        let p_pre = Path::from("mc27-forward-precondition");
        let new = file_bytes(4096, 0x48);
        put(inner.as_ref(), &p_pre, &old);
        assert_eq!(get_range(&store, &p_pre, 0..4096), old);
        let old_tag = head(inner.as_ref(), &p_pre).e_tag;
        let backend = Arc::clone(&inner);
        let body_path = p_pre.clone();
        inner.next_body(move |_| {
            stream::once(async move {
                backend
                    .store
                    .get_opts(&body_path, GetOptions::new().with_if_match(old_tag))
                    .await?
                    .bytes()
                    .await
            })
            .boxed()
        });
        let response = block_on(store.get_opts(
            &p_pre,
            GetOptions {
                if_none_match: Some("a-different-tag".to_owned()),
                ..Default::default()
            },
        ))
        .unwrap();
        put(inner.as_ref(), &p_pre, &new);
        assert_precondition(block_on(response.bytes()));
        let refreshed = block_on(store.get_opts(&p_pre, GetOptions::default())).unwrap();
        assert_eq!(block_on(refreshed.bytes()).unwrap(), new);

        // 3. `read_through_slow` short-circuits a stalled sibling GET immediately when an earlier
        // planned GET fails with `412 Precondition`.
        let split_inner = Arc::new(CountingStore::default());
        let p_short = Path::from("mc27-short-circuit");
        put(split_inner.as_ref(), &p_short, &file_bytes(2 * MIB, 0x51));
        split_inner.on_get(|_, loc, opts| {
            Box::pin(async move {
                if opts.head {
                    return Ok(GetResult {
                        payload: GetResultPayload::Stream(stream::empty().boxed()),
                        meta: ObjectMeta {
                            location: loc.clone(),
                            last_modified: std::time::UNIX_EPOCH.into(),
                            size: 2 * MIB,
                            e_tag: Some("\"v1\"".into()),
                            version: None,
                        },
                        range: 0..2 * MIB,
                        attributes: Attributes::default(),
                        extensions: Extensions::default(),
                    });
                }
                if opts.range == Some(GetRange::Bounded(0..MIB)) {
                    return Err(object_store::Error::Precondition {
                        path: loc.to_string(),
                        source: "first span failed immediately".into(),
                    });
                }
                pending::<object_store::Result<GetResult>>().await
            })
        });
        let split_store = T4Caching::builder(Arc::clone(&split_inner) as Arc<dyn ObjectStore>)
            .with_memory_capacity(4 * MIB)
            .with_read_policy(ScriptedReads::one_per_block())
            .build()
            .unwrap();
        let handle = block_on(split_store.open(&p_short)).unwrap();
        assert_precondition(block_on(handle.read(0..2 * MIB, None)));
    });
}

#[test]
fn mc14_restart_after_overwrite_or_delete_never_resurrects_retired_disk_blocks() {
    TestSchedule::check(|| {
        for write_through in [false, true] {
            let dir = CacheDirectory::new();
            let inner = Arc::new(CountingStore::default());
            let build = || {
                let b = dir
                    .builder(&inner)
                    .with_direct_io(false)
                    .with_placement_policy(|sizes| FixedPlacementPolicy::new(sizes, Admit::Disk));
                let b = if write_through {
                    b.with_write_through()
                } else {
                    b.with_write_through_limit(0)
                };
                b.build().unwrap()
            };
            let (p_over, p_del) = (Path::from("mc14-overwrite"), Path::from("mc14-delete"));
            let (old, new) = (file_bytes(4096, 0x61), file_bytes(4096, 0x62));
            put(inner.as_ref(), &p_over, &old);
            put(inner.as_ref(), &p_del, &old);
            let old_over_meta = head(inner.as_ref(), &p_over);
            let old_del_meta = head(inner.as_ref(), &p_del);

            {
                let cache = build();
                assert_eq!(get_range(&cache, &p_over, 0..4096), old);
                assert_eq!(get_range(&cache, &p_del, 0..4096), old);
                put(&cache, &p_over, &new);
                block_on(cache.delete(&p_del)).unwrap();
                block_on(cache.shutdown()).unwrap();
            }

            let restarted = build();
            restarted.open_listed(old_over_meta.clone());
            restarted.open_listed(old_del_meta.clone());
            assert_precondition(block_on(
                restarted.get_opts(&p_over, if_match_opts(old_over_meta.e_tag, 0..4096)),
            ));
            assert_not_found(block_on(
                restarted.get_opts(&p_del, if_match_opts(old_del_meta.e_tag, 0..4096)),
            ));
            assert_eq!(get_range(&restarted, &p_over, 0..4096), new);
        }
    });
}

#[test]
fn a4_hot_ram_only_version_stays_zero_get_hit_across_online_compaction() {
    struct HotRamPolicy;
    impl crate::cache::policy::PlacementPolicy for HotRamPolicy {
        fn on_memory_hit(&self, _: ChunkId, _: &BlockRead<'_>) {}
        fn on_disk_hit(&self, _: ChunkId, _: &BlockRead<'_>) -> DiskHit {
            DiskHit::Stay
        }
        fn on_remote_read(&self, read: &BlockRead<'_>) -> Admit {
            if read.path().starts_with(b"hot-ram") {
                Admit::Memory
            } else {
                Admit::Disk
            }
        }
        fn on_admit(&self, _: Tier, _: ChunkId, _: BlockKey) {}
        fn pick_memory_victims(&self, _: usize) -> Vec<MemoryVictim> {
            vec![MemoryVictim::new(
                ChunkId::new(0),
                crate::cache::policy::VictimAction::Drop,
            )]
        }
        fn pick_disk_victims(&self, count: usize) -> Vec<ChunkId> {
            (0..count as u32).map(ChunkId::new).collect()
        }
    }

    TestSchedule::check(|| {
        let dir = CacheDirectory::new();
        let inner = Arc::new(CountingStore::default());
        let store = dir
            .builder(&inner)
            .with_memory_capacity(MIB)
            .with_direct_io(false)
            .with_max_log_bytes(128)
            .with_placement_policy(|_| HotRamPolicy)
            .build()
            .unwrap();

        let hot = Path::from("hot-ram");
        let hot_bytes = file_bytes(4096, 0xA4);
        put(inner.as_ref(), &hot, &hot_bytes);
        assert_eq!(get_range(&store, &hot, 0..4096), hot_bytes);
        let hot_handle = block_on(store.open(&hot)).unwrap();

        assert_eq!(hot_handle.try_read_memory(0..4096), Some(hot_bytes.clone()));

        // Churn disk-admitted objects until online compaction runs and rebases `t4.log`.
        for i in 0..16usize {
            let p = Path::from(format!("disk-churn-{i:02}-compaction-padding.parquet"));
            let d = file_bytes(4096, i as u8);
            put(inner.as_ref(), &p, &d);
            assert_eq!(get_range(&store, &p, 0..4096), d);
        }

        // `hot-ram` has 0 disk blocks (omitted from `LogBase`), yet its live RAM block keeps its
        // `PathTable` entry intact so reads stay 100% 0-GET RAM hits across compaction.
        inner.take_asked();
        assert_eq!(hot_handle.try_read_memory(0..4096), Some(hot_bytes.clone()));
        assert_eq!(get_range(&store, &hot, 0..4096), hot_bytes);
        assert_eq!(inner.take_asked(), Vec::<Asked>::new());

        let other = Path::from("hot-ram-other");
        put(inner.as_ref(), &other, &hot_bytes);
        assert_eq!(get_range(&store, &other, 0..4096), hot_bytes);
        assert_eq!(hot_handle.try_read_memory(0..4096), None);
        assert_eq!(block_on(hot_handle.read(0..4096, None)).unwrap(), hot_bytes);
    });
}

#[test]
fn padded_if_match_retires_the_rejected_tag() {
    TestSchedule::check(|| {
        let dir = CacheDirectory::new();
        let inner = Arc::new(CountingStore::default());
        let cache = dir
            .builder(&inner)
            .with_max_tracked_paths(1)
            .build()
            .unwrap();
        let path = Path::from("padded");
        put(inner.as_ref(), &path, &file_bytes(64, 1));
        let old = head(inner.as_ref(), &path);
        get_range(&cache, &path, 0..64);
        let mut other = old.clone();
        other.location = Path::from("evict");
        cache.open_listed(other);
        put(inner.as_ref(), &path, &file_bytes(64, 2));
        let tag = format!(" {} ", old.e_tag.as_ref().unwrap());
        assert_precondition(block_on(cache.get_opts(
            &path,
            GetOptions {
                head: true,
                if_match: Some(tag),
                ..Default::default()
            },
        )));
        assert_precondition(block_on(cache.open_listed(old).read(0..64, None)));
    });
}
