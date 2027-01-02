use super::*;
use crate::cache::t4_caching::known_files::KnownFiles;

#[test]
fn open_listed_write_through_fence_and_many_writes() {
    TestSchedule::check(|| {
        let dir = CacheDirectory::new();
        let inner = Arc::new(CountingStore::default());
        let (entered_tx, entered_rx) = mpsc::channel();
        let (release_tx, release_rx) = mpsc::channel();
        let gate = Arc::new(Mutex::new(Some((entered_tx, release_rx))));
        let store = dir
            .builder(&inner)
            .with_memory_capacity(16 * MIB)
            .with_max_tracked_paths(2)
            .with_write_through(64 << 20)
            .with_placement_policy(move |tiers: TierSizes| {
                let gate = Arc::clone(&gate);
                ScriptedPlacement::new(tiers, |_| Admit::Memory).with_write_policy(move |w| {
                    if w.path() == b"fence-during"
                        && let Some((entered, release)) = gate.lock().unwrap().take()
                    {
                        let _ = entered.send(());
                        let _ = release.recv();
                    }
                    Admit::Memory
                })
            })
            .build()
            .unwrap();

        let (wt_path, wt_data) = (Path::from("wt-listed"), file_bytes(8192, 0x41));
        put(&store, &wt_path, &wt_data);
        let wt_meta = head(inner.as_ref(), &wt_path);
        inner.take_asked();
        assert_eq!(
            store.open_listed(wt_meta).try_read_memory(0..64),
            Some(wt_data.slice(0..64))
        );
        assert_eq!(inner.take_asked(), Vec::<Asked>::new());

        let mut old_metas = Vec::new();
        for i in 0..5usize {
            let p = Path::from(format!("many-{i}"));
            let old = file_bytes(4096, i as u8);
            put(inner.as_ref(), &p, &old);
            old_metas.push(head(inner.as_ref(), &p));
            assert_eq!(get_range(&store, &p, 0..64), old.slice(0..64));
            put(&store, &p, &file_bytes(4096, (i + 100) as u8));
        }
        assert_precondition(block_on(
            store.open_listed(old_metas[0].clone()).read(0..64, None),
        ));
        let (fresh, fresh_data) = (Path::from("unwritten"), file_bytes(4096, 0x77));
        put(inner.as_ref(), &fresh, &fresh_data);
        let h = store.open_listed(head(inner.as_ref(), &fresh));
        assert_eq!(
            block_on(h.read(0..64, None)).unwrap(),
            fresh_data.slice(0..64)
        );
        assert_eq!(h.try_read_memory(64..128), Some(fresh_data.slice(64..128)));

        // Late write-through admission fence: concurrent DELETE before or during block admission.
        {
            let path = Path::from("fence-before");
            let mut cx = Context::from_waker(Waker::noop());
            inner.ack_writes_late(true);
            let mut put_fut =
                pin!(store.put_opts(&path, file_bytes(4096, 0x51).into(), PutOptions::default()));
            assert!(put_fut.as_mut().poll(&mut cx).is_pending());
            inner.ack_writes_late(false);
            let deleted_meta = head(inner.as_ref(), &path);
            block_on(store.delete(&path)).unwrap();
            let stale = store.open_listed(deleted_meta);
            block_on(put_fut).unwrap();
            assert_eq!(stale.try_read_memory(0..64), None, "fence-before");
            assert_not_found(block_on(stale.read(0..64, None)));
        }
        {
            let path = Path::from("fence-during");
            let writer = thread::spawn({
                let (store, path) = (store.clone(), path.clone());
                move || put(&store, &path, &file_bytes(4096, 0x51))
            });
            entered_rx.recv().unwrap();
            let deleted_meta = head(inner.as_ref(), &path);
            block_on(store.delete(&path)).unwrap();
            let stale = store.open_listed(deleted_meta);
            release_tx.send(()).unwrap();
            writer.join().unwrap();
            assert_eq!(stale.try_read_memory(0..64), None, "fence-during");
            assert_not_found(block_on(stale.read(0..64, None)));
        }
    });
}

#[test]
fn compatible_conditional_error_fences_cold_head_across_listed_and_fifo_eviction() {
    TestSchedule::check(|| {
        for evict in [false, true] {
            for if_match in [true, false] {
                let dir = CacheDirectory::new();
                let inner = Arc::new(CountingStore::default());
                let store = dir
                    .builder(&inner)
                    .with_max_tracked_paths(1)
                    .with_direct_io(false)
                    .build()
                    .unwrap();
                let path = Path::from("cold");
                put(inner.as_ref(), &path, &file_bytes(64, 1));
                let old = head(inner.as_ref(), &path);
                let (captured, release) = inner.gate_next_meta();
                let (caller, target) = (store.clone(), path.clone());
                let delayed = thread::spawn(move || head(&caller, &target));
                captured.recv().unwrap();

                put(inner.as_ref(), &path, &file_bytes(128, 2));
                let current = head(inner.as_ref(), &path);
                store.open_listed(current.clone());
                let options = GetOptions {
                    head: true,
                    if_match: if_match.then(|| old.e_tag.clone().unwrap()),
                    if_none_match: (!if_match).then(|| current.e_tag.clone().unwrap()),
                    ..Default::default()
                };
                let error = block_on(store.get_opts(&path, options)).unwrap_err();
                assert!(matches!(
                    (if_match, error),
                    (true, object_store::Error::Precondition { .. })
                        | (false, object_store::Error::NotModified { .. })
                ));
                if evict {
                    let mut other = current.clone();
                    other.location = Path::from("evict");
                    store.open_listed(other);
                }
                release.send(()).unwrap();
                assert_eq!(delayed.join().unwrap(), old);
                assert_eq!(
                    head(&store, &path),
                    current,
                    "if_match={if_match}, evict={evict}"
                );
            }
        }
    });
}

#[test]
fn fifo_generation_guard_blocks_cold_head_aba_and_allows_full_list() {
    TestSchedule::check(|| {
        let dir = CacheDirectory::new();
        let inner = Arc::new(CountingStore::default());
        let store = dir
            .builder(&inner)
            .with_max_tracked_paths(3)
            .with_direct_io(false)
            .build()
            .unwrap();
        let (path_a, path_b) = (Path::from("fifo-a"), Path::from("fifo-b"));
        put(inner.as_ref(), &path_a, &file_bytes(100, 1));
        put(inner.as_ref(), &path_b, &file_bytes(64, 2));
        head(&store, &path_b);
        let meta_a1 = head(inner.as_ref(), &path_a);

        let (captured_rx, release_tx) = inner.gate_next_meta();
        let (caller, target) = (store.clone(), path_a.clone());
        let slow_head = thread::spawn(move || head(&caller, &target));
        captured_rx.recv().unwrap();

        put(inner.as_ref(), &path_a, &file_bytes(200, 5));
        let meta_a2 = block_on(independent_head(&store, &path_a));
        for i in 0..4usize {
            let p = Path::from(format!("evict-{i}"));
            put(inner.as_ref(), &p, &file_bytes(64, 10 + i as u8));
            head(&store, &p);
        }
        release_tx.send(()).unwrap();
        assert_eq!(slow_head.join().unwrap().e_tag, meta_a1.e_tag);
        let cur = head(&store, &path_a);
        assert_eq!((cur.e_tag, cur.size), (meta_a2.e_tag, 200));

        // `LIST` into a full `max_tracked_paths(3)` cache admits all 3 fresh items.
        let fresh = [
            Path::from("fresh/1"),
            Path::from("fresh/2"),
            Path::from("fresh/3"),
        ];
        for (i, p) in fresh.iter().enumerate() {
            put(inner.as_ref(), p, &file_bytes(64, 20 + i as u8));
        }
        block_on(
            store
                .list(Some(&Path::from("fresh")))
                .try_collect::<Vec<_>>(),
        )
        .unwrap();
        inner.take_asked();
        for p in &fresh {
            assert_eq!(block_on(store.open(p)).unwrap().meta().size, 64);
        }
        assert_eq!(inner.take_asked(), Vec::<Asked>::new());
    });
}

#[test]
fn get_range_issues_zero_heads_after_list_and_write_through() {
    TestSchedule::check(|| {
        let dir = CacheDirectory::new();
        let inner = Arc::new(CountingStore::default());
        let build = || {
            dir.builder(&inner)
                .with_write_through(64 << 20)
                .with_direct_io(false)
                .with_placement_policy(|sizes| FixedPlacementPolicy::new(sizes, Admit::Disk))
                .build()
                .unwrap()
        };
        let (path, data) = (Path::from("zero-head-range"), file_bytes(8192, 0xaa));
        let attrs = Attributes::from_iter([(Attribute::ContentType, "application/octet-stream")]);
        {
            let s = build();
            block_on(s.put_opts(&path, data.clone().into(), attrs.into())).unwrap();
            block_on(s.list(None).try_collect::<Vec<_>>()).unwrap();
            s.cache_store()
                .local_cache()
                .unwrap()
                .wait_for_disk_writes();
            inner.take_asked();
            assert_eq!(
                block_on(s.get_range(&path, 0..128)).unwrap(),
                data.slice(0..128)
            );
            assert_eq!(inner.take_asked(), Vec::<Asked>::new());
        }
        {
            let s = build();
            block_on(s.list(None).try_collect::<Vec<_>>()).unwrap();
            inner.take_asked();
            assert_eq!(
                block_on(s.get_range(&path, 128..256)).unwrap(),
                data.slice(128..256)
            );
            assert_eq!(inner.take_asked(), Vec::<Asked>::new());
        }
    });
}

#[test]
fn in_place_replacement_advances_observation_generation_blocking_delayed_list() {
    TestSchedule::check(|| {
        let dir = CacheDirectory::new();
        let inner = Arc::new(CountingStore::default());
        let store = dir
            .builder(&inner)
            .with_max_tracked_paths(1)
            .with_direct_io(false)
            .build()
            .unwrap();
        let (prefix_a, pa, pb) = (
            Path::from("in-place-a"),
            Path::from("in-place-a/obj"),
            Path::from("in-place-b/obj"),
        );
        put(inner.as_ref(), &pa, &file_bytes(100, 1));
        put(inner.as_ref(), &pb, &file_bytes(64, 2));

        // 1. A/V1 cached in capacity-1 `KnownFiles`.
        let meta_a1 = head(&store, &pa);

        // 2. Start `LIST(A/V1)` and pause after inner store snapshots A/V1.
        let (captured_rx, release_tx) = inner.gate_next_meta();
        let (caller, prefix) = (store.clone(), prefix_a);
        let slow_list =
            thread::spawn(move || block_on(caller.list_with_delimiter(Some(&prefix))).unwrap());
        captured_rx.recv().unwrap();

        // 3. External overwrite to A/V2 + forwarded HEAD(A) replaces A in-place (keeping its FIFO
        // slot while advancing `observed_gen`).
        put(inner.as_ref(), &pa, &file_bytes(200, 3));
        let meta_a2 = head(inner.as_ref(), &pa);
        assert_ne!(meta_a1.e_tag, meta_a2.e_tag);
        let forwarded = block_on(store.get_opts(
            &pa,
            GetOptions {
                head: true,
                if_match: meta_a2.e_tag.clone(),
                ..GetOptions::default()
            },
        ))
        .unwrap();
        assert_eq!(forwarded.meta.e_tag, meta_a2.e_tag);

        // 4. HEAD(B) evicts A, recording A's updated `observed_gen` in `max_evicted_observation`.
        drop(head(&store, &pb));

        // 5. Delayed LIST(A/V1) completes and must be rejected.
        release_tx.send(()).unwrap();
        let listed = slow_list.join().unwrap();
        assert_eq!(listed.objects.len(), 1);
        assert_eq!(listed.objects[0].e_tag, meta_a1.e_tag);

        let cur = head(&store, &pa);
        assert_eq!((cur.e_tag, cur.size), (meta_a2.e_tag, 200));
    });
}

#[test]
fn retained_handle_etag_restoration_and_unrelated_admission_preserve_newest_verified() {
    TestSchedule::check(|| {
        let dir = CacheDirectory::new();
        let inner = Arc::new(CountingStore::default());
        let store = dir
            .builder(&inner)
            .with_direct_io(false)
            .with_write_through(64 << 20)
            .build()
            .unwrap();
        let (path_a, path_b) = (Path::from("etag-restore-a"), Path::from("unrelated-put-b"));
        let (v1, v2) = (file_bytes(4096, 0x11), file_bytes(4096, 0x22));

        // 1. Retained attributed handle reading restored ETag A (`A -> B -> A`) replaces
        //    superseding `Verified(B)` and retires cached B bytes even when A's ETag is reused.
        put(inner.as_ref(), &path_a, &v1);
        let meta_v1 = head(inner.as_ref(), &path_a);
        let retained_v1 = block_on(store.open(&path_a)).unwrap();
        assert_eq!(retained_v1.meta().e_tag, meta_v1.e_tag);

        assert_eq!(block_on(retained_v1.read(0..4096, None)).unwrap(), v1);
        assert_eq!(retained_v1.try_read_memory(0..4096), Some(v1.clone()));
        block_on(store.put(&path_a, v2.clone().into())).unwrap();
        assert_eq!(get_range(&store, &path_a, 0..4096), v2);

        // Restore V1 bytes carrying ETag A on the inner store, then read via `retained_v1`
        // (`read_from_inner` with `If-Match: A`, since `KnownFiles` currently holds `Verified(B)`).
        let v1_tag = meta_v1.e_tag;
        let v1_for_hook = v1.clone();
        inner.on_get(move |mem, loc, opts| {
            let (v1_tag, v1_bytes) = (v1_tag.clone(), v1_for_hook.clone());
            Box::pin(async move {
                if opts.if_match.is_some() && opts.if_match != v1_tag {
                    return Err(object_store::Error::Precondition {
                        path: loc.to_string(),
                        source: "restored ETag A".into(),
                    });
                }
                let mut ans = mem.get_opts(loc, GetOptions::default()).await?;
                ans.meta.e_tag = v1_tag;
                ans.meta.size = v1_bytes.len() as u64;
                if !opts.head {
                    let range = match opts.range {
                        Some(GetRange::Bounded(r)) => r,
                        _ => 0..v1_bytes.len() as u64,
                    };
                    ans.range = range.clone();
                    ans.payload = GetResultPayload::Stream(Box::pin(stream::iter([Ok(
                        v1_bytes.slice(range.start as usize..range.end as usize)
                    )])));
                }
                Ok(ans)
            })
        });
        assert_eq!(block_on(retained_v1.read(0..4096, None)).unwrap(), v1);
        assert_eq!(
            get_range(&store, &path_a, 0..4096),
            v1,
            "successful retained-handle read of restored ETag A must replace Verified(B)"
        );
        assert_eq!(retained_v1.try_read_memory(0..4096), Some(v1.clone()));
        inner.clear_on_get();

        // 2. While an unrelated write-through PUT on `path_b` holds `active_admissions > 0`, a
        //    duplicate V1 conditional HEAD on `path_a` must not replace `Verified(V1)`'s `Arc` and
        //    cause a concurrent V2 conditional HEAD to lose its `Arc::ptr_eq` check.
        put(inner.as_ref(), &path_a, &v1);
        let meta_a1 = head(inner.as_ref(), &path_a);
        let store2 = T4Caching::builder(Arc::<CountingStore>::clone(&inner))
            .with_memory_capacity(16 * MIB)
            .with_write_through(64 << 20)
            .build()
            .unwrap();
        assert_eq!(get_range(&store2, &path_a, 0..4096), v1);

        // Keep the admission live until both HEAD responses arrive.
        inner.ack_writes_late(true);
        let mut pending_put = Box::pin(store2.put(&path_b, file_bytes(64, 0x77).into()));
        assert!(pending_put.as_mut().now_or_never().is_none());
        inner.ack_writes_late(false);

        let fwd_head = |s: T4Caching, p: Path| {
            thread::spawn(move || {
                block_on(s.get_opts(
                    &p,
                    GetOptions {
                        head: true,
                        if_none_match: Some("\"never-match\"".into()),
                        ..GetOptions::default()
                    },
                ))
                .unwrap()
                .meta
            })
        };
        let (dup_entered_rx, dup_release_tx) = inner.gate_next_meta();
        let dup_job = fwd_head(store2.clone(), path_a.clone());
        dup_entered_rx.recv().unwrap();

        put(inner.as_ref(), &path_a, &v2);
        let (v2_entered_rx, v2_release_tx) = inner.gate_next_meta();
        let v2_job = fwd_head(store2.clone(), path_a.clone());
        v2_entered_rx.recv().unwrap();

        let _ = dup_release_tx.send(());
        assert_eq!(dup_job.join().unwrap().e_tag, meta_a1.e_tag);
        let _ = v2_release_tx.send(());
        let v2_meta = v2_job.join().unwrap();
        assert_ne!(v2_meta.e_tag, meta_a1.e_tag);

        block_on(pending_put).unwrap();

        assert_eq!(head(&store2, &path_a).e_tag, v2_meta.e_tag);
        assert_eq!(get_range(&store2, &path_a, 0..4096), v2);
    });
}

#[test]
fn astra_p1_2_compatible_precondition_bumps_observation_and_evicted_304_retires_stale() {
    TestSchedule::check(|| {
        let dir = CacheDirectory::new();
        let inner = Arc::new(CountingStore::default());
        let store = dir
            .builder(&inner)
            .with_max_tracked_paths(1)
            .with_direct_io(false)
            .build()
            .unwrap();

        // 1. Astra P1.2: `Verified(A)` in `KnownFiles` -> delayed `HEAD` starts (capturing
        // `before.kept_observation = Some(obs_A)`) and observes `B` -> backend reverts `B -> A` ->
        // `If-Match: B` fails `412 Precondition` (compatible with `Verified(A)`) -> delayed
        // `HEAD(B)` finishes and must NOT install contradicted `B`!
        let path = Path::from("p1-2-revert");
        let (bytes_a, bytes_b) = (file_bytes(128, 0xA1), file_bytes(256, 0xB2));
        put(inner.as_ref(), &path, &bytes_a);
        let meta_a = head(&store, &path);
        let tag_a = meta_a.e_tag.clone().unwrap();

        put(inner.as_ref(), &path, &bytes_b);
        let meta_b = head(inner.as_ref(), &path);
        let tag_b = meta_b.e_tag.unwrap();
        assert_ne!(tag_a, tag_b);

        let (captured_rx, release_tx) = inner.gate_next_meta();
        let caller = store.clone();
        let target = path.clone();
        let delayed_head_b = thread::spawn(move || {
            block_on(caller.get_opts(
                &target,
                GetOptions {
                    head: true,
                    if_none_match: Some("\"never\"".into()),
                    ..Default::default()
                },
            ))
            .unwrap()
            .meta
        });
        captured_rx.recv().unwrap();

        // Revert backend to ETag A and size 128, then issue `If-Match: B -> 412 Precondition`.
        let reverted = Arc::new(AtomicBool::new(true));
        let rev_hook = Arc::clone(&reverted);
        let tag_a_hook = tag_a.clone();
        let a_time = meta_a.last_modified;
        let a_data = bytes_a;
        inner.on_get(move |_, loc, opts| {
            let (tag_a, a_data) = (tag_a_hook.clone(), a_data.clone());
            let is_rev = rev_hook.load(Ordering::Acquire);
            Box::pin(async move {
                assert!(is_rev);
                let meta = ObjectMeta {
                    location: loc.clone(),
                    last_modified: a_time,
                    size: a_data.len() as u64,
                    e_tag: Some(tag_a),
                    version: None,
                };
                opts.check_preconditions(&meta)?;
                let range = match opts.range {
                    Some(r) => r.as_range(meta.size).unwrap(),
                    None => 0..meta.size,
                };
                let slice = a_data.slice(range.start as usize..range.end as usize);
                Ok(GetResult {
                    payload: GetResultPayload::Stream(stream::once(ready(Ok(slice))).boxed()),
                    meta,
                    range,
                    attributes: Attributes::default(),
                    extensions: Extensions::default(),
                })
            })
        });

        assert_precondition(block_on(
            store.get_opts(&path, if_match_opts(Some(tag_b.clone()), 0..64)),
        ));

        // Release delayed `HEAD(B)`: bumped observation on `Verified(A)` must reject `B`.
        release_tx.send(()).unwrap();
        assert_eq!(
            delayed_head_b.join().unwrap().e_tag.as_deref(),
            Some(tag_b.as_str())
        );

        inner.take_asked();
        assert_eq!(head(&store, &path).e_tag.as_deref(), Some(tag_a.as_str()));
        assert_eq!(inner.take_asked(), Vec::<Asked>::new());
        inner.clear_on_get();

        // 2. Carbon [A-04.3]: when `p_ims` is evicted from `KnownFiles` (`kept_state.is_none()`),
        // an `If-Modified-Since` `304 NotModified` retires `PathTable` (`PathRetirement::All`) so
        // a contradicted pre-eviction version with a newer timestamp cannot survive.
        let (p_ims, p_evict) = (Path::from("ims-evicted"), Path::from("ims-evictor"));
        let newer_time = std::time::UNIX_EPOCH + Duration::from_secs(2_000);
        let older_time = std::time::UNIX_EPOCH + Duration::from_secs(1_000);
        let use_older = Arc::new(AtomicBool::new(false));
        let use_older_hook = Arc::clone(&use_older);
        inner.on_get(move |_, loc, opts| {
            let older = use_older_hook.load(Ordering::Acquire);
            Box::pin(async move {
                let (tag, ts, fill) = if loc.as_ref() == "ims-evictor" {
                    ("\"ev\"", newer_time, 0x33u8)
                } else if !older {
                    ("\"v-newer\"", newer_time, 0x11u8)
                } else {
                    ("\"v-rolled-back\"", older_time, 0x22u8)
                };
                let meta = ObjectMeta {
                    location: loc.clone(),
                    last_modified: ts.into(),
                    size: 4096,
                    e_tag: Some(tag.into()),
                    version: None,
                };
                opts.check_preconditions(&meta)?;
                let range = match opts.range {
                    Some(r) => r.as_range(4096).unwrap(),
                    None => 0..4096,
                };
                let body = file_bytes(4096, fill).slice(range.start as usize..range.end as usize);
                Ok(GetResult {
                    payload: GetResultPayload::Stream(stream::once(ready(Ok(body))).boxed()),
                    meta,
                    range,
                    attributes: Attributes::default(),
                    extensions: Extensions::default(),
                })
            })
        });
        // CR-U-12. Both versions satisfy this cutoff, even with verified metadata.
        let rollback = Path::from("ims-verified");
        assert_eq!(
            get_range(&store, &rollback, 0..4096),
            file_bytes(4096, 0x11)
        );
        use_older.store(true, Ordering::Release);
        assert!(matches!(
            block_on(store.get_opts(
                &rollback,
                GetOptions {
                    if_modified_since: Some(
                        (std::time::UNIX_EPOCH + Duration::from_secs(2_500)).into()
                    ),
                    ..Default::default()
                }
            )),
            Err(object_store::Error::NotModified { .. })
        ));
        assert_eq!(
            get_range(&store, &rollback, 0..4096),
            file_bytes(4096, 0x22)
        );

        for listed in [false, true] {
            use_older.store(false, Ordering::Release);
            let newer_meta = head(&store, &p_ims);
            assert_eq!(get_range(&store, &p_ims, 0..4096), file_bytes(4096, 0x11));
            // Evict `p_ims` from 1-slot `KnownFiles` while keeping `"v-newer"` warm in `PathTable`.
            head(&store, &p_evict);
            // Remote rolls back to `older_time` (1000s <= cutoff 1500s), returning `304 NotModified`.
            use_older.store(true, Ordering::Release);
            if listed {
                store.open_listed(head(inner.as_ref(), &p_ims));
            }
            assert!(matches!(
                block_on(store.get_opts(
                    &p_ims,
                    GetOptions {
                        if_modified_since: Some(
                            (std::time::UNIX_EPOCH + Duration::from_secs(1_500)).into()
                        ),
                        ..Default::default()
                    }
                )),
                Err(object_store::Error::NotModified { .. })
            ));
            assert_eq!(
                store.open_listed(newer_meta.clone()).try_read_memory(0..64),
                None
            );
            assert_precondition(block_on(
                store.get_opts(&p_ims, if_match_opts(newer_meta.e_tag.clone(), 0..64)),
            ));
            assert_precondition(block_on(store.open_listed(newer_meta).read(0..64, None)));
        }
    });
}

#[test]
fn cold_probes_and_list_survive_churn_on_another_stripe() {
    TestSchedule::once(|| {
        let (_dir, store, inner) = t4_caching();
        let head_path = Path::from("head");
        let get_path = Path::from("get");
        let listed = Path::from("status/stable");
        let used = [
            KnownFiles::stripe_of(&head_path),
            KnownFiles::stripe_of(&get_path),
            KnownFiles::stripe_of(&listed),
        ];
        let heartbeat = (0u32..)
            .map(|n| Path::from(format!("status/heartbeat-{n}")))
            .find(|candidate| !used.contains(&KnownFiles::stripe_of(candidate)))
            .unwrap();
        let data = file_bytes(32, 9);
        for path in [&head_path, &get_path, &listed, &heartbeat] {
            put(inner.as_ref(), path, &data);
        }

        // The conditional GET goes straight to the store without a preliminary HEAD.
        let options = GetOptions::new().with_if_match(head(inner.as_ref(), &get_path).e_tag);
        inner.answer_gets_late(true);
        let mut pending_head = pin!(store.head(&head_path));
        let mut pending_get = pin!(store.get_opts(&get_path, options));
        assert!(pending_head.as_mut().now_or_never().is_none());
        assert!(pending_get.as_mut().now_or_never().is_none());
        inner.answer_gets_late(false);
        let pending_list = store.list(Some(&Path::from("status")));

        put(&store, &heartbeat, &data);
        block_on(store.delete(&heartbeat)).unwrap();
        assert_not_found(block_on(store.head(&heartbeat)));

        block_on(pending_head).unwrap();
        block_on(pending_get).unwrap();
        let objects = block_on(pending_list.try_collect::<Vec<_>>()).unwrap();
        assert_eq!(objects.len(), 2);
        inner.take_asked();
        for path in [&head_path, &get_path, &listed] {
            block_on(store.open(path)).unwrap();
            assert!(inner.take_asked().is_empty(), "lost metadata for {path}");
        }
        // The very same LIST must reject the deleted path.
        assert_not_found(block_on(store.open(&heartbeat)));
    });
}

#[test]
fn list_preserves_omitted_fields_only_for_unchanged_objects() {
    TestSchedule::once(|| {
        for delimiter in [false, true] {
            let (_dir, store, inner) = t4_caching();
            let path = Path::from("object");
            let list = || {
                if delimiter {
                    block_on(store.list_with_delimiter(None))
                        .unwrap()
                        .objects
                        .remove(0)
                } else {
                    block_on(store.list(None).try_next()).unwrap().unwrap()
                }
            };
            inner.on_get(|mem, path, opts| {
                Box::pin(async move {
                    let mut answer = mem.get_opts(path, opts).await?;
                    // HTTP Last-Modified omits the fractional second that LIST reports.
                    let nanos = answer.meta.last_modified.timestamp_subsec_nanos();
                    answer.meta.last_modified -= Duration::from_nanos(u64::from(nanos));
                    answer.meta.version = Some("version".into());
                    answer
                        .attributes
                        .insert(Attribute::ContentType, "text/csv".into());
                    Ok(answer)
                })
            });
            let data = file_bytes(32, 1);
            put(inner.as_ref(), &path, &data);
            assert_eq!(get_range(&store, &path, 0..32), data);
            let verified = head(&store, &path);
            assert!(verified.version.is_some());
            inner.take_asked();
            assert_eq!(list().version, None);
            let result = block_on(store.get_opts(&path, GetOptions::default())).unwrap();
            assert_eq!(head(&store, &path), verified);
            assert_eq!(result.meta, verified);
            assert_eq!(
                result
                    .attributes
                    .get(&Attribute::ContentType)
                    .unwrap()
                    .as_ref(),
                "text/csv"
            );
            assert_eq!(block_on(result.bytes()).unwrap(), data);
            assert_eq!(inner.take_asked(), []);

            for size in [32, 64] {
                put(inner.as_ref(), &path, &file_bytes(size, 2));
                let fresh = list();
                assert_eq!(block_on(store.open(&path)).unwrap().meta(), &fresh);
                assert_eq!(block_on(store.known_size(&path)), None);
                assert_eq!(get_range(&store, &path, 0..size), file_bytes(size, 2));
            }
        }
    });
}

#[test]
fn open_listed_pins_conflicting_hints_without_replacing_verified_metadata() {
    TestSchedule::once(|| {
        let (_dir, store, inner) = t4_caching();
        let path = Path::from("object");
        put(inner.as_ref(), &path, &file_bytes(32, 1));
        let old = head(&store, &path);
        get_range(&store, &path, 0..32);
        let data = file_bytes(64, 2);
        put(inner.as_ref(), &path, &data);
        let fresh = head(inner.as_ref(), &path);
        inner.take_asked();
        let handle = store.open_listed(fresh.clone());
        assert_eq!(handle.meta(), &fresh);
        assert_eq!(head(&store, &path), old);
        assert_eq!(block_on(handle.read(0..64, None)).unwrap(), data);
        assert_eq!(head(&store, &path), fresh);
        assert_eq!(block_on(store.known_size(&path)), Some(64));
        assert_eq!(store.open_listed(old.clone()).try_read_memory(0..32), None);
        assert_precondition(block_on(store.open_listed(old).read(0..32, None)));
        assert_eq!(head(&store, &path), fresh);
        assert_eq!(inner.take_asked(), [bounded(0..64), bounded(0..32)]);
        assert_eq!(block_on(store.known_size(&path)), Some(64));

        // Same ETag with a wrong hinted size fails `Precondition` without evicting `Verified(fresh)`.
        let mut wrong_size = fresh.clone();
        wrong_size.size = 128;
        assert_precondition(block_on(store.open_listed(wrong_size).read(0..64, None)));
        inner.take_asked();
        assert_eq!(head(&store, &path), fresh);
        assert_eq!(inner.take_asked(), []);
        assert_eq!(block_on(store.known_size(&path)), Some(64));

        // Hint without an ETag stays unpinned and forwards unconditioned range GETs.
        let mut unversioned = fresh;
        unversioned.e_tag = None;
        let unpinned = store.open_listed(unversioned);
        assert_eq!(unpinned.meta().e_tag, None);
        assert_eq!(unpinned.try_read_memory(0..64), None);
        assert_eq!(block_on(unpinned.read(0..64, None)).unwrap(), data);

        // Once a multi-block detached hint is verified and later superseded by a newer version,
        // reusing the superseded handle forwards only the requested range instead of widening to 1 MiB.
        let v2_bytes = file_bytes(2 * BLOCK_SIZE_U64, 3);
        put(inner.as_ref(), &path, &v2_bytes);
        let v2_meta = head(inner.as_ref(), &path);
        let v2_handle = store.open_listed(v2_meta);
        assert_eq!(
            block_on(v2_handle.read(0..64, None)).unwrap(),
            v2_bytes.slice(0..64)
        );
        let v3_bytes = file_bytes(2 * BLOCK_SIZE_U64 + 64, 4);
        put(inner.as_ref(), &path, &v3_bytes);
        // Reading past `v2`'s 2 MiB EOF forces `store` to refresh `KnownFiles` to `Verified(v3)`.
        get_range(&store, &path, 2 * BLOCK_SIZE_U64..(2 * BLOCK_SIZE_U64 + 64));
        inner.take_asked();
        assert_precondition(block_on(
            v2_handle.read(BLOCK_SIZE_U64..(BLOCK_SIZE_U64 + 64), None),
        ));
        assert_eq!(
            inner.take_asked(),
            [bounded(BLOCK_SIZE_U64..(BLOCK_SIZE_U64 + 64))]
        );
    });
}

#[test]
fn explicit_invalidation_fences_earlier_probes_and_write_admission() {
    TestSchedule::check(|| {
        for all in [false, true] {
            let dir = CacheDirectory::new();
            let inner = Arc::new(CountingStore::default());
            let store = dir
                .builder(&inner)
                .with_write_through(64 << 20)
                .build()
                .unwrap();
            let path = Path::from("target");
            let sibling = Path::from("sibling");
            let old = file_bytes(64, 1);
            let new = file_bytes(64, 2);
            put(inner.as_ref(), &path, &old);
            put(&store, &sibling, &old);
            let listed = store.list(None);
            let (captured, release) = inner.gate_next_meta();
            let reader = store.clone();
            let key = path.clone();
            let delayed = thread::spawn(move || head(&reader, &key));
            captured.recv().unwrap();
            inner.ack_writes_late(true);
            let mut write = pin!(store.put(&path, new.clone().into()));
            assert!(write.as_mut().now_or_never().is_none());
            if all {
                block_on(store.invalidate_all());
            } else {
                block_on(store.invalidate(&path));
            }
            release.send(()).unwrap();
            delayed.join().unwrap();
            block_on(listed.try_collect::<Vec<_>>()).unwrap();
            assert_eq!(block_on(store.known_size(&sibling)), (!all).then_some(64));
            assert_eq!(store.known_files_len(), usize::from(!all));
            block_on(write).unwrap();
            assert_eq!(block_on(store.known_size(&path)), None);
            assert_eq!(get_range(&store, &path, 0..64), new);
        }
    });
}
