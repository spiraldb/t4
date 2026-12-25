use std::future::{Future, ready};
use std::num::NonZeroU8;
use std::pin::pin;
use std::task::{Context, Waker};

use object_store::{Attribute, Attributes, CopyMode, CopyOptions, RenameOptions, RenameTargetMode};

use super::write_through::SuspendingAdmitStore;
use super::*;
use crate::cache::cache_stores::CacheStore;
use crate::io::test_schedule::TestSchedule;

fn head(store: &dyn ObjectStore, path: &Path) -> ObjectMeta {
    block_on(store.head(path)).unwrap()
}

impl CountingStore {
    /// Pauses the next `get_opts` call that returns `NotFound` until the returned sender is sent
    /// to or dropped, signaling the receiver once the `NotFound` response is intercepted.
    fn pause_next_not_found(&self) -> (mpsc::Receiver<()>, mpsc::Sender<()>) {
        let ((entered_tx, entered_rx), (release_tx, release_rx)) =
            (mpsc::channel(), mpsc::channel::<()>());
        let entered = Arc::new(Mutex::new(Some(entered_tx)));
        let release = Arc::new(Mutex::new(Some(release_rx)));
        self.on_get(move |mem, loc, opts| {
            let (entered, release) = (Arc::clone(&entered), Arc::clone(&release));
            Box::pin(async move {
                let res = mem.get_opts(loc, opts).await;
                if matches!(res, Err(object_store::Error::NotFound { .. }))
                    && let Some(tx) = entered.lock().unwrap().take()
                {
                    let _ = tx.send(());
                    if let Some(rx) = release.lock().unwrap().take() {
                        let _ = rx.recv();
                    }
                }
                res
            })
        });
        (entered_rx, release_tx)
    }
}

fn if_match_opts(tag: Option<String>, range: Range<u64>) -> GetOptions {
    GetOptions {
        if_match: tag,
        range: Some(GetRange::Bounded(range)),
        ..GetOptions::default()
    }
}

fn precondition(loc: &Path, msg: &'static str) -> object_store::Error {
    object_store::Error::Precondition {
        path: loc.to_string(),
        source: msg.into(),
    }
}

fn assert_precondition<T>(res: object_store::Result<T>) {
    assert!(matches!(res, Err(object_store::Error::Precondition { .. })));
}

fn assert_not_found<T>(res: object_store::Result<T>) {
    assert!(matches!(res, Err(object_store::Error::NotFound { .. })));
}

fn assert_generic_err<T>(res: object_store::Result<T>) {
    assert!(matches!(res, Err(object_store::Error::Generic { .. })));
}

#[test]
fn get_ranges_is_single_version_coherent_across_tagged_and_untagged_overwrites() {
    TestSchedule::once(|| {
        let (_dir, store, inner) = t4_caching();
        let (v1, v2, v3) = (
            file_bytes(3 * MIB, 0x11),
            file_bytes(3 * MIB, 0x22),
            file_bytes(3 * MIB, 0x33),
        );
        let ranges = [0..64, 2 * MIB..2 * MIB + 64];
        let expect = |got: Vec<Bytes>, bytes: &Bytes| {
            assert_eq!(
                got,
                [
                    bytes.slice(0..64),
                    bytes.slice(2 * MIB as usize..2 * MIB as usize + 64)
                ]
            );
        };

        // 1. Tagged normal + uncacheable long path stay coherent across external overwrite.
        for path in [
            Path::from("tagged"),
            Path::from("x".repeat(PathTable::MAX_PATH_LEN + 8)),
        ] {
            put(inner.as_ref(), &path, &v1);
            assert_eq!(get_range(&store, &path, 0..64), v1.slice(0..64));
            put(inner.as_ref(), &path, &v2);
            expect(block_on(store.get_ranges(&path, &ranges)).unwrap(), &v2);
        }

        // 2. Tagged -> untagged refresh forwards non-coalesced spans without read amplification.
        let (p_atomic, p_flip) = (Path::from("untagged-atomic"), Path::from("untagged-flip"));
        put(inner.as_ref(), &p_atomic, &v1);
        assert_eq!(get_range(&store, &p_atomic, 0..64), v1.slice(0..64));
        put(inner.as_ref(), &p_atomic, &v2);
        put(inner.as_ref(), &p_flip, &v2);
        let (flip, pf) = (Arc::new(AtomicBool::new(false)), p_flip.clone());
        let (flip_h, v3_h) = (Arc::clone(&flip), v3.clone());
        inner.on_get(move |mem, loc, opts| {
            let (flip, v3, pf) = (Arc::clone(&flip_h), v3_h.clone(), pf.clone());
            Box::pin(async move {
                if opts.if_match.is_some() {
                    return Err(precondition(loc, "replaced by untagged"));
                }
                let head = opts.head;
                let mut ans = mem.get_opts(loc, opts).await?;
                ans.meta.e_tag = None;
                ans.meta.version = None;
                if head && loc == &pf && flip.swap(false, Ordering::AcqRel) {
                    mem.put(&pf, v3.into()).await?;
                }
                Ok(ans)
            })
        });
        inner.take_asked();
        expect(block_on(store.get_ranges(&p_atomic, &ranges)).unwrap(), &v2);
        assert!(!inner.take_asked().contains(&bounded(0..2 * MIB + 64)));
        flip.store(true, Ordering::Release);
        expect(block_on(store.get_ranges(&p_flip, &ranges)).unwrap(), &v3);

        // 3. Untagged `version: Some(...)` pins `GetOptions.version` across spans and retries.
        let p_ver = Path::from("untagged-ver");
        put(inner.as_ref(), &p_ver, &v1);
        let (cur_ver, v2_h) = (Arc::new(AtomicUsize::new(1)), v2.clone());
        inner.on_get(move |mem, loc, mut opts| {
            let (cur_ver, v2) = (Arc::clone(&cur_ver), v2_h.clone());
            Box::pin(async move {
                let cur = cur_ver.load(Ordering::Acquire);
                if !opts.head {
                    if opts.version.as_deref() != Some(format!("ver-{cur}").as_str()) {
                        return Err(precondition(loc, "version mismatch"));
                    }
                    if cur == 1 && opts.range == Some(GetRange::Bounded(2 * MIB..2 * MIB + 64)) {
                        mem.put(loc, v2.into()).await?;
                        cur_ver.store(2, Ordering::Release);
                        return Err(precondition(loc, "mutated mid-read"));
                    }
                }
                opts.version = None;
                let mut ans = mem.get_opts(loc, opts).await?;
                ans.meta.e_tag = None;
                ans.meta.version = Some(format!("ver-{}", cur_ver.load(Ordering::Acquire)));
                Ok(ans)
            })
        });
        expect(block_on(store.get_ranges(&p_ver, &ranges)).unwrap(), &v2);

        // 4. Untagged `e_tag: None, version: None` spread > 64 MiB checks `meta` across spans.
        let epoch = Arc::new(AtomicUsize::new(1));
        inner.on_get(move |_, loc, opts| {
            let epoch = Arc::clone(&epoch);
            Box::pin(async move {
                let mut cur = epoch.load(Ordering::Acquire);
                if !opts.head
                    && cur == 1
                    && opts.range == Some(GetRange::Bounded(66 * MIB..66 * MIB + 64))
                {
                    epoch.store(2, Ordering::Release);
                    cur = 2;
                }
                let range = match opts.range {
                    Some(GetRange::Bounded(r)) => r,
                    _ => 0..0,
                };
                let byte = if cur == 1 { 0xA1 } else { 0xB2 };
                let data = Bytes::from(vec![byte; (range.end - range.start) as usize]);
                Ok(GetResult {
                    payload: GetResultPayload::Stream(stream::once(ready(Ok(data))).boxed()),
                    meta: ObjectMeta {
                        location: loc.clone(),
                        last_modified: (std::time::UNIX_EPOCH + Duration::from_secs(cur as u64))
                            .into(),
                        size: 70 * MIB,
                        e_tag: None,
                        version: None,
                    },
                    range,
                    attributes: Attributes::default(),
                    extensions: Extensions::default(),
                })
            })
        });
        let wide =
            block_on(store.get_ranges(&Path::from("wide"), &[0..64, 66 * MIB..66 * MIB + 64]))
                .unwrap();
        assert_eq!(
            wide,
            [Bytes::from(vec![0xB2; 64]), Bytes::from(vec![0xB2; 64])]
        );

        // 5. Continuous mutation across all retries fails `Precondition`.
        let mutating = Path::from("always-mutating");
        put(inner.as_ref(), &mutating, &v1);
        let (ver, target) = (Arc::new(AtomicUsize::new(1)), mutating.clone());
        inner.on_get(move |mem, loc, opts| {
            let (ver, target) = (Arc::clone(&ver), target.clone());
            Box::pin(async move {
                if !opts.head && opts.if_match.is_some() && loc == &target {
                    let next = ver.fetch_add(1, Ordering::Relaxed) as u8;
                    mem.put(&target, file_bytes(3 * MIB, next).into()).await?;
                }
                mem.get_opts(loc, opts).await
            })
        });
        assert_precondition(block_on(store.get_ranges(&mutating, &ranges)));
    });
}

#[test]
fn range_reads_refresh_on_growth_and_crossing_eof_while_pinned_clamps() {
    #[derive(Clone, Copy)]
    enum Api {
        GetRange(u64, u64),
        GetRanges(u64, u64),
        OptsBounded(u64, u64),
        OptsOffset(u64),
    }

    TestSchedule::once(|| {
        let (_dir, store, inner) = t4_caching();
        let (v1, v2) = (file_bytes(100, 1), file_bytes(500, 2));
        for (i, api) in [
            Api::GetRange(50, 200),
            Api::GetRange(400, 500),
            Api::GetRanges(50, 200),
            Api::GetRanges(400, 500),
            Api::OptsBounded(50, 200),
            Api::OptsBounded(400, 500),
            Api::OptsOffset(200),
        ]
        .into_iter()
        .enumerate()
        {
            let path = Path::from(format!("grow-{i}"));
            put(inner.as_ref(), &path, &v1);
            assert_eq!(get_range(&store, &path, 0..100), v1);
            put(inner.as_ref(), &path, &v2);
            match api {
                Api::GetRange(s, e) => assert_eq!(
                    get_range(&store, &path, s..e),
                    v2.slice(s as usize..e as usize)
                ),
                Api::GetRanges(s, e) => assert_eq!(
                    block_on(store.get_ranges(&path, &[0..10, s..e])).unwrap(),
                    [v2.slice(0..10), v2.slice(s as usize..e as usize)]
                ),
                Api::OptsBounded(s, e) => {
                    let got = block_on(async {
                        store
                            .get_opts(&path, GetOptions::new().with_range(Some(s..e)))
                            .await?
                            .bytes()
                            .await
                    })
                    .unwrap();
                    assert_eq!(got, v2.slice(s as usize..e as usize));
                }
                Api::OptsOffset(o) => {
                    let got = block_on(async {
                        store
                            .get_opts(
                                &path,
                                GetOptions {
                                    range: Some(GetRange::Offset(o)),
                                    ..GetOptions::default()
                                },
                            )
                            .await?
                            .bytes()
                            .await
                    })
                    .unwrap();
                    assert_eq!(got, v2.slice(o as usize..500));
                }
            }
            assert_eq!(head(&store, &path).size, 500);
        }

        // Unverified `Listed` `If-Match` crossing stale EOF forwards with 0 HEADs.
        let p_listed = Path::from("listed-cross-eof");
        put(inner.as_ref(), &p_listed, &v2);
        let mut stale_meta = head(inner.as_ref(), &p_listed);
        stale_meta.size = 100;
        let tag = stale_meta.e_tag.clone();
        store.open_listed(stale_meta);
        inner.take_asked();
        let ans = block_on(store.get_opts(&p_listed, if_match_opts(tag, 50..200))).unwrap();
        assert_eq!(block_on(ans.bytes()).unwrap(), v2.slice(50..200));
        assert!(!inner.take_asked().contains(&Asked::Head));

        // Pinned `FileHandle` and store-`Verified` `If-Match` clamp/fail with 0 store calls.
        let p_pin = Path::from("grow-pinned");
        put(inner.as_ref(), &p_pin, &v1);
        let h_v1 = block_on(store.open(&p_pin)).unwrap();
        assert_eq!(block_on(h_v1.read(0..100, None)).unwrap(), v1);
        let tag_v1 = h_v1.meta().e_tag.clone();
        put(inner.as_ref(), &p_pin, &v2);
        inner.take_asked();

        assert_eq!(
            block_on(h_v1.read(50..200, None)).unwrap(),
            v1.slice(50..100)
        );
        assert_generic_err(block_on(h_v1.read(400..500, None)));
        let clamped =
            block_on(store.get_opts(&p_pin, if_match_opts(tag_v1.clone(), 50..200))).unwrap();
        assert_eq!(block_on(clamped.bytes()).unwrap(), v1.slice(50..100));
        assert_generic_err(block_on(
            store.get_opts(&p_pin, if_match_opts(tag_v1, 400..500)),
        ));
        assert_eq!(inner.take_asked(), Vec::<Asked>::new());
    });
}

#[test]
fn inner_store_ignoring_if_match_or_returning_wrong_range_fails_precondition() {
    TestSchedule::once(|| {
        let (_dir, store, inner) = t4_caching();
        let wrong_range = Arc::new(AtomicBool::new(false));
        let wr = Arc::clone(&wrong_range);
        inner.on_get(move |mem, loc, mut opts| {
            let wr = Arc::clone(&wr);
            Box::pin(async move {
                if !opts.head {
                    opts.if_match = None;
                }
                let mut ans = mem.get_opts(loc, opts).await?;
                if wr.load(Ordering::Acquire) && ans.range.end > ans.range.start + 1 {
                    ans.range.end -= 1;
                }
                Ok(ans)
            })
        });
        let (path, v1, v2) = (
            Path::from("ignore-if-match"),
            file_bytes(2 * MIB, 0x11),
            file_bytes(2 * MIB, 0x22),
        );
        put(inner.as_ref(), &path, &v1);
        let h_v1 = block_on(store.open(&path)).unwrap();
        assert_eq!(block_on(h_v1.read(0..64, None)).unwrap(), v1.slice(0..64));

        put(inner.as_ref(), &path, &v2);
        inner.take_asked();
        assert_precondition(block_on(h_v1.read(MIB..MIB + 64, None)));
        assert_eq!(inner.take_asked(), [bounded(MIB..2 * MIB)]);
        assert_eq!(h_v1.try_read_memory(MIB..MIB + 64), None);
        assert_eq!(
            get_range(&store, &path, MIB..MIB + 64),
            v2.slice(MIB as usize..MIB as usize + 64)
        );

        let bad = Path::from("bad-range");
        put(inner.as_ref(), &bad, &file_bytes(4096, 0x33));
        let h = block_on(store.open(&bad)).unwrap();
        wrong_range.store(true, Ordering::Release);
        assert_precondition(block_on(h.read(0..64, None)));
        assert_eq!(h.try_read_memory(0..64), None);
    });
}

#[test]
fn open_listed_write_through_fence_and_many_writes() {
    TestSchedule::once(|| {
        let dir = CacheDirectory::new();
        let inner = Arc::new(CountingStore::default());
        let base = dir
            .builder(&inner)
            .with_memory_capacity(16 * MIB)
            .with_max_tracked_paths(2)
            .with_write_through()
            .build()
            .unwrap();
        let suspending = SuspendingAdmitStore::new(base.cache_store());
        let store = base.with_cache_store(Arc::clone(&suspending) as Arc<dyn CacheStore>);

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
        let mut cx = Context::from_waker(Waker::noop());
        for (name, during_admit) in [("fence-before", false), ("fence-during", true)] {
            let path = Path::from(name);
            let gates = if during_admit {
                Some(suspending.arm_split_gates())
            } else {
                inner.ack_writes_late(true);
                None
            };
            let mut put_fut =
                pin!(store.put_opts(&path, file_bytes(4096, 0x51).into(), PutOptions::default()));
            assert!(put_fut.as_mut().poll(&mut cx).is_pending());
            inner.ack_writes_late(false);
            if during_admit {
                assert!(suspending.entered());
            }
            let deleted_meta = head(inner.as_ref(), &path);
            block_on(store.delete(&path)).unwrap();
            let stale = store.open_listed(deleted_meta);
            if let Some((before_gate, after_gate)) = gates {
                // Resume inner block admission while still paused before `put_opts` completes:
                // `admit_written_version` must not re-publish the deleted version into `PathTable`,
                // so `open_listed(V1).try_read_memory()` stays `None` even before admission ends.
                before_gate.open();
                assert!(put_fut.as_mut().poll(&mut cx).is_pending());
                assert!(suspending.after_entered());
                assert_eq!(
                    stale.try_read_memory(0..64),
                    None,
                    "{name}: deleted bytes exposed before delayed admission finished"
                );
                after_gate.open();
            }
            block_on(put_fut).unwrap();
            assert_eq!(stale.try_read_memory(0..64), None, "{name}");
            assert_not_found(block_on(stale.read(0..64, None)));
        }
    });
}

#[cfg(feature = "shuttle")]
#[test]
fn shared_client_open_listed_recovers_caching_after_write_overflow() {
    TestSchedule::check(|| {
        let dir = CacheDirectory::new();
        let inner = Arc::new(CountingStore::default());
        let transport = crate::cache::cache_stores::TestTransport::default();
        let build = || {
            dir.builder(&inner)
                .with_max_tracked_paths(1)
                .with_test_transport(transport.clone())
                .with_multiprocess_sharing()
                .build()
                .unwrap()
        };
        let (owner, client) = (build(), build());
        assert!(client.cache_store().owner_connection().is_some());

        let (pa, pb) = (Path::from("shared-a"), Path::from("shared-b"));
        let (a1, a2, b1) = (
            file_bytes(4096, 1),
            file_bytes(4096, 2),
            file_bytes(4096, 3),
        );
        put(inner.as_ref(), &pa, &a1);
        let meta_a1 = head(inner.as_ref(), &pa);
        assert_eq!(get_range(&owner, &pa, 0..4096), a1);
        put(&client, &pa, &a2);
        put(&client, &pb, &b1);
        let meta_a2 = head(inner.as_ref(), &pa);
        inner.take_asked();

        assert_precondition(block_on(client.open_listed(meta_a1).read(0..64, None)));
        assert_eq!(inner.take_asked(), [bounded(0..4096)]);
        let h = client.open_listed(meta_a2);
        assert_eq!(block_on(h.read(0..64, None)).unwrap(), a2.slice(0..64));
        assert_eq!(block_on(h.read(64..128, None)).unwrap(), a2.slice(64..128));
        // The live owner can cache the first read after the rejected ETag.
        assert_eq!(inner.take_asked(), [bounded(0..4096)]);
        assert_eq!(
            block_on(h.read(128..192, None)).unwrap(),
            a2.slice(128..192)
        );
        assert_eq!(inner.take_asked(), Vec::<Asked>::new());
    });
}

#[test]
fn failed_stale_read_preserves_warm_v2_in_process_and_shared_owner() {
    TestSchedule::once(|| {
        let dir = CacheDirectory::new();
        let inner = Arc::new(CountingStore::default());
        let build = || {
            let b = dir
                .builder(&inner)
                .with_max_tracked_paths(2)
                .with_direct_io(false);
            #[cfg(all(unix, not(feature = "shuttle")))]
            let b = b.with_multiprocess_sharing();
            b.build().unwrap()
        };
        let store = build();
        let (path, ev1, ev2) = (
            Path::from("versioned"),
            Path::from("ev1"),
            Path::from("ev2"),
        );
        let (v1, v2) = (file_bytes(100, 1), file_bytes(200, 2));
        put(inner.as_ref(), &path, &v1);
        put(inner.as_ref(), &ev1, &file_bytes(64, 3));
        put(inner.as_ref(), &ev2, &file_bytes(64, 4));
        let meta_v1 = head(inner.as_ref(), &path);
        let stale_v1 = block_on(store.open(&path)).unwrap();

        put(inner.as_ref(), &path, &v2);
        let meta_v2 = head(inner.as_ref(), &path);
        assert_eq!(get_range(&store, &path, 0..200), v2);
        assert_eq!(get_range(&store, &path, 0..200), v2);
        inner.take_asked();

        // Case A (`KnownFiles` has `Verified(v2)`) & Case B (evicted -> `PathTable::stage_read`).
        assert_precondition(block_on(stale_v1.read(0..50, None)));
        assert_eq!(inner.take_asked(), [bounded(0..50)]);
        head(&store, &ev1);
        head(&store, &ev2);
        inner.take_asked();
        assert_precondition(block_on(stale_v1.read(0..50, None)));
        assert_eq!(inner.take_asked(), [bounded(0..100)]);
        assert_eq!(block_on(store.known_size(&path)), Some(200));
        assert_eq!(
            store.open_listed(meta_v2.clone()).try_read_memory(0..200),
            Some(v2.clone())
        );

        // Case C: Shared-mode client stale `v1` read goes through owner `ServedRead::serve`
        // (`resolve_provisional`) without displacing owner's warm `v2` or `known_size`.
        #[cfg(all(unix, not(feature = "shuttle")))]
        {
            let (client1, client2) = (build(), build());
            assert!(client1.cache_store().owner_connection().is_some());
            assert_precondition(block_on(client1.open_listed(meta_v1).read(0..50, None)));
            assert_eq!(block_on(store.known_size(&path)), Some(200));
            assert_eq!(
                store.open_listed(meta_v2.clone()).try_read_memory(0..200),
                Some(v2.clone())
            );
            inner.take_asked();
            assert_eq!(
                block_on(client2.open_listed(meta_v2).read(0..200, None)).unwrap(),
                v2
            );
            assert_eq!(inner.take_asked(), Vec::<Asked>::new());
        }
        #[cfg(not(all(unix, not(feature = "shuttle"))))]
        let _ = meta_v1;
    });
}

#[test]
fn online_compaction_retires_stalled_provisional_read_below_next_id() {
    TestSchedule::once(|| {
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
            store.cache_store().owned().unwrap().wait_for_disk_writes();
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
    TestSchedule::once(|| {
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
    TestSchedule::once(|| {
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
fn compatible_conditional_error_fences_cold_head_across_listed_and_fifo_eviction() {
    TestSchedule::once(|| {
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
    TestSchedule::once(|| {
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
        let meta_a2 = head(&store, &path_a);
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
    TestSchedule::once(|| {
        let dir = CacheDirectory::new();
        let inner = Arc::new(CountingStore::default());
        let build = || {
            dir.builder(&inner)
                .with_write_through()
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
            s.cache_store().owned().unwrap().wait_for_disk_writes();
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
fn shared_client_write_protection_survives_head_eviction_and_owner_takeover() {
    let run = || {
        let dir = CacheDirectory::new();
        let inner = Arc::new(CountingStore::default());
        #[cfg(feature = "shuttle")]
        let transport = crate::cache::cache_stores::TestTransport::default();
        let build = |max_paths: usize| {
            let b = dir
                .builder(&inner)
                .with_max_tracked_paths(max_paths)
                .with_direct_io(false)
                .with_placement_policy(|sizes| FixedPlacementPolicy::new(sizes, Admit::Disk))
                .with_multiprocess_sharing();
            #[cfg(feature = "shuttle")]
            let b = b.with_test_transport(transport.clone());
            b.build().unwrap()
        };
        let (owner, client) = (build(4), build(2));
        assert!(owner.cache_store().owned().is_some());
        assert!(client.cache_store().owner_connection().is_some());

        let (pa, pb, pc, pkeep) = (
            Path::from("shared-write-a"),
            Path::from("shared-write-b"),
            Path::from("shared-write-c"),
            Path::from("shared-write-keep"),
        );
        let (a1, a2, b1, c1, keep_data) = (
            file_bytes(4096, 0x11),
            file_bytes(4096, 0x22),
            file_bytes(4096, 0x33),
            file_bytes(4096, 0x34),
            file_bytes(4096, 0x44),
        );
        put(inner.as_ref(), &pa, &a1);
        put(inner.as_ref(), &pb, &b1);
        put(inner.as_ref(), &pc, &c1);
        put(inner.as_ref(), &pkeep, &keep_data);
        let meta_a1 = head(inner.as_ref(), &pa);
        let meta_keep = head(inner.as_ref(), &pkeep);

        // Warm A/V1 and keep/V1 on disk in the owner (and in the persistence log).
        assert_eq!(get_range(&owner, &pa, 0..4096), a1);
        assert_eq!(get_range(&owner, &pkeep, 0..4096), keep_data);

        // (a) Client writes A/V2, runs HEAD(A), then evicts A from its 2-slot `KnownFiles`:
        // `client_unverified` must NOT have been cleared by `HEAD(A)`, so `open_listed(A/V1)`
        // still returns `Precondition` rather than serving the owner's stale V1 bytes, and
        // `client.known_size(&pa)` returns `None`.
        put(&client, &pa, &a2);
        assert_eq!(block_on(client.known_size(&pa)), None);
        let meta_a2 = head(&client, &pa);
        assert_ne!(meta_a1.e_tag, meta_a2.e_tag);
        // Evict metadata without a third verified path that forces full replay.
        let _ = head(&client, &pb);
        client.open_listed(head(inner.as_ref(), &pc));
        inner.take_asked();
        assert_precondition(block_on(
            client.open_listed(meta_a1.clone()).read(0..64, None),
        ));
        assert_eq!(inner.take_asked(), [bounded(0..4096)]);

        // (b) Owner drops (sealing the persistence log containing A/V1 and keep/V1), and client
        // takes over as the new owner, replaying keep/V1 warm while flushing pre-takeover
        // `client_unverified` (`pa`) out of its local `PathTable`.
        drop(owner);
        wait_until(
            || {
                let _ = block_on(client.known_size(&pkeep));
                client.cache_store().owned().is_some()
            },
            "client takes over ownership after owner drops",
        );
        assert_eq!(block_on(client.known_size(&pkeep)), Some(4096));
        assert_eq!(block_on(client.known_size(&pa)), None);
        inner.take_asked();
        assert_eq!(
            block_on(client.open_listed(meta_keep).read(0..4096, None)).unwrap(),
            keep_data
        );
        assert_eq!(inner.take_asked(), Vec::<Asked>::new());

        // Evict `KnownFiles` to ensure `can_read_cache` / `get_if_match` fall back to
        // `is_client_unverified`, which must still protect against log-replayed A/V1.
        let _ = head(&client, &pb);
        let _ = head(&client, &pc);
        inner.take_asked();
        assert_precondition(block_on(
            client.open_listed(meta_a1.clone()).read(0..64, None),
        ));
        assert_precondition(block_on(
            client.get_opts(&pa, if_match_opts(meta_a1.e_tag, 0..64)),
        ));
    };
    #[cfg(feature = "shuttle")]
    TestSchedule::check(run);
    #[cfg(not(feature = "shuttle"))]
    TestSchedule::once(run);
}

#[test]
fn shared_client_not_modified_and_late_not_found_block_stale_owner_blocks() {
    TestSchedule::once(|| {
        let dir = CacheDirectory::new();
        let inner = Arc::new(CountingStore::default());
        #[cfg(feature = "shuttle")]
        let transport = crate::cache::cache_stores::TestTransport::default();
        let build = || {
            let b = dir
                .builder(&inner)
                .with_max_tracked_paths(1)
                .with_direct_io(false)
                .with_multiprocess_sharing();
            #[cfg(feature = "shuttle")]
            let b = b.with_test_transport(transport.clone());
            b.build().unwrap()
        };
        let (owner, client) = (build(), build());
        assert!(owner.cache_store().owned().is_some());
        assert!(client.cache_store().owner_connection().is_some());

        let (p1, p2, pevict) = (
            Path::from("sc-304"),
            Path::from("sc-404"),
            Path::from("sc-evict"),
        );
        let (v1, v2) = (file_bytes(4096, 0x11), file_bytes(4096, 0x22));
        put(inner.as_ref(), &p1, &v1);
        put(inner.as_ref(), &p2, &v1);
        put(inner.as_ref(), &pevict, &file_bytes(64, 0x33));
        let (meta1_v1, meta2_v1) = (head(inner.as_ref(), &p1), head(inner.as_ref(), &p2));

        // Owner caches V1 blocks for both paths.
        assert_eq!(get_range(&owner, &p1, 0..4096), v1);
        assert_eq!(get_range(&owner, &p2, 0..4096), v1);

        // 1. Cold shared client receives `304 NotModified` on `If-None-Match: V2`: `open_listed(V1)`
        // must NOT serve the owner's stale V1 blocks.
        put(inner.as_ref(), &p1, &v2);
        let meta1_v2 = head(inner.as_ref(), &p1);
        assert!(matches!(
            block_on(client.get_opts(
                &p1,
                GetOptions {
                    if_none_match: meta1_v2.e_tag,
                    ..GetOptions::default()
                }
            )),
            Err(object_store::Error::NotModified { .. })
        ));
        assert_precondition(block_on(client.open_listed(meta1_v1).read(0..64, None)));

        // 2. Delayed `404 NotFound` on shared client completing behind `Verified(V2)` still marks
        // the path unverified so evicting `Verified(V2)` cannot expose the owner's stale V1 blocks.
        block_on(inner.delete(&p2)).unwrap();
        let (erx, rtx) = inner.pause_next_not_found();
        let (caller, target) = (client.clone(), p2.clone());
        let job = thread::spawn(move || block_on(caller.head(&target)));
        erx.recv().unwrap();
        put(inner.as_ref(), &p2, &v2);
        let meta2_v2 = head(&client, &p2);
        assert_ne!(meta2_v1.e_tag, meta2_v2.e_tag);
        drop(rtx);
        assert_not_found(job.join().unwrap());
        inner.clear_on_get();
        assert_eq!(head(&client, &p2).e_tag, meta2_v2.e_tag);
        head(&client, &pevict);
        assert_precondition(block_on(client.open_listed(meta2_v1).read(0..64, None)));
    });
}

#[test]
fn not_found_retires_pre_request_version_across_unrelated_write_and_keeps_newer_write_through() {
    TestSchedule::once(|| {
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
        // stale A/V1 even though `PUT(B)` bumped the global `KnownFiles::epoch`.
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
fn in_place_replacement_advances_observation_generation_blocking_delayed_list() {
    TestSchedule::once(|| {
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
        let _ = head(&store, &pb);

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
fn named_version_untagged_get_ranges_validates_version_and_preserves_known_files() {
    TestSchedule::once(|| {
        let (_dir, store, inner) = t4_caching();
        let path = Path::from("named-ver-untagged");
        let (v1, v2) = (file_bytes(3 * MIB, 0x11), file_bytes(3 * MIB, 0x22));
        let ranges = [0..64, 2 * MIB..2 * MIB + 64];
        put(inner.as_ref(), &path, &v1);

        // 1. Inner store ignoring `opts.version` and returning wrong `answer.meta.version` on the
        // second span triggers `Precondition` and retries cleanly on `ver-2`.
        let (phase, v2_h) = (Arc::new(AtomicUsize::new(1)), v2.clone());
        inner.on_get(move |mem, loc, mut opts| {
            let (phase, v2) = (Arc::clone(&phase), v2_h.clone());
            Box::pin(async move {
                if !opts.head
                    && opts.range == Some(GetRange::Bounded(2 * MIB..2 * MIB + 64))
                    && phase.load(Ordering::Acquire) == 1
                {
                    mem.put(loc, v2.into()).await?;
                    phase.store(2, Ordering::Release);
                }
                opts.version = None;
                let mut ans = mem.get_opts(loc, opts).await?;
                ans.meta.e_tag = None;
                ans.meta.version = Some(format!("ver-{}", phase.load(Ordering::Acquire)));
                Ok(ans)
            })
        });
        let got = block_on(store.get_ranges(&path, &ranges)).unwrap();
        assert_eq!(
            got,
            [
                v2.slice(0..64),
                v2.slice(2 * MIB as usize..2 * MIB as usize + 64)
            ]
        );

        // 2. Named-version `NotFound` during `get_ranges_untagged` must NOT evict current
        // `KnownFiles` metadata installed since `HEAD`.
        let path2 = Path::from("named-ver-404");
        put(inner.as_ref(), &path2, &v1);
        let cur_ver = Arc::new(AtomicUsize::new(1));
        let (head_ver, get_ver) = (Arc::clone(&cur_ver), Arc::clone(&cur_ver));
        inner.on_get(move |mem, loc, mut opts| {
            let (head_ver, get_ver) = (Arc::clone(&head_ver), Arc::clone(&get_ver));
            Box::pin(async move {
                if !opts.head && opts.version.as_deref() == Some("ver-1") {
                    // Simulate newer version replacing current object while ver-1 is purged.
                    get_ver.store(2, Ordering::Release);
                    return Err(object_store::Error::NotFound {
                        path: loc.to_string(),
                        source: "historical version purged".into(),
                    });
                }
                opts.version = None;
                let mut ans = mem.get_opts(loc, opts).await?;
                ans.meta.e_tag = None;
                ans.meta.version = Some(format!("ver-{}", head_ver.load(Ordering::Acquire)));
                Ok(ans)
            })
        });
        assert_eq!(head(&store, &path2).version.as_deref(), Some("ver-1"));
        assert_not_found(block_on(store.get_ranges(&path2, &ranges)));
        // `KnownFiles` was untouched by the historical-version 404 (still serves cached HEAD
        // without asking the inner store again).
        inner.take_asked();
        assert_eq!(head(&store, &path2).version.as_deref(), Some("ver-1"));
        assert_eq!(inner.take_asked(), Vec::<Asked>::new());

        // 3. Untagged & unversioned `get_ranges` across `100 -> 200` byte growth between `HEAD`
        // and `GET` detects `answer.meta.size != expected_size` and retries against grown size
        // instead of returning a truncated `50..100` slice for `50..150`.
        let path3 = Path::from("unversioned-growth");
        let grown = file_bytes(200, 0x7a);
        put(inner.as_ref(), &path3, &file_bytes(100, 0x3b));
        let (grew, grown_h) = (Arc::new(AtomicUsize::new(0)), grown.clone());
        inner.on_get(move |mem, loc, opts| {
            let (grew, grown) = (Arc::clone(&grew), grown_h.clone());
            Box::pin(async move {
                if !opts.head && grew.fetch_add(1, Ordering::AcqRel) == 0 {
                    mem.put(loc, grown.into()).await?;
                }
                let mut ans = mem.get_opts(loc, opts).await?;
                ans.meta.e_tag = None;
                ans.meta.version = None;
                Ok(ans)
            })
        });
        let got = block_on(store.get_ranges(&path3, &[0..10, 50..150])).unwrap();
        assert_eq!(got, [grown.slice(0..10), grown.slice(50..150)]);
    });
}

#[test]
fn not_modified_preserves_warm_disk_mappings_after_restart() {
    TestSchedule::once(|| {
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

        // A verified entry identifies the blocks that a compatible timestamp can preserve.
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
        assert_eq!(inner.take_asked(), Vec::<Asked>::new());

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
    TestSchedule::once(|| {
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
    TestSchedule::once(|| {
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
fn retained_handle_etag_restoration_and_unrelated_admission_preserve_newest_verified() {
    TestSchedule::once(|| {
        let dir = CacheDirectory::new();
        let inner = Arc::new(CountingStore::default());
        let store = dir
            .builder(&inner)
            .with_direct_io(false)
            .with_write_through()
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
        let v1_tag = meta_v1.e_tag.clone();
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
        // Simulate an active write-through admission on `path_b` (`active_admissions == 1`).
        let (put_entered_tx, put_entered_rx) = mpsc::channel();
        let (put_release_tx, put_release_rx) = mpsc::channel();
        let put_release = Arc::new(Mutex::new(Some(put_release_rx)));
        let (dup_entered_tx, dup_entered_rx) = mpsc::channel();
        let (dup_release_tx, dup_release_rx) = mpsc::channel();
        let dup_release = Arc::new(Mutex::new(Some(dup_release_rx)));
        let (v2_entered_tx, v2_entered_rx) = mpsc::channel();
        let (v2_release_tx, v2_release_rx) = mpsc::channel();
        let v2_release = Arc::new(Mutex::new(Some(v2_release_rx)));

        let path_b_hook = path_b.clone();
        let tag_a1 = meta_a1.e_tag.clone();

        struct BlockingPutStore {
            inner: Arc<CountingStore>,
            blocked_path: Path,
            entered: mpsc::Sender<()>,
            release: Mutex<Option<mpsc::Receiver<()>>>,
        }
        impl std::fmt::Debug for BlockingPutStore {
            fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.debug_struct("BlockingPutStore").finish_non_exhaustive()
            }
        }
        impl std::fmt::Display for BlockingPutStore {
            fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("BlockingPutStore")
            }
        }
        #[async_trait::async_trait]
        impl ObjectStore for BlockingPutStore {
            async fn put_opts(
                &self,
                location: &Path,
                payload: PutPayload,
                opts: PutOptions,
            ) -> object_store::Result<PutResult> {
                if location == &self.blocked_path
                    && let Some(rx) = self.release.lock().unwrap().take()
                {
                    let _ = self.entered.send(());
                    let _ = rx.recv();
                }
                self.inner.put_opts(location, payload, opts).await
            }
            async fn put_multipart_opts(
                &self,
                location: &Path,
                opts: PutMultipartOptions,
            ) -> object_store::Result<Box<dyn MultipartUpload>> {
                self.inner.put_multipart_opts(location, opts).await
            }
            async fn get_opts(
                &self,
                location: &Path,
                options: GetOptions,
            ) -> object_store::Result<GetResult> {
                self.inner.get_opts(location, options).await
            }
            fn delete_stream(
                &self,
                locations: futures_util::stream::BoxStream<'static, object_store::Result<Path>>,
            ) -> futures_util::stream::BoxStream<'static, object_store::Result<Path>> {
                self.inner.delete_stream(locations)
            }
            fn list(
                &self,
                prefix: Option<&Path>,
            ) -> futures_util::stream::BoxStream<'static, object_store::Result<ObjectMeta>>
            {
                self.inner.list(prefix)
            }
            async fn list_with_delimiter(
                &self,
                prefix: Option<&Path>,
            ) -> object_store::Result<ListResult> {
                self.inner.list_with_delimiter(prefix).await
            }
            async fn copy_opts(
                &self,
                from: &Path,
                to: &Path,
                options: CopyOptions,
            ) -> object_store::Result<()> {
                self.inner.copy_opts(from, to, options).await
            }
        }

        let blocking_inner: Arc<dyn ObjectStore> = Arc::new(BlockingPutStore {
            inner: Arc::clone(&inner),
            blocked_path: path_b.clone(),
            entered: put_entered_tx,
            release: Mutex::new(put_release.lock().unwrap().take()),
        });
        let store2 = T4Caching::builder(blocking_inner)
            .with_memory_capacity(16 * MIB)
            .with_write_through()
            .build()
            .unwrap();
        assert_eq!(get_range(&store2, &path_a, 0..4096), v1);

        inner.on_get(move |mem, loc, opts| {
            let (dup_tx, dup_rel) = (dup_entered_tx.clone(), Arc::clone(&dup_release));
            let (v2_tx, v2_rel) = (v2_entered_tx.clone(), Arc::clone(&v2_release));
            let tag_a1 = tag_a1.clone();
            Box::pin(async move {
                let ans = mem.get_opts(loc, opts).await?;
                if ans.meta.e_tag == tag_a1 {
                    let rx = dup_rel.lock().unwrap().take();
                    if let Some(rx) = rx {
                        let _ = dup_tx.send(());
                        let _ = rx.recv();
                    }
                } else {
                    let rx = v2_rel.lock().unwrap().take();
                    if let Some(rx) = rx {
                        let _ = v2_tx.send(());
                        let _ = rx.recv();
                    }
                }
                Ok(ans)
            })
        });

        let (s_put, pb) = (store2.clone(), path_b_hook);
        let put_job = thread::spawn(move || {
            block_on(s_put.put(&pb, file_bytes(64, 0x77).into())).unwrap();
        });
        put_entered_rx.recv().unwrap();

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
        let dup_job = fwd_head(store2.clone(), path_a.clone());
        dup_entered_rx.recv().unwrap();

        put(inner.as_ref(), &path_a, &v2);
        let v2_job = fwd_head(store2.clone(), path_a.clone());
        v2_entered_rx.recv().unwrap();

        let _ = dup_release_tx.send(());
        assert_eq!(dup_job.join().unwrap().e_tag, meta_a1.e_tag);
        let _ = v2_release_tx.send(());
        let v2_meta = v2_job.join().unwrap();
        assert_ne!(v2_meta.e_tag, meta_a1.e_tag);

        let _ = put_release_tx.send(());
        put_job.join().unwrap();
        inner.clear_on_get();

        assert_eq!(head(&store2, &path_a).e_tag, v2_meta.e_tag);
        assert_eq!(get_range(&store2, &path_a, 0..4096), v2);
    });
}

#[test]
fn mc26_delayed_not_found_retires_concurrent_open_listed_version() {
    TestSchedule::once(|| {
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
    TestSchedule::once(|| {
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
fn mc28_client_write_racing_takeover_and_compatible_304_preserve_coherence() {
    let run = || {
        let dir = CacheDirectory::new();
        let inner = Arc::new(CountingStore::default());
        #[cfg(feature = "shuttle")]
        let transport = crate::cache::cache_stores::TestTransport::default();
        let build = |max_paths: usize, disk_only: bool| {
            let b = dir
                .builder(&inner)
                .with_memory_capacity(4 * MIB)
                .with_max_tracked_paths(max_paths)
                .with_direct_io(false)
                .with_multiprocess_sharing();
            let b = if disk_only {
                b.with_placement_policy(|sizes| FixedPlacementPolicy::new(sizes, Admit::Disk))
            } else {
                b
            };
            #[cfg(feature = "shuttle")]
            let b = b.with_test_transport(transport.clone());
            b.build().unwrap()
        };
        let (owner, client) = (build(4, true), build(2, false));
        assert!(owner.cache_store().owned().is_some());
        assert!(client.cache_store().owner_connection().is_some());

        let (pa, pkeep, pevict1, pevict2) = (
            Path::from("mc28-a"),
            Path::from("mc28-keep"),
            Path::from("mc28-ev1"),
            Path::from("mc28-ev2"),
        );
        let (a1, a2, keep_bytes) = (
            file_bytes(4096, 101),
            file_bytes(4096, 201),
            file_bytes(4096, 77),
        );
        put(inner.as_ref(), &pa, &a1);
        put(inner.as_ref(), &pkeep, &keep_bytes);
        put(inner.as_ref(), &pevict1, &file_bytes(64, 1));
        put(inner.as_ref(), &pevict2, &file_bytes(64, 2));
        let meta_a1 = head(inner.as_ref(), &pa);
        let meta_keep = head(inner.as_ref(), &pkeep);

        // 1a. A timestamp-only `304` cannot verify the ETag of an unverified caller hint (`MC-32`),
        // so it retires `pkeep` and forces one refetch.
        assert_eq!(get_range(&owner, &pa, 0..4096), a1);
        assert_eq!(get_range(&owner, &pkeep, 0..4096), keep_bytes);
        let keep_client_handle = client.open_listed(meta_keep.clone());
        assert!(matches!(
            block_on(client.get_opts(
                &pkeep,
                GetOptions {
                    if_modified_since: Some(meta_keep.last_modified),
                    ..Default::default()
                }
            )),
            Err(object_store::Error::NotModified { .. })
        ));
        // A listed hint evicts metadata without another retirement.
        head(&client, &pevict1);
        client.open_listed(head(inner.as_ref(), &pevict2));
        inner.take_asked();
        assert_eq!(
            block_on(keep_client_handle.read(0..4096, None)).unwrap(),
            keep_bytes
        );
        assert_eq!(inner.take_asked(), [bounded(0..4096)]);

        // 1b. Once `pkeep` is `Verified` on the client, a compatible `If-Modified-Since -> 304`
        // preserves its warm owner blocks (`ExceptETag(meta_keep.e_tag)`, 0 backend calls).
        assert_eq!(head(&client, &pkeep), meta_keep);
        assert!(matches!(
            block_on(client.get_opts(
                &pkeep,
                GetOptions {
                    if_modified_since: Some(meta_keep.last_modified),
                    ..Default::default()
                }
            )),
            Err(object_store::Error::NotModified { .. })
        ));
        head(&client, &pevict1);
        client.open_listed(head(inner.as_ref(), &pevict2));
        inner.take_asked();
        assert_eq!(
            block_on(keep_client_handle.read(0..4096, None)).unwrap(),
            keep_bytes
        );
        assert_eq!(inner.take_asked(), Vec::<Asked>::new());

        // 2. MC-28 race: `open(A)` obtains V1 metadata while `put(A, V2)` races owner shutdown +
        // client->owner takeover. After `put(A, V2)` finishes, no handle may serve stale V1 bytes.
        let _ = head(&client, &pa);
        let client_writer = client.clone();
        let pa_writer = pa.clone();
        let a2_writer = a2.clone();
        let client_opener = client.clone();

        let open_job = thread::spawn(move || {
            let _ = block_on(client_opener.known_size(&Path::from("mc28-keep")));
            client_opener.open_listed(meta_a1)
        });
        let write_job = thread::spawn(move || {
            put(&client_writer, &pa_writer, &a2_writer);
        });
        drop(owner);
        write_job.join().unwrap();
        let stale_handle = open_job.join().unwrap();
        wait_until(
            || {
                // A probe before owner shutdown can defer the next takeover attempt.
                #[cfg(feature = "shuttle")]
                transport.clock().advance(Duration::from_millis(10));
                let _ = block_on(client.known_size(&pkeep));
                client.cache_store().owned().is_some()
            },
            "client takes over ownership",
        );

        assert_eq!(stale_handle.try_read_memory(0..64), None);
        assert_precondition(block_on(stale_handle.read(0..64, None)));

        // Refilled `pkeep` stays warm across the verified `304` and takeover (0 backend calls),
        // promotes to RAM on second hit, and recovers `direct_local_owner` memory reads.
        inner.take_asked();
        let keep_after = client.open_listed(meta_keep);
        for _ in 0..2 {
            assert_eq!(
                block_on(keep_after.read(0..4096, None)).unwrap(),
                keep_bytes
            );
        }
        assert_eq!(
            keep_after.try_read_memory(0..4096),
            Some(keep_bytes),
            "post-takeover handle recovers direct_local_owner memory reads"
        );
        assert_eq!(inner.take_asked(), Vec::<Asked>::new());
    };
    #[cfg(feature = "shuttle")]
    TestSchedule::iterations(32, run);
    #[cfg(not(feature = "shuttle"))]
    TestSchedule::once(run);
}

#[test]
fn mc14_restart_after_overwrite_or_delete_never_resurrects_retired_disk_blocks() {
    TestSchedule::once(|| {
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
fn astra_p1_2_compatible_precondition_bumps_observation_and_evicted_304_retires_stale() {
    TestSchedule::once(|| {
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
        let tag_b = meta_b.e_tag.clone().unwrap();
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
        let a_data = bytes_a.clone();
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

    TestSchedule::once(|| {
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
    TestSchedule::once(|| {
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

fn shared_pair() -> (CacheDirectory, Arc<CountingStore>, T4Caching, T4Caching) {
    let dir = CacheDirectory::new();
    let inner = Arc::new(CountingStore::default());
    #[cfg(feature = "shuttle")]
    let transport = crate::cache::cache_stores::TestTransport::default();
    let build = |cap| {
        let builder = dir
            .builder(&inner)
            .with_max_tracked_paths(cap)
            .with_multiprocess_sharing();
        #[cfg(feature = "shuttle")]
        let builder = builder.with_test_transport(transport.clone());
        builder.build().unwrap()
    };
    let owner = build(4);
    let client = build(1);
    assert!(client.cache_store().owner_connection().is_some());
    (dir, inner, owner, client)
}

#[test]
fn failed_updates_cannot_expose_stale_owner_bytes_after_overflow() {
    TestSchedule::once(|| {
        let (_dir, inner, owner, client) = shared_pair();
        let mut warm = Vec::new();
        for name in ["first", "second"] {
            let path = Path::from(name);
            let tag = block_on(inner.put(&path, "v0".into())).unwrap().e_tag;
            put(inner.as_ref(), &path, &file_bytes(64, 1));
            let old = head(inner.as_ref(), &path);
            assert_eq!(get_range(&owner, &path, 0..64), file_bytes(64, 1));
            put(inner.as_ref(), &path, &file_bytes(64, 2));
            let update = object_store::UpdateVersion {
                e_tag: tag,
                version: None,
            };
            assert_precondition(block_on(client.put_opts(
                &path,
                "v3".into(),
                PutOptions {
                    mode: object_store::PutMode::Update(update),
                    ..Default::default()
                },
            )));
            warm.push(old);
        }
        for old in warm {
            assert_precondition(block_on(client.open_listed(old).read(0..64, None)));
        }
    });
}

#[test]
fn shared_head_retires_the_old_owner_version_before_metadata_eviction() {
    TestSchedule::once(|| {
        let (_dir, inner, owner, client) = shared_pair();
        let path = Path::from("changed");
        put(inner.as_ref(), &path, &file_bytes(64, 101));
        assert_eq!(get_range(&owner, &path, 0..64)[0], 101);
        let old = head(&client, &path);
        put(inner.as_ref(), &path, &file_bytes(64, 201));
        let current = block_on(client.get_opts(
            &path,
            GetOptions {
                head: true,
                if_none_match: Some("other".into()),
                ..Default::default()
            },
        ))
        .unwrap()
        .meta;
        assert_ne!(current.e_tag, old.e_tag);
        let mut other = current;
        other.location = Path::from("evict");
        client.open_listed(other);
        client.open_listed(old.clone());
        assert_precondition(block_on(
            client.get_opts(&path, if_match_opts(old.e_tag, 0..16)),
        ));
    });
}

#[test]
fn oversized_known_size_sends_no_frame() {
    TestSchedule::once(|| {
        let (_dir, _inner, _owner, client) = shared_pair();
        let connection = client.cache_store().owner_connection().unwrap();
        let before = connection.socket_bytes().0;
        assert_eq!(
            block_on(client.known_size(&Path::from("x".repeat(1025)))),
            None
        );
        assert_eq!(connection.socket_bytes().0, before);
        assert!(!connection.owner_gone());
    });
}
