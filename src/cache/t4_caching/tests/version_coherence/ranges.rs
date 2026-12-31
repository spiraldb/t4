use super::*;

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
                if loc == &pf {
                    let first = head && flip.swap(false, Ordering::AcqRel);
                    ans.meta.last_modified = (std::time::UNIX_EPOCH
                        + Duration::from_secs(if first { 1 } else { 2 }))
                    .into();
                    if first {
                        mem.put(&pf, v3.into()).await?;
                    }
                }
                Ok(ans)
            })
        });
        inner.take_asked();
        expect(block_on(store.get_ranges(&p_atomic, &ranges)).unwrap(), &v2);
        assert!(!inner.take_asked().contains(&bounded(0..2 * MIB + 64)));
        flip.store(true, Ordering::Release);
        expect(block_on(store.get_ranges(&p_flip, &ranges)).unwrap(), &v3);

        assert_eq!(
            inner
                .take_asked()
                .iter()
                .filter(|ask| **ask == Asked::Head)
                .count(),
            2,
            "the first span must agree with the original HEAD"
        );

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
#[expect(
    clippy::cognitive_complexity,
    reason = "The assertions follow one scenario in execution order."
)]
fn range_reads_refresh_on_growth_and_crossing_eof_while_pinned_clamps() {
    #[derive(Clone, Copy)]
    enum Api {
        GetRange(u64, u64),
        GetRanges(u64, u64),
        OptsBounded(u64, u64),
        OptsOffset(u64),
        OptsSuffix(u64),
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
            Api::OptsSuffix(0),
            Api::OptsSuffix(200),
        ]
        .into_iter()
        .enumerate()
        {
            let path = Path::from(format!("grow-{i}"));
            if matches!(api, Api::OptsSuffix(0)) {
                // A zero suffix tests the empty object independently of n > size.
                put(inner.as_ref(), &path, &Bytes::new());
                assert_eq!(head(&store, &path).size, 0);
            } else {
                put(inner.as_ref(), &path, &v1);
                assert_eq!(get_range(&store, &path, 0..100), v1);
            }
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
                Api::OptsSuffix(n) => {
                    inner.take_asked();
                    let opts = GetOptions::new().with_range(Some(GetRange::Suffix(n)));
                    let answer = block_on(store.get_opts(&path, opts)).unwrap();
                    assert_eq!(answer.range, 500 - n..500);
                    assert_eq!(
                        block_on(answer.bytes()).unwrap(),
                        v2.slice((500 - n) as usize..)
                    );
                    assert_eq!(inner.take_asked().first(), Some(&Asked::Head));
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

        for size in [0, 100] {
            let path = Path::from(format!("listed-suffix-{size}"));
            put(inner.as_ref(), &path, &v2);
            let mut hint = head(inner.as_ref(), &path);
            hint.size = size;
            let opts = GetOptions::new()
                .with_if_match(hint.e_tag.clone())
                .with_range(Some(GetRange::Suffix(200)));
            store.open_listed(hint);
            inner.take_asked();
            let answer = block_on(store.get_opts(&path, opts)).unwrap();
            assert_eq!(answer.range, 300..500);
            assert_eq!(block_on(answer.bytes()).unwrap(), v2.slice(300..));
            assert_eq!(
                inner.take_asked(),
                [Asked::Get(Some(GetRange::Suffix(200)))]
            );
            assert_eq!(head(&store, &path).size, 500);
        }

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
fn untagged_get_ranges_retries_on_version_or_size_changes() {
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

        // The unversioned file grows between HEAD and GET. Retry with the original ranges.
        let path = Path::from("unversioned-growth");
        let grown = file_bytes(200, 0x7a);
        put(inner.as_ref(), &path, &file_bytes(100, 0x3b));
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
        let got = block_on(store.get_ranges(&path, &[0..10, 50..150])).unwrap();
        assert_eq!(got, [grown.slice(0..10), grown.slice(50..150)]);
    });
}

#[test]
fn purged_untagged_version_refreshes_after_header_or_body_not_found() {
    TestSchedule::once(|| {
        for body in [false, true] {
            for replace in [false, true] {
                let (_dir, store, inner) = t4_caching();
                let path = Path::from("purged");
                put(inner.as_ref(), &path, &file_bytes(64, 1));
                inner.on_get(move |mem, loc, mut opts| {
                    Box::pin(async move {
                        let pin = opts.version.take();
                        assert_eq!(pin.is_some(), !opts.head);
                        let mut answer = mem.get_opts(loc, opts).await?;
                        answer.meta.e_tag = None;
                        answer.meta.version =
                            Some(if answer.meta.size == 64 { "v1" } else { "v2" }.into());
                        if pin.as_deref() == Some("v1") {
                            if replace {
                                mem.put(loc, file_bytes(80, 2).into()).await?;
                            } else {
                                mem.delete(loc).await?;
                            }
                            let error = object_store::Error::NotFound {
                                path: loc.to_string(),
                                source: "version purged".into(),
                            };
                            if !body {
                                return Err(error);
                            }
                            answer.payload =
                                GetResultPayload::Stream(stream::once(ready(Err(error))).boxed());
                        } else if pin.is_some() {
                            assert_eq!(pin.as_deref(), Some("v2"));
                        }
                        Ok(answer)
                    })
                });
                assert_eq!(head(&store, &path).version.as_deref(), Some("v1"));
                inner.take_asked();
                let read = block_on(store.get_ranges(&path, &[0..8, 8..16]));
                if replace {
                    let v2 = file_bytes(80, 2);
                    assert_eq!(read.unwrap(), [v2.slice(..8), v2.slice(8..16)]);
                    assert_eq!(
                        inner.take_asked(),
                        [bounded(0..16), Asked::Head, bounded(0..16)]
                    );
                    assert_eq!(head(&store, &path).version.as_deref(), Some("v2"));
                    assert!(inner.take_asked().is_empty());
                } else {
                    assert_not_found(read);
                    assert_eq!(inner.take_asked(), [bounded(0..16), Asked::Head]);
                    assert_not_found(block_on(store.head(&path)));
                    assert_eq!(inner.take_asked(), [Asked::Head]);
                }
            }
        }
    });
}

impl CountingStore {
    fn serve_untagged(&self, version: Option<&'static str>) {
        self.on_get(move |mem, loc, mut opts| {
            Box::pin(async move {
                if !opts.head {
                    assert_eq!(opts.version.take().as_deref(), version);
                }
                let mut answer = mem.get_opts(loc, opts).await?;
                answer.meta.e_tag = None;
                answer.meta.version = version.map(str::to_owned);
                Ok(answer)
            })
        });
    }

    fn fail_body_after(&self, gate: &Arc<ManualGate>, error: object_store::Error) {
        let wait = Arc::clone(gate);
        self.next_body(move |_| {
            stream::once(async move {
                wait.wait().await;
                Err(error)
            })
            .boxed()
        });
    }
}

#[test]
fn failed_untagged_spans_evict_the_snapshot_even_on_the_last_attempt() {
    TestSchedule::once(|| {
        for fault in ["header", "body", "precondition", "short", "long"] {
            let (_dir, store, inner) = t4_caching();
            let path = Path::from(fault);
            put(inner.as_ref(), &path, &file_bytes(64, 1));
            inner.serve_untagged(Some("v1"));
            let reset = || object_store::Error::Generic {
                store: "test",
                source: "reset".into(),
            };
            if fault == "header" {
                inner.script_get_errors([Some(reset())]);
            } else {
                for _ in 0..3 {
                    inner.next_body(move |body| {
                        let result = match fault {
                            "body" => Err(reset()),
                            "precondition" => {
                                Err(precondition(&Path::from(fault), "version changed"))
                            }
                            "short" => Ok(body.slice(1..)),
                            "long" => Ok(Bytes::from(vec![0; body.len() + 1])),
                            _ => unreachable!(),
                        };
                        stream::once(ready(result)).boxed()
                    });
                }
            }
            let read = block_on(store.get_ranges(&path, &[0..8, 8..16]));
            if fault == "precondition" {
                assert_precondition(read);
                assert_eq!(inner.take_asked().len(), 6);
            } else {
                // GetResult::bytes also reports short and long streams as generic errors.
                assert_generic_err(read);
            }
            inner.clear_on_get();
            inner.take_asked();
            assert!(head(&store, &path).e_tag.is_some(), "{fault}");
            assert_eq!(inner.take_asked(), [Asked::Head]);
        }
    });
}

#[test]
fn delayed_untagged_span_failure_keeps_newer_metadata_and_blocks() {
    TestSchedule::once(|| {
        for body in [false, true] {
            let (_dir, store, inner) = t4_caching();
            let path = Path::from("delayed");
            put(inner.as_ref(), &path, &file_bytes(64, 1));
            inner.serve_untagged(Some("v1"));
            assert_eq!(head(&store, &path).version.as_deref(), Some("v1"));
            let gate = Arc::new(ManualGate::default());
            if body {
                inner.fail_body_after(&gate, precondition(&path, "late body"));
            } else {
                let wait = Arc::clone(&gate);
                inner.on_get(move |_, loc, opts| {
                    let wait = Arc::clone(&wait);
                    Box::pin(async move {
                        assert_eq!(opts.version.as_deref(), Some("v1"));
                        wait.wait().await;
                        Err(precondition(loc, "late headers"))
                    })
                });
            }
            let mut read = pin!(store.get_ranges(&path, &[0..8, 8..16]));
            assert!(read.as_mut().now_or_never().is_none());
            inner.clear_on_get();
            let v2 = file_bytes(64, 2);
            put(&store, &path, &v2);
            assert_eq!(get_range(&store, &path, 0..64), v2);
            let (current, _) = block_on(store.known_file(&path, &Extensions::default())).unwrap();
            inner.take_asked();
            gate.open();
            assert_eq!(block_on(read).unwrap(), [v2.slice(..8), v2.slice(8..16)]);
            let (after, cached) =
                block_on(store.known_file(&path, &Extensions::default())).unwrap();
            assert!(cached && Arc::ptr_eq(&current, &after));
            let handle = block_on(store.open(&path)).unwrap();
            assert_eq!(handle.try_read_memory(0..64), Some(v2));
            assert_eq!(inner.take_asked(), [Asked::Head]);
        }
    });
}

#[test]
fn unversioned_span_not_found_retires_newer_metadata_and_blocks_after_delete() {
    TestSchedule::once(|| {
        for body in [false, true] {
            let (_dir, store, inner) = t4_caching();
            let path = Path::from("deleted");
            put(inner.as_ref(), &path, &file_bytes(64, 1));
            inner.serve_untagged(None);
            assert_eq!(head(&store, &path).version, None);
            let gate = Arc::new(ManualGate::default());
            if body {
                let error = object_store::Error::NotFound {
                    path: path.to_string(),
                    source: "deleted".into(),
                };
                inner.fail_body_after(&gate, error);
            } else {
                inner.answer_gets_late(true);
            }
            let mut read = pin!(store.get_ranges(&path, &[0..8, 8..16]));
            assert!(read.as_mut().now_or_never().is_none());
            inner.answer_gets_late(false);
            inner.clear_on_get();
            let v2 = file_bytes(64, 2);
            put(&store, &path, &v2);
            assert_eq!(get_range(&store, &path, 0..64), v2);
            let handle = block_on(store.open(&path)).unwrap();
            assert_eq!(handle.try_read_memory(0..64), Some(v2));
            block_on(inner.delete(&path)).unwrap();
            inner.take_asked();

            gate.open();
            assert_not_found(block_on(read));
            assert_eq!(block_on(store.known_size(&path)), None);
            assert_eq!(handle.try_read_memory(0..64), None);
            assert_not_found(block_on(store.head(&path)));
            assert_eq!(inner.take_asked(), [Asked::Head]);
        }
    });
}

#[test]
fn weak_etags_preserve_metadata_but_never_pin_or_admit_bytes() {
    TestSchedule::once(|| {
        for tag in [r#"W/"v1""#, r#"  W/"v1""#] {
            let (_dir, store, inner) = t4_caching();
            let path = Path::from("weak");
            let data = file_bytes(64, 7);
            put(inner.as_ref(), &path, &data);
            inner.on_get(move |mem, loc, opts| {
                Box::pin(async move {
                    assert_eq!(opts.if_match, None);
                    let mut answer = mem.get_opts(loc, opts).await?;
                    answer.meta.e_tag = Some(tag.into());
                    Ok(answer)
                })
            });
            let file = block_on(store.open(&path)).unwrap();
            assert_eq!(file.meta().e_tag.as_deref(), Some(tag));
            let listed = store.open_listed(file.meta().clone());
            for handle in [listed, file] {
                assert_eq!(
                    block_on(handle.read(8..16, None)).unwrap(),
                    data.slice(8..16)
                );
                assert_eq!(handle.try_read_memory(8..16), None);
            }
            assert_eq!(get_range(&store, &path, 8..16), data.slice(8..16));
            let answer = block_on(store.get(&path)).unwrap();
            assert_eq!(answer.meta.e_tag.as_deref(), Some(tag));
            assert_eq!(block_on(answer.bytes()).unwrap(), data);
            let spans = block_on(store.get_ranges(&path, &[0..8, 8..16])).unwrap();
            assert_eq!(spans, [data.slice(..8), data.slice(8..16)]);
            assert_eq!(block_on(store.known_size(&path)), None);
        }
    });
}

#[test]
fn invalid_extents_fail_before_headers_and_only_current_handles_evict_metadata() {
    TestSchedule::once(|| {
        let (_dir, store, inner) = t4_caching();
        let path = Path::from("extent");
        put(inner.as_ref(), &path, &file_bytes(MIB, 3));
        inner.on_get(|mem, loc, mut opts| {
            Box::pin(async move {
                opts.version = None;
                if opts.range.is_some() {
                    opts.range = Some(GetRange::Bounded(50..100));
                }
                let mut answer = mem.get_opts(loc, opts).await?;
                answer.meta.e_tag = None;
                // The entire body from the proxy covers only the first MiB.
                answer.meta.size = 40 * MIB;
                Ok(answer)
            })
        });
        let file = block_on(store.open(&path)).unwrap();
        assert_precondition(block_on(file.read(0..50, None)));
        assert_eq!(store.known_files_len(), 0);
        let current = head(&store, &path);
        // The replacement has identical metadata but a different snapshot.
        assert_precondition(block_on(file.read(0..50, None)));
        assert_eq!(store.known_files_len(), 1);
        assert_generic_err(block_on(store.get_opts(&path, GetOptions::new())));
        let historical = GetOptions::new().with_version(Some("old"));
        assert_generic_err(block_on(store.get_opts(&path, historical.clone())));
        inner.script_get_errors([Some(precondition(&path, "unavailable version"))]);
        assert_precondition(block_on(store.get_opts(&path, historical)));
        inner.take_asked();
        assert_eq!(head(&store, &path), current);
        assert!(inner.take_asked().is_empty());
    });
}
