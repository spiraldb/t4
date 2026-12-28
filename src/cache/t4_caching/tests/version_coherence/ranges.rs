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
