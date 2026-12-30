use super::*;

/// The request and its origin share this receipt through GetOptions::extensions.
pub(super) struct RequestFault {
    fault: Option<ProxyFault>,
    served: AtomicBool,
}

impl RequestFault {
    pub(super) fn new(fault: Option<ProxyFault>) -> Arc<Self> {
        Arc::new(Self {
            fault,
            served: AtomicBool::new(false),
        })
    }

    pub(super) fn inject(&self) -> Option<ProxyFault> {
        self.served.store(true, Ordering::Release);
        self.fault.clone()
    }

    pub(super) fn verify(
        &self,
        result: &object_store::Result<Bytes>,
        forwarded: bool,
        uncontended: bool,
    ) {
        use object_store::Error;
        let rejected = matches!(
            result,
            Err(Error::NotFound { .. } | Error::Precondition { .. })
        );
        if !self.served.load(Ordering::Acquire) {
            // A cached answer needs no origin request. A concurrent mutation can
            // reject the pinned version before the proxy can supply a body.
            if result.is_ok() {
                assert!(!forwarded, "a forwarded read must reach the proxy");
            } else {
                assert!(!uncontended);
                assert!(rejected);
            }
            return;
        }
        // A concurrent wrong-size listing, or a mutation before a takeover forwards the
        // read, can reject a cached read after the proxy served it.
        if rejected && !forwarded && !uncontended {
            return;
        }
        match &self.fault {
            None | Some(ProxyFault::EmptyChunks(0..=64)) => {
                result.as_ref().expect("a valid response must succeed");
            }
            Some(ProxyFault::MismatchedEtagResponse { .. }) => {
                assert!(matches!(result, Err(Error::Precondition { .. })));
            }
            Some(_) => assert!(matches!(result, Err(Error::Generic { store: "t4", .. }))),
        }
    }
}

#[test]
#[expect(
    clippy::cognitive_complexity,
    reason = "The assertions follow one scenario in execution order."
)]
fn chaos_proxy_contract_violations_and_mid_stream_errors_never_poison_cache() {
    TestSchedule::once(|| {
        let catalog = VersionCatalog::build();
        for admit in [Admit::Memory, Admit::Disk] {
            let dir = CacheDirectory::new();
            let chaos = ChaosObjectStore::new(0xFA01_7001);
            let store = dir
                .holding(
                    T4Caching::builder(Arc::clone(&chaos) as Arc<dyn ObjectStore>)
                        .with_memory_capacity(2 * MIB)
                        .with_disk_file(dir.path().join(format!("fault-{admit:?}")), 4 * MIB)
                        .with_log_file(dir.path().join(format!("fault-{admit:?}.log")))
                        .with_direct_io(false)
                        .with_placement_policy(move |sizes| {
                            FixedPlacementPolicy::new(sizes, admit)
                        }),
                )
                .build()
                .unwrap();
            let exec = HostileExecutor::new();

            let path = Path::from("proxy/multi-block.bin");
            let v1 = VersionCatalog::encode_payload(0, 1, 3 * MIB as usize);
            let v2 = VersionCatalog::encode_payload(0, 2, 3 * MIB as usize);
            chaos.write_behind(&path, v1.clone());

            // 1. Header-200 OK + mid-stream body errors after first chunk (`MC-27`):
            //    `Error::NotFound`, `Error::Precondition`, and `Error::Generic`.
            //    Note: on unconditional `store.get`, an internal cached `If-Match` `Precondition`
            //    falls back once to `T4Caching::forward`, so queueing two `Precondition` faults
            //    exercises both `observe_byte_stream` and `observe_answer_stream`!
            for kind in [
                MidStreamErrorKind::NotFound,
                MidStreamErrorKind::Precondition,
                MidStreamErrorKind::Generic,
            ] {
                chaos.push_fault(ProxyFault::MidStreamError {
                    first_chunk_bytes: 64 * 1024,
                    kind,
                });
                if matches!(kind, MidStreamErrorKind::Precondition) {
                    chaos.push_fault(ProxyFault::MidStreamError {
                        first_chunk_bytes: 64 * 1024,
                        kind,
                    });
                }
                let err = exec
                    .drive(async { store.get(&path).await?.bytes().await })
                    .expect_err("mid-stream error must fail read");
                match kind {
                    MidStreamErrorKind::NotFound => {
                        assert!(matches!(err, object_store::Error::NotFound { .. }))
                    }
                    MidStreamErrorKind::Precondition => {
                        assert!(matches!(err, object_store::Error::Precondition { .. }))
                    }
                    MidStreamErrorKind::Generic => {
                        assert!(matches!(err, object_store::Error::Generic { .. }))
                    }
                }
                AtRestCheck::verify(&store);
            }

            // 2. Truncated body stream (< meta.size on full get, and < requested range on sub-range).
            chaos.push_fault(ProxyFault::TruncatedBody { trim_bytes: 4096 });
            assert!(
                exec.drive(async { store.get(&path).await?.bytes().await })
                    .is_err(),
                "truncated full body stream must return error"
            );
            AtRestCheck::verify(&store);

            chaos.push_fault(ProxyFault::TruncatedBody { trim_bytes: 512 });
            assert!(
                exec.drive(store.get_range(&path, (2 * MIB)..(2 * MIB + 4096)))
                    .is_err(),
                "truncated range body stream must return error"
            );
            AtRestCheck::verify(&store);

            // 3. Oversized body stream (> meta.size on full get, and > requested range on sub-range).
            chaos.push_fault(ProxyFault::OversizedBody { extra_bytes: 4096 });
            assert!(
                exec.drive(async { store.get(&path).await?.bytes().await })
                    .is_err(),
                "oversized full body stream must return error"
            );
            AtRestCheck::verify(&store);

            chaos.push_fault(ProxyFault::OversizedBody { extra_bytes: 128 });
            assert!(
                exec.drive(store.get_range(&path, (2 * MIB)..(2 * MIB + 4096)))
                    .is_err(),
                "oversized range body stream must return error"
            );
            AtRestCheck::verify(&store);

            // 4. Wrong `GetResult.range` (`0..meta.size` returned for sub-range `2*MIB..2*MIB+1024`,
            //    simulating a `200`-for-`206` misconfigured upstream proxy).
            chaos.set_sticky_fault(|_, opts| {
                opts.range
                    .as_ref()
                    .map(|_| ProxyFault::WrongRange(0..3 * MIB))
            });
            let handle = exec.drive(store.open(&path)).unwrap();
            assert!(
                matches!(
                    exec.drive(handle.read((2 * MIB)..(2 * MIB + 1024), None)),
                    Err(object_store::Error::Precondition { .. })
                ),
                "FileHandle::read must reject 200-for-206 wrong GetResult.range"
            );
            let meta_v1 = chaos.head_backing_direct(&path);
            assert!(
                matches!(
                    exec.drive(
                        store
                            .open_listed(meta_v1.clone())
                            .read((2 * MIB)..(2 * MIB + 1024), None)
                    ),
                    Err(object_store::Error::Precondition { .. })
                ),
                "open_listed::read must reject 200-for-206 wrong GetResult.range"
            );
            assert!(
                matches!(
                    exec.drive(store.get_ranges(&path, &[0..64, (2 * MIB)..(2 * MIB + 64)])),
                    Err(object_store::Error::Precondition { .. })
                ),
                "get_ranges must reject 200-for-206 wrong GetResult.range"
            );
            assert!(
                exec.drive(store.get_range(&path, (2 * MIB)..(2 * MIB + 1024)))
                    .is_err(),
                "get_range must reject 200-for-206 wrong GetResult.range instead of returning full object"
            );
            assert!(
                exec.drive(
                    store.get_opts(
                        &path,
                        GetOptions::new()
                            .with_range(Some(GetRange::Bounded((2 * MIB)..(2 * MIB + 1024)))),
                    )
                )
                .is_err(),
                "unconditional get_opts(range) must reject 200-for-206 wrong GetResult.range"
            );
            chaos.clear_faults();
            AtRestCheck::verify(&store);

            // A shifted response can have the right length even without a strong validator.
            let mut untagged = meta_v1;
            untagged.e_tag = None;
            chaos.push_fault(ProxyFault::WrongRange(50..100));
            assert!(
                exec.drive(store.open_listed(untagged).read(0..50, None))
                    .is_err()
            );

            // A proxy can return a complete first MiB for an unbounded GET.
            chaos.push_fault(ProxyFault::WrongRange(0..MIB));
            let options = GetOptions::new().with_if_none_match(Some("other"));
            assert!(exec.drive(store.get_opts(&path, options)).is_err());
            AtRestCheck::verify(&store);

            // Verify fault-free recovery after all previous faults: exact V1 bytes and clean tiers.
            let clean_v1 = exec
                .drive(async { store.get(&path).await?.bytes().await })
                .expect("fault-free read after proxy errors must succeed");
            assert_eq!(clean_v1, v1);
            assert_eq!(
                catalog.decode_payload_id(0, 0, &clean_v1),
                PayloadId {
                    path_idx: 0,
                    version: 1
                }
            );
            AtRestCheck::verify(&store);

            // 5. Mid-`get_ranges` ETag change across sub-ranges:
            //    (a) Buggy proxy returning a mismatched ETag on sub-range `2*MIB..3*MIB` across
            //        attempts fails cleanly with `Precondition` and never mixes bytes or poisons
            //        already-warm block 0 / uncached block 2.
            let path_ranges = Path::from("proxy/ranges-etag.bin");
            chaos.write_behind(&path_ranges, v1);
            chaos.set_sticky_fault(|loc, opts| {
                (loc.as_ref() == "proxy/ranges-etag.bin"
                    && opts.range == Some(GetRange::Bounded((2 * MIB)..(3 * MIB))))
                .then(|| ProxyFault::MismatchedEtagResponse {
                    bogus_etag: "proxy-wrong-etag".to_owned(),
                })
            });
            assert!(
                matches!(
                    exec.drive(
                        store.get_ranges(&path_ranges, &[0..128, (2 * MIB)..(2 * MIB + 128)])
                    ),
                    Err(object_store::Error::Precondition { .. })
                ),
                "mismatched sub-range ETag must fail get_ranges with Precondition"
            );
            chaos.clear_faults();
            AtRestCheck::verify(&store);

            //    (b) Single mid-`get_ranges` external overwrite to V2 on second span retries
            //        coherently and returns pure V2 slices; subsequent full read also returns V2.
            chaos.push_fault(ProxyFault::ExternalOverwriteOnRange {
                target: path_ranges.clone(),
                trigger_range: (2 * MIB)..(3 * MIB),
                replacement: v2.clone(),
            });
            let spans = exec
                .drive(store.get_ranges(&path_ranges, &[0..128, (2 * MIB)..(2 * MIB + 128)]))
                .expect("single mid-get_ranges overwrite retries onto coherent V2");
            assert_eq!(spans[0], v2.slice(0..128));
            assert_eq!(
                spans[1],
                v2.slice((2 * MIB as usize)..(2 * MIB as usize + 128))
            );
            assert_eq!(
                exec.drive(async { store.get(&path_ranges).await?.bytes().await })
                    .unwrap(),
                v2
            );
            AtRestCheck::verify(&store);
        }
    });
}

#[test]
#[expect(
    clippy::cognitive_complexity,
    reason = "The assertions follow one scenario in execution order."
)]
fn list_updates_stale_verified_entry_after_external_overwrite_and_preserves_unchanged_attributes() {
    TestSchedule::check(|| {
        let dir = CacheDirectory::new();
        let chaos = ChaosObjectStore::new(0xB3F0_2E51);
        let store = dir
            .holding(
                T4Caching::builder(Arc::clone(&chaos) as Arc<dyn ObjectStore>)
                    .with_memory_capacity(2 * MIB)
                    .with_disk_file(dir.path().join("listing.cache"), 4 * MIB)
                    .with_log_file(dir.path().join("listing.log"))
                    .with_write_through_limit(MIB)
                    .with_direct_io(false),
            )
            .build()
            .unwrap();
        let exec = HostileExecutor::new();

        let attrs_v1 = Attributes::from_iter([
            (Attribute::ContentType, "application/octet-stream"),
            (Attribute::ContentEncoding, "gzip"),
            (Attribute::Metadata("generation".into()), "v1"),
        ]);
        let attrs_v2 = Attributes::from_iter([
            (Attribute::ContentType, "application/octet-stream"),
            (Attribute::ContentEncoding, "zstd"),
            (Attribute::Metadata("generation".into()), "v2"),
        ]);

        let path_stream = Path::from("listing/stream-refresh.bin");
        let path_delim = Path::from("listing/delim-refresh.bin");
        let v1_a = VersionCatalog::encode_payload(0, 1, 8192);
        let v2_a = VersionCatalog::encode_payload(0, 2, 16384);
        let v1_b = VersionCatalog::encode_payload(1, 1, 8192);
        let v2_b = VersionCatalog::encode_payload(1, 2, 16384);

        // Cache `Verified(V1, Some(attrs_v1))` via `put_opts` + `get_opts` on `path_stream`, and
        // via external write + `get_opts` on `path_delim`.
        exec.drive(store.put_opts(&path_stream, v1_a.clone().into(), attrs_v1.clone().into()))
            .unwrap();
        chaos.write_behind_opts(&path_delim, v1_b.clone(), attrs_v1.clone().into());

        for (p, expected) in [(&path_stream, &v1_a), (&path_delim, &v1_b)] {
            let ans = exec
                .drive(store.get_opts(p, GetOptions::default()))
                .unwrap();
            assert_eq!(ans.attributes, attrs_v1);
            assert_eq!(exec.drive(ans.bytes()).unwrap(), *expected);
        }
        let v1_stream_meta = chaos.head_backing_direct(&path_stream);
        let v1_delim_meta = chaos.head_backing_direct(&path_delim);
        let pre_overwrite_v1_handle = exec.drive(store.open(&path_stream)).unwrap();
        store
            .cache_store()
            .local_cache()
            .unwrap()
            .wait_for_disk_writes();

        // 1. Calling `list(None)` and `list_with_delimiter(None)` while V1 is unchanged preserves
        //    `Some(attrs_v1)`: subsequent `store.get(&path)` serves `attrs_v1` + `V1` bytes with
        //    ZERO upstream `HEAD` or `GET` calls.
        chaos.take_requests();
        let listed: Vec<ObjectMeta> = exec.drive(store.list(None).try_collect()).unwrap();
        assert_eq!(listed.len(), 2);
        let delim = exec.drive(store.list_with_delimiter(None)).unwrap();
        assert_eq!(delim.objects.len() + delim.common_prefixes.len(), 1);
        chaos.take_requests();

        for (p, expected) in [(&path_stream, &v1_a), (&path_delim, &v1_b)] {
            let ans = exec.drive(store.get(p)).unwrap();
            assert_eq!(ans.attributes, attrs_v1);
            assert_eq!(exec.drive(ans.bytes()).unwrap(), *expected);
        }
        assert_eq!(
            chaos.take_requests(),
            Vec::<RecordedRequest>::new(),
            "unchanged listing must preserve cached Verified attributes with 0 HEAD/GET calls"
        );

        // 2. External overwrite to V2 followed by `store.list(None)` updates `KnownFiles` from
        //    `Verified(V1)` to `Verified(V2)` and retires `V1` from `PathTable`.
        chaos.write_behind_opts(&path_stream, v2_a.clone(), attrs_v2.clone().into());
        let v2_stream_meta = chaos.head_backing_direct(&path_stream);
        let listed_after: Vec<ObjectMeta> = exec.drive(store.list(None).try_collect()).unwrap();
        assert!(listed_after.iter().any(|m| m == &v2_stream_meta));

        // Both the old handle and a new handle for the stale hint stay pinned to V1.
        // Neither can read retired V1 blocks or substitute V2 bytes.
        assert!(matches!(
            exec.drive(pre_overwrite_v1_handle.read(0..512, None)),
            Err(object_store::Error::Precondition { .. })
        ));
        let stale = store.open_listed(v1_stream_meta.clone());
        assert_eq!(stale.meta(), &v1_stream_meta);
        assert!(matches!(
            exec.drive(stale.read(0..16384, None)),
            Err(object_store::Error::Precondition { .. })
        ));

        let opened_a = exec.drive(store.open(&path_stream)).unwrap();
        assert_eq!(opened_a.meta(), &v2_stream_meta);
        assert_eq!(exec.drive(opened_a.read(0..16384, None)).unwrap(), v2_a);

        let listed_handle_a = store.open_listed(v2_stream_meta);
        assert_eq!(
            exec.drive(listed_handle_a.read(0..16384, None)).unwrap(),
            v2_a
        );

        let got_a = exec.drive(store.get(&path_stream)).unwrap();
        assert_eq!(got_a.attributes, attrs_v2);
        assert_eq!(exec.drive(got_a.bytes()).unwrap(), v2_a);

        // 3. Verify `list_with_delimiter(None)` on a top-level path also refreshes `Verified(V1)`
        //    to `Verified(V2)` and retires `V1` from `PathTable`.
        let top_path = Path::from("top-level-delim.bin");
        chaos.write_behind_opts(&top_path, v1_b.clone(), attrs_v1.clone().into());
        let top_v1_ans = exec.drive(store.get(&top_path)).unwrap();
        assert_eq!(top_v1_ans.attributes, attrs_v1);
        assert_eq!(exec.drive(top_v1_ans.bytes()).unwrap(), v1_b);
        let top_v1_meta = chaos.head_backing_direct(&top_path);
        let pre_overwrite_top_v1 = exec.drive(store.open(&top_path)).unwrap();

        chaos.write_behind_opts(&top_path, v2_b.clone(), attrs_v2.clone().into());
        let top_v2_meta = chaos.head_backing_direct(&top_path);
        let top_delim = exec.drive(store.list_with_delimiter(None)).unwrap();
        assert!(top_delim.objects.iter().any(|m| m == &top_v2_meta));
        assert!(matches!(
            exec.drive(pre_overwrite_top_v1.read(0..512, None)),
            Err(object_store::Error::Precondition { .. })
        ));
        let stale = store.open_listed(top_v1_meta.clone());
        assert_eq!(stale.meta(), &top_v1_meta);
        assert!(matches!(
            exec.drive(stale.read(0..16384, None)),
            Err(object_store::Error::Precondition { .. })
        ));
        assert_eq!(
            exec.drive(store.open(&top_path)).unwrap().meta(),
            &top_v2_meta
        );
        let got_top = exec.drive(store.get(&top_path)).unwrap();
        assert_eq!(got_top.attributes, attrs_v2);
        assert_eq!(exec.drive(got_top.bytes()).unwrap(), v2_b);
        assert_eq!(
            exec.drive(store.open_listed(top_v2_meta).read(0..16384, None))
                .unwrap(),
            v2_b
        );

        // Also confirm `path_delim` refreshed during step 2's `list(None)` stays valid and
        // `check_at_rest` passes cleanly.
        assert_eq!(
            exec.drive(store.open_listed(v1_delim_meta).read(0..8192, None))
                .unwrap(),
            v1_b
        );
        AtRestCheck::verify(&store);
    });
}

#[test]
fn oversized_subrange_retires_shifted_blocks_and_retries_the_same_handle() {
    TestSchedule::check(|| {
        for admit in [Admit::Memory, Admit::Disk] {
            let dir = CacheDirectory::new();
            let inner = Arc::new(CountingStore::default());
            let store = dir
                .builder(&inner)
                .with_direct_io(false)
                .with_placement_policy(move |sizes| FixedPlacementPolicy::new(sizes, admit))
                .build()
                .unwrap();
            let path = Path::from("shifted");
            let block = MIB as usize;
            let data = Bytes::from([vec![1; block], vec![2; block], vec![3; block]].concat());
            put(&inner.store, &path, &data);
            let file = block_on(store.open(&path)).unwrap();
            inner.take_asked();
            for end in [2 * MIB, 3 * MIB] {
                if end == 3 * MIB {
                    // Prime the handle's hint with a different block of the same version.
                    for _ in 0..2 {
                        assert_eq!(block_on(file.read(0..1, None)).unwrap(), &[1][..]);
                        AtRestCheck::verify(&store);
                    }
                    assert_eq!(inner.take_asked(), [bounded(0..MIB)]);
                }
                let range = MIB..end;
                let shifted = data.clone();
                inner.next_body(move |body| {
                    assert_eq!(body.len(), end as usize - block);
                    stream::iter(
                        (0..end as usize)
                            .step_by(block)
                            .map(move |at| Ok(shifted.slice(at..at + block))),
                    )
                    .boxed()
                });
                assert!(matches!(
                    block_on(file.read(range.clone(), None)),
                    Err(object_store::Error::Generic { .. })
                ));
                assert_eq!(inner.take_asked(), [bounded(range)]);
                AtRestCheck::verify(&store);
                assert_eq!(
                    store
                        .cache_store()
                        .local_cache()
                        .unwrap()
                        .tracked_paths_len(),
                    0
                );
            }
            let recovered = block_on(file.read(MIB..3 * MIB, None)).unwrap();
            assert!(recovered == data.slice(block..));
            assert_eq!(inner.take_asked(), [bounded(MIB..3 * MIB)]);
            AtRestCheck::verify(&store);
            assert_eq!(block_on(file.read(MIB..MIB + 1, None)).unwrap(), &[2][..]);
            assert!(inner.take_asked().is_empty());
            AtRestCheck::verify(&store);
        }
    });
}

#[test]
fn forwarded_streams_reject_short_bodies_and_stop_before_excess_bytes() {
    TestSchedule::once(|| {
        let (_dir, store, inner) = t4_caching();
        let path = Path::from("forwarded");
        put(&inner.store, &path, &Bytes::from_static(b"0123456789"));
        for version in [Some("historical"), None] {
            let options = GetOptions::new()
                .with_version(version)
                .with_if_none_match(Some("other"))
                .with_range(Some(2..8));
            for oversized in [false, true] {
                for collect in [false, true] {
                    inner.next_body(move |body| {
                        let first = body.slice(..4);
                        if oversized {
                            stream::iter([Ok(first), Ok(Bytes::from_static(b"789")), Ok(body)])
                                .boxed()
                        } else {
                            stream::iter([Ok(first)]).boxed()
                        }
                    });
                    let answer = block_on(store.get_opts(&path, options.clone())).unwrap();
                    let error = if collect {
                        block_on(answer.bytes()).unwrap_err()
                    } else {
                        let mut stream = answer.into_stream();
                        assert_eq!(block_on(stream.next()).unwrap().unwrap(), "2345");
                        let error = block_on(stream.next()).unwrap().unwrap_err();
                        assert!(block_on(stream.next()).is_none());
                        error
                    };
                    assert!(matches!(
                        error,
                        object_store::Error::Generic { store: "t4", .. }
                    ));
                }
            }
            assert_eq!(store.known_files_len(), usize::from(version.is_none()));
        }
        inner.next_body(|_| {
            stream::iter([Err(object_store::Error::NotFound {
                path: "forwarded".into(),
                source: "missing version".into(),
            })])
            .boxed()
        });
        let historical = GetOptions::new().with_version(Some("gone"));
        let answer = block_on(store.get_opts(&path, historical)).unwrap();
        assert!(matches!(
            block_on(answer.bytes()),
            Err(object_store::Error::NotFound { .. })
        ));
        assert_eq!(store.known_files_len(), 1);
    });
}

#[test]
fn forwarded_if_match_requires_a_strong_response_tag_before_cache_admission() {
    TestSchedule::once(|| {
        for (condition, response, accept) in [
            (r#""x""#, Some(r#""y""#), false),
            (r#""x""#, None, false),
            (r#"W/"x""#, Some(r#"W/"x""#), false),
            (r#"W/"x", "y""#, Some(r#""x""#), false),
            (r#""x""#, Some(r#"W/"x""#), false),
            (r#"W/"x", "y""#, Some(r#""y""#), true),
            (r#""a,b", "x""#, Some(r#""a,b""#), true),
            (r#""a,x,b""#, Some("x"), false),
            ("x, y", Some("y"), true),
            ("*", None, true),
        ] {
            let (_dir, store, inner) = t4_caching();
            let path = Path::from("ignored-condition");
            put(&inner.store, &path, &Bytes::from_static(b"data"));
            inner.on_get(move |origin, path, mut options| {
                Box::pin(async move {
                    assert_eq!(options.if_match.take().as_deref(), Some(condition));
                    let mut answer = origin.get_opts(path, options).await?;
                    answer.meta.e_tag = response.map(str::to_owned);
                    Ok(answer)
                })
            });
            let result =
                block_on(store.get_opts(&path, GetOptions::new().with_if_match(Some(condition))));
            if accept {
                assert_eq!(block_on(result.unwrap().bytes()).unwrap(), "data");
            } else {
                assert!(matches!(
                    result,
                    Err(object_store::Error::Precondition { .. })
                ));
                assert_eq!(store.known_files_len(), 0);
            }
        }
    });
}

#[test]
fn consecutive_empty_pieces_have_a_limit_that_resets_on_progress() {
    TestSchedule::once(|| {
        for direct in [false, true] {
            let (_dir, store, inner) = t4_caching();
            let path = Path::from("empty-pieces");
            put(&inner.store, &path, &Bytes::from_static(b"ab"));
            let mut meta = block_on(inner.store.head(&path)).unwrap();
            if direct {
                meta.e_tag = None;
                inner.on_get(|origin, path, options| {
                    Box::pin(async move {
                        let mut answer = origin.get_opts(path, options).await?;
                        answer.meta.e_tag = None;
                        Ok(answer)
                    })
                });
            }
            let file = store.open_listed(meta);
            for count in [65, 64] {
                inner.next_body(move |body| {
                    let empty = || std::iter::repeat_n(Bytes::new(), count);
                    stream::iter(
                        empty()
                            .chain([body.slice(..1)])
                            .chain(empty())
                            .chain([body.slice(1..)])
                            .map(Ok),
                    )
                    .boxed()
                });
                let result = block_on(file.read(0..2, None));
                if count == 65 {
                    assert!(matches!(result, Err(object_store::Error::Generic { .. })));
                } else {
                    assert_eq!(result.unwrap(), "ab");
                }
            }
        }
    });
}

#[test]
fn oversized_client_response_cannot_leave_a_shifted_prefix_at_the_owner() {
    TestSchedule::check(|| {
        let dir = CacheDirectory::new();
        let inner = Arc::new(CountingStore::default());
        #[cfg(feature = "shuttle")]
        let transport = TestTransport::default();
        let shared = || {
            let builder = dir
                .builder(&inner)
                .with_multiprocess_sharing()
                .with_placement_policy(|sizes| FixedPlacementPolicy::new(sizes, Admit::Memory));
            #[cfg(feature = "shuttle")]
            let builder = builder.with_test_transport(transport.clone());
            builder.build().unwrap()
        };
        let owner = shared();
        let client = shared();
        let path = Path::from("shared-shift");
        let data = Bytes::from(vec![7; 3 * MIB as usize]);
        put(&inner.store, &path, &data);
        let meta = block_on(inner.store.head(&path)).unwrap();
        inner.next_body(|_| {
            let piece = Bytes::from(vec![9; MIB as usize]);
            stream::iter([Ok(piece.clone()), Ok(piece.clone()), Ok(piece)]).boxed()
        });
        let (entered, release) = inner.gate_next_get_signaled();
        let remote = client.open_listed(meta.clone());
        let file = remote.clone();
        let reader = thread::spawn(move || block_on(file.read(MIB..3 * MIB, None)));
        entered.recv().unwrap();
        let local = owner.open_listed(meta);
        let mut waiter = Box::pin(local.read(MIB..MIB + 1, None));
        assert!(waiter.as_mut().now_or_never().is_none());
        assert_eq!(
            owner.cache_store().local_cache().unwrap().waiting_reads(),
            1
        );
        drop(release);
        assert!(reader.join().unwrap().is_err());
        assert_eq!(block_on(waiter).unwrap(), &[7][..]);
        let recovered = block_on(local.read(MIB..3 * MIB, None)).unwrap();
        assert!(recovered == data.slice(MIB as usize..));
        AtRestCheck::verify(&owner);

        // A single-block overrun cannot publish a prefix or evict a valid neighbor.
        inner.take_asked();
        inner.next_body(|body| stream::iter([Ok(body), Ok(Bytes::from_static(b"!"))]).boxed());
        assert!(block_on(remote.read(0..MIB, None)).is_err());
        assert_eq!(block_on(local.read(MIB..MIB + 1, None)).unwrap(), &[7][..]);
        assert_eq!(inner.take_asked(), [bounded(0..MIB)]);
        AtRestCheck::verify(&owner);
    });
}

#[test]
fn short_range_keeps_the_complete_prefix_and_refetches_only_the_tail() {
    TestSchedule::once(|| {
        let (_dir, store, inner) = t4_caching();
        let path = Path::from("short-prefix");
        let data = Bytes::from(vec![5; 2 * MIB as usize]);
        put(&inner.store, &path, &data);
        let file = block_on(store.open(&path)).unwrap();
        inner.next_body(|body| stream::iter([Ok(body.slice(..body.len() - 1))]).boxed());
        assert!(block_on(file.read(0..2 * MIB, None)).is_err());
        AtRestCheck::verify(&store);
        inner.take_asked();
        assert!(block_on(file.read(0..2 * MIB, None)).unwrap() == data);
        assert_eq!(inner.take_asked(), [bounded(MIB..2 * MIB)]);
    });
}

#[test]
fn rejected_forwarded_head_retires_only_current_evidence() {
    TestSchedule::once(|| {
        let (_dir, store, inner) = t4_caching();
        let path = Path::from("conditional-head");
        put(&inner.store, &path, &Bytes::from_static(b"current"));
        let tag = block_on(store.head(&path)).unwrap().e_tag.unwrap();
        inner.on_get(|origin, path, options| {
            Box::pin(async move {
                let mut answer = origin.get_opts(path, options).await?;
                answer.meta.e_tag = None;
                Ok(answer)
            })
        });
        for version in [Some("old"), None] {
            let options = GetOptions::new()
                .with_head(true)
                .with_version(version)
                .with_if_match(Some(&tag));
            assert!(matches!(
                block_on(store.get_opts(&path, options)),
                Err(object_store::Error::Precondition { .. })
            ));
            assert_eq!(store.known_files_len(), usize::from(version.is_some()));
        }
    });
}

#[test]
fn untagged_spans_and_forwarded_responses_stop_at_the_first_invalid_piece() {
    TestSchedule::once(|| {
        let (_dir, store, inner) = t4_caching();
        let path = Path::from("untagged-spans");
        put(&inner.store, &path, &Bytes::from_static(b"data"));
        inner.on_get(|origin, path, options| {
            Box::pin(async move {
                let mut answer = origin.get_opts(path, options).await?;
                answer.meta.e_tag = None;
                Ok(answer)
            })
        });
        for forwarded in [false, true] {
            for empty in [false, true] {
                inner.next_body(move |body| {
                    let pieces = if empty {
                        vec![Bytes::new(); 65]
                    } else {
                        vec![body, Bytes::from_static(b"!")]
                    };
                    let after = Err(object_store::Error::NotFound {
                        path: "untagged-spans".into(),
                        source: "the reader polled past the invalid piece".into(),
                    });
                    stream::iter(pieces.into_iter().map(Ok).chain([after])).boxed()
                });
                let error = if forwarded {
                    let options = GetOptions::new().with_if_none_match(Some("other"));
                    let answer = block_on(store.get_opts(&path, options)).unwrap();
                    block_on(answer.bytes()).unwrap_err()
                } else {
                    block_on(store.get_ranges(&path, &[0..2, 2..4])).unwrap_err()
                };
                assert!(matches!(
                    error,
                    object_store::Error::Generic { store: "t4", .. }
                ));
            }
        }
    });
}

struct MergedOrigin {
    excess: Arc<ManualGate>,
}

#[async_trait]
impl RemoteStorage for MergedOrigin {
    async fn get(
        &self,
        _path: &str,
        _version: Option<&str>,
        range: Range<u64>,
    ) -> crate::cache::RemoteResult<crate::cache::RemoteByteStream> {
        if range == (2 * MIB..4 * MIB) {
            return pending().await;
        }
        if range == (0..2 * MIB) {
            let gate = Arc::clone(&self.excess);
            let piece = Bytes::from(vec![9; MIB as usize]);
            return Ok(stream::iter([Ok(piece.clone()), Ok(piece)])
                .chain(stream::once(async move {
                    gate.wait().await;
                    Ok(Bytes::from_static(b"!"))
                }))
                .boxed());
        }
        assert_eq!(range, 0..MIB);
        Ok(stream::iter([Ok(Bytes::from(vec![7; MIB as usize]))]).boxed())
    }
}

#[test]
fn oversized_merged_remote_get_retires_the_joined_prefix() {
    TestSchedule::once(|| {
        for settle_before_excess in [false, true] {
            let excess = Arc::new(ManualGate::default());
            let cache = RemoteCache::builder(Arc::new(MergedOrigin {
                excess: Arc::clone(&excess),
            }))
            .with_memory_capacity(6 * MIB)
            .with_network_rate(2 * MIB, Duration::from_secs(1))
            .with_waiting_gets_merged(2 * MIB)
            .build()
            .unwrap();
            let file = cache.open("merged", None, 4 * MIB);
            // Hold the full network allowance until both adjacent reads queue.
            let mut blocker = Box::pin(file.read(2 * MIB..4 * MIB, None));
            let mut low = Box::pin(file.read(0..1, None));
            let mut high = Box::pin(file.read(MIB..MIB + 1, None));
            assert!(blocker.as_mut().now_or_never().is_none());
            assert!(low.as_mut().now_or_never().is_none());
            assert!(high.as_mut().now_or_never().is_none());
            drop(blocker);
            assert!(high.as_mut().now_or_never().is_none());
            if settle_before_excess {
                assert_eq!(block_on(&mut low).unwrap(), &[9][..]);
            }
            excess.open();
            assert!(block_on(high).is_err());
            if !settle_before_excess {
                drop(block_on(low));
            }
            assert_eq!(block_on(file.read(0..1, None)).unwrap(), &[7][..]);
        }
    });
}
