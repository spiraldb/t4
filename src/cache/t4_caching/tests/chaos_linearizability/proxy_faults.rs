use super::*;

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
