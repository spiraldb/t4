use super::*;

#[cfg(feature = "shuttle")]
#[test]
fn only_a_wire_reply_confirms_retirements_even_if_the_owner_refuses_the_read() {
    crate::io::test_schedule::TestSchedule::once(|| {
        let dir = TestDirectory::new();
        let inner = Arc::new(InMemory::new());
        let owner = shared(&inner, &dir).build().unwrap();
        let client = shared(&inner, &dir).build().unwrap();
        let store = client.cache_store();
        let policy = FetchRuns::default();
        store.forget_path(b"old", crate::cache::storage::PathRetirement::All);
        let before = socket_bytes(&client).0;
        let long = vec![0; PathTable::MAX_PATH_LEN + 1];
        assert_eq!(block_on(store.known_size(&long)), None);
        for (path, size) in [(&long[..], 1), (&b"x"[..], MOST_READ_BYTES + 1)] {
            assert!(
                block_on(store.start_read(path, "v", size, 0..size, None, &policy))
                    .unwrap()
                    .is_none()
            );
        }
        assert_eq!(socket_bytes(&client).0, before);
        assert_eq!(store.unconfirmed_retirements(), 1);

        // Fill the owner's provisional versions for one path. The client still admits the read.
        let owned = owner.cache_store();
        let cache = owned.local_cache().unwrap();
        let versions: Vec<_> = (0..64)
            .map(|i| {
                cache
                    .resolve_provisional(b"x", Some(&format!("e{i}")), 1)
                    .unwrap()
                    .1
                    .unwrap()
            })
            .collect();
        assert!(
            block_on(store.start_read(b"x", "overflow", 1, 0..1, None, &policy))
                .unwrap()
                .is_none()
        );
        assert!(socket_bytes(&client).0 > before);
        assert_eq!(store.unconfirmed_retirements(), 0);
        drop(versions);
    });
}

#[test]
fn forget_path_and_forget_all_paths_retire_owner_paths_in_wire_order_and_validate_bounds() {
    crate::io::test_schedule::TestSchedule::check(|| {
        use super::protocol::OwnedPathRetirement;

        let dir = TestDirectory::new();
        let inner = Arc::new(InMemory::new());
        let (_a_bytes, a_meta) = put_file(&inner, &Path::from("a"), MIB);
        let (_b_bytes, b_meta) = put_file(&inner, &Path::from("b"), 2 * MIB);
        let owner = shared(&inner, &dir).build().unwrap();
        assert_eq!(read_listed(&owner, &a_meta, 0..64).unwrap().len(), 64);
        assert_eq!(read_listed(&owner, &b_meta, 0..64).unwrap().len(), 64);

        let mut client = RawClient::admitted(&dir);
        let a_tag = a_meta.e_tag.clone().unwrap();

        // Non-matching scopes preserve `"a"`.
        for non_matching in [
            OwnedPathRetirement::OnlyETag("other".into()),
            OwnedPathRetirement::ExceptETag(a_tag.clone().into()),
            OwnedPathRetirement::ExceptVersion {
                e_tag: a_tag.clone().into(),
                size: MIB,
            },
        ] {
            client.send(&ClientFrame::ForgetPath {
                path: Box::from(&b"a"[..]),
                scope: non_matching,
            });
            client.send(&ClientFrame::KnownSize {
                call: 1,
                path: Bytes::from_static(b"a"),
            });
            assert_eq!(
                client.answer(),
                OwnerFrame::KnownSize {
                    call: 1,
                    size: Some(MIB),
                }
            );
        }

        // Matching `OnlyETag` retires `"a"` ahead of a pipelined `KnownSize` in wire order.
        client.send(&ClientFrame::ForgetPath {
            path: Box::from(&b"a"[..]),
            scope: OwnedPathRetirement::OnlyETag(a_tag.into()),
        });
        client.send(&ClientFrame::KnownSize {
            call: 2,
            path: Bytes::from_static(b"a"),
        });
        assert_eq!(
            client.answer(),
            OwnerFrame::KnownSize {
                call: 2,
                size: None,
            }
        );

        // `[StartRead(provisional c), ForgetPath(c, All), KnownSize(c)]` in one batch retires
        // the provisional read staged by the preceding StartRead so its commit cannot publish `c`.
        let (c_bytes, c_meta) = put_file(&inner, &Path::from("c"), 4096);
        let batch = [
            start_read(9, &c_meta, 0..4096).encode(),
            ClientFrame::ForgetPath {
                path: Box::from(&b"c"[..]),
                scope: OwnedPathRetirement::All,
            }
            .encode(),
            ClientFrame::KnownSize {
                call: 3,
                path: Bytes::from_static(b"c"),
            }
            .encode(),
        ]
        .concat();
        client.socket.send(&batch).unwrap();
        let first = client.answer();
        let second = client.answer();
        assert!(
            matches!(first, OwnerFrame::Started { call: 900, .. })
                || matches!(second, OwnerFrame::Started { call: 900, .. })
        );
        assert!([first, second].contains(&OwnerFrame::KnownSize {
            call: 3,
            size: None
        }));
        client.send(&ClientFrame::TakeGets {
            call: 901,
            read: 9,
            plan: ReadPlan::new(vec![PlannedGet::once(0..1)]),
        });
        assert!(matches!(
            client.answer(),
            OwnerFrame::Next { call: 901, .. }
        ));
        client.send(&ClientFrame::Land {
            read: 9,
            fetch: 0,
            bytes: c_bytes,
        });
        client.send(&ClientFrame::Commit {
            call: 902,
            read: 9,
            fetch: 0,
        });
        client.send(&ClientFrame::Finish { call: 903, read: 9 });
        let _ = client.answer();
        let _ = client.answer();
        client.send(&ClientFrame::EndRead { read: 9 });
        assert_eq!(client.answer(), OwnerFrame::Ended { read: 9 });
        client.send(&ClientFrame::KnownSize {
            call: 4,
            path: Bytes::from_static(b"c"),
        });
        assert_eq!(
            client.answer(),
            OwnerFrame::KnownSize {
                call: 4,
                size: None,
            },
            "ForgetPath after StartRead must prevent provisional commit from publishing c"
        );

        // `ForgetAllPaths` clears `"b"` as well.
        client.send(&ClientFrame::ForgetAllPaths);
        client.send(&ClientFrame::KnownSize {
            call: 5,
            path: Bytes::from_static(b"b"),
        });
        assert_eq!(
            client.answer(),
            OwnerFrame::KnownSize {
                call: 5,
                size: None,
            }
        );

        // Raw `ForgetPath` exceeding `PathTable::MAX_PATH_LEN` or `MAX_ETAG_LEN` closes session.
        client.send(&ClientFrame::ForgetPath {
            path: vec![b'x'; PathTable::MAX_PATH_LEN + 1].into_boxed_slice(),
            scope: OwnedPathRetirement::All,
        });
        assert!(client.closed());

        let mut bad_etag = RawClient::admitted(&dir);
        bad_etag.send(&ClientFrame::ForgetPath {
            path: Box::from(&b"a"[..]),
            scope: OwnedPathRetirement::OnlyETag("e".repeat(PathTable::MAX_ETAG_LEN + 1).into()),
        });
        assert!(bad_etag.closed());
    });
}
