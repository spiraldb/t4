use super::*;

#[test]
fn a_hit_asks_the_store_nothing() {
    crate::io::test_schedule::TestSchedule::check(|| {
        let (_dir, store, inner) = t4_caching();
        let path = Path::from("a");
        let data = file_bytes(2 * MIB, 0);
        put(inner.as_ref(), &path, &data);

        get_range(&store, &path, 10..MIB + 10);
        assert_eq!(inner.take_asked(), [Asked::Head, bounded(0..2 * MIB)]);
        let bytes = get_range(&store, &path, 5..2 * MIB - 5);
        assert_eq!(bytes, data.slice(5..2 * MIB as usize - 5));
        assert_eq!(inner.take_asked(), Vec::<Asked>::new());
    });
}

#[test]
fn a_read_fetches_only_the_blocks_the_cache_lacks() {
    crate::io::test_schedule::TestSchedule::check(|| {
        let (_dir, store, inner) = t4_caching();
        let path = Path::from("a");
        let size = 3 * MIB + MIB / 2;
        let data = file_bytes(size, 0);
        put(inner.as_ref(), &path, &data);

        get_range(&store, &path, MIB + 1..MIB + 2);
        inner.take_asked();
        let bytes = get_range(&store, &path, 0..size);
        assert_eq!(bytes, data);
        let mut asked = inner.take_asked();
        asked.sort_by_key(|asked| format!("{asked:?}"));
        assert_eq!(asked, [bounded(0..MIB), bounded(2 * MIB..size)]);
    });
}

#[test]
fn ranges_read_through_the_cache() {
    crate::io::test_schedule::TestSchedule::check(|| {
        let (_dir, store, inner) = t4_caching();
        let path = Path::from("a");
        let data = file_bytes(3 * MIB, 0);
        put(inner.as_ref(), &path, &data);

        let ranges = [0..10, 2 * MIB..2 * MIB + 10, MIB + 5..MIB + 6];
        let read = block_on(store.get_ranges(&path, &ranges)).unwrap();
        for (range, bytes) in ranges.iter().zip(read) {
            assert_eq!(bytes, data.slice(range.start as usize..range.end as usize));
        }
        inner.take_asked();
        block_on(store.get_ranges(&path, &ranges)).unwrap();
        assert_eq!(inner.take_asked(), Vec::<Asked>::new());
    });
}

/// Each is near a range that reads, so that the two are merged.
#[test]
fn an_invalid_range_among_others_fails() {
    crate::io::test_schedule::TestSchedule::check(|| {
        let (_dir, store, inner) = t4_caching();
        let path = Path::from("a");
        put(inner.as_ref(), &path, &file_bytes(1000, 0));

        #[allow(clippy::reversed_empty_ranges)]
        for invalid in [1000..1010, 1001..1010, 5..5, 1001..1001, 20..10, 8..2] {
            let read = block_on(store.get_ranges(&path, &[0..10, invalid.clone()]));
            assert!(
                matches!(read, Err(object_store::Error::Generic { .. })),
                "{invalid:?}: {read:?}"
            );
        }
        let clamped = block_on(store.get_ranges(&path, &[0..10, 990..1010])).unwrap();
        assert_eq!(clamped[1], file_bytes(1000, 0).slice(990..));
    });
}

/// The cache knows the longer file's size until a remote read catches the change.
#[test]
fn a_range_past_the_end_of_a_file_cut_short_behind_the_cache_fails() {
    crate::io::test_schedule::TestSchedule::check(|| {
        let (_dir, store, inner) = t4_caching();
        let path = Path::from("a");
        put(inner.as_ref(), &path, &file_bytes(1000, 0));
        block_on(store.head(&path)).unwrap();
        put(inner.as_ref(), &path, &file_bytes(500, 1));

        let error = block_on(store.get_ranges(&path, &[0..10, 600..610])).unwrap_err();
        let past_the_end = "starting at 600, but object was only 500 bytes long";
        assert!(error.to_string().contains(past_the_end), "{error}");
    });
}

/// A hit asks the store nothing, so the old file reads on until a remote read catches it.
#[test]
fn a_file_changed_behind_the_cache_is_caught_by_a_remote_read() {
    crate::io::test_schedule::TestSchedule::check(|| {
        let (_dir, store, inner) = t4_caching();
        let path = Path::from("a");
        let old = file_bytes(2 * MIB, 0);
        put(inner.as_ref(), &path, &old);
        get_range(&store, &path, 0..10);

        let new = file_bytes(2 * MIB, 1);
        put(inner.as_ref(), &path, &new);
        assert_eq!(get_range(&store, &path, 0..10), old.slice(0..10), "a hit");
        // Block 1 is remote: its fetch, on the old e_tag, finds the new file.
        let bytes = get_range(&store, &path, MIB..MIB + 10);
        assert_eq!(bytes, new.slice(MIB as usize..MIB as usize + 10));
        assert_eq!(get_range(&store, &path, 0..10), new.slice(0..10));
        inner.take_asked();
        assert_eq!(get_range(&store, &path, 0..10), new.slice(0..10));
        assert_eq!(inner.take_asked(), Vec::<Asked>::new());
    });
}

#[test]
fn overlapping_reads_of_a_block_send_one_get() {
    crate::io::test_schedule::TestSchedule::check(|| {
        let (_dir, store, inner) = t4_caching();
        let path = Path::from("a");
        let data = file_bytes(2 * MIB, 0);
        put(inner.as_ref(), &path, &data);
        block_on(store.head(&path)).unwrap();
        inner.take_asked();

        inner.answer_gets_late(true);
        let (first, second) = block_on(join(
            store.get_range(&path, 0..10),
            store.get_range(&path, 5..MIB),
        ));
        assert_eq!(first.unwrap(), data.slice(0..10));
        assert_eq!(second.unwrap(), data.slice(5..MIB as usize));
        assert_eq!(inner.take_asked(), [bounded(0..MIB)]);
    });
}

#[test]
fn overlapping_reads_of_a_discarded_block_send_one_get() {
    fn check(store: &T4Caching, inner: &CountingStore, data: &Bytes) {
        let path = Path::from("a");
        block_on(store.head(&path)).unwrap();
        inner.take_asked();

        // The second reader joins after the first piece and needs bytes from both.
        inner.next_body(|mut body| {
            let first = body.split_to(8193);
            stream::iter([Ok(first)])
                .chain(stream::once(async move {
                    yield_now().await;
                    Ok(body)
                }))
                .boxed()
        });
        let (first, second) = block_on(join(store.get_range(&path, 0..10), async {
            // Cancel one waiter while the other still needs the whole response.
            assert!(store.get_range(&path, 0..50).now_or_never().is_none());
            store.get_range(&path, 5..MIB).await
        }));
        assert_eq!(first.unwrap(), data.slice(0..10));
        assert_eq!(second.unwrap(), data.slice(5..MIB as usize));
        assert_eq!(inner.take_asked(), [bounded(0..MIB)]);
        let next = block_on(store.get_range(&path, 0..MIB)).unwrap();
        assert_eq!(next, data.slice(0..MIB as usize));
        assert_eq!(inner.take_asked(), [bounded(0..MIB)], "nothing cached");
    }

    crate::io::test_schedule::TestSchedule::check(|| {
        let reads = ScriptedReads::new(|read| FetchRuns::default().plan(read));
        let (_dir, store, inner, _, data) = planned_by(&reads, Admit::Discard);
        let memory_only = T4Caching::builder(inner.clone())
            .with_memory_capacity(MIB)
            .with_placement_policy(|sizes| FixedPlacementPolicy::new(sizes, Admit::Disk))
            .build()
            .unwrap();
        check(&store, &inner, &data);
        check(&memory_only, &inner, &data);
    });
}

#[test]
fn a_file_deleted_behind_the_cache_is_forgotten_on_remote_read() {
    crate::io::test_schedule::TestSchedule::check(|| {
        let (_dir, store, inner) = t4_caching();
        let path = Path::from("a");
        let old = file_bytes(2 * MIB, 0);
        put(inner.as_ref(), &path, &old);
        assert_eq!(get_range(&store, &path, 0..10), old.slice(0..10));

        block_on(inner.delete(&path)).unwrap();
        assert!(matches!(
            block_on(store.get_range(&path, MIB..MIB + 10)),
            Err(object_store::Error::NotFound { .. })
        ));
        assert!(matches!(
            block_on(store.head(&path)),
            Err(object_store::Error::NotFound { .. })
        ));
        assert!(matches!(
            block_on(store.get_range(&path, 0..10)),
            Err(object_store::Error::NotFound { .. })
        ));
    });
}

#[test]
fn a_transient_get_error_does_not_hide_not_found_invalidation() {
    crate::io::test_schedule::TestSchedule::check(|| {
        let reads = ScriptedReads::one_per_block();
        let transient = || object_store::Error::Generic {
            store: "test",
            source: "transient".into(),
        };
        let (_dir, store, inner, _, _) = planned_by(&reads, Admit::Memory);
        let path = Path::from("a");
        block_on(store.head(&path)).unwrap();

        block_on(inner.delete(&path)).unwrap();
        inner.script_get_errors([Some(transient())]);
        assert!(matches!(
            block_on(store.get_range(&path, 0..2 * MIB)),
            Err(object_store::Error::Generic { .. })
        ));
        assert!(matches!(
            block_on(store.head(&path)),
            Err(object_store::Error::NotFound { .. })
        ));

        let new = file_bytes(2 * MIB, 1);
        put(inner.as_ref(), &path, &file_bytes(2 * MIB, 0));
        block_on(store.head(&path)).unwrap();
        put(inner.as_ref(), &path, &new);
        inner.script_get_errors([Some(transient()), None]);
        assert!(matches!(
            block_on(store.get_range(&path, 0..2 * MIB)),
            Err(object_store::Error::Generic { .. })
        ));
        assert_eq!(
            block_on(store.head(&path)).unwrap(),
            block_on(inner.head(&path)).unwrap(),
            "the sibling GET's invalidation outlives the read's error"
        );
    });
}

/// A GET that finds the file gone or changed forgets it immediately and aborts any stalled
/// sibling GET instead of waiting for the stalled body to finish.
#[test]
fn a_read_given_up_forgets_a_file_a_sibling_get_found_missing() {
    crate::io::test_schedule::TestSchedule::check(|| {
        for missing in [
            object_store::Error::NotFound {
                path: "a".to_owned(),
                source: "deleted".into(),
            },
            object_store::Error::Precondition {
                path: "a".to_owned(),
                source: "overwritten".into(),
            },
        ] {
            let reads = ScriptedReads::one_per_block();
            let (_dir, store, inner, _, _) = planned_by(&reads, Admit::Memory);
            let path = Path::from("a");
            let handle = block_on(store.open(&path)).unwrap();
            inner.take_asked();
            inner.stall_next_body((MIB / 4) as usize);
            inner.script_get_errors([None, Some(missing)]);

            let mut read = Box::pin(handle.read(0..2 * MIB, None));
            let mut context = std::task::Context::from_waker(std::task::Waker::noop());
            let mut aborted = false;
            wait_until(
                || {
                    if let Poll::Ready(res) = read.as_mut().poll(&mut context) {
                        assert!(res.is_err());
                        aborted = true;
                    }
                    aborted
                },
                "failing sibling GET aborts the stalled GET and fails the pinned read",
            );
            assert!(inner.stalled.load(Ordering::Relaxed));
            drop(read);

            assert_eq!(
                inner.take_asked(),
                [bounded(0..MIB), bounded(MIB..2 * MIB)],
                "both GETs went out before the stalled sibling was aborted"
            );
            block_on(store.head(&path)).unwrap();
            assert_eq!(inner.take_asked(), [Asked::Head]);
        }

        // On an unpinned `get_range`, sibling `Precondition` aborts the stalled GET immediately
        // and falls back to an unconditional `forward` GET without hanging on the stalled body.
        let reads = ScriptedReads::one_per_block();
        let (_dir, store, inner, _, _) = planned_by(&reads, Admit::Memory);
        let path = Path::from("a");
        block_on(store.head(&path)).unwrap();
        inner.take_asked();
        inner.stall_next_body((MIB / 4) as usize);
        inner.script_get_errors([
            None,
            Some(object_store::Error::Precondition {
                path: "a".to_owned(),
                source: "overwritten".into(),
            }),
        ]);

        let bytes = block_on(store.get_range(&path, 0..2 * MIB)).unwrap();
        assert_eq!(bytes.len() as u64, 2 * MIB);
        assert!(inner.stalled.load(Ordering::Relaxed));
        assert_eq!(
            inner.take_asked(),
            [bounded(0..MIB), bounded(MIB..2 * MIB), bounded(0..2 * MIB)],
        );
    });
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum WriteThrough {
    Put,
    Multipart,
    Copy,
    Rename,
    Delete,
}

impl WriteThrough {
    const ALL: [Self; 5] = [
        Self::Put,
        Self::Multipart,
        Self::Copy,
        Self::Rename,
        Self::Delete,
    ];

    async fn run(
        self,
        store: &T4Caching,
        from: &Path,
        to: &Path,
        bytes: &Bytes,
    ) -> object_store::Result<()> {
        match self {
            Self::Put => store.put(to, bytes.clone().into()).await.map(drop),
            Self::Multipart => {
                let mut upload = store.put_multipart(to).await?;
                upload.put_part(bytes.clone().into()).await?;
                upload.complete().await.map(drop)
            }
            Self::Copy => store.copy(from, to).await,
            Self::Rename => store.rename(from, to).await,
            Self::Delete => store.delete(to).await,
        }
    }
}

#[test]
fn a_write_given_up_on_after_it_lands_is_read_back() {
    crate::io::test_schedule::TestSchedule::check(|| {
        let stale: Vec<_> = WriteThrough::ALL
            .into_iter()
            .filter(|&write| {
                let (_dir, store, inner) = t4_caching();
                let (from, to) = (Path::from("from"), Path::from("to"));
                put(inner.as_ref(), &from, &file_bytes(MIB, 1));
                put(inner.as_ref(), &to, &file_bytes(MIB, 2));
                get_range(&store, &to, 0..MIB);

                inner.ack_writes_late(true);
                let bytes = file_bytes(MIB, 3);
                let written = write.run(&store, &from, &to, &bytes);
                assert!(written.now_or_never().is_none(), "{write:?} given up on");
                inner.ack_writes_late(false);

                let in_store = block_on(async { inner.get(&to).await?.bytes().await });
                let read = block_on(async { store.get(&to).await?.bytes().await });
                in_store.ok() != read.ok()
            })
            .collect();
        assert_eq!(stale, [], "these writes left the old file to be read");
    });
}

#[test]
fn conditional_reads_go_to_the_store() {
    crate::io::test_schedule::TestSchedule::check(|| {
        let (_dir, store, inner) = t4_caching();
        let path = Path::from("a");
        let data = file_bytes(MIB, 0);
        put(inner.as_ref(), &path, &data);
        let e_tag = block_on(store.head(&path)).unwrap().e_tag;
        get_range(&store, &path, 0..10);
        inner.take_asked();

        let unchanged = GetOptions {
            if_none_match: e_tag.clone(),
            ..GetOptions::default()
        };
        let error = block_on(store.get_opts(&path, unchanged)).unwrap_err();
        assert!(
            matches!(error, object_store::Error::NotModified { .. }),
            "{error}"
        );
        assert_eq!(inner.take_asked(), [Asked::Get(None)]);

        // `If-Match` on the e_tag the cache holds: a hit.
        let matching = GetOptions {
            if_match: e_tag,
            range: Some(GetRange::Bounded(0..10)),
            ..GetOptions::default()
        };
        let bytes =
            block_on(async { store.get_opts(&path, matching).await?.bytes().await }).unwrap();
        assert_eq!(bytes, data.slice(0..10));
        assert_eq!(inner.take_asked(), Vec::<Asked>::new());
    });
}

#[test]
fn conditional_and_ranged_head_goes_to_the_store() {
    crate::io::test_schedule::TestSchedule::check(|| {
        let (_dir, store, inner) = t4_caching();
        let path = Path::from("a");
        let data = file_bytes(MIB, 0);
        put(inner.as_ref(), &path, &data);
        let meta = block_on(inner.head(&path)).unwrap();
        inner.take_asked();

        for warm in [false, true] {
            if warm {
                get_range(&store, &path, 0..10);
                inner.take_asked();
            }

            let mismatched = GetOptions {
                head: true,
                if_match: Some("wrong".into()),
                ..GetOptions::default()
            };
            let error = block_on(store.get_opts(&path, mismatched)).unwrap_err();
            assert!(
                matches!(error, object_store::Error::Precondition { .. }),
                "warm={warm}: {error}"
            );
            assert_eq!(inner.take_asked(), [Asked::Head]);

            for if_match in [meta.e_tag.clone(), Some("*".into())] {
                let options = GetOptions {
                    head: true,
                    if_match,
                    ..GetOptions::default()
                };
                let expected = block_on(inner.get_opts(&path, options.clone())).unwrap();
                inner.take_asked();

                let result = block_on(store.get_opts(&path, options)).unwrap();
                assert_eq!(result.meta, expected.meta);
                assert_eq!(result.range, expected.range);
                assert_eq!(inner.take_asked(), [Asked::Head]);
            }

            let in_bounds = GetOptions {
                head: true,
                range: Some(GetRange::Bounded(10..20)),
                ..GetOptions::default()
            };
            let result = block_on(store.get_opts(&path, in_bounds)).unwrap();
            assert_eq!(result.meta, meta);
            assert_eq!(result.range, 10..20);
            assert_eq!(inner.take_asked(), [Asked::Head]);

            let out_of_bounds = GetOptions {
                head: true,
                range: Some(GetRange::Bounded(
                    (data.len() as u64 + 1)..(data.len() as u64 + 10),
                )),
                ..GetOptions::default()
            };
            let expected = block_on(inner.get_opts(&path, out_of_bounds.clone())).unwrap_err();
            inner.take_asked();

            let error = block_on(store.get_opts(&path, out_of_bounds)).unwrap_err();
            assert_eq!(
                std::mem::discriminant(&error),
                std::mem::discriminant(&expected),
                "warm={warm}: {error}"
            );
            assert_eq!(inner.take_asked(), [Asked::Head]);
        }

        let head = GetOptions {
            head: true,
            ..GetOptions::default()
        };
        let plain = block_on(store.get_opts(&path, head)).unwrap();
        assert_eq!(plain.meta, meta);
        assert_eq!(plain.range, 0..meta.size);
        let body = block_on(plain.into_stream().try_collect::<Vec<_>>()).unwrap();
        assert!(body.iter().all(Bytes::is_empty), "a HEAD has no body");
        assert_eq!(inner.take_asked(), Vec::<Asked>::new());
    });
}

#[test]
fn a_listed_file_is_read_without_a_head() {
    crate::io::test_schedule::TestSchedule::check(|| {
        let (_dir, store, inner) = t4_caching();
        let data = file_bytes(2 * MIB, 0);
        for name in ["x/1", "x/2", "y/3"] {
            put(inner.as_ref(), &Path::from(name), &data);
        }
        block_on(store.list(Some(&Path::from("x"))).try_collect::<Vec<_>>()).unwrap();
        block_on(store.list_with_delimiter(Some(&Path::from("y")))).unwrap();
        for name in ["x/1", "x/2", "y/3"] {
            let bytes = get_range(&store, &Path::from(name), 10..20);
            assert_eq!(bytes, data.slice(10..20));
            assert_eq!(inner.take_asked(), [bounded(0..MIB)], "{name}");
        }
    });
}

#[test]
fn a_delayed_list_does_not_resurrect_overwritten_or_deleted_metadata() {
    crate::io::test_schedule::TestSchedule::check(|| {
        let (_dir, store, inner) = t4_caching();
        let (a, b) = (Path::from("a"), Path::from("b"));
        put(inner.as_ref(), &a, &file_bytes(MIB, 0));
        put(inner.as_ref(), &b, &file_bytes(MIB, 1));
        get_range(&store, &a, 0..10);
        get_range(&store, &b, 0..10);

        let stale_list = store.list(None);
        let new_a = file_bytes(MIB + 7, 2);
        put(&store, &a, &new_a);
        block_on(stale_list.try_collect::<Vec<_>>()).unwrap();
        assert_eq!(get_range(&store, &a, 0..MIB + 7), new_a);

        let stale_offset = store.list_with_offset(None, &a);
        let new_b = file_bytes(MIB + 9, 3);
        put(&store, &b, &new_b);
        block_on(stale_offset.try_collect::<Vec<_>>()).unwrap();
        assert_eq!(get_range(&store, &b, 0..MIB + 9), new_b);

        let stale_before_delete = store.list(None);
        let to_delete = stream::iter([Ok(a.clone())]).boxed();
        block_on(store.delete_stream(to_delete).try_collect::<Vec<_>>()).unwrap();
        block_on(stale_before_delete.try_collect::<Vec<_>>()).unwrap();
        assert!(matches!(
            block_on(store.head(&a)),
            Err(object_store::Error::NotFound { .. })
        ));
        assert!(matches!(
            block_on(store.get_range(&a, 0..10)),
            Err(object_store::Error::NotFound { .. })
        ));
    });
}

#[test]
fn stale_head_and_delimiter_list_do_not_resurrect_after_put() {
    crate::io::test_schedule::TestSchedule::check(|| {
        for via_head in [true, false] {
            let (_dir, store, inner) = t4_caching();
            let path = Path::from("a");
            let new = file_bytes(MIB + 5, 1);
            put(inner.as_ref(), &path, &file_bytes(MIB, 0));

            let (captured, release) = inner.gate_next_meta();
            let (observer, observe_path) = (store.clone(), path.clone());
            let reader = thread::spawn(move || {
                if via_head {
                    let _ = block_on(observer.head(&observe_path)).unwrap();
                } else {
                    block_on(observer.list_with_delimiter(None)).unwrap();
                }
            });

            captured.recv().unwrap();
            put(&store, &path, &new);
            drop(release);
            reader.join().unwrap();

            assert_eq!(
                block_on(store.head(&path)).unwrap(),
                block_on(inner.head(&path)).unwrap()
            );
            assert_eq!(get_range(&store, &path, 0..MIB + 5), new);
        }
    });
}

#[test]
fn large_get_fetches_only_the_next_window_until_eof_drop_or_overwrite() {
    crate::io::test_schedule::TestSchedule::once(|| {
        const WINDOW: u64 = 32 * MIB;
        let path = Path::from("windows");
        let attributes = object_store::Attributes::from_iter([(
            object_store::Attribute::ContentType,
            "text/plain",
        )]);
        // Distinct bytes identify each window without a per-byte generator.
        let mut data = vec![7; (2 * WINDOW + 1) as usize];
        data[WINDOW as usize..].fill(8);
        data[2 * WINDOW as usize] = 9;
        let data = Bytes::from(data);
        for (size, overwrite) in [
            (WINDOW - 1, false),
            (WINDOW, false),
            (WINDOW + 1, false),
            (2 * WINDOW + 1, false),
            (2 * WINDOW + 1, true),
        ] {
            let inner = Arc::new(CountingStore::default());
            // One GET per contiguous run exposes each window directly.
            let store = T4Caching::builder(inner.clone())
                .with_memory_capacity(WINDOW + MIB)
                .with_read_policy(ScriptedReads::new(|read| {
                    ReadPlan::new(read.remote_runs().map(PlannedGet::once).collect())
                }))
                .build()
                .unwrap();
            let options = PutOptions {
                attributes: attributes.clone(),
                ..Default::default()
            };
            let bytes = data.slice(..size as usize);
            block_on(inner.put_opts(&path, bytes.clone().into(), options)).unwrap();
            // LIST supplies an ETag but omits the attributes.
            let meta = block_on(store.list(None).try_next()).unwrap().unwrap();
            let options = GetOptions {
                if_match: overwrite.then(|| meta.e_tag.clone().unwrap()),
                ..Default::default()
            };
            let result = block_on(store.get_opts(&path, options)).unwrap();
            assert_eq!(result.range, 0..size);
            assert_eq!(result.attributes, attributes);
            assert_eq!(result.meta, meta);
            if size <= WINDOW {
                // The eager GET supplies the attributes along with the body.
                assert_eq!(inner.take_asked(), [bounded(0..size)]);
                assert_eq!(block_on(result.bytes()).unwrap(), bytes);
                continue;
            }
            assert_eq!(inner.take_asked(), [Asked::Head]);
            let mut body = result.into_stream();
            let first = bytes.slice(..WINDOW as usize);
            assert_eq!(block_on(body.try_next()).unwrap().unwrap(), first);
            assert_eq!(inner.take_asked(), [bounded(0..WINDOW)]);
            if overwrite {
                put(inner.as_ref(), &path, &Bytes::from_static(b"changed"));
                assert!(matches!(
                    block_on(body.try_next()),
                    Err(object_store::Error::Precondition { .. })
                ));
                assert_eq!(inner.take_asked(), [bounded(WINDOW..2 * WINDOW)]);
                assert!(block_on(body.next()).is_none());
                continue;
            }
            if size > 2 * WINDOW {
                drop(body);
                assert_eq!(get_range(&store, &path, 0..WINDOW), first);
                assert!(inner.take_asked().is_empty());
                body = block_on(store.get(&path)).unwrap().into_stream();
                assert_eq!(block_on(body.try_next()).unwrap().unwrap(), first);
                assert!(inner.take_asked().is_empty());
            }
            for start in (WINDOW..size).step_by(WINDOW as usize) {
                let end = (start + WINDOW).min(size);
                assert_eq!(
                    block_on(body.try_next()).unwrap().unwrap(),
                    bytes.slice(start as usize..end as usize)
                );
                assert_eq!(inner.take_asked(), [bounded(start..end)]);
            }
            assert!(block_on(body.next()).is_none());
            assert!(inner.take_asked().is_empty());
        }
    });
}
