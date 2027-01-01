use std::pin::pin;

use object_store::Attribute;
use object_store::Attributes;

use super::*;
use crate::io::sync::Barrier;
use crate::io::test_schedule::TestSchedule;

fn csv(encoding: &'static str) -> Attributes {
    Attributes::from_iter([
        (Attribute::ContentType, "text/csv"),
        (Attribute::ContentEncoding, encoding),
        (Attribute::Metadata("owner".into()), "tests"),
    ])
}

fn put_with(store: &dyn ObjectStore, path: &Path, data: &Bytes, attributes: Attributes) {
    block_on(store.put_opts(path, data.clone().into(), attributes.into())).unwrap();
}

fn read(store: &T4Caching, path: &Path, options: GetOptions) -> (Attributes, Bytes) {
    let answer = block_on(store.get_opts(path, options)).unwrap();
    let attributes = answer.attributes.clone();
    let bytes = block_on(answer.bytes()).unwrap();
    if let Some(cache) = store.cache_store().local_cache() {
        cache.wait_for_disk_writes();
    }
    (attributes, bytes)
}

/// Without the body: a HEAD has none to read.
fn attributes_of(store: &T4Caching, path: &Path, options: GetOptions) -> Attributes {
    block_on(store.get_opts(path, options)).unwrap().attributes
}

fn matching(meta: &ObjectMeta) -> GetOptions {
    GetOptions::new().with_if_match(meta.e_tag.clone())
}

fn list(store: &T4Caching) {
    block_on(store.list(None).try_collect::<Vec<_>>()).unwrap();
}

#[test]
fn reads_answer_the_stores_attributes_for_the_requests_they_sent_already() {
    TestSchedule::check(|| {
        let (_dir, store, inner) = t4_caching();
        let path = Path::from("a");
        let data = file_bytes(100, 1);
        put_with(inner.as_ref(), &path, &data, csv("gzip"));

        let unlisted = read(&store, &path, GetOptions::default());
        assert_eq!(unlisted, (csv("gzip"), data));
        assert_eq!(inner.take_asked(), [Asked::Head, bounded(0..100)]);

        let meta = block_on(store.head(&path)).unwrap();
        for options in [
            GetOptions::default(),
            GetOptions::new().with_range(Some(10..20)),
            GetOptions::new().with_head(true),
            matching(&meta),
        ] {
            assert_eq!(attributes_of(&store, &path, options), csv("gzip"));
        }
        assert_eq!(inner.take_asked(), [], "warm");
    });
}

#[test]
fn a_listed_files_get_tells_its_attributes_and_a_head_does_where_none_is_sent() {
    TestSchedule::check(|| {
        let (_dir, store, inner) = t4_caching();
        let (read_first, headed_first) = (Path::from("a"), Path::from("b"));
        let data = file_bytes(100, 1);
        for path in [&read_first, &headed_first] {
            put_with(inner.as_ref(), path, &data, csv("gzip"));
        }
        list(&store);

        for asked in [vec![bounded(0..100)], vec![]] {
            let (attributes, _) = read(&store, &read_first, GetOptions::default());
            assert_eq!(attributes, csv("gzip"));
            assert_eq!(inner.take_asked(), asked);
        }
        for asked in [vec![Asked::Head], vec![]] {
            let head = GetOptions::new().with_head(true);
            let attributes = attributes_of(&store, &headed_first, head);
            assert_eq!(attributes, csv("gzip"));
            assert_eq!(inner.take_asked(), asked);
        }
        list(&store);
        let (attributes, _) = read(&store, &read_first, GetOptions::default());
        assert_eq!(attributes, csv("gzip"));
        assert_eq!(inner.take_asked(), [], "a later listing forgets none");
    });
}

/// The disk tier keeps blocks, not attributes.
#[test]
fn after_a_restart_a_listed_file_costs_one_head_and_an_opened_one_nothing() {
    TestSchedule::check(|| {
        let dir = CacheDirectory::new();
        let inner = Arc::new(CountingStore::default());
        let build = || {
            dir.builder(&inner)
                .with_placement_policy(|sizes| FixedPlacementPolicy::new(sizes, Admit::Disk))
                .build()
                .unwrap()
        };
        let path = Path::from("a");
        let data = file_bytes(100, 1);
        put_with(inner.as_ref(), &path, &data, csv("gzip"));
        let meta = block_on(inner.head(&path)).unwrap();

        let store = build();
        store.open_listed(meta.clone());
        inner.take_asked();
        for asked in [vec![bounded(0..100)], vec![]] {
            let cold_then_warm = read(&store, &path, matching(&meta));
            assert_eq!(cold_then_warm, (csv("gzip"), data.clone()));
            assert_eq!(inner.take_asked(), asked);
        }
        drop(store);

        let store = build();
        store.open_listed(meta.clone());
        let opened = read(&store, &path, matching(&meta));
        assert_eq!(opened, (Attributes::default(), data.clone()));
        assert_eq!(inner.take_asked(), []);

        list(&store);
        let ranges = block_on(store.get_ranges(&path, &[0..10, 90..100])).unwrap();
        assert_eq!(ranges, [data.slice(0..10), data.slice(90..100)]);
        assert_eq!(inner.take_asked(), [], "bytes alone need no attributes");
        for asked in [vec![Asked::Head], vec![]] {
            let listed = read(&store, &path, GetOptions::default());
            assert_eq!(listed, (csv("gzip"), data.clone()));
            assert_eq!(inner.take_asked(), asked);
        }
    });
}

#[test]
fn a_write_through_the_cache_replaces_the_attributes() {
    TestSchedule::check(|| {
        let path = Path::from("a");
        let data = file_bytes(100, 1);
        for (write_through, asked) in [
            (0, vec![Asked::Head, bounded(0..100)]),
            (MIB, vec![Asked::Head]),
        ] {
            let dir = CacheDirectory::new();
            let inner = Arc::new(CountingStore::default());
            let store = dir
                .builder(&inner)
                .with_write_through_limit(write_through)
                .build()
                .unwrap();
            for encoding in ["gzip", "zstd"] {
                put_with(&store, &path, &data, csv(encoding));
                let written = read(&store, &path, GetOptions::default());
                assert_eq!(written, (csv(encoding), data.clone()));
                assert_eq!(inner.take_asked(), asked);
            }
        }
    });
}

/// The HEAD for a listed file's attributes finds another version: its attributes are not those of
/// the bytes cached.
#[test]
fn attributes_and_bytes_are_of_one_version_when_the_file_changed_behind_the_cache() {
    TestSchedule::check(|| {
        let path = Path::from("a");
        let (old, new) = (file_bytes(100, 1), file_bytes(100, 2));
        for if_match in [false, true] {
            let dir = CacheDirectory::new();
            let inner = Arc::new(CountingStore::default());
            let build = || {
                dir.builder(&inner)
                    .with_placement_policy(|sizes| FixedPlacementPolicy::new(sizes, Admit::Disk))
                    .build()
                    .unwrap()
            };
            put_with(inner.as_ref(), &path, &old, csv("gzip"));
            let meta = block_on(inner.head(&path)).unwrap();
            read(&build(), &path, GetOptions::default());

            let store = build();
            list(&store);
            put_with(inner.as_ref(), &path, &new, csv("zstd"));
            inner.take_asked();
            if if_match {
                let error = block_on(store.get_opts(&path, matching(&meta))).unwrap_err();
                assert!(matches!(error, object_store::Error::Precondition { .. }));
            } else {
                let changed = read(&store, &path, GetOptions::default());
                assert_eq!(changed, (csv("zstd"), new.clone()));
            }
            assert_eq!(inner.take_asked(), [Asked::Head, Asked::Get(None)]);
        }
    });
}

#[test]
fn a_head_of_a_listed_file_answers_with_the_version_the_store_holds_and_keeps_it() {
    TestSchedule::check(|| {
        let (_dir, store, inner) = t4_caching();
        let path = Path::from("a");
        put_with(inner.as_ref(), &path, &file_bytes(100, 1), csv("gzip"));
        list(&store);
        put_with(inner.as_ref(), &path, &file_bytes(100, 2), csv("zstd"));
        let stored = block_on(inner.head(&path)).unwrap();
        inner.take_asked();
        for asked in [vec![Asked::Head], vec![]] {
            let options = GetOptions::new().with_head(true);
            let head = block_on(store.get_opts(&path, options)).unwrap();
            assert_eq!((head.attributes, head.meta), (csv("zstd"), stored.clone()));
            assert_eq!(inner.take_asked(), asked);
        }
    });
}

/// What a GET told is its reader's, though the cache forgets it meanwhile.
#[test]
fn a_read_keeps_the_attributes_of_its_own_get() {
    TestSchedule::check(|| {
        let data = file_bytes(100, 1);
        let path = Path::from("a");
        for opened in [true, false] {
            for evicted in [true, false] {
                let dir = CacheDirectory::new();
                let inner = Arc::new(CountingStore::default());
                let store = dir
                    .builder(&inner)
                    .with_max_tracked_paths(1)
                    .build()
                    .unwrap();
                put_with(inner.as_ref(), &path, &data, csv("gzip"));
                let meta = block_on(inner.head(&path)).unwrap();
                let options = if opened {
                    store.open_listed(meta.clone());
                    matching(&meta)
                } else {
                    list(&store);
                    GetOptions::default()
                };
                let meanwhile = store.clone();
                let mut unrelated = meta.clone();
                unrelated.location = Path::from("b");
                inner.next_body(move |body| {
                    if evicted {
                        stream::once(async move {
                            meanwhile.open_listed(unrelated);
                            Ok(body)
                        })
                        .boxed()
                    } else {
                        let write = meanwhile
                            .put(&unrelated.location, PutPayload::new())
                            .now_or_never();
                        write.expect("written at once").unwrap();
                        stream::once(async move { Ok(body) }).boxed()
                    }
                });
                inner.take_asked();
                let case = format!("opened={opened}, evicted={evicted}");
                let answer = read(&store, &path, options.clone());
                assert_eq!(answer, (csv("gzip"), data.clone()), "{case}");
                assert_eq!(inner.take_asked(), [bounded(0..100)], "{case}");
                if evicted {
                    continue;
                }
                if opened {
                    store.open_listed(meta);
                }
                let again = read(&store, &path, options);
                assert_eq!(again, (csv("gzip"), data.clone()), "{case}");
                assert_eq!(inner.take_asked(), [], "{case}");
            }
        }
    });
}

#[test]
fn an_answer_sent_before_a_listing_does_not_take_the_place_of_a_newer_version_it_named() {
    TestSchedule::check(|| {
        let dir = CacheDirectory::new();
        let inner = Arc::new(CountingStore::default());
        let store = dir
            .builder(&inner)
            .with_max_tracked_paths(1)
            .build()
            .unwrap();
        let path = Path::from("a");
        let (old, new) = (file_bytes(100, 1), file_bytes(100, 2));
        put_with(inner.as_ref(), &path, &old, csv("gzip"));
        let opened = block_on(store.open(&path)).unwrap();
        let mut unrelated = opened.meta().clone();
        unrelated.location = Path::from("b");
        store.open_listed(unrelated);

        let (meanwhile, behind, changed) = (store.clone(), Arc::clone(&inner), new.clone());
        inner.next_body(move |body| {
            let change = async {
                let path = Path::from("a");
                let attributes = csv("zstd").into();
                behind.put_opts(&path, changed.into(), attributes).await?;
                meanwhile.list(None).try_collect::<Vec<_>>().await
            };
            change.now_or_never().expect("done at once").unwrap();
            stream::once(async move { Ok(body) }).boxed()
        });
        assert_eq!(block_on(opened.read(0..100, None)).unwrap(), old);
        let listed = read(&store, &path, GetOptions::default());
        assert_eq!(listed, (csv("zstd"), new));
    });
}

#[test]
fn metadata_probes_keep_the_request_extensions() {
    TestSchedule::check(|| {
        let (_dir, store, inner) = t4_caching();
        let cold = Path::from("cold");
        let listed = Path::from("listed");
        for path in [&cold, &listed] {
            put(inner.as_ref(), path, &file_bytes(32, 1));
        }
        let probes = Arc::new(Mutex::new(Vec::new()));
        let seen = Arc::clone(&probes);
        inner.on_get(move |origin, path, options| {
            if options.head {
                seen.lock()
                    .unwrap()
                    .push(options.extensions.get::<u32>().copied());
            }
            origin.get_opts(path, options)
        });
        let request = |id: u32| {
            let mut extensions = Extensions::new();
            extensions.insert(id);
            GetOptions::new().with_extensions(extensions)
        };
        read(&store, &cold, request(1));
        list(&store);
        attributes_of(&store, &listed, request(2).with_head(true));
        read(&store, &cold, request(3).with_range(Some(30..40)));
        assert_eq!(*probes.lock().unwrap(), [Some(1), Some(2), Some(3)]);
    });
}

#[test]
fn a_ready_head_does_not_register_the_callers_waker() {
    TestSchedule::check(|| {
        let (_dir, store, inner) = t4_caching();
        let path = Path::from("ready");
        put(inner.as_ref(), &path, &file_bytes(32, 1));
        let (counter, waker) = CountingWaker::new();
        let owners = Arc::strong_count(&counter);
        inner.on_get(move |origin, path, options| {
            assert!(options.head);
            assert_eq!(Arc::strong_count(&counter), owners);
            origin.get_opts(path, options)
        });
        let mut head = pin!(store.head(&path));
        let result = head.as_mut().poll(&mut Context::from_waker(&waker));
        assert!(matches!(result, Poll::Ready(Ok(meta)) if meta.size == 32));
        assert_eq!(inner.take_asked(), [Asked::Head]);
    });
}

#[test]
fn cold_reads_share_a_head_even_during_a_store_poll() {
    TestSchedule::check(|| {
        let (_dir, store, inner) = t4_caching();
        let path = Path::from("cold");
        let bytes = file_bytes(32, 1);
        put(inner.as_ref(), &path, &bytes);
        let (captured, release) = inner.gate_next_meta();
        let other = store.clone();
        let leader = thread::spawn(move || block_on(other.head(&Path::from("cold"))).unwrap());
        captured.recv().unwrap();
        let mut read = pin!(store.get_range(&path, 0..4));
        let mut head = pin!(store.head(&path));
        assert!(read.as_mut().now_or_never().is_none());
        assert!(head.as_mut().now_or_never().is_none());
        release.send(()).unwrap();
        let (data, meta) = block_on(join(read, head));
        assert_eq!(leader.join().unwrap(), meta.unwrap());
        assert_eq!(data.unwrap(), bytes.slice(..4));
        assert_eq!(inner.take_asked(), [Asked::Head, bounded(0..32)]);
    });
}

fn hold_head(inner: &CountingStore) -> Arc<ManualGate> {
    let gate = Arc::new(ManualGate::default());
    let wait = Arc::clone(&gate);
    inner.on_get(move |origin, path, options| {
        let wait = Arc::clone(&wait);
        async move {
            assert!(options.head);
            let result = origin.get_opts(path, options).await;
            wait.wait().await;
            result
        }
        .boxed()
    });
    gate
}

#[test]
fn a_cancelled_head_hands_off_until_the_last_waiter_drops() {
    TestSchedule::check(|| {
        let (_dir, store, inner) = t4_caching();
        let path = Path::from("handoff");
        put(inner.as_ref(), &path, &file_bytes(32, 1));
        for cancel_both in [true, false] {
            let gate = hold_head(&inner);
            {
                let mut follower = pin!(store.head(&path));
                {
                    let mut leader = pin!(store.head(&path));
                    assert!(leader.as_mut().now_or_never().is_none());
                    assert!(follower.as_mut().now_or_never().is_none());
                }
                assert_eq!(inner.gets_out_now(), 1);
                if !cancel_both {
                    gate.open();
                    assert_eq!(block_on(follower).unwrap().size, 32);
                }
            }
            assert_eq!(inner.gets_out_now(), 0);
            assert_eq!(inner.take_asked(), [Asked::Head]);
        }
    });
}

#[test]
fn invalidation_and_writes_separate_old_and_new_heads() {
    TestSchedule::check(|| {
        let (_dir, store, inner) = t4_caching();
        for operation in ["invalidate", "invalidate_all", "put"] {
            let path = Path::from(operation);
            put(inner.as_ref(), &path, &file_bytes(16, 1));
            let gate = hold_head(&inner);
            let mut old = pin!(store.head(&path));
            assert!(old.as_mut().now_or_never().is_none());
            inner.clear_on_get();
            let bytes = file_bytes(32, 2);
            if operation == "put" {
                put(&store, &path, &bytes);
            } else {
                put(inner.as_ref(), &path, &bytes);
                if operation == "invalidate" {
                    block_on(store.invalidate(&path));
                } else {
                    block_on(store.invalidate_all());
                }
            }
            let new = store
                .head(&path)
                .now_or_never()
                .expect("independent HEAD")
                .unwrap();
            assert_eq!(new.size, 32);
            gate.open();
            block_on(old).unwrap();
            assert_eq!(block_on(store.head(&path)).unwrap(), new);
            assert_eq!(inner.take_asked(), [Asked::Head, Asked::Head]);
        }
    });
}

#[test]
fn concurrent_heads_keep_extensions_private() {
    TestSchedule::check(|| {
        let (_dir, store, inner) = t4_caching();
        let path = Path::from("extensions");
        put(inner.as_ref(), &path, &file_bytes(16, 1));
        let gate = hold_head(&inner);
        let mut plain = pin!(store.head(&path));
        assert!(plain.as_mut().now_or_never().is_none());
        let ids = Arc::new(Mutex::new(Vec::new()));
        let seen = Arc::clone(&ids);
        let wait = Arc::clone(&gate);
        inner.on_get(move |origin, path, options| {
            seen.lock()
                .unwrap()
                .push(options.extensions.get::<u32>().copied());
            let wait = Arc::clone(&wait);
            async move {
                wait.wait().await;
                origin.get_opts(path, options).await
            }
            .boxed()
        });
        let request = |id: u32| {
            let mut extensions = Extensions::new();
            extensions.insert(id);
            store.get_opts(
                &path,
                GetOptions::new()
                    .with_head(true)
                    .with_extensions(extensions),
            )
        };
        let mut a = request(1);
        let mut b = request(2);
        assert!(a.as_mut().now_or_never().is_none());
        assert!(b.as_mut().now_or_never().is_none());
        assert_eq!(*ids.lock().unwrap(), [Some(1), Some(2)]);
        assert_eq!(inner.take_asked(), [Asked::Head, Asked::Head, Asked::Head]);
        gate.open();
        let (first, second) = block_on(join(a, b));
        first.unwrap();
        second.unwrap();
        block_on(plain).unwrap();
    });
}

#[test]
fn a_failed_head_gives_each_waiter_a_store_error() {
    TestSchedule::check(|| {
        let (_dir, store, inner) = t4_caching();
        let path = Path::from("missing");
        let gate = hold_head(&inner);
        let mut first = pin!(store.head(&path));
        let mut second = pin!(store.head(&path));
        assert!(first.as_mut().now_or_never().is_none());
        assert!(second.as_mut().now_or_never().is_none());
        assert_eq!(inner.take_asked(), [Asked::Head]);
        gate.open();
        let (first, second) = block_on(join(first, second));
        for result in [first, second] {
            assert!(matches!(result, Err(object_store::Error::NotFound { .. })));
        }
        assert_eq!(inner.take_asked(), [Asked::Head]);
    });
}

#[test]
fn a_failed_head_sends_all_peers_directly_to_the_store() {
    TestSchedule::check(|| {
        let (_dir, store, inner) = t4_caching();
        let path = Path::from("denied");
        put(inner.as_ref(), &path, &file_bytes(32, 1));
        let first = Arc::new(ManualGate::default());
        let retries = Arc::new(ManualGate::default());
        let driver_gate = Arc::clone(&first);
        let retry_gate = Arc::clone(&retries);
        let probes = AtomicUsize::new(0);
        inner.on_get(move |_, path, options| {
            assert!(options.head);
            let probe = probes.fetch_add(1, Ordering::Relaxed);
            let gate = Arc::clone(if probe == 0 {
                &driver_gate
            } else {
                &retry_gate
            });
            async move {
                gate.wait().await;
                Err(object_store::Error::PermissionDenied {
                    path: path.to_string(),
                    source: std::io::Error::from_raw_os_error(i32::try_from(probe + 1).unwrap())
                        .into(),
                })
            }
            .boxed()
        });

        let mut driver = pin!(store.head(&path));
        assert!(driver.as_mut().now_or_never().is_none());
        let phase = Arc::new(Barrier::new(4));
        let peers: [_; 3] = std::array::from_fn(|_| {
            let store = store.clone();
            let path = path.clone();
            let phase = Arc::clone(&phase);
            thread::spawn(move || {
                let mut head = pin!(store.head(&path));
                assert!(head.as_mut().now_or_never().is_none());
                phase.wait(); // All peers joined the first flight.
                phase.wait(); // The driver returned its error.
                assert!(head.as_mut().now_or_never().is_none());
                phase.wait(); // All peers polled once after the failure.
                block_on(head).unwrap_err()
            })
        });
        phase.wait();
        assert_eq!(inner.take_asked(), [Asked::Head]);
        first.open();
        let error = block_on(driver).unwrap_err();
        phase.wait();
        phase.wait();
        // No retry can finish until all three reach the store.
        assert_eq!(inner.gets_out_now(), 3);
        retries.open();
        let mut sources = Vec::new();
        for error in std::iter::once(error).chain(peers.map(|peer| peer.join().unwrap())) {
            assert!(
                matches!(&error, object_store::Error::PermissionDenied { path, .. } if path == "denied")
            );
            let source = std::error::Error::source(&error).unwrap();
            sources.push(
                source
                    .downcast_ref::<std::io::Error>()
                    .unwrap()
                    .raw_os_error()
                    .unwrap(),
            );
        }
        sources.sort_unstable();
        assert_eq!(sources, [1, 2, 3, 4]);
        assert_eq!(inner.take_asked(), vec![Asked::Head; 3]);
        assert_eq!(store.known_files_len(), 0);
        inner.clear_on_get();
        assert_eq!(block_on(store.head(&path)).unwrap().size, 32);
        assert_eq!(inner.take_asked(), [Asked::Head]);
    });
}

#[test]
fn a_head_can_finish_while_peers_join_and_park() {
    TestSchedule::check(|| {
        let (_dir, store, inner) = t4_caching();
        let path = Path::from("wake");
        put(inner.as_ref(), &path, &file_bytes(32, 1));
        // The store wakes the flight on its first poll and completes on its second.
        inner.answer_gets_late(true);
        let peers: [_; 2] = std::array::from_fn(|_| {
            let store = store.clone();
            let path = path.clone();
            thread::spawn(move || block_on(store.head(&path)).unwrap())
        });
        let meta = block_on(store.head(&path)).unwrap();
        assert_eq!(meta.size, 32);
        for peer in peers {
            assert_eq!(peer.join().unwrap(), meta);
        }
        // Pre-commit (`None`) and post-commit (`Some`) peers can overlap after the first flight ends.
        assert!((1..=2).contains(&inner.most_gets_out()));
        assert_eq!(inner.gets_out_now(), 0);
        inner.take_asked();
        assert_eq!(block_on(store.head(&path)).unwrap(), meta);
        assert_eq!(inner.take_asked(), []);
    });
}

#[test]
fn a_head_can_join_as_the_last_waiter_cancels() {
    TestSchedule::check(|| {
        let (_dir, store, inner) = t4_caching();
        let path = Path::from("cancel");
        put(inner.as_ref(), &path, &file_bytes(32, 1));
        inner.answer_gets_late(true);
        let peer = {
            let mut first = pin!(store.head(&path));
            assert!(first.as_mut().now_or_never().is_none());
            let other = store.clone();
            let target = path.clone();
            thread::spawn(move || block_on(other.head(&target)).unwrap())
        };
        let meta = peer.join().unwrap();
        assert_eq!(meta.size, 32);
        assert_eq!(inner.gets_out_now(), 0);
        // The peer either takes over the first request or starts a new one after cancellation.
        assert!(matches!(
            inner.take_asked().as_slice(),
            [Asked::Head] | [Asked::Head, Asked::Head]
        ));
        assert_eq!(block_on(store.head(&path)).unwrap(), meta);
        assert_eq!(inner.take_asked(), []);
    });
}

#[test]
fn a_conditional_error_fences_a_cold_head_even_after_verified_metadata_leaves() {
    TestSchedule::check(|| {
        let dir = CacheDirectory::new();
        let inner = Arc::new(CountingStore::default());
        let store = dir
            .builder(&inner)
            .with_max_tracked_paths(1)
            .build()
            .unwrap();
        let path = Path::from("conditional");
        put(inner.as_ref(), &path, &file_bytes(16, 1));
        let old = block_on(inner.head(&path)).unwrap();
        let gate = hold_head(&inner);
        let mut delayed = pin!(store.head(&path));
        assert!(delayed.as_mut().now_or_never().is_none());
        inner.clear_on_get();
        put(inner.as_ref(), &path, &file_bytes(32, 2));
        let current = block_on(version_coherence::independent_head(&store, &path));
        let result = block_on(store.get_opts(&path, matching(&old).with_head(true)));
        assert!(matches!(
            result,
            Err(object_store::Error::Precondition { .. })
        ));
        let mut other = current.clone();
        other.location = Path::from("evict");
        store.open_listed(other);
        let fresh = store
            .head(&path)
            .now_or_never()
            .expect("new probe")
            .unwrap();
        assert_eq!(fresh, current);
        gate.open();
        block_on(delayed).unwrap();
        assert_eq!(block_on(store.head(&path)).unwrap(), current);
    });
}

#[test]
fn a_paused_head_and_a_cancelled_peer_cannot_strand_the_active_waiter() {
    use futures_util::task::AtomicWaker;

    #[derive(Default)]
    struct HeadGate {
        signal: AtomicWaker,
        ready: AtomicBool,
        polls: AtomicUsize,
    }

    TestSchedule::check(|| {
        let (_dir, store, inner) = t4_caching();
        let path = Path::from("single-waker");
        put(inner.as_ref(), &path, &file_bytes(16, 1));
        let gate = Arc::new(HeadGate::default());
        let wait = Arc::clone(&gate);
        inner.on_get(move |origin, path, options| {
            let wait = Arc::clone(&wait);
            async move {
                poll_fn(|cx| {
                    wait.polls.fetch_add(1, Ordering::Relaxed);
                    wait.signal.register(cx.waker());
                    if wait.ready.load(Ordering::Acquire) {
                        Poll::Ready(())
                    } else {
                        Poll::Pending
                    }
                })
                .await;
                origin.get_opts(path, options).await
            }
            .boxed()
        });
        let mut paused = pin!(store.head(&path));
        assert!(paused.as_mut().now_or_never().is_none());
        let mut active = pin!(store.head(&path));
        let result = block_on(poll_fn(|cx| {
            let poll = active.as_mut().poll(cx);
            if !gate.ready.load(Ordering::Acquire) {
                assert!(poll.is_pending());
                assert!(store.head(&path).now_or_never().is_none());
                gate.ready.store(true, Ordering::Release);
                gate.signal.wake();
            }
            poll
        }));
        assert_eq!(result.unwrap().size, 16);
        assert_eq!(gate.polls.load(Ordering::Relaxed), 2);
        assert_eq!(inner.take_asked(), [Asked::Head]);
    });
}

#[test]
fn a_peer_that_joins_inside_a_head_poll_recovers_after_a_wake_or_panic() {
    TestSchedule::check(|| {
        for panic_on_poll in [false, true] {
            let (_dir, store, inner) = t4_caching();
            let path = Path::from("mid-poll");
            put(inner.as_ref(), &path, &file_bytes(16, 1));
            let (entered, captured) = mpsc::channel();
            let (release, resume) = mpsc::channel();
            let resume = Mutex::new(Some(resume));
            inner.on_get(move |origin, path, options| {
                let mut resume = resume.lock().unwrap().take();
                let entered = entered.clone();
                async move {
                    poll_fn(|cx| {
                        let Some(resume) = resume.take() else {
                            return Poll::Ready(());
                        };
                        // The peer joins after the wake but before this poll returns.
                        if !panic_on_poll {
                            cx.waker().wake_by_ref();
                        }
                        entered.send(()).unwrap();
                        resume.recv().unwrap();
                        assert!(!panic_on_poll, "store poll panic");
                        Poll::Pending
                    })
                    .await;
                    origin.get_opts(path, options).await
                }
                .boxed()
            });
            let (done, wait) = mpsc::channel();
            let other = store.clone();
            let leader = thread::spawn(move || {
                let path = Path::from("mid-poll");
                let mut paused = pin!(other.head(&path));
                let attempt = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    paused.as_mut().now_or_never()
                }));
                if panic_on_poll {
                    assert!(attempt.is_err());
                } else {
                    assert!(attempt.unwrap().is_none());
                    wait.recv().unwrap();
                }
            });
            captured.recv().unwrap();
            inner.clear_on_get();
            let mut active = pin!(store.head(&path));
            let mut release = Some(release);
            let result = block_on(poll_fn(|cx| {
                let poll = active.as_mut().poll(cx);
                if let Some(release) = release.take() {
                    assert!(poll.is_pending());
                    release.send(()).unwrap();
                }
                poll
            }));
            assert_eq!(result.unwrap().size, 16);
            if !panic_on_poll {
                done.send(()).unwrap();
            }
            leader.join().unwrap();
            assert_eq!(
                inner.take_asked(),
                vec![Asked::Head; 1 + usize::from(panic_on_poll)]
            );
        }
    });
}
