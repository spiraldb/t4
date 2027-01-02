use std::sync::atomic::Ordering as StdOrdering;

use super::*;
#[cfg(feature = "shuttle")]
use crate::io::sync::cooperative_yield;
#[cfg(feature = "shuttle")]
use crate::io::sync::thread;
use crate::io::test_schedule::TestSchedule;

#[cfg(feature = "shuttle")]
#[test]
fn only_a_wire_reply_confirms_retirements_even_if_the_owner_refuses_the_read() {
    TestSchedule::once(|| {
        let dir = TestDirectory::new();
        let inner = Arc::new(InMemory::new());
        let owner = shared(&inner, &dir).build().unwrap();
        let client = shared(&inner, &dir).build().unwrap();
        let store = client.cache_store();
        let policy = FetchRuns::default();
        store.forget_path(b"old", crate::cache::storage::PathRetirement::All);
        let before = socket_bytes(&client).0;
        let long = vec![0; PathTable::MAX_PATH_LEN + 1];
        assert_eq!(block_on(store.known_size(&long, None)), None);
        for (path, size) in [(&long[..], 1), (&b"x"[..], MOST_READ_BYTES + 1)] {
            assert!(matches!(
                block_on(store.start_read(path, "v", size, 0..size, None, &policy)).unwrap(),
                Err(ReadFallback::Uncacheable)
            ));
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
        assert!(matches!(
            block_on(store.start_read(b"x", "overflow", 1, 0..1, None, &policy)).unwrap(),
            Err(ReadFallback::Uncacheable)
        ));
        assert!(socket_bytes(&client).0 > before);
        assert_eq!(store.unconfirmed_retirements(), 0);
        drop(versions);
    });
}

#[test]
fn forget_path_and_forget_all_paths_retire_owner_paths_in_wire_order_and_validate_bounds() {
    TestSchedule::check(|| {
        use super::protocol::OwnedPathRetirement;

        let dir = TestDirectory::new();
        let inner = Arc::new(InMemory::new());
        let (_a_bytes, a_meta) = put_file(&inner, &Path::from("a"), MIB);
        let (_b_bytes, b_meta) = put_file(&inner, &Path::from("b"), 2 * MIB);
        let owner = shared(&inner, &dir).build().unwrap();
        assert_eq!(read_listed(&owner, &a_meta, 0..64).unwrap().len(), 64);
        assert_eq!(read_listed(&owner, &b_meta, 0..64).unwrap().len(), 64);

        let mut client = RawClient::admitted(&dir);
        let a_tag = a_meta.e_tag.unwrap();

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
                e_tag: None,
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
            e_tag: None,
        });
        assert_eq!(
            client.answer(),
            OwnerFrame::KnownSize {
                call: 2,
                size: None,
            }
        );

        // A retirement in the same batch bypasses the earlier start so it cannot publish `c`
        // or coalesce onto a newer version.
        let (_c_bytes, c_meta) = put_file(&inner, &Path::from("c"), 4096);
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
                e_tag: None,
            }
            .encode(),
        ]
        .concat();
        client.socket.send(&batch).unwrap();
        let first = client.answer();
        let second = client.answer();
        assert!([&first, &second].contains(&&OwnerFrame::Uncacheable { call: 900 }));
        assert!([&first, &second].contains(&&OwnerFrame::KnownSize {
            call: 3,
            size: None
        }));
        client.send(&ClientFrame::EndRead { read: 9 });
        assert_eq!(client.answer(), OwnerFrame::Ended { read: 9 });
        client.send(&ClientFrame::KnownSize {
            call: 4,
            path: Bytes::from_static(b"c"),
            e_tag: None,
        });
        assert_eq!(
            client.answer(),
            OwnerFrame::KnownSize {
                call: 4,
                size: None,
            },
            "ForgetPath after StartRead must prevent publishing c"
        );

        // `ForgetAllPaths` clears `"b"` as well.
        client.send(&ClientFrame::ForgetAllPaths);
        client.send(&ClientFrame::KnownSize {
            call: 5,
            path: Bytes::from_static(b"b"),
            e_tag: None,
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

#[cfg(feature = "shuttle")]
#[test]
fn sync_forgets_probes_a_live_successor_during_read_backoff() {
    TestSchedule::check(|| {
        let dir = TestDirectory::new();
        let inner = Arc::new(InMemory::new());
        let first = shared(&inner, &dir).build().unwrap();
        let client = shared(&inner, &dir).build().unwrap();
        drop(first);
        wait_until(|| owner_gone(&client));
        let holder = T4Caching::builder(Arc::<InMemory>::clone(&inner))
            .with_memory_capacity(MIB)
            .with_disk_file(dir.path().join("cache"), 8 * MIB)
            .with_test_file_system(dir.file_system.clone())
            .build()
            .unwrap();
        let store = client.cache_store();
        store.forget_all_paths();
        block_on(store.sync_forgets());
        assert_eq!(store.unconfirmed_retirements(), 1);
        drop(holder);

        let successor = shared(&inner, &dir).build().unwrap();
        let sibling = shared(&inner, &dir).build().unwrap();
        let owned = successor.cache_store();
        owned
            .local_cache()
            .unwrap()
            .resolve(b"old", Some("v1"), 42)
            .unwrap();
        assert_eq!(
            block_on(sibling.cache_store().known_size(b"old", None)),
            Some(42)
        );
        assert_eq!(block_on(store.known_size(b"old", None)), None);
        assert!(store.owner_connection().is_none());
        block_on(store.sync_forgets());
        assert_eq!(store.unconfirmed_retirements(), 0);
        assert_eq!(
            block_on(sibling.cache_store().known_size(b"old", None)),
            None
        );
    });
}

#[test]
fn client_shutdown_replays_retirements_and_disconnects_from_the_successor() {
    TestSchedule::check(|| {
        let dir = TestDirectory::new();
        let inner = Arc::new(InMemory::new());
        let first = shared(&inner, &dir).build().unwrap();
        let client = shared(&inner, &dir).build().unwrap();
        drop(first);
        wait_until(|| owner_gone(&client));
        let store = client.cache_store();
        store.forget_path(b"old", crate::cache::storage::PathRetirement::All);
        let successor = shared(&inner, &dir).build().unwrap();
        let owned = successor.cache_store();
        let cache = owned.local_cache().unwrap();
        cache.resolve(b"old", Some("v1"), 42).unwrap();
        cache.resolve(b"keep", Some("v2"), 84).unwrap();
        block_on(client.shutdown()).unwrap();
        assert!(store.owner_connection().is_none());
        assert_eq!(cache.known_size(b"old", None), None);
        assert_eq!(cache.known_size(b"keep", None), Some(84));
        assert_eq!(block_on(store.known_size(b"keep", None)), None);
        assert!(store.owner_connection().is_none());
        #[cfg(feature = "shuttle")]
        {
            assert_eq!(store.unconfirmed_retirements(), 0);
            wait_until(|| owned.live_sessions() == 0);
        }
        block_on(client.shutdown()).unwrap();
        block_on(successor.shutdown()).unwrap();
    });
}

#[cfg(feature = "shuttle")]
#[test]
fn concurrent_forget_during_takeover_applies_to_local_owner() {
    TestSchedule::check(|| {
        let dir = TestDirectory::new();
        let inner = Arc::new(InMemory::new());
        let first = shared(&inner, &dir).build().unwrap();
        let client = shared(&inner, &dir).build().unwrap();
        drop(first);
        wait_until(|| owner_gone(&client));
        let store = client.cache_store();
        store.forget_path(b"seed", crate::cache::storage::PathRetirement::All);
        let forgetting = Arc::clone(&store);
        let forgetter = thread::spawn(move || {
            for _ in 0..8 {
                forgetting.forget_all_paths();
                cooperative_yield();
            }
        });
        block_on(store.sync_forgets());
        forgetter.join().unwrap();
        block_on(store.sync_forgets());
        assert!(store.local_cache().is_some(), "client took over ownership");
        assert_eq!(store.unconfirmed_retirements(), 0);
    });
}

#[test]
fn handoff_wakes_each_live_waiter_once_after_cancellations() {
    use std::sync::atomic::AtomicUsize;
    use std::task::Context;
    use std::task::Waker;

    #[derive(Default)]
    struct Counter(AtomicUsize);

    impl std::task::Wake for Counter {
        fn wake(self: Arc<Self>) {
            self.0.fetch_add(1, StdOrdering::Relaxed);
        }
    }

    TestSchedule::once(|| {
        let (signal, wait) = super::super::HandoffSignal::pair();
        let counters: [Arc<Counter>; 3] = std::array::from_fn(|_| Arc::default());
        let wakers = counters
            .each_ref()
            .map(|count| Waker::from(Arc::clone(count)));
        let [mut old, mut first, mut second] = wakers.each_ref().map(Context::from_waker);
        let mut live = std::pin::pin!(wait.wait());
        assert!(live.as_mut().poll(&mut old).is_pending());
        assert!(live.as_mut().poll(&mut first).is_pending());
        for _ in 0..512 {
            assert!(std::pin::pin!(wait.wait()).poll(&mut old).is_pending());
        }
        assert_eq!(wait.lock().waiters.len(), 1);
        let mut peer = std::pin::pin!(wait.wait());
        assert!(peer.as_mut().poll(&mut second).is_pending());
        drop(signal);
        assert_eq!(
            counters.map(|count| count.0.load(StdOrdering::Relaxed)),
            [0, 1, 1]
        );
        assert!(live.poll(&mut first).is_ready());
        assert!(peer.poll(&mut second).is_ready());
    });
}

#[cfg(feature = "shuttle")]
#[test]
fn handoff_signal_races_registration_and_cancellation() {
    use std::sync::atomic::AtomicUsize;
    use std::task::Context;
    use std::task::Waker;

    use super::super::HandoffSignal;
    use super::super::HandoffWait;
    use crate::cache::test_waker::ReentrantWaker;

    struct Observer {
        wait: HandoffWait,
        wakes: AtomicUsize,
    }

    impl std::task::Wake for Observer {
        fn wake(self: Arc<Self>) {
            // A concurrent cancellation can hold the lock. A recursive lock deadlocks in Shuttle.
            assert!(self.wait.lock().done);
            self.wakes.fetch_add(1, StdOrdering::Relaxed);
        }
    }

    TestSchedule::check(|| {
        let (signal, wait) = HandoffSignal::pair();
        let on_clone = wait.clone();
        let on_drop = wait.clone();
        let (probe, first) = ReentrantWaker::new(
            Some(Box::new(move || assert!(!on_clone.lock().done))),
            Some(Box::new(move || assert!(!on_drop.lock().done))),
        );
        let mut live = std::pin::pin!(wait.wait());
        let mut cx = Context::from_waker(&first);
        assert!(live.as_mut().poll(&mut cx).is_pending());
        assert!(live.as_mut().poll(&mut cx).is_pending());
        assert_eq!(probe.clone_count(), 1);

        let observer = Arc::new(Observer {
            wait: wait.clone(),
            wakes: AtomicUsize::new(0),
        });
        let waker = Waker::from(Arc::clone(&observer));
        let mut cx = Context::from_waker(&waker);
        assert!(live.as_mut().poll(&mut cx).is_pending());
        assert!(probe.was_dropped());
        drop(first);
        assert_eq!(Arc::strong_count(&probe), 1);

        let mut cancelled = Box::pin(wait.wait());
        assert!(
            cancelled
                .as_mut()
                .poll(&mut Context::from_waker(Waker::noop()))
                .is_pending()
        );
        let peer = wait.clone();
        let joiner = thread::spawn(move || block_on(peer.wait()));
        let finish = thread::spawn(move || drop(signal));
        drop(cancelled);
        finish.join().unwrap();
        joiner.join().unwrap();
        assert_eq!(observer.wakes.load(StdOrdering::Relaxed), 1);
        assert!(live.poll(&mut cx).is_ready());
        assert!(wait.lock().waiters.is_empty());
        drop(waker);
        assert_eq!(Arc::strong_count(&observer), 1);
    });
}

#[test]
fn a_superseded_barrier_reply_requires_confirmation_on_the_new_connection() {
    TestSchedule::check(|| {
        let dir = TestDirectory::new();
        let inner = Arc::new(InMemory::new());
        let owner = shared(&inner, &dir).build().unwrap();
        let client = shared(&inner, &dir).build().unwrap();
        let store = client.cache_store();
        let role = store.shared_role().unwrap();
        let owned = owner.cache_store();
        let cache = owned.local_cache().unwrap();
        cache.resolve(b"old", Some("v1"), 42).unwrap();

        // Hold the first reply until the replacement connection replays the outbox.
        let (peer, socket) = UnixStream::pair().unwrap();
        let peer = FrameSocket::new(peer).unwrap();
        let socket = FrameSocket::new(socket).unwrap();
        let frames = FrameReceiver::new(socket.try_clone().unwrap());
        let first = OwnerConnection::start_with_call_timeout(
            socket,
            frames,
            None,
            Arc::clone(&role.retirements),
            role.hand_off().connections,
            OwnerConnection::CALL_TIMEOUT,
        )
        .unwrap();
        let previous = role.client.write().unwrap().replace(Arc::new(first));
        drop(previous);
        let target = store.forget_all_paths();
        let mut barrier = std::pin::pin!(store.sync_forgets());
        let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
        assert!(barrier.as_mut().poll(&mut cx).is_pending());
        let mut requests = FrameReceiver::new(peer.try_clone().unwrap());
        let mut receive = || ClientFrame::decode(requests.receive(64).unwrap().unwrap()).unwrap();
        assert_eq!(receive(), ClientFrame::ForgetAllPaths);
        let ClientFrame::KnownSize { call, .. } = receive() else {
            panic!("expected a barrier");
        };
        assert!(role.try_connect_owner(&mut role.hand_off()).unwrap());
        assert!(store.confirmed_generation() < target);
        peer.send(&OwnerFrame::KnownSize { call, size: None }.encode())
            .unwrap();
        block_on(barrier);
        assert_eq!(store.confirmed_generation(), target);
        assert_eq!(cache.known_size(b"old", None), None);
    });
}

#[test]
fn failed_handoff_spawn_does_not_consume_a_barrier_attempt() {
    TestSchedule::check(|| {
        let dir = TestDirectory::new();
        let inner = Arc::new(InMemory::new());
        let owner = shared(&inner, &dir).build().unwrap();
        let client = shared(&inner, &dir).build().unwrap();
        block_on(client.shutdown()).unwrap();
        let store = client.cache_store();
        let role = store.shared_role().unwrap();
        let target = store.forget_all_paths();
        role.fail_next_spawn.store(true, StdOrdering::Relaxed);
        block_on(store.sync_forgets());
        assert!(store.confirmed_generation() < target);
        {
            let state = role.state.lock().unwrap();
            assert!(state.active.is_none());
            assert_eq!(state.barriers, 0);
        }
        block_on(store.sync_forgets());
        assert_eq!(role.state.lock().unwrap().barriers, 1);
        assert_eq!(store.confirmed_generation(), target);
        assert!(store.owner_connection().is_none());
        drop(owner);
    });
}

#[test]
fn closed_client_retries_after_welcome_without_a_region_or_a_clock_tick() {
    TestSchedule::check(|| {
        let dir = TestDirectory::new();
        let inner = Arc::new(InMemory::new());
        let owner = shared(&inner, &dir).build().unwrap();
        let client = shared(&inner, &dir).build().unwrap();
        block_on(client.shutdown()).unwrap();
        drop(owner);
        let store = client.cache_store();
        let role = store.shared_role().unwrap();
        let target = store.forget_all_paths();

        let file = dir
            .file_system
            .open_existing(&dir.path().join("cache"), true)
            .unwrap();
        let address = OwnerAddress::of(
            file.identity().unwrap(),
            #[cfg(feature = "shuttle")]
            &dir.transport,
        )
        .unwrap();
        let listener = address.listen().unwrap();
        let mut barrier = std::pin::pin!(store.sync_forgets());
        let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
        assert!(barrier.as_mut().poll(&mut cx).is_pending());
        let (peer, _) = listener.accept().unwrap();
        let peer = FrameSocket::new(peer).unwrap();
        let hello = Hello::receive(&peer).unwrap();
        peer.send(
            &OwnerFrame::Welcome {
                version: PROTOCOL_VERSION,
                region: false,
            }
            .encode(),
        )
        .unwrap();
        let mut requests = FrameReceiver::new(peer.try_clone().unwrap());
        let mut receive = || ClientFrame::decode(requests.receive(64).unwrap().unwrap()).unwrap();
        assert_eq!(receive(), ClientFrame::ForgetAllPaths);
        assert!(matches!(receive(), ClientFrame::KnownSize { path, .. } if path.is_empty()));
        drop((requests, peer, listener));
        address.remove();
        block_on(barrier);
        assert!(hello.into_region().is_none());
        assert!(store.confirmed_generation() < target);
        let retry = role.state.lock().unwrap().next_try;
        assert!(retry.saturating_sub(role.clock.now()) <= super::super::CacheRole::RETRY);

        let successor = shared(&inner, &dir).build().unwrap();
        let owned = successor.cache_store();
        let cache = owned.local_cache().unwrap();
        cache.resolve(b"old", Some("v1"), 42).unwrap();
        block_on(store.sync_forgets());
        assert_eq!(store.confirmed_generation(), target);
        assert_eq!(cache.known_size(b"old", None), None);
        assert!(store.owner_connection().is_none());
    });
}

#[cfg(feature = "shuttle")]
impl TestDirectory {
    fn without_region() -> Self {
        let mut dir = Self::new();
        dir.transport = dir.transport.with_region_bytes(0);
        dir
    }
}

#[cfg(feature = "shuttle")]
#[test]
fn a_client_without_a_region_reads_directly_but_retires_owner_bytes() {
    TestSchedule::check(|| {
        let dir = TestDirectory::without_region();
        let inner = Arc::new(InMemory::new());
        let path = Path::from("a");
        let (old, meta) = put_file(&inner, &path, 64);
        let owner = shared(&inner, &dir).build().unwrap();
        assert_eq!(read_listed(&owner, &meta, 0..64).unwrap(), old);
        assert_eq!(block_on(owner.known_size(&path)), Some(64));

        let client = shared(&inner, &dir).build().unwrap();
        let store = client.cache_store();
        let connection = store.owner_connection().unwrap();
        assert!(!connection.has_region());
        assert_eq!(read_listed(&client, &meta, 0..64).unwrap(), old);
        assert_eq!(block_on(client.known_size(&path)), Some(64));

        let before = connection.socket_bytes();
        let new = Bytes::from(vec![0xff; 64]);
        block_on(client.put(&path, new.clone().into())).unwrap();
        assert!(connection.socket_bytes().0 > before.0);
        assert_eq!(block_on(owner.known_size(&path)), None);
        assert!(matches!(
            read_listed(&owner, &meta, 0..64),
            Err(object_store::Error::Precondition { .. })
        ));
        assert_eq!(block_on(owner.get_range(&path, 0..64)).unwrap(), new);
    });
}

#[test]
fn a_session_without_a_region_accepts_retirements_and_refuses_reads() {
    TestSchedule::check(|| {
        let dir = TestDirectory::new();
        let inner = Arc::new(InMemory::new());
        let owner = shared(&inner, &dir).build().unwrap();
        let owned = owner.cache_store();
        let cache = owned.local_cache().unwrap();
        cache.resolve(b"old", Some("v1"), 42).unwrap();
        let mut client = RawClient::admitted_with(&dir, None);
        client.send(&ClientFrame::ForgetAllPaths);
        assert!(client.quiet());
        assert_eq!(cache.known_size(b"old", None), None);

        let (_, meta) = put_file(&inner, &Path::from("new"), 42);
        client.send(&start_read(1, &meta, 0..42));
        assert_eq!(client.answer(), OwnerFrame::Uncacheable { call: 100 });
        client.send(&ClientFrame::EndRead { read: 1 });
        assert_eq!(client.answer(), OwnerFrame::Ended { read: 1 });
        assert_eq!(cache.known_size(b"new", None), None);
        client.send(&start_read_into(
            2,
            &meta,
            0..42,
            SpanName::new(0, crate::PAGE_SIZE_U64),
        ));
        assert!(client.closed());
    });
}
