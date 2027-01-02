use super::*;
use crate::io::test_schedule::TestSchedule;

#[cfg(feature = "shuttle")]
#[test]
fn a_cache_built_for_sharing_on_owned_files_is_their_owners_client() {
    TestSchedule::check(|| {
        let dir = TestDirectory::new();
        let inner = Arc::new(InMemory::new());
        let path = Path::from("a");
        let data = Bytes::from((0..2 * MIB).map(|at| at as u8).collect::<Vec<_>>());
        block_on(inner.put(&path, data.clone().into())).unwrap();

        let owner = shared(&inner, &dir).build().unwrap();
        assert!(owner.cache_store().local_cache().is_some());
        let client = shared(&inner, &dir).build().unwrap();
        assert!(!owner_gone(&client));
        let clients_store = client.cache_store();
        assert!(
            clients_store
                .owner_connection()
                .expect("a client")
                .has_region()
        );
        for store in [&owner, &client] {
            let read = block_on(store.get_range(&path, 10..2 * MIB - 10)).unwrap();
            assert_eq!(read, data.slice(10..2 * MIB as usize - 10));
        }

        let unshared = T4Caching::builder(Arc::clone(&inner) as Arc<dyn ObjectStore>)
            .with_memory_capacity(4 * MIB)
            .with_disk_file(dir.path().join("cache"), 8 * MIB)
            .with_test_file_system(dir.file_system.clone())
            .build()
            .unwrap_err();
        assert!(matches!(unshared, crate::Error::Busy), "{unshared}");
    });
}

/// No other user keeps a user from caching.
#[cfg(not(feature = "shuttle"))]
#[test]
fn an_owner_whose_address_is_held_still_owns_its_cache() {
    let dir = TestDirectory::new();
    let inner = Arc::new(InMemory::new());
    let (data, meta) = put_file(&inner, &Path::from("a"), 2 * MIB);
    let cache_file = (dir.file_system)
        .open_cache_file(&dir.path().join("cache"), false)
        .unwrap();
    let address = OwnerAddress::of(
        cache_file.identity().unwrap(),
        #[cfg(feature = "shuttle")]
        &dir.transport,
    )
    .unwrap();
    let _holder = address.listen().unwrap();

    let owner = shared(&inner, &dir).build().unwrap();
    assert!(owner.cache_store().local_cache().is_some());
    let read = block_on(owner.get_range(&meta.location, 0..MIB)).unwrap();
    assert_eq!(read, data.slice(..MIB as usize));
}

#[cfg(not(any(feature = "shuttle", target_os = "linux", target_os = "macos")))]
#[test]
fn untrusted_socket_directories_leave_the_owner_local_and_the_client_disconnected() {
    use std::os::unix::fs::symlink;

    // Only the child uses these temporary directories.
    const CHILD: &str = "T4_PRIVATE_SOCKET_DIR_TEST";
    if std::env::var_os(CHILD).is_none() {
        let temp = tempfile::tempdir_in("/tmp").unwrap();
        let socket_dir = temp.path().join(format!("t4-{}", geteuid().as_raw()));
        symlink(temp.path(), socket_dir).unwrap();
        let runtime = temp.path().join("runtime");
        let status = std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", thread::current().name().unwrap()])
            .env(CHILD, "1")
            .env("TMPDIR", temp.path())
            .env("XDG_RUNTIME_DIR", &runtime)
            .status()
            .unwrap();
        assert!(status.success());
        assert!(!runtime.exists());
        return;
    }

    let dir = TestDirectory::new();
    let inner = Arc::new(InMemory::new());
    let (bytes, meta) = put_file(&inner, &Path::from("a"), 64);
    let owner = shared(&inner, &dir).build().unwrap();
    assert!(owner.cache_store().local_cache().is_some());
    assert_eq!(read_listed(&owner, &meta, 0..64).unwrap(), bytes);
    let connection = OwnerConnection::connect(
        &FileSystem::default(),
        &dir.path().join("cache"),
        ClientRetirements::new(16),
        1,
        false,
    )
    .unwrap();
    assert!(connection.is_none());
}

#[cfg(feature = "shuttle")]
#[test]
fn an_absent_owner_exhausts_the_builders_wait_on_the_manual_clock() {
    TestSchedule::check(|| {
        let dir = TestDirectory::new();
        let inner = Arc::new(InMemory::new());
        let _holder = T4Caching::builder(Arc::<InMemory>::clone(&inner))
            .with_memory_capacity(MIB)
            .with_disk_file(dir.path().join("cache"), MIB)
            .with_test_file_system(dir.file_system.clone())
            .build()
            .unwrap();
        let clock = dir.transport.clock();
        let started = clock.now();
        assert!(matches!(
            shared(&inner, &dir).build(),
            Err(crate::Error::Busy)
        ));
        assert_eq!(clock.now() - started, CacheBuilder::<T4Caching>::OWNER_WAIT);
    });
}

#[test]
fn a_promoted_owner_releases_the_cache_on_shutdown_and_drop() {
    use std::task::Context;
    use std::task::Waker;

    use crate::CacheMode;
    use crate::io::sync::Mutex;

    struct HandoffWake {
        ready: mpsc::Sender<()>,
        release: Mutex<()>,
    }

    impl std::task::Wake for HandoffWake {
        fn wake(self: Arc<Self>) {
            self.ready.send(()).unwrap();
            drop(self.release.lock().unwrap());
        }
    }

    TestSchedule::check(|| {
        let dir = TestDirectory::new();
        let inner = Arc::new(InMemory::new());
        let path = Path::from("file");
        let owner = shared(&inner, &dir).build().unwrap();
        let promoted = shared(&inner, &dir).build().unwrap();
        assert_eq!(promoted.stats().mode(), CacheMode::SharedClient);

        block_on(owner.shutdown()).unwrap();
        drop(owner);
        wait_until(|| owner_gone(&promoted));

        // Pause the worker in the wake callback until the successor probes the cache.
        let (ready, notified) = mpsc::channel();
        let wake = Arc::new(HandoffWake {
            ready,
            release: Mutex::new(()),
        });
        let hold = wake.release.lock().unwrap();
        {
            let waker = Waker::from(Arc::clone(&wake));
            let mut probe = std::pin::pin!(promoted.known_size(&path));
            let mut cx = Context::from_waker(&waker);
            if probe.as_mut().poll(&mut cx).is_pending() {
                notified.recv().unwrap();
                assert!(probe.poll(&mut cx).is_ready());
            }
        }
        assert_eq!(promoted.stats().mode(), CacheMode::SharedOwner);

        let successor = shared(&inner, &dir).build().unwrap();
        assert_eq!(successor.stats().mode(), CacheMode::SharedClient);
        block_on(promoted.shutdown()).unwrap();
        drop(promoted);

        // The first probe can detect the disconnect. The second must take over.
        for _ in 0..2 {
            block_on(successor.known_size(&path));
        }
        let mode = successor.stats().mode();
        drop(hold);
        assert_eq!(mode, CacheMode::SharedOwner);
    });
}

#[test]
fn shared_cache_store_drops_dead_client_connection_when_owner_is_gone() {
    TestSchedule::check(|| {
        let dir = TestDirectory::new();
        let inner = Arc::new(InMemory::new());
        let path = Path::from("gone");
        let (data, meta) = put_file(&inner, &path, MIB);

        let owner = shared(&inner, &dir).build().unwrap();
        let client = shared(&inner, &dir).build().unwrap();
        assert!(client.cache_store().owner_connection().is_some());

        drop(owner);
        wait_until(|| owner_gone(&client));

        // Hold the cache files with an unshared cache so failover cannot reconnect or take over.
        let holder = T4Caching::builder(Arc::clone(&inner) as Arc<dyn ObjectStore>)
            .with_memory_capacity(4 * MIB)
            .with_disk_file(dir.path().join("cache"), 8 * MIB)
            .with_log_file(dir.path().join("cache.log"));
        #[cfg(feature = "shuttle")]
        let holder = holder.with_test_file_system(dir.file_system);
        let _holder = holder.build().unwrap();

        assert_eq!(read_listed(&client, &meta, 0..MIB).unwrap(), data);
        assert!(
            client.cache_store().owner_connection().is_none(),
            "dead OwnerConnection (and its 1 GiB region) must be dropped instead of retained"
        );
    });
}

#[cfg(not(feature = "shuttle"))]
#[test]
fn stalled_silent_owner_times_out_waiting_call_and_marks_owner_gone() {
    let (_stalled_owner, client_end) = UnixStream::pair().unwrap();
    let socket = FrameSocket::new(client_end).unwrap();
    let call_timeout = Duration::from_millis(60);
    socket
        .set_read_timeout(Some(Duration::from_millis(15)))
        .unwrap();
    let frames = FrameReceiver::new(socket.try_clone().unwrap());
    let connection = OwnerConnection::start_with_call_timeout(
        socket,
        frames,
        None,
        ClientRetirements::new(16),
        1,
        call_timeout,
    )
    .unwrap();

    let result = block_on(connection.known_size(b"stalled-key", None));
    assert!(
        result.is_err(),
        "stalled owner must fail known_size after call_timeout"
    );
    assert!(connection.owner_gone());
}

#[cfg(feature = "shuttle")]
#[test]
fn failed_listener_releases_the_file_lock() {
    TestSchedule::check(|| {
        let dir = TestDirectory::new();
        let inner = Arc::new(InMemory::new());
        let first = shared(&inner, &dir).build().unwrap();
        let client = shared(&inner, &dir).build().unwrap();
        drop(first);
        wait_until(|| owner_gone(&client));
        let store = client.cache_store();
        store.forget_all_paths();
        let file = dir
            .file_system
            .open_cache_file(&dir.path().join("cache"), false)
            .unwrap();
        let address = OwnerAddress::of(file.identity().unwrap(), &dir.transport).unwrap();
        // A simulated address is never a Linux abstract socket.
        let _holder = address.listen().unwrap();
        assert!(matches!(shared(&inner, &dir).build(),
            Err(crate::Error::Io(error)) if error.kind() == std::io::ErrorKind::AddrInUse));
        // The same bind failure during takeover must leave the outbox and lock available.
        block_on(store.sync_forgets());
        assert!(store.local_cache().is_none());
        assert_eq!(store.unconfirmed_retirements(), 1);
        address.remove();
        let successor = shared(&inner, &dir).build().unwrap();
        let owned = successor.cache_store();
        let cache = owned.local_cache().unwrap();
        cache.resolve(b"old", Some("v1"), 42).unwrap();
        block_on(store.sync_forgets());
        assert_eq!(store.unconfirmed_retirements(), 0);
        assert_eq!(cache.known_size(b"old", None), None);
    });
}

#[cfg(feature = "shuttle")]
#[test]
fn queue_depth_survives_takeover_and_listener_retry() {
    for (files, devices, depth, expected) in [
        (4, 1, None, 64),
        (4, 4, None, 128),
        (6, 3, None, 96),
        (4, 4, Some(17), 17),
    ] {
        for retry in [false, true] {
            TestSchedule::check(move || {
                let dir = TestDirectory::new();
                let inner = Arc::new(InMemory::new());
                // shared() puts the first file on device zero.
                let paths = (1..files)
                    .map(|i| {
                        let path = dir.path().join(format!("cache{i}"));
                        dir.file_system.create_file_on_device(&path, i % devices);
                        path
                    })
                    .collect::<Vec<_>>();
                let builder = || {
                    paths.iter().fold(shared(&inner, &dir), |builder, path| {
                        builder.with_disk_file(path, 8 * MIB)
                    })
                };
                let owner = builder().build().unwrap();
                let mut client = builder();
                if let Some(depth) = depth {
                    client = client.with_disk_queue_depth(depth);
                }
                let client = client.build().unwrap();
                let store = client.cache_store();
                assert!(store.local_cache().is_none());
                drop(owner);
                wait_until(|| owner_gone(&client));
                store.forget_all_paths();
                if retry {
                    let id = dir
                        .file_system
                        .file_identity(&dir.path().join("cache"))
                        .unwrap();
                    let address = OwnerAddress::of(id, &dir.transport).unwrap();
                    let holder = address.listen().unwrap();
                    block_on(store.sync_forgets());
                    assert!(store.local_cache().is_none());
                    assert_eq!(store.unconfirmed_retirements(), 1);
                    drop(holder);
                    address.remove();
                }
                block_on(store.sync_forgets());
                assert_eq!(store.unconfirmed_retirements(), 0);
                assert_eq!(store.local_cache().unwrap().disk_queue_depth(), expected);
            });
        }
    }
}

#[cfg(feature = "shuttle")]
#[test]
fn takeover_after_listener_failure_succeeds_for_default_and_custom_placement() {
    use crate::cache::policy::ClockPolicy;
    for custom_placement in [false, true] {
        TestSchedule::check(move || {
            let dir = TestDirectory::new();
            let inner = Arc::new(InMemory::new());
            let first = shared(&inner, &dir).build().unwrap();
            let builder = shared(&inner, &dir);
            let builder = if custom_placement {
                builder.with_placement_policy(|sizes| {
                    ClockPolicy::new(sizes.memory_chunks(), sizes.disk_chunks())
                })
            } else {
                builder
            };
            let client = builder.build().unwrap();
            drop(first);
            wait_until(|| owner_gone(&client));
            let store = client.cache_store();
            store.forget_all_paths();
            let file = dir
                .file_system
                .open_cache_file(&dir.path().join("cache"), false)
                .unwrap();
            let address = OwnerAddress::of(file.identity().unwrap(), &dir.transport).unwrap();
            let holder = address.listen().unwrap();
            // Listener bind fails while holding the lock, restoring the placement policy and
            // keeping pending retirements unconfirmed for replay once takeover succeeds.
            block_on(store.sync_forgets());
            assert!(store.local_cache().is_none());
            assert_eq!(store.unconfirmed_retirements(), 1);
            drop(holder);
            address.remove();
            // Once the socket address is free, takeover succeeds with the original placement policy.
            block_on(store.sync_forgets());
            assert_eq!(store.unconfirmed_retirements(), 0);
            assert!(
                store.local_cache().is_some(),
                "takeover after listener failure must succeed (custom_placement={custom_placement})"
            );
        });
    }
}

#[cfg(feature = "shuttle")]
#[test]
fn cancelled_shutdown_during_active_handoff_keeps_the_client_open() {
    use std::task::Context;
    use std::task::Waker;
    TestSchedule::check(|| {
        let dir = TestDirectory::new();
        let inner = Arc::new(InMemory::new());
        let owner = shared(&inner, &dir).build().unwrap();
        let client = shared(&inner, &dir).build().unwrap();
        drop(owner);
        wait_until(|| owner_gone(&client));
        let holder = T4Caching::builder(Arc::<InMemory>::clone(&inner))
            .with_memory_capacity(MIB)
            .with_disk_file(dir.path().join("cache"), 8 * MIB)
            .with_test_file_system(dir.file_system.clone())
            .build()
            .unwrap();
        let file = dir
            .file_system
            .open_existing(&dir.path().join("cache"), true)
            .unwrap();
        let address = OwnerAddress::of(file.identity().unwrap(), &dir.transport).unwrap();
        let listener = address.listen().unwrap();
        let store = client.cache_store();
        let policy = FetchRuns::default();
        assert!(matches!(
            block_on(store.start_read(b"x", "v", 1, 0..1, None, &policy)).unwrap(),
            Err(ReadFallback::Uncacheable)
        ));
        let (socket, _) = listener.accept().unwrap();
        let _hello = Hello::receive(&socket).unwrap();
        let mut shutdown = Box::pin(client.shutdown());
        assert!(
            shutdown
                .as_mut()
                .poll(&mut Context::from_waker(Waker::noop()))
                .is_pending()
        );
        drop(shutdown);
        address.remove();
        drop(socket);
        drop(listener);
        drop(holder);
        let successor = shared(&inner, &dir).build().unwrap();
        let owned = successor.cache_store();
        let cache = owned.local_cache().unwrap();
        cache.resolve(b"old", Some("v1"), 42).unwrap();
        store.forget_all_paths();
        block_on(store.sync_forgets());
        assert_eq!(store.unconfirmed_retirements(), 0, "client stayed open");
        assert!(store.owner_connection().is_some());
        assert_eq!(cache.known_size(b"old", None), None);
        block_on(client.shutdown()).unwrap();
        assert!(store.owner_connection().is_none());
        wait_until(|| owned.live_sessions() == 0);
    });
}

#[cfg(feature = "shuttle")]
#[test]
fn shutdown_waits_for_active_handoff_then_closes() {
    use std::task::Context;
    use std::task::Waker;
    TestSchedule::check(|| {
        let dir = TestDirectory::new();
        let inner = Arc::new(InMemory::new());
        let owner = shared(&inner, &dir).build().unwrap();
        let client = shared(&inner, &dir).build().unwrap();
        drop(owner);
        wait_until(|| owner_gone(&client));
        let holder = T4Caching::builder(Arc::<InMemory>::clone(&inner))
            .with_memory_capacity(MIB)
            .with_disk_file(dir.path().join("cache"), 8 * MIB)
            .with_test_file_system(dir.file_system.clone())
            .build()
            .unwrap();
        let file = dir
            .file_system
            .open_existing(&dir.path().join("cache"), true)
            .unwrap();
        let address = OwnerAddress::of(file.identity().unwrap(), &dir.transport).unwrap();
        let listener = address.listen().unwrap();
        let store = client.cache_store();
        let policy = FetchRuns::default();
        assert!(matches!(
            block_on(store.start_read(b"x", "v", 1, 0..1, None, &policy)).unwrap(),
            Err(ReadFallback::Uncacheable)
        ));
        let (socket, _) = listener.accept().unwrap();
        let _hello = Hello::receive(&socket).unwrap();
        let mut shutdown = Box::pin(client.shutdown());
        assert!(
            shutdown
                .as_mut()
                .poll(&mut Context::from_waker(Waker::noop()))
                .is_pending()
        );
        address.remove();
        drop(socket);
        drop(listener);
        block_on(shutdown).unwrap();
        assert!(store.owner_connection().is_none());
        drop(holder);
        let successor = shared(&inner, &dir).build().unwrap();
        store.forget_all_paths();
        block_on(store.sync_forgets());
        assert_eq!(
            store.unconfirmed_retirements(),
            0,
            "a closed client delivers retirements without a persistent session"
        );
        assert!(store.owner_connection().is_none());
        assert!(store.local_cache().is_none());
        drop(successor);
    });
}

#[cfg(feature = "shuttle")]
#[test]
fn a_stalled_handshake_does_not_block_a_read_or_a_barrier_poll() {
    use std::task::Context;
    use std::task::Waker;
    TestSchedule::check(|| {
        let dir = TestDirectory::new();
        let inner = Arc::new(InMemory::new());
        let owner = shared(&inner, &dir).build().unwrap();
        let client = shared(&inner, &dir).build().unwrap();
        drop(owner);
        wait_until(|| owner_gone(&client));
        let _holder = T4Caching::builder(inner)
            .with_memory_capacity(MIB)
            .with_disk_file(dir.path().join("cache"), 8 * MIB)
            .with_test_file_system(dir.file_system.clone())
            .build()
            .unwrap();
        let file = dir
            .file_system
            .open_existing(&dir.path().join("cache"), true)
            .unwrap();
        let address = OwnerAddress::of(file.identity().unwrap(), &dir.transport).unwrap();
        let listener = address.listen().unwrap();
        let store = client.cache_store();
        let policy = FetchRuns::default();
        assert!(matches!(
            block_on(store.start_read(b"x", "v", 1, 0..1, None, &policy)).unwrap(),
            Err(ReadFallback::Uncacheable)
        ));
        let (socket, _) = listener.accept().unwrap();
        let _hello = Hello::receive(&socket).unwrap();
        store.forget_all_paths();
        let mut barrier = std::pin::pin!(store.sync_forgets());
        assert!(
            barrier
                .as_mut()
                .poll(&mut Context::from_waker(Waker::noop()))
                .is_pending()
        );
        address.remove();
        drop(socket);
        block_on(barrier);
        assert_eq!(store.unconfirmed_retirements(), 1);
    });
}

#[cfg(feature = "shuttle")]
#[test]
fn a_late_handoff_waiter_reuses_the_first_barrier_receipt() {
    use std::task::Context;
    use std::task::Waker;

    for closed in [false, true] {
        TestSchedule::once(move || {
            let dir = TestDirectory::new();
            let inner = Arc::new(InMemory::new());
            let owner = shared(&inner, &dir).build().unwrap();
            let client = shared(&inner, &dir).build().unwrap();
            if closed {
                block_on(client.shutdown()).unwrap();
            }
            drop(owner);
            if !closed {
                wait_until(|| owner_gone(&client));
            }
            let _successor = shared(&inner, &dir).build().unwrap();
            let store = client.cache_store();
            let role = store.shared_role().unwrap();
            let target = store.forget_all_paths();
            dir.transport.hold_handshakes();
            let mut first = std::pin::pin!(store.sync_forgets());
            let mut late = std::pin::pin!(store.sync_forgets());
            let mut cx = Context::from_waker(Waker::noop());
            assert!(first.as_mut().poll(&mut cx).is_pending());
            assert!(late.as_mut().poll(&mut cx).is_pending());
            dir.transport.release_handshakes();
            block_on(first);
            assert_eq!(store.confirmed_generation(), target);

            // A later retirement must not extend the waiter's original target.
            store.forget_all_paths();
            let attempts = role.hand_off().connections;
            let sent = || store.owner_connection().map(|owner| owner.socket_bytes().0);
            let before = sent();
            block_on(late);
            assert_eq!(store.confirmed_generation(), target);
            assert_eq!(store.unconfirmed_retirements(), 1);
            assert_eq!(role.hand_off().connections, attempts);
            assert_eq!(sent(), before);
        });
    }
}

#[cfg(feature = "shuttle")]
#[test]
fn concurrent_barriers_share_one_retry_after_a_failed_handshake() {
    use std::task::Context;
    use std::task::Waker;

    for closed in [false, true] {
        TestSchedule::once(move || {
            let dir = TestDirectory::new();
            let inner = Arc::new(InMemory::new());
            let owner = shared(&inner, &dir).build().unwrap();
            let client = shared(&inner, &dir).build().unwrap();
            if closed {
                block_on(client.shutdown()).unwrap();
            }
            drop(owner);
            if !closed {
                wait_until(|| owner_gone(&client));
            }
            let holder = T4Caching::builder(Arc::<InMemory>::clone(&inner))
                .with_memory_capacity(MIB)
                .with_disk_file(dir.path().join("cache"), 8 * MIB)
                .with_test_file_system(dir.file_system.clone())
                .build()
                .unwrap();
            let file = dir
                .file_system
                .open_existing(&dir.path().join("cache"), true)
                .unwrap();
            let address = OwnerAddress::of(file.identity().unwrap(), &dir.transport).unwrap();
            let listener = address.listen().unwrap();
            let store = client.cache_store();
            let role = store.shared_role().unwrap();
            let attempts = || role.hand_off().connections;
            let before = attempts();
            store.forget_all_paths();
            let mut callers = (0..6)
                .map(|_| Box::pin(store.sync_forgets()))
                .collect::<Vec<_>>();
            for caller in &mut callers {
                assert!(
                    caller
                        .as_mut()
                        .poll(&mut Context::from_waker(Waker::noop()))
                        .is_pending()
                );
            }
            let (socket, _) = listener.accept().unwrap();
            Hello::receive(&socket).unwrap();
            address.remove();
            drop(socket);
            drop(listener);
            // Late waiters must share the retry even after its worker exits.
            for caller in callers {
                block_on(caller);
            }
            assert!(
                (1..=2).contains(&(attempts() - before)),
                "probes: {}",
                attempts() - before
            );
            assert_eq!(store.unconfirmed_retirements(), 1);
            if closed {
                let failed = attempts();
                block_on(store.sync_forgets());
                assert_eq!(attempts(), failed + 1);
                store.forget_all_paths();
                block_on(store.sync_forgets());
                assert_eq!(attempts(), failed + 2);
                drop(holder);
                let successor = shared(&inner, &dir).build().unwrap();
                block_on(store.sync_forgets());
                assert_eq!(attempts(), failed + 3);
                assert_eq!(store.unconfirmed_retirements(), 0);
                assert!(role.client_closed());
                assert!(store.owner_connection().is_none());
                drop(successor);
            }
        });
    }
}
