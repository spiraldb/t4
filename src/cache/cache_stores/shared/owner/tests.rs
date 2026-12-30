#![expect(
    clippy::cast_possible_truncation,
    reason = "The test fixtures use bounded ranges and low bytes for data patterns."
)]
use std::io::Write;
#[cfg(not(feature = "shuttle"))]
use std::os::unix::net::UnixStream;
#[cfg(not(feature = "shuttle"))]
use std::sync::mpsc as std_mpsc;
use std::task::Wake;

#[cfg(feature = "shuttle")]
use super::FrameSocket as UnixStream;
use super::SessionWaker;
use crate::cache::cache_stores::shared::protocol::ClientFrame;
use crate::cache::cache_stores::shared::protocol::FrameSocket;
use crate::cache::cache_stores::shared::protocol::OwnerRegion;
use crate::cache::storage::ObjectCache;
use crate::io::error as io_error;
use crate::io::file_system::FileIdentity;
#[cfg(feature = "shuttle")]
use crate::io::file_system::FileSystem;
#[cfg(not(feature = "shuttle"))]
use crate::io::file_system::OpenFile;
use crate::io::sync::Arc;
use crate::io::sync::atomic::AtomicBool;
use crate::io::sync::thread;
use crate::io::test_schedule::TestSchedule;
use crate::io::time::Clock;

#[test]
fn backpressured_session_detects_peer_close_but_ignores_data() {
    TestSchedule::check(|| {
        let (mut client, socket) = UnixStream::pair().unwrap();
        let socket = FrameSocket::new(socket).unwrap();
        let waker = SessionWaker::new().unwrap();
        client
            .write_all(&ClientFrame::ForgetAllPaths.encode())
            .unwrap();
        assert!(
            !waker
                .wait_for(&socket, false, Some(std::time::Duration::ZERO))
                .unwrap()
        );

        #[cfg(all(target_os = "linux", not(feature = "shuttle")))]
        {
            client.shutdown(std::net::Shutdown::Write).unwrap();
            assert!(waker.wait_for(&socket, false, None).unwrap());
        }
        #[cfg(feature = "shuttle")]
        let peer = thread::spawn(move || drop(client));
        #[cfg(not(feature = "shuttle"))]
        drop(client);
        assert!(waker.wait_for(&socket, false, None).unwrap());
        #[cfg(feature = "shuttle")]
        peer.join().unwrap();
    });
}

/// Many wakes before a wait end that wait, not the next.
#[test]
fn a_session_waits_for_its_socket_or_a_wake() {
    TestSchedule::check(|| {
        let (mut client, socket) = UnixStream::pair().unwrap();
        let socket = FrameSocket::new(socket).unwrap();
        let waker = Arc::new(SessionWaker::new().unwrap());

        waker.wake_by_ref();
        assert!(
            !waker.wait_for(&socket, true, None).unwrap(),
            "woken, the socket not ready"
        );
        let waking = Arc::clone(&waker);
        let woken = thread::spawn(move || {
            waking.wake_by_ref();
        });
        assert!(!waker.wait_for(&socket, true, None).unwrap());
        woken.join().unwrap();

        for _ in 0..3 {
            waker.wake_by_ref();
        }
        assert!(!waker.wait_for(&socket, true, None).unwrap());
        let sending = thread::spawn(move || {
            client
                .write_all(&ClientFrame::EndRead { read: 1 }.encode())
                .unwrap();
            client
        });
        assert!(
            waker.wait_for(&socket, true, None).unwrap(),
            "the frame came"
        );
        drop(sending.join().unwrap());
        assert!(
            waker.wait_for(&socket, true, None).unwrap(),
            "the close came"
        );
    });
}

#[test]
fn a_frame_queued_wakes_the_session_from_another_thread_only() {
    TestSchedule::check(|| {
        let (mut client, socket) = UnixStream::pair().unwrap();
        let socket = FrameSocket::new(socket).unwrap();
        let waker = Arc::new(SessionWaker::new().unwrap());

        let waking = Arc::clone(&waker);
        thread::spawn(move || waking.wake_to_send()).join().unwrap();
        assert!(
            !waker.wait_for(&socket, true, None).unwrap(),
            "woken from another thread"
        );
        waker.wake_to_send();
        let sending = thread::spawn(move || {
            client
                .write_all(&ClientFrame::EndRead { read: 1 }.encode())
                .unwrap();
            client
        });
        assert!(
            waker.wait_for(&socket, true, None).unwrap(),
            "not woken by its own"
        );
        drop(sending.join().unwrap());
    });
}

#[cfg(not(feature = "shuttle"))]
#[expect(
    clippy::cast_possible_truncation,
    reason = "The test fixtures use bounded ranges and low bytes for data patterns."
)]
mod acceptor_and_session_tests {
    use std::io::Read;
    use std::io::Write;
    use std::num::NonZeroU32;
    use std::os::unix::net::UnixListener;
    use std::os::unix::net::UnixStream;
    use std::sync::PoisonError;
    use std::sync::mpsc as std_mpsc;
    use std::time::Duration;

    use rustix::fs::Uid;
    use rustix::process::geteuid;

    use super::super::Acceptor;
    use super::super::ClientSession;
    use super::super::OwnerListener;
    use super::super::Session;
    use super::super::SessionWaker;
    use super::super::ShutdownWake;
    use crate::cache::cache_stores::shared::protocol::ClientFrame;
    use crate::cache::cache_stores::shared::protocol::FrameReceiver;
    use crate::cache::cache_stores::shared::protocol::FrameSocket;
    use crate::cache::cache_stores::shared::protocol::OwnerFrame;
    use crate::cache::policy::ClockPolicy;
    use crate::cache::policy::PlacementPolicy;
    use crate::cache::policy::PlannedGet;
    use crate::cache::policy::ReadPlan;
    use crate::cache::storage::ObjectCache;
    use crate::io::error as io_error;
    use crate::io::file_system::FileIdentity;
    use crate::io::sync::Arc;
    use crate::io::sync::Mutex;
    use crate::io::sync::MutexGuard;
    use crate::io::sync::atomic::AtomicBool;
    use crate::io::sync::atomic::Ordering;
    use crate::io::sync::thread;
    use crate::io::time::Clock;

    fn test_cache() -> Arc<ObjectCache> {
        let policy: Arc<dyn PlacementPolicy> =
            Arc::new(ClockPolicy::new(NonZeroU32::MIN, NonZeroU32::MIN));
        Arc::new(
            ObjectCache::open(
                NonZeroU32::MIN,
                None,
                policy,
                None,
                Clock::default(),
                #[cfg(feature = "simulation")]
                None,
            )
            .unwrap(),
        )
    }

    fn wait_until(mut ready: impl FnMut() -> bool) {
        while !ready() {
            thread::sleep(Duration::from_millis(1));
        }
    }

    fn lock_sessions(sessions: &Mutex<Vec<Session>>) -> MutexGuard<'_, Vec<Session>> {
        sessions.lock().unwrap_or_else(PoisonError::into_inner)
    }

    struct AcceptorFixture {
        sock: std::path::PathBuf,
        stopping: Arc<AtomicBool>,
        wake: ShutdownWake,
        sessions: Arc<Mutex<Vec<Session>>>,
        acceptor: Acceptor,
    }

    impl AcceptorFixture {
        fn new(
            dir: &tempfile::TempDir,
            cache: &Arc<ObjectCache>,
            name: &str,
            user: Uid,
            max_live_sessions: usize,
        ) -> Self {
            let sock = dir.path().join(name);
            let listener = UnixListener::bind(&sock).unwrap();
            listener.set_nonblocking(true).unwrap();
            let (wake, bell) = ShutdownWake::pair().unwrap();
            let stopping = Arc::new(AtomicBool::new(false));
            let sessions: Arc<Mutex<Vec<Session>>> = Arc::default();
            let acceptor = Acceptor {
                listener,
                bell: Arc::new(bell),
                user,
                max_live_sessions,
                stopping: Arc::clone(&stopping),
                sessions: Arc::clone(&sessions),
                cache: Arc::clone(cache),
                first_file: FileIdentity::new(1, 1),
            };
            Self {
                sock,
                stopping,
                wake,
                sessions,
                acceptor,
            }
        }
    }

    fn spawn_session(
        cache: &Arc<ObjectCache>,
        owner_end: UnixStream,
        io_timeout: Duration,
    ) -> thread::JoinHandle<io_error::Result<()>> {
        let socket = FrameSocket::new(owner_end)
            .unwrap()
            .with_io_timeout(io_timeout)
            .unwrap();
        let session = ClientSession {
            socket: Arc::new(socket),
            stopping: Arc::default(),
            cache: Arc::clone(cache),
            first_file: FileIdentity::new(1, 1),
        };
        thread::spawn(move || {
            let mut frames = FrameReceiver::new(session.socket.try_clone().unwrap());
            let result = session.serve_reads(&mut frames, Some(super::OwnerRegion::test_page()));
            session.socket.shut_down();
            result
        })
    }

    fn bound_eof_wait(stream: &UnixStream) {
        match stream.set_read_timeout(Some(Duration::from_secs(2))) {
            Ok(()) => {}
            #[cfg(target_vendor = "apple")]
            Err(err) if err.raw_os_error() == Some(libc::EINVAL) => {}
            Err(err) => panic!("set_read_timeout failed: {err}"),
        }
    }

    #[test]
    fn acceptor_rejects_mismatched_peer_uid() {
        let dir = tempfile::tempdir().unwrap();
        let cache = test_cache();
        let other_uid = Uid::from_raw(geteuid().as_raw().wrapping_add(1));
        let AcceptorFixture {
            sock: mismatch_sock,
            stopping,
            mut wake,
            sessions,
            acceptor,
        } = AcceptorFixture::new(&dir, &cache, "mismatch.sock", other_uid, 4);
        let accept_thread = thread::spawn(move || acceptor.run());

        let mut rejected = UnixStream::connect(&mismatch_sock).unwrap();
        bound_eof_wait(&rejected);
        let mut buf = [0_u8; 1];
        assert_eq!(rejected.read(&mut buf).unwrap(), 0);
        assert!(
            lock_sessions(&sessions).is_empty(),
            "no session thread may spawn for another UID"
        );
        stopping.store(true, Ordering::Release);
        wake.wake();
        accept_thread.join().unwrap();
    }

    #[test]
    fn the_listener_bell_interrupts_a_stalled_session_reply() {
        let dir = tempfile::tempdir().unwrap();
        let cache = test_cache();
        let AcceptorFixture {
            sock,
            stopping,
            mut wake,
            sessions,
            acceptor,
        } = AcceptorFixture::new(&dir, &cache, "stalled.sock", geteuid(), 1);
        let accept_thread = thread::spawn(move || acceptor.run());
        let mut client = UnixStream::connect(sock).unwrap();
        bound_eof_wait(&client);
        wait_until(|| !lock_sessions(&sessions).is_empty());
        let socket = lock_sessions(&sessions)[0].socket.upgrade().unwrap();
        let (sent, result) = std_mpsc::channel();
        let writer = thread::spawn(move || {
            sent.send(socket.send_all(&[vec![0; 8 << 20]])).unwrap();
        });
        client.read_exact(&mut [0]).unwrap();
        stopping.store(true, Ordering::Release);
        wake.wake();
        // Keep both socket ends open. Only the shared bell can interrupt this send and the
        // session thread's handshake receive.
        let error = result
            .recv_timeout(Duration::from_secs(3))
            .unwrap()
            .unwrap_err();
        assert_eq!(error.kind(), std::io::ErrorKind::BrokenPipe);
        writer.join().unwrap();
        accept_thread.join().unwrap();
        lock_sessions(&sessions)
            .pop()
            .unwrap()
            .thread
            .join()
            .unwrap();
        drop(client);
    }

    #[test]
    fn acceptor_caps_and_reaps_live_sessions() {
        let dir = tempfile::tempdir().unwrap();
        let cache = test_cache();
        let AcceptorFixture {
            sock: capped_sock,
            stopping,
            mut wake,
            sessions,
            acceptor,
        } = AcceptorFixture::new(&dir, &cache, "capped.sock", geteuid(), 1);
        let accept_thread = thread::spawn(move || acceptor.run());

        let first = UnixStream::connect(&capped_sock).unwrap();
        wait_until(|| !lock_sessions(&sessions).is_empty());

        let mut excess = UnixStream::connect(&capped_sock).unwrap();
        bound_eof_wait(&excess);
        let mut buf = [0_u8; 1];
        assert_eq!(
            excess.read(&mut buf).unwrap(),
            0,
            "excess connection dropped"
        );
        assert_eq!(lock_sessions(&sessions).len(), 1);

        drop(first);
        wait_until(|| {
            lock_sessions(&sessions)
                .iter()
                .all(|s| s.thread.is_finished())
        });
        let _admitted_after_reap = UnixStream::connect(&capped_sock).unwrap();
        wait_until(|| {
            let guard = lock_sessions(&sessions);
            guard.len() == 1 && !guard[0].thread.is_finished()
        });

        stopping.store(true, Ordering::Release);
        wake.wake();
        accept_thread.join().unwrap();
        for session in std::mem::take(&mut *lock_sessions(&sessions)) {
            if let Some(socket) = session.socket.upgrade() {
                socket.shut_down();
            }
            session.thread.join().unwrap();
        }
    }

    #[test]
    fn acceptor_exits_immediately_on_shutdown_during_backoff() {
        let dir = tempfile::tempdir().unwrap();
        let cache = test_cache();
        let AcceptorFixture {
            stopping, acceptor, ..
        } = AcceptorFixture::new(&dir, &cache, "backoff.sock", geteuid(), 1);
        let mut attempts = 0usize;
        let mut scripted = std::iter::from_fn(|| {
            attempts += 1;
            match attempts {
                1 => Some(Err(std::io::Error::from_raw_os_error(libc::EMFILE))),
                _ => {
                    panic!("acceptor must not re-enter accept after stopping is set during backoff")
                }
            }
        });
        acceptor.accept_loop(&mut scripted, || {
            stopping.store(true, Ordering::Release);
        });
        assert_eq!(attempts, 1);
    }

    #[test]
    fn owner_listener_wakes_without_reachable_socket_path() {
        let dir = tempfile::tempdir().unwrap();
        let cache = test_cache();
        // Pre-allocated wake descriptor exits the accept loop even when the socket path
        // is unlinked and no self-connect can succeed.
        let AcceptorFixture {
            sock: unlinked_sock,
            stopping,
            mut wake,
            acceptor,
            ..
        } = AcceptorFixture::new(&dir, &cache, "unlinked.sock", geteuid(), 1);
        std::fs::remove_file(&unlinked_sock).unwrap();
        assert!(UnixStream::connect(&unlinked_sock).is_err());
        let accept_thread = thread::spawn(move || acceptor.run());
        thread::sleep(Duration::from_millis(20));
        stopping.store(true, Ordering::Release);
        wake.wake();
        let (done_tx, done_rx) = std_mpsc::channel();
        thread::spawn(move || {
            accept_thread.join().unwrap();
            let _ = done_tx.send(());
        });
        done_rx
            .recv_timeout(Duration::from_secs(2))
            .expect("accept thread must wake via pre-allocated descriptor without connecting");

        // End-to-end `OwnerListener::drop` wakes without needing a reachable socket file.
        let owner_listener = OwnerListener::listen(Arc::clone(&cache), FileIdentity::new(7, 42))
            .unwrap()
            .unwrap();
        owner_listener.address.remove();
        let (done_tx, done_rx) = std_mpsc::channel();
        thread::spawn(move || {
            drop(owner_listener);
            let _ = done_tx.send(());
        });
        done_rx
            .recv_timeout(Duration::from_secs(2))
            .expect("OwnerListener::drop must complete without self-connect");
    }

    #[test]
    fn client_session_keeps_slow_open_reads_and_idle_sessions_alive_past_io_timeout() {
        for streaming in [false, true] {
            let cache = test_cache();
            let (mut client_end, owner_end) = UnixStream::pair().unwrap();
            let session = spawn_session(&cache, owner_end, Duration::from_millis(50));
            let payload = vec![0x5A; 4096];
            client_end
                .write_all(
                    &ClientFrame::StartRead {
                        call: 1,
                        read: 1,
                        path: bytes::Bytes::from_static(b"slow-read"),
                        e_tag: "v1".into(),
                        size: payload.len() as u64,
                        range: 0..payload.len() as u64,
                        intent: None,
                        output: None,
                    }
                    .encode(),
                )
                .unwrap();
            let mut client_frames =
                FrameReceiver::new(FrameSocket::new(client_end.try_clone().unwrap()).unwrap());
            let started = OwnerFrame::decode(
                client_frames
                    .receive(FrameSocket::MOST_BYTES)
                    .unwrap()
                    .unwrap(),
            )
            .unwrap();
            assert!(matches!(started, OwnerFrame::Started { call: 1, .. }));

            client_end
                .write_all(
                    &ClientFrame::TakeGets {
                        call: 2,
                        read: 1,
                        plan: ReadPlan::new(vec![PlannedGet::once(0..1)]),
                    }
                    .encode(),
                )
                .unwrap();
            let next = OwnerFrame::decode(
                client_frames
                    .receive(FrameSocket::MOST_BYTES)
                    .unwrap()
                    .unwrap(),
            )
            .unwrap();
            assert!(matches!(next, OwnerFrame::Next { call: 2, .. }));

            // Sleep well past `io_timeout` (50 ms) with either complete silence or one-way
            // streaming `Land` frames that produce no owner reply until `Commit`.
            for chunk in 0..4 {
                thread::sleep(Duration::from_millis(35));
                if streaming {
                    client_end
                        .write_all(
                            &ClientFrame::Land {
                                read: 1,
                                fetch: 0,
                                bytes: bytes::Bytes::copy_from_slice(
                                    &payload[chunk * 1024..(chunk + 1) * 1024],
                                ),
                            }
                            .encode(),
                        )
                        .unwrap();
                }
            }
            if !streaming {
                client_end
                    .write_all(
                        &ClientFrame::Land {
                            read: 1,
                            fetch: 0,
                            bytes: bytes::Bytes::from(payload.clone()),
                        }
                        .encode(),
                    )
                    .unwrap();
            }
            client_end
                .write_all(
                    &ClientFrame::Commit {
                        call: 3,
                        read: 1,
                        fetch: 0,
                    }
                    .encode(),
                )
                .unwrap();
            client_end
                .write_all(&ClientFrame::Finish { call: 4, read: 1 }.encode())
                .unwrap();

            assert_eq!(
                OwnerFrame::decode(
                    client_frames
                        .receive(FrameSocket::MOST_BYTES)
                        .unwrap()
                        .unwrap()
                )
                .unwrap(),
                OwnerFrame::Committed { call: 3 }
            );
            assert_eq!(
                OwnerFrame::decode(
                    client_frames
                        .receive(FrameSocket::MOST_BYTES)
                        .unwrap()
                        .unwrap()
                )
                .unwrap(),
                OwnerFrame::Served {
                    call: 4,
                    bytes: Some(bytes::Bytes::from(payload)),
                }
            );
            client_end
                .write_all(&ClientFrame::EndRead { read: 1 }.encode())
                .unwrap();
            assert_eq!(
                OwnerFrame::decode(
                    client_frames
                        .receive(FrameSocket::MOST_BYTES)
                        .unwrap()
                        .unwrap()
                )
                .unwrap(),
                OwnerFrame::Ended { read: 1 }
            );

            // Idle session past `io_timeout` stays alive too.
            thread::sleep(Duration::from_millis(120));
            client_end
                .write_all(
                    &ClientFrame::KnownSize {
                        call: 9,
                        path: bytes::Bytes::from_static(b"slow-read"),
                    }
                    .encode(),
                )
                .unwrap();
            assert_eq!(
                OwnerFrame::decode(
                    client_frames
                        .receive(FrameSocket::MOST_BYTES)
                        .unwrap()
                        .unwrap()
                )
                .unwrap(),
                OwnerFrame::KnownSize {
                    call: 9,
                    size: Some(4096)
                }
            );
            drop((client_frames, client_end));
            session.join().unwrap().unwrap();
        }
    }

    #[test]
    fn client_session_times_out_incomplete_frame_past_io_timeout() {
        let cache = test_cache();
        let (mut client_end, owner_end) = UnixStream::pair().unwrap();
        let session = spawn_session(&cache, owner_end, Duration::from_millis(50));
        client_end.write_all(&100u64.to_le_bytes()[..4]).unwrap();
        let err = session.join().unwrap().unwrap_err();
        assert!(matches!(
            &err,
            io_error::Error::Io(io_err) if io_err.kind() == std::io::ErrorKind::TimedOut
        ));
        drop(client_end);
    }

    #[test]
    fn session_waker_marks_idle_after_timeout_and_clears_on_wakeup() {
        let (mut client, socket) = UnixStream::pair().unwrap();
        let socket = FrameSocket::new(socket).unwrap();
        let waker = Arc::new(SessionWaker::new().unwrap());
        assert!(!waker.is_idle());

        assert!(
            !waker
                .wait_for(&socket, true, Some(Duration::from_millis(10)))
                .unwrap()
        );
        assert!(
            waker.is_idle(),
            "idle RECHECK timeout must skip SpinWait on subsequent polls"
        );

        client
            .write_all(&ClientFrame::EndRead { read: 1 }.encode())
            .unwrap();
        assert!(
            waker
                .wait_for(&socket, true, Some(Duration::from_millis(100)))
                .unwrap()
        );
        assert!(!waker.is_idle(), "socket activity restores active spinning");
    }

    #[test]
    fn batched_end_read_releases_heap_reservation_before_next_start_read() {
        let cache = test_cache();
        let mib = crate::cache::BLOCK_SIZE_U64;
        let payload = bytes::Bytes::from(vec![0xAB; mib as usize]);
        pollster::block_on(cache.admit_written(
            b"cached",
            "v1",
            mib,
            std::slice::from_ref(&payload),
        ));

        let (mut client_end, owner_end) = UnixStream::pair().unwrap();
        client_end
            .set_read_timeout(Some(Duration::from_secs(2)))
            .unwrap();
        let session = spawn_session(&cache, owner_end, Duration::from_secs(2));
        let start = |call, read, path: &'static [u8], size| ClientFrame::StartRead {
            call,
            read,
            path: bytes::Bytes::from_static(path),
            e_tag: "v1".into(),
            size,
            range: 0..size,
            intent: None,
            output: None,
        };

        // 1. Single batch: StartRead(1, 32 MiB) -> Finish(1) -> EndRead(1) -> StartRead(2, 1 MiB) -> Finish(2).
        let batch = [
            start(1, 1, b"missing-but-cacheable", 32 << 20).encode(),
            ClientFrame::Finish { call: 3, read: 1 }.encode(),
            ClientFrame::EndRead { read: 1 }.encode(),
            start(2, 2, b"cached", mib).encode(),
            ClientFrame::Finish { call: 4, read: 2 }.encode(),
        ]
        .concat();
        client_end.write_all(&batch).unwrap();

        let mut receiver =
            FrameReceiver::new(FrameSocket::new(client_end.try_clone().unwrap()).unwrap());
        let mut saw_ended_1 = false;
        let mut saw_started_2 = false;
        let mut saw_served_2 = false;
        while !(saw_ended_1 && saw_started_2 && saw_served_2) {
            let reply = OwnerFrame::decode(
                receiver
                    .receive(FrameSocket::MOST_BYTES)
                    .unwrap()
                    .expect("owner session reply"),
            )
            .unwrap();
            match reply {
                OwnerFrame::Ended { read: 1 } => saw_ended_1 = true,
                OwnerFrame::Started { call: 2, .. } => saw_started_2 = true,
                OwnerFrame::Served {
                    call: 4,
                    bytes: Some(bytes),
                } => {
                    assert_eq!(bytes, payload);
                    saw_served_2 = true;
                }
                OwnerFrame::Failed { call: 2 } => {
                    panic!("CR-D-45: StartRead(2) falsely hit MAX_HEAP_OUTPUT_BYTES")
                }
                _ => {}
            }
        }
        client_end
            .write_all(&ClientFrame::EndRead { read: 2 }.encode())
            .unwrap();
        assert_eq!(
            OwnerFrame::decode(receiver.receive(FrameSocket::MOST_BYTES).unwrap().unwrap())
                .unwrap(),
            OwnerFrame::Ended { read: 2 }
        );

        // 2. Two batches: StartRead(10, 32 MiB) is polled first so ReadOutput is allocated, then
        // [EndRead(10), StartRead(11, 32 MiB)] arrive together in one write.
        client_end
            .write_all(&start(10, 10, b"missing-2", 32 << 20).encode())
            .unwrap();
        assert!(matches!(
            OwnerFrame::decode(receiver.receive(FrameSocket::MOST_BYTES).unwrap().unwrap())
                .unwrap(),
            OwnerFrame::Started { call: 10, .. }
        ));
        let second_batch = [
            ClientFrame::EndRead { read: 10 }.encode(),
            start(11, 11, b"missing-3", 32 << 20).encode(),
            ClientFrame::EndRead { read: 11 }.encode(),
        ]
        .concat();
        client_end.write_all(&second_batch).unwrap();
        let mut ended_11 = false;
        while !ended_11 {
            match OwnerFrame::decode(receiver.receive(FrameSocket::MOST_BYTES).unwrap().unwrap())
                .unwrap()
            {
                OwnerFrame::Failed { call: 11 } => {
                    panic!("CR-D-45: StartRead(11) falsely failed after batched EndRead(10)")
                }
                OwnerFrame::Ended { read: 11 } => ended_11 = true,
                _ => {}
            }
        }
        drop((receiver, client_end));
        session.join().unwrap().unwrap();
    }

    #[test]
    fn client_session_rejects_oversized_incoming_client_frame() {
        let cache = test_cache();
        let (mut client_end, owner_end) = UnixStream::pair().unwrap();
        let session = spawn_session(&cache, owner_end, Duration::from_secs(2));

        // Claim an incoming ClientFrame larger than ClientSession::MOST_CLIENT_FRAME_BYTES (4 MiB).
        let oversized_len: u64 = (4 << 20) + 1;
        client_end.write_all(&oversized_len.to_le_bytes()).unwrap();
        let err = session.join().unwrap().unwrap_err();
        assert!(matches!(
            &err,
            io_error::Error::Io(io_err)
                if io_err.kind() == std::io::ErrorKind::InvalidData
        ));
        drop(client_end);
    }
}

#[test]
fn a_session_can_drop_the_owner_while_a_sibling_needs_its_policy_lock() {
    use std::num::NonZeroU32;
    #[cfg(not(feature = "shuttle"))]
    use std::sync::Barrier;

    use super::FrameReceiver;
    use super::OwnerFrame;
    use super::OwnerListener;
    use crate::cache::BlockKey;
    use crate::cache::cache_stores::shared::protocol::ClientRegion;
    use crate::cache::cache_stores::shared::protocol::Hello;
    use crate::cache::policy::Admit;
    use crate::cache::policy::BlockRead;
    use crate::cache::policy::DiskHit;
    use crate::cache::policy::MemoryVictim;
    use crate::cache::policy::PlacementPolicy;
    use crate::cache::policy::Tier;
    use crate::cache::storage::ObjectCache;
    use crate::io::file_system::FileSystem;
    use crate::io::sync::Arc;
    #[cfg(feature = "shuttle")]
    use crate::io::sync::Barrier;
    use crate::io::sync::Mutex;
    use crate::io::sync::mpsc;

    struct DropOwnerOnRead {
        owner: Mutex<Option<OwnerListener>>,
        both: Barrier,
        done: mpsc::Sender<()>,
    }

    impl PlacementPolicy for DropOwnerOnRead {
        fn on_memory_hit(&self, _: crate::cache::ChunkId, _: &BlockRead<'_>) {}
        fn on_disk_hit(&self, _: crate::cache::ChunkId, _: &BlockRead<'_>) -> DiskHit {
            DiskHit::Stay
        }
        fn on_remote_read(&self, read: &BlockRead<'_>) -> Admit {
            if read.path() == b"a" {
                let mut owner = self.owner.lock().unwrap();
                self.both.wait();
                self.both.wait();
                drop(owner.take().unwrap());
            } else {
                self.both.wait();
                assert!(self.owner.try_lock().is_err());
                self.both.wait();
                assert!(self.owner.lock().unwrap().is_none());
            }
            self.done.send(()).unwrap();
            Admit::Discard
        }
        fn on_admit(&self, _: Tier, _: crate::cache::ChunkId, _: BlockKey) {}
        fn pick_memory_victims(&self, _: usize) -> Vec<MemoryVictim> {
            Vec::new()
        }
        fn pick_disk_victims(&self, _: usize) -> Vec<crate::cache::ChunkId> {
            Vec::new()
        }
    }

    TestSchedule::once(|| {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("cache");
        let fs = FileSystem::default();
        let file = fs.open_cache_file(&path, false).unwrap();
        let identity = file.identity().unwrap();
        let (done, completed) = mpsc::channel();
        let policy = Arc::new(DropOwnerOnRead {
            owner: Mutex::new(None),
            both: Barrier::new(2),
            done,
        });
        let cache = Arc::new(
            ObjectCache::open(
                NonZeroU32::MIN,
                None,
                Arc::clone(&policy) as Arc<dyn PlacementPolicy>,
                None,
                Clock::default(),
                #[cfg(feature = "simulation")]
                None,
            )
            .unwrap(),
        );
        let listener = OwnerListener::listen(
            cache,
            identity,
            #[cfg(feature = "shuttle")]
            &super::Transport::default(),
        )
        .unwrap()
        .unwrap();
        let address = Arc::clone(&listener.address);
        *policy.owner.lock().unwrap() = Some(listener);

        let clients = [b"a", b"b"].map(|name| {
            let socket =
                FrameSocket::new(address.connect(rustix::process::geteuid()).unwrap()).unwrap();
            let file = fs.open_existing(&path, true).unwrap();
            let region = ClientRegion::make().unwrap();
            Hello::for_client(file, Some(&region))
                .unwrap()
                .send(&socket)
                .unwrap();
            let mut frames = FrameReceiver::new(socket.try_clone().unwrap());
            let welcome = frames.receive(FrameSocket::MOST_BYTES).unwrap().unwrap();
            assert!(matches!(
                OwnerFrame::decode(welcome).unwrap(),
                OwnerFrame::Welcome { .. }
            ));
            socket
                .send(
                    &ClientFrame::StartRead {
                        call: 1,
                        read: 1,
                        path: bytes::Bytes::from_static(name),
                        e_tag: "v1".into(),
                        size: 4096,
                        range: 0..4096,
                        intent: None,
                        output: None,
                    }
                    .encode(),
                )
                .unwrap();
            socket
        });
        for _ in &clients {
            #[cfg(not(feature = "shuttle"))]
            completed
                .recv_timeout(std::time::Duration::from_secs(3))
                .unwrap();
            #[cfg(feature = "shuttle")]
            completed.recv().unwrap();
        }
    });
}

#[cfg(feature = "object-store")]
#[test]
fn batched_starts_resolve_after_retirement_without_republishing_the_old_version() {
    use std::num::NonZeroU32;
    use std::task::Context;

    use super::ClientReads;
    use super::OwnerFrame;
    use crate::cache::cache_stores::shared::protocol::OwnedPathRetirement;
    use crate::cache::policy::ClockPolicy;
    use crate::cache::storage::ObjectCache;
    use crate::io::sync::Arc;

    TestSchedule::once(|| {
        let cache = ObjectCache::open(
            NonZeroU32::MIN,
            None,
            Arc::new(ClockPolicy::new(NonZeroU32::MIN, NonZeroU32::MIN)),
            None,
            Clock::default(),
            #[cfg(feature = "simulation")]
            None,
        )
        .unwrap();
        let mut reads = ClientReads::new(
            &cache,
            Some(OwnerRegion::test_page()),
            Arc::new(SessionWaker::new().unwrap()),
        );
        let start = |read, path| ClientFrame::StartRead {
            call: read,
            read,
            path: bytes::Bytes::from_static(path),
            e_tag: "v1".into(),
            size: 4096,
            range: 0..4096,
            intent: None,
            output: None,
        };
        let old = cache.resolve(b"b", Some("v1"), 4096).unwrap().version();
        reads.take(start(1, b"a")).unwrap();
        reads.take(start(2, b"b")).unwrap();
        reads
            .take(ClientFrame::ForgetPath {
                path: Box::from(&b"b"[..]),
                scope: OwnedPathRetirement::All,
            })
            .unwrap();
        // Another session or the owner can stage `"b"` before this session runs its tasks; the
        // retired `read 2` must bypass the cache rather than coalesce onto the new version.
        let (staged, staged_lease) = cache.resolve_provisional(b"b", Some("v1"), 4096).unwrap();
        assert_ne!(staged.version(), old);
        reads.take(start(3, b"b")).unwrap();
        reads.take(start(4, b"a")).unwrap();
        reads.run(&mut Context::from_waker(std::task::Waker::noop()));
        drop(staged_lease);
        let frames = reads.take_outgoing().unwrap();
        let version = |id| {
            frames
                .iter()
                .find_map(|frame| match frame {
                    OwnerFrame::Started { call, version, .. } if *call == id => Some(*version),
                    _ => None,
                })
                .unwrap()
        };
        assert!(
            frames.contains(&OwnerFrame::Uncacheable { call: 2 }),
            "retired StartRead must bypass the cache: {frames:?}"
        );
        assert_eq!(version(3), staged.version());
        assert_eq!(version(1), version(4));
    });
}

#[test]
fn client_reads_caps_open_reads_and_heap_output_bytes() {
    TestSchedule::once(|| {
        use std::num::NonZeroU32;
        use std::task::Context;
        use std::task::Waker;

        use super::ClientReads;
        use crate::cache::cache_stores::shared::protocol::OwnerFrame;
        use crate::cache::policy::ClockPolicy;
        use crate::cache::policy::PlacementPolicy;
        use crate::cache::storage::ObjectCache;
        use crate::io::sync::Arc;

        let policy: Arc<dyn PlacementPolicy> =
            Arc::new(ClockPolicy::new(NonZeroU32::MIN, NonZeroU32::MIN));
        let cache = Arc::new(
            ObjectCache::open(
                NonZeroU32::MIN,
                None,
                policy,
                None,
                Clock::default(),
                #[cfg(feature = "simulation")]
                None,
            )
            .unwrap(),
        );
        let waker = Arc::new(SessionWaker::new().unwrap());
        let task_waker = Waker::from(Arc::clone(&waker));
        let mut cx = Context::from_waker(&task_waker);
        let mut reads =
            ClientReads::new(&cache, Some(OwnerRegion::test_page()), Arc::clone(&waker));

        let start = |call, read, bytes| ClientFrame::StartRead {
            call,
            read,
            path: bytes::Bytes::from_static(b"a"),
            e_tag: "v1".into(),
            size: bytes,
            range: 0..bytes,
            intent: None,
            output: None,
        };

        // Single 1 GiB `output: None` read is refused immediately without reserving heap budget.
        reads.take(start(1, 1, 1 << 30)).unwrap();
        assert_eq!(
            reads.take_outgoing().unwrap(),
            vec![OwnerFrame::Failed { call: 1 }]
        );
        reads.take(ClientFrame::EndRead { read: 1 }).unwrap();
        assert_eq!(
            reads.take_outgoing().unwrap(),
            vec![OwnerFrame::Ended { read: 1 }]
        );

        // Uncacheable 16 MiB `output: None` reads return `Uncacheable` immediately without reserving heap budget.
        reads
            .take(ClientFrame::StartRead {
                call: 99,
                read: 99,
                path: bytes::Bytes::from_static(b"a"),
                e_tag: "v1".into(),
                size: u64::MAX,
                range: 0..(16 << 20),
                intent: None,
                output: None,
            })
            .unwrap();
        assert_eq!(
            reads.take_outgoing().unwrap(),
            vec![OwnerFrame::Uncacheable { call: 99 }]
        );
        reads.take(ClientFrame::EndRead { read: 99 }).unwrap();
        assert_eq!(
            reads.take_outgoing().unwrap(),
            vec![OwnerFrame::Ended { read: 99 }]
        );

        // Two 16 MiB `output: None` reads saturate the 32 MiB cap; a third is refused until one ends.
        reads.take(start(2, 2, 16 << 20)).unwrap();
        reads.take(start(3, 3, 16 << 20)).unwrap();
        reads.take(start(4, 4, 4096)).unwrap();
        assert_eq!(
            reads.take_outgoing().unwrap(),
            vec![OwnerFrame::Failed { call: 4 }]
        );
        reads.take(ClientFrame::EndRead { read: 4 }).unwrap();
        reads.take(ClientFrame::EndRead { read: 2 }).unwrap();
        reads.run(&mut cx);
        drop(reads.take_outgoing().unwrap());

        // Now 16 MiB is free again, so a 4 KiB read is accepted (no immediate Failed frame).
        reads.take(start(5, 5, 4096)).unwrap();
        assert!(reads.take_outgoing().unwrap().is_empty());

        // Reaching MAX_OPEN_READS disconnects the session cleanly on the next StartRead.
        let mut bounded = ClientReads::new(&cache, Some(OwnerRegion::test_page()), waker);
        for i in 0..ClientReads::MAX_OPEN_READS as u64 {
            bounded.take(start(i, i, 4096)).unwrap();
        }
        assert!(
            bounded
                .take(start(
                    ClientReads::MAX_OPEN_READS as u64,
                    ClientReads::MAX_OPEN_READS as u64,
                    4096,
                ))
                .is_err(),
            "exceeding MAX_OPEN_READS must disconnect the session"
        );
    });
}

#[test]
fn cancelled_heap_read_keeps_budget_reserved_until_in_flight_disk_read_drops_memory() {
    TestSchedule::once(|| {
        use std::num::NonZeroU32;
        use std::task::Context;
        use std::task::Waker;

        use super::ClientReads;
        use crate::cache::BLOCK_SIZE_U64;
        use crate::cache::cache_stores::shared::protocol::OwnerFrame;
        use crate::cache::policy::Admit;
        use crate::cache::policy::FixedPlacementPolicy;
        use crate::cache::policy::PlacementPolicy;
        use crate::cache::policy::TierSizes;
        use crate::cache::storage::CacheFiles;
        use crate::cache::storage::ObjectCache;
        use crate::io::io_worker::IoWorker;
        use crate::io::sync::Arc;

        #[cfg(feature = "shuttle")]
        let file = FileSystem::default()
            .open_cache_file(std::path::Path::new("heap-cap-cancel.cache"), false)
            .unwrap();
        #[cfg(not(feature = "shuttle"))]
        let file = OpenFile::from(tempfile::tempfile().unwrap());

        let io = IoWorker::new(NonZeroU32::new(4).unwrap(), vec![file]).unwrap();
        let worker = io.clone();
        let disk = CacheFiles::on(io, NonZeroU32::MIN, 4).unwrap();
        let policy: Arc<dyn PlacementPolicy> = Arc::new(FixedPlacementPolicy::new(
            TierSizes::new(NonZeroU32::MIN, NonZeroU32::new(4)),
            Admit::Disk,
        ));
        let cache = Arc::new(
            ObjectCache::open(
                NonZeroU32::MIN,
                Some(disk),
                policy,
                None,
                Clock::default(),
                #[cfg(feature = "simulation")]
                None,
            )
            .unwrap(),
        );

        let payload = bytes::Bytes::from(vec![0xAB; BLOCK_SIZE_U64 as usize]);
        #[cfg(feature = "shuttle")]
        shuttle::future::block_on(cache.admit_written(
            b"disk-file",
            "v1",
            BLOCK_SIZE_U64,
            &[payload],
        ));
        #[cfg(not(feature = "shuttle"))]
        pollster::block_on(cache.admit_written(b"disk-file", "v1", BLOCK_SIZE_U64, &[payload]));
        cache.wait_for_disk_writes();

        let waker = Arc::new(SessionWaker::new().unwrap());
        let task_waker = Waker::from(Arc::clone(&waker));
        let mut cx = Context::from_waker(&task_waker);
        let mut reads =
            ClientReads::new(&cache, Some(OwnerRegion::test_page()), Arc::clone(&waker));

        let pause = worker.pausing_next_read();

        reads
            .take(ClientFrame::StartRead {
                call: 1,
                read: 1,
                path: bytes::Bytes::from_static(b"disk-file"),
                e_tag: "v1".into(),
                size: BLOCK_SIZE_U64,
                range: 0..BLOCK_SIZE_U64,
                intent: None,
                output: None,
            })
            .unwrap();
        reads
            .take(ClientFrame::Finish { call: 2, read: 1 })
            .unwrap();
        reads.run(&mut cx);
        drop(reads.take_outgoing().unwrap());
        assert_eq!(reads.heap_output_bytes(), BLOCK_SIZE_U64);

        // Wait until `t4-io-worker` holds the lent `AlignedBuf` (`Arc<OutputMemory>`).
        pause.wait_until_started();

        // Client cancels read 1 while its disk read is still in flight.
        reads.take(ClientFrame::EndRead { read: 1 }).unwrap();
        reads.run(&mut cx);
        let outgoing = reads.take_outgoing().unwrap();
        assert!(
            outgoing.contains(&OwnerFrame::Ended { read: 1 }),
            "expected Ended frame for cancelled read, got {outgoing:?}"
        );

        // The 1 MiB heap output remains accounted against the 32 MiB cap while the disk read
        // still retains `Arc<OutputMemory>`, so a 32 MiB heap-backed read must be refused.
        assert_eq!(reads.heap_output_bytes(), BLOCK_SIZE_U64);
        reads
            .take(ClientFrame::StartRead {
                call: 3,
                read: 2,
                path: bytes::Bytes::from_static(b"other"),
                e_tag: "v1".into(),
                size: ClientReads::MAX_HEAP_OUTPUT_BYTES,
                range: 0..ClientReads::MAX_HEAP_OUTPUT_BYTES,
                intent: None,
                output: None,
            })
            .unwrap();
        assert_eq!(
            reads.take_outgoing().unwrap(),
            vec![OwnerFrame::Failed { call: 3 }]
        );
        reads.take(ClientFrame::EndRead { read: 2 }).unwrap();
        drop(reads.take_outgoing().unwrap());

        // Resume the paused disk read; once `t4-io-worker` drops the final `Arc<OutputMemory>`,
        // the 1 MiB reservation is released and a full 32 MiB read is accepted.
        pause.resume();
        #[cfg(not(feature = "shuttle"))]
        {
            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
            while reads.heap_output_bytes() != 0 && std::time::Instant::now() < deadline {
                thread::sleep(std::time::Duration::from_millis(1));
            }
        }
        #[cfg(feature = "shuttle")]
        while reads.heap_output_bytes() != 0 {
            thread::yield_now();
        }
        assert_eq!(reads.heap_output_bytes(), 0);

        reads
            .take(ClientFrame::StartRead {
                call: 4,
                read: 3,
                path: bytes::Bytes::from_static(b"other"),
                e_tag: "v1".into(),
                size: ClientReads::MAX_HEAP_OUTPUT_BYTES,
                range: 0..ClientReads::MAX_HEAP_OUTPUT_BYTES,
                intent: None,
                output: None,
            })
            .unwrap();
        assert!(reads.take_outgoing().unwrap().is_empty());
        assert_eq!(
            reads.heap_output_bytes(),
            ClientReads::MAX_HEAP_OUTPUT_BYTES
        );

        reads.take(ClientFrame::EndRead { read: 3 }).unwrap();
        reads.run(&mut cx);
        drop(reads.take_outgoing().unwrap());
        assert_eq!(reads.heap_output_bytes(), 0);

        // Verify that a warm disk hit served through `ClientReads` (`FuturesUnordered`) wakes the
        // session task inline on `t4-io-worker` with zero dispatches through `t4-io-waker`.
        let relayed_before = worker.relayed_read_wakes();
        reads
            .take(ClientFrame::StartRead {
                call: 5,
                read: 4,
                path: bytes::Bytes::from_static(b"disk-file"),
                e_tag: "v1".into(),
                size: BLOCK_SIZE_U64,
                range: 0..4096,
                intent: None,
                output: None,
            })
            .unwrap();
        reads
            .take(ClientFrame::Finish { call: 6, read: 4 })
            .unwrap();
        let mut served_4k = false;
        while !served_4k {
            reads.run(&mut cx);
            for frame in reads.take_outgoing().unwrap() {
                if let OwnerFrame::Served {
                    call: 6,
                    bytes: Some(bytes),
                } = frame
                {
                    assert_eq!(bytes.len(), 4096);
                    served_4k = true;
                }
            }
            if !served_4k {
                thread::yield_now();
            }
        }
        assert_eq!(
            worker.relayed_read_wakes(),
            relayed_before,
            "ClientReads disk reads must wake inline without hopping through t4-io-waker"
        );
        reads.take(ClientFrame::EndRead { read: 4 }).unwrap();
        reads.run(&mut cx);
        drop(reads.take_outgoing().unwrap());
    });
}

#[test]
fn client_reads_caps_queued_inbox_bytes_and_frames_and_releases_on_drain_or_end() {
    TestSchedule::once(|| {
        use std::num::NonZeroU32;
        use std::task::Context;
        use std::task::Waker;

        use super::ClientReads;
        use crate::cache::BLOCK_SIZE;
        use crate::cache::policy::ClockPolicy;
        use crate::cache::policy::PlacementPolicy;
        use crate::cache::policy::PlannedGet;
        use crate::cache::policy::ReadPlan;
        use crate::cache::storage::ObjectCache;
        use crate::io::sync::Arc;

        let policy: Arc<dyn PlacementPolicy> =
            Arc::new(ClockPolicy::new(NonZeroU32::MIN, NonZeroU32::MIN));
        let cache = Arc::new(
            ObjectCache::open(
                NonZeroU32::MIN,
                None,
                policy,
                None,
                Clock::default(),
                #[cfg(feature = "simulation")]
                None,
            )
            .unwrap(),
        );
        let waker = Arc::new(SessionWaker::new().unwrap());
        let task_waker = Waker::from(Arc::clone(&waker));
        let mut cx = Context::from_waker(&task_waker);

        let start = |read| ClientFrame::StartRead {
            call: read,
            read,
            path: bytes::Bytes::from_static(b"flood"),
            e_tag: "v1".into(),
            size: 1 << 20,
            range: 0..4096,
            intent: None,
            output: None,
        };

        // 1. Byte cap: 32 x 1 MiB queued `Land` frames reach 32 MiB; the next byte disconnects.
        let mut reads =
            ClientReads::new(&cache, Some(OwnerRegion::test_page()), Arc::clone(&waker));
        reads.take(start(1)).unwrap();
        let one_mib = bytes::Bytes::from(vec![0x33; BLOCK_SIZE]);
        for _ in 0..32 {
            reads
                .take(ClientFrame::Land {
                    read: 1,
                    fetch: 0,
                    bytes: one_mib.clone(),
                })
                .unwrap();
        }
        assert_eq!(
            reads.queued_inbox_bytes(),
            ClientReads::MAX_QUEUED_INBOX_BYTES
        );
        // A complete frame waits for inbox space without a mid-frame deadline.
        #[cfg(not(feature = "shuttle"))]
        {
            use super::ClientSession;
            use crate::cache::cache_stores::shared::protocol::FrameReceiver;

            assert!(reads.is_inbox_backpressured());
            let (mut client, socket) = UnixStream::pair().unwrap();
            let mut frames = FrameReceiver::new(FrameSocket::new(socket).unwrap());
            client
                .write_all(&ClientFrame::ForgetAllPaths.encode())
                .unwrap();
            drop(client);
            let most = ClientSession::MOST_CLIENT_FRAME_BYTES;
            while !frames.has_ready_frame(most) {
                assert!(frames.fill().unwrap());
            }
            assert_eq!(frames.incomplete_frame_remaining(most), None);
        }
        assert!(
            reads
                .take(ClientFrame::Land {
                    read: 1,
                    fetch: 0,
                    bytes: bytes::Bytes::from_static(&[1]),
                })
                .is_err(),
            "exceeding MAX_QUEUED_INBOX_BYTES must disconnect the misbehaving session"
        );
        // Ending the read immediately releases all 32 MiB of queued inbox charges.
        reads.take(ClientFrame::EndRead { read: 1 }).unwrap();
        assert_eq!(reads.queued_inbox_bytes(), 0);

        // 2. Popping queued frames during `run()` releases inbox budget for subsequent frames.
        let mut active =
            ClientReads::new(&cache, Some(OwnerRegion::test_page()), Arc::clone(&waker));
        active.take(start(2)).unwrap();
        active.run(&mut cx);
        active
            .take(ClientFrame::TakeGets {
                call: 20,
                read: 2,
                plan: ReadPlan::new(vec![PlannedGet::once(0..1)]),
            })
            .unwrap();
        active.run(&mut cx);
        active
            .take(ClientFrame::Land {
                read: 2,
                fetch: 0,
                bytes: one_mib,
            })
            .unwrap();
        assert_eq!(active.queued_inbox_bytes(), BLOCK_SIZE as u64);
        active.run(&mut cx);
        assert_eq!(
            active.queued_inbox_bytes(),
            0,
            "popping Land in ServedRead::next_frame must release inbox byte charge"
        );

        // 3. Frame count cap: flooding > 4,096 empty frames also disconnects.
        let mut empty_flood = ClientReads::new(&cache, Some(OwnerRegion::test_page()), waker);
        empty_flood.take(start(3)).unwrap();
        for _ in 0..ClientReads::MAX_QUEUED_INBOX_FRAMES {
            empty_flood
                .take(ClientFrame::Land {
                    read: 3,
                    fetch: 0,
                    bytes: bytes::Bytes::new(),
                })
                .unwrap();
        }
        assert!(
            empty_flood
                .take(ClientFrame::Land {
                    read: 3,
                    fetch: 0,
                    bytes: bytes::Bytes::new(),
                })
                .is_err(),
            "exceeding MAX_QUEUED_INBOX_FRAMES must disconnect"
        );
    });
}

fn cache_with_two_paths() -> ObjectCache {
    use std::num::NonZeroU32;

    use crate::cache::policy::ClockPolicy;
    use crate::cache::policy::PlacementPolicy;
    use crate::cache::storage::ObjectCache;

    let policy: Arc<dyn PlacementPolicy> =
        Arc::new(ClockPolicy::new(NonZeroU32::new(2).unwrap(), None));
    let cache = ObjectCache::open(
        NonZeroU32::new(2).unwrap(),
        None,
        policy,
        None,
        Clock::default(),
        #[cfg(feature = "simulation")]
        None,
    )
    .unwrap();
    let _ = cache.resolve(b"p1", Some("v1"), 4096).unwrap();
    let _ = cache.resolve(b"p2", Some("v1"), 8192).unwrap();

    cache
}

fn pending_reply() -> (UnixStream, super::ClientSession, super::FrameReceiver) {
    let (mut client, socket) = UnixStream::pair().unwrap();
    let session = super::ClientSession {
        socket: Arc::new(FrameSocket::new(socket).unwrap()),
        stopping: Arc::new(AtomicBool::new(false)),
        cache: Arc::new(cache_with_two_paths()),
        first_file: FileIdentity::new(1, 1),
    };
    let mut frames = super::FrameReceiver::new(session.socket.try_clone().unwrap());
    client
        .write_all(
            &ClientFrame::KnownSize {
                call: 1,
                path: b"p1".as_slice().into(),
            }
            .encode(),
        )
        .unwrap();
    // Stage the request before the client sends the retirement.
    while !frames.has_ready_frame(super::ClientSession::MOST_CLIENT_FRAME_BYTES) {
        assert!(frames.fill().unwrap());
    }
    (client, session, frames)
}

#[test]
fn close_skips_read_work_between_retirements() {
    use crate::cache::cache_stores::shared::protocol::OwnedPathRetirement;

    TestSchedule::once(|| {
        let (mut client, session, mut frames) = pending_reply();
        let mut reads = super::ClientReads::new(
            &session.cache,
            Some(OwnerRegion::test_page()),
            Arc::new(SessionWaker::new().unwrap()),
        );
        let forget = |path: &'static [u8]| ClientFrame::ForgetPath {
            path: path.into(),
            scope: OwnedPathRetirement::All,
        };
        let start = ClientFrame::StartRead {
            call: 2,
            read: 1,
            path: b"new".as_slice().into(),
            e_tag: "v".into(),
            size: 4096,
            range: 0..4096,
            intent: None,
            output: None,
        };
        for frame in [
            forget(b"p1"),
            start.clone(),
            ClientFrame::Finish { call: 3, read: 1 },
            forget(b"p2"),
        ] {
            client.write_all(&frame.encode()).unwrap();
        }
        frames.fill_queued(super::ClientSession::MOST_CLIENT_FRAME_BYTES);
        super::ClientSession::drain_closing_retirements(&mut frames, &mut reads).unwrap();
        assert_eq!(session.cache.known_size(b"p1"), None);
        assert_eq!(session.cache.known_size(b"p2"), None);
        assert!(reads.take_outgoing().unwrap().is_empty());
        reads
            .take(start)
            .expect("the drain left the read number unused");
    });
}

#[test]
fn failed_reply_drains_retirements_after_close() {
    TestSchedule::once(|| {
        use crate::cache::cache_stores::shared::protocol::OwnedPathRetirement;
        for retirement in [
            ClientFrame::ForgetPath {
                path: b"p1".as_slice().into(),
                scope: OwnedPathRetirement::All,
            },
            ClientFrame::ForgetAllPaths,
        ] {
            let (mut client, session, mut frames) = pending_reply();
            assert_eq!(session.cache.known_size(b"p1"), Some(4096));
            client.write_all(&retirement.encode()).unwrap();
            client.write_all(&u64::MAX.to_le_bytes()).unwrap();
            drop(client);
            let error = session.serve_reads(&mut frames, None).unwrap_err();
            assert!(
                matches!(&error, io_error::Error::Io(e) if matches!(e.kind(), std::io::ErrorKind::BrokenPipe | std::io::ErrorKind::ConnectionReset)),
                "{error}"
            );
            assert_eq!(session.cache.known_size(b"p1"), None);
            assert_eq!(
                session.cache.known_size(b"p2"),
                matches!(retirement, ClientFrame::ForgetPath { .. }).then_some(8192)
            );
        }
    });
}

#[cfg(not(feature = "shuttle"))]
#[test]
fn failed_reply_does_not_wait_for_a_partial_tail_or_eof() {
    use crate::cache::cache_stores::shared::protocol::OwnedPathRetirement;
    let (mut client, session, mut frames) = pending_reply();
    let retirement = ClientFrame::ForgetPath {
        path: b"p1".as_slice().into(),
        scope: OwnedPathRetirement::All,
    }
    .encode();
    // Split the header across the receiver and the socket.
    client.write_all(&retirement[..4]).unwrap();
    assert!(frames.fill().unwrap());
    client.write_all(&retirement[4..]).unwrap();
    client
        .write_all(&ClientFrame::ForgetAllPaths.encode()[..4])
        .unwrap();
    client.shutdown(std::net::Shutdown::Read).unwrap();
    // Darwin discards writes after peer SHUT_RD. Force EPIPE with the receive half still open.
    #[cfg(target_vendor = "apple")]
    rustix::net::shutdown(&*session.socket, rustix::net::Shutdown::Write).unwrap();
    let (done, result) = std_mpsc::channel();
    let owner = thread::spawn(move || {
        let error = session.serve_reads(&mut frames, None).unwrap_err();
        done.send((error, session.cache.known_size(b"p1"))).unwrap();
    });
    let (error, size) = result
        .recv_timeout(std::time::Duration::from_secs(2))
        .unwrap();
    drop(client);
    owner.join().unwrap();
    assert!(
        matches!(&error, io_error::Error::Io(e) if e.kind() == std::io::ErrorKind::BrokenPipe),
        "{error}"
    );
    assert_eq!(size, None);
}

#[test]
fn client_reads_executes_protocol_v7_forgets_without_object_store_feature() {
    TestSchedule::once(|| {
        use std::task::Context;
        use std::task::Waker;

        use super::ClientReads;
        use crate::cache::cache_stores::shared::protocol::OwnedPathRetirement;
        use crate::cache::cache_stores::shared::protocol::OwnerFrame;
        let cache = cache_with_two_paths();
        let waker = Arc::new(SessionWaker::new().unwrap());
        let task_waker = Waker::from(Arc::clone(&waker));
        let mut cx = Context::from_waker(&task_waker);
        let mut reads = ClientReads::new(&cache, None, waker);

        reads
            .take(ClientFrame::ForgetPath {
                path: b"p1".as_slice().into(),
                scope: OwnedPathRetirement::All,
            })
            .unwrap();
        reads
            .take(ClientFrame::KnownSize {
                call: 1,
                path: b"p1".as_slice().into(),
            })
            .unwrap();
        reads
            .take(ClientFrame::KnownSize {
                call: 2,
                path: b"p2".as_slice().into(),
            })
            .unwrap();
        reads.run(&mut cx);
        assert_eq!(
            reads.take_outgoing().unwrap(),
            vec![
                OwnerFrame::KnownSize {
                    call: 1,
                    size: None
                },
                OwnerFrame::KnownSize {
                    call: 2,
                    size: Some(8192)
                },
            ],
            "owner must honor protocol-v7 ForgetPath even when compiled without object-store"
        );

        reads.take(ClientFrame::ForgetAllPaths).unwrap();
        reads
            .take(ClientFrame::KnownSize {
                call: 3,
                path: b"p2".as_slice().into(),
            })
            .unwrap();
        reads.run(&mut cx);
        assert_eq!(
            reads.take_outgoing().unwrap(),
            vec![OwnerFrame::KnownSize {
                call: 3,
                size: None
            }],
            "owner must honor protocol-v7 ForgetAllPaths even when compiled without object-store"
        );
    });
}

#[test]
fn oversized_abort_discards_queued_spans_before_the_reply_and_preserves_replacements() {
    use std::task::Context;
    use std::task::Waker;

    use super::ClientReads;
    use super::OwnerFrame;
    use crate::cache::cache_stores::shared::protocol::SpanName;
    use crate::cache::policy::PlannedGet;
    use crate::cache::policy::ReadPlan;

    TestSchedule::once(|| {
        for replace in [false, true] {
            let cache = cache_with_two_paths();
            let mut reads = ClientReads::new(
                &cache,
                Some(OwnerRegion::test_page()),
                Arc::new(SessionWaker::new().unwrap()),
            );
            let mut cx = Context::from_waker(Waker::noop());
            reads
                .take(ClientFrame::StartRead {
                    call: 1,
                    read: 1,
                    path: bytes::Bytes::from_static(b"p1"),
                    e_tag: "v1".into(),
                    size: 4096,
                    range: 0..4096,
                    intent: None,
                    output: None,
                })
                .unwrap();
            reads.run(&mut cx);
            reads
                .take(ClientFrame::TakeGets {
                    call: 2,
                    read: 1,
                    plan: ReadPlan::new(vec![PlannedGet::once(0..1)]),
                })
                .unwrap();
            reads.run(&mut cx);
            drop(reads.take_outgoing().unwrap());
            reads
                .take(ClientFrame::LandStaged {
                    read: 1,
                    fetch: 0,
                    staged: SpanName::new(0, 4095),
                })
                .unwrap();
            reads
                .take(ClientFrame::Land {
                    read: 1,
                    fetch: 0,
                    bytes: bytes::Bytes::from_static(b"x"),
                })
                .unwrap();
            reads
                .take(ClientFrame::Commit {
                    call: 3,
                    read: 1,
                    fetch: 0,
                })
                .unwrap();
            assert_eq!(reads.queued_inbox_bytes(), 1);
            if replace {
                let _ = cache.resolve(b"p1", Some("v1"), 8192).unwrap();
            }
            reads
                .take(ClientFrame::Oversized { call: 4, read: 1 })
                .unwrap();
            assert_eq!(reads.queued_inbox_bytes(), 0);
            assert_eq!(cache.known_size(b"p1"), replace.then_some(8192));
            reads.run(&mut cx);
            assert_eq!(
                reads.take_outgoing().unwrap(),
                [OwnerFrame::Failed { call: 4 }]
            );
            reads.take(ClientFrame::EndRead { read: 1 }).unwrap();
        }
    });
}
