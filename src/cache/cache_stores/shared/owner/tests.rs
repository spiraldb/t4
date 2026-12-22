#[cfg(feature = "shuttle")]
use super::FrameSocket as UnixStream;
use std::io::Write;
#[cfg(not(feature = "shuttle"))]
use std::os::unix::net::UnixStream;
use std::task::Wake;

use super::SessionWaker;
use crate::cache::cache_stores::shared::protocol::{ClientFrame, FrameSocket};

/// Many wakes before a wait end that wait, not the next.
#[test]
fn a_session_waits_for_its_socket_or_a_wake() {
    crate::io::test_schedule::TestSchedule::check(|| {
        let (mut client, socket) = UnixStream::pair().unwrap();
        let socket = FrameSocket::new(socket).unwrap();
        let waker = std::sync::Arc::new(SessionWaker::new().unwrap());

        waker.wake_by_ref();
        assert!(
            !waker.wait_for(&socket, None).unwrap(),
            "woken, the socket not ready"
        );
        let waking = std::sync::Arc::clone(&waker);
        let woken = crate::io::sync::thread::spawn(move || {
            waking.wake_by_ref();
        });
        assert!(!waker.wait_for(&socket, None).unwrap());
        woken.join().unwrap();

        for _ in 0..3 {
            waker.wake_by_ref();
        }
        assert!(!waker.wait_for(&socket, None).unwrap());
        let sending = crate::io::sync::thread::spawn(move || {
            client
                .write_all(&ClientFrame::EndRead { read: 1 }.encode())
                .unwrap();
            client
        });
        assert!(waker.wait_for(&socket, None).unwrap(), "the frame came");
        drop(sending.join().unwrap());
        assert!(waker.wait_for(&socket, None).unwrap(), "the close came");
    });
}

#[test]
fn a_frame_queued_wakes_the_session_from_another_thread_only() {
    crate::io::test_schedule::TestSchedule::check(|| {
        let (mut client, socket) = UnixStream::pair().unwrap();
        let socket = FrameSocket::new(socket).unwrap();
        let waker = std::sync::Arc::new(SessionWaker::new().unwrap());

        let waking = std::sync::Arc::clone(&waker);
        crate::io::sync::thread::spawn(move || waking.wake_to_send())
            .join()
            .unwrap();
        assert!(
            !waker.wait_for(&socket, None).unwrap(),
            "woken from another thread"
        );
        waker.wake_to_send();
        let sending = crate::io::sync::thread::spawn(move || {
            client
                .write_all(&ClientFrame::EndRead { read: 1 }.encode())
                .unwrap();
            client
        });
        assert!(
            waker.wait_for(&socket, None).unwrap(),
            "not woken by its own"
        );
        drop(sending.join().unwrap());
    });
}

#[cfg(not(feature = "shuttle"))]
mod acceptor_and_session_tests {
    use std::io::{Read, Write};
    use std::num::NonZeroU32;
    use std::os::unix::net::{UnixListener, UnixStream};
    use std::sync::PoisonError;
    use std::time::Duration;

    use rustix::fs::Uid;
    use rustix::process::geteuid;

    use super::super::{AcceptWake, Acceptor, ClientSession, OwnerListener, Session, SessionWaker};
    use crate::cache::cache_stores::shared::protocol::{
        ClientFrame, FrameReceiver, FrameSocket, OwnerFrame,
    };
    use crate::cache::policy::{ClockPolicy, PlacementPolicy, PlannedGet, ReadPlan};
    use crate::cache::storage::ObjectCache;
    use crate::io::file_system::FileIdentity;
    use crate::io::sync::atomic::{AtomicBool, Ordering};
    use crate::io::sync::{Arc, Mutex, MutexGuard, thread};

    fn test_cache() -> Arc<ObjectCache> {
        let policy: Arc<dyn PlacementPolicy> =
            Arc::new(ClockPolicy::new(NonZeroU32::MIN, NonZeroU32::MIN));
        Arc::new(
            ObjectCache::open(
                NonZeroU32::MIN,
                None,
                policy,
                None,
                crate::io::time::Clock::default(),
                #[cfg(feature = "simulation")]
                None,
            )
            .unwrap(),
        )
    }

    fn wait_until(mut ready: impl FnMut() -> bool) {
        while !ready() {
            std::thread::sleep(Duration::from_millis(1));
        }
    }

    fn lock_sessions(sessions: &Mutex<Vec<Session>>) -> MutexGuard<'_, Vec<Session>> {
        sessions.lock().unwrap_or_else(PoisonError::into_inner)
    }

    struct AcceptorFixture {
        sock: std::path::PathBuf,
        stopping: std::sync::Arc<AtomicBool>,
        wake: AcceptWake,
        sessions: std::sync::Arc<Mutex<Vec<Session>>>,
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
            let (wake, bell) = AcceptWake::pair().unwrap();
            let stopping = std::sync::Arc::new(AtomicBool::new(false));
            let sessions: std::sync::Arc<Mutex<Vec<Session>>> = std::sync::Arc::default();
            let acceptor = Acceptor {
                listener,
                bell,
                user,
                max_live_sessions,
                stopping: std::sync::Arc::clone(&stopping),
                sessions: std::sync::Arc::clone(&sessions),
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
    ) -> thread::JoinHandle<crate::io::error::Result<()>> {
        let socket = FrameSocket::new(owner_end)
            .unwrap()
            .with_io_timeout(io_timeout)
            .unwrap();
        let session = ClientSession {
            socket: std::sync::Arc::new(socket),
            stopping: std::sync::Arc::default(),
            cache: Arc::clone(cache),
            first_file: FileIdentity::new(1, 1),
        };
        thread::spawn(move || {
            let mut frames = FrameReceiver::new(session.socket.try_clone().unwrap());
            let result = session.serve_reads(&mut frames, None);
            session.socket.shut_down();
            result
        })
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
        rejected
            .set_read_timeout(Some(Duration::from_secs(2)))
            .unwrap();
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
        excess
            .set_read_timeout(Some(Duration::from_secs(2)))
            .unwrap();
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
        std::thread::sleep(Duration::from_millis(20));
        stopping.store(true, Ordering::Release);
        wake.wake();
        let (done_tx, done_rx) = std::sync::mpsc::channel();
        thread::spawn(move || {
            accept_thread.join().unwrap();
            let _ = done_tx.send(());
        });
        done_rx
            .recv_timeout(Duration::from_secs(2))
            .expect("accept thread must wake via pre-allocated descriptor without connecting");

        // End-to-end `OwnerListener::drop` wakes without needing a reachable socket file.
        let owner_listener =
            OwnerListener::listen(Arc::clone(&cache), FileIdentity::new(7, 42)).unwrap();
        owner_listener.address.remove();
        let (done_tx, done_rx) = std::sync::mpsc::channel();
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
                std::thread::sleep(Duration::from_millis(35));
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
            std::thread::sleep(Duration::from_millis(120));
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
            err,
            crate::io::error::Error::Io(ref io_err) if io_err.kind() == std::io::ErrorKind::TimedOut
        ));
        drop(client_end);
    }

    #[test]
    fn session_waker_marks_idle_after_timeout_and_clears_on_wakeup() {
        let (mut client, socket) = UnixStream::pair().unwrap();
        let socket = FrameSocket::new(socket).unwrap();
        let waker = std::sync::Arc::new(SessionWaker::new().unwrap());
        assert!(!waker.is_idle());

        assert!(
            !waker
                .wait_for(&socket, Some(Duration::from_millis(10)))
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
                .wait_for(&socket, Some(Duration::from_millis(100)))
                .unwrap()
        );
        assert!(!waker.is_idle(), "socket activity restores active spinning");
    }
}

#[test]
fn client_reads_caps_open_reads_and_heap_output_bytes() {
    crate::io::test_schedule::TestSchedule::once(|| {
        use std::num::NonZeroU32;
        use std::task::{Context, Waker};

        use super::ClientReads;
        use crate::cache::cache_stores::shared::protocol::OwnerFrame;
        use crate::cache::policy::{ClockPolicy, PlacementPolicy};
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
                crate::io::time::Clock::default(),
                #[cfg(feature = "simulation")]
                None,
            )
            .unwrap(),
        );
        let waker = std::sync::Arc::new(SessionWaker::new().unwrap());
        let task_waker = Waker::from(std::sync::Arc::clone(&waker));
        let mut cx = Context::from_waker(&task_waker);
        let mut reads = ClientReads::new(&cache, None, std::sync::Arc::clone(&waker));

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
        let _ = reads.take_outgoing().unwrap();

        // Now 16 MiB is free again, so a 4 KiB read is accepted (no immediate Failed frame).
        reads.take(start(5, 5, 4096)).unwrap();
        assert!(reads.take_outgoing().unwrap().is_empty());

        // Reaching MAX_OPEN_READS disconnects the session cleanly on the next StartRead.
        let mut bounded = ClientReads::new(&cache, None, waker);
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
    crate::io::test_schedule::TestSchedule::once(|| {
        use std::num::NonZeroU32;
        use std::task::{Context, Waker};

        use super::ClientReads;
        use crate::cache::BLOCK_SIZE_U64;
        use crate::cache::cache_stores::shared::protocol::OwnerFrame;
        use crate::cache::policy::{Admit, FixedPlacementPolicy, PlacementPolicy, TierSizes};
        use crate::cache::storage::{CacheFiles, ObjectCache};
        use crate::io::io_worker::IoWorker;
        use crate::io::sync::Arc;

        #[cfg(feature = "shuttle")]
        let file = crate::io::file_system::FileSystem::default()
            .open_cache_file(std::path::Path::new("heap-cap-cancel.cache"), false)
            .unwrap();
        #[cfg(not(feature = "shuttle"))]
        let file = crate::io::file_system::OpenFile::from(tempfile::tempfile().unwrap());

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
                crate::io::time::Clock::default(),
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

        let waker = std::sync::Arc::new(SessionWaker::new().unwrap());
        let task_waker = Waker::from(std::sync::Arc::clone(&waker));
        let mut cx = Context::from_waker(&task_waker);
        let mut reads = ClientReads::new(&cache, None, std::sync::Arc::clone(&waker));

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
        let _ = reads.take_outgoing().unwrap();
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
        let _ = reads.take_outgoing().unwrap();

        // Resume the paused disk read; once `t4-io-worker` drops the final `Arc<OutputMemory>`,
        // the 1 MiB reservation is released and a full 32 MiB read is accepted.
        pause.resume();
        #[cfg(not(feature = "shuttle"))]
        {
            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
            while reads.heap_output_bytes() != 0 && std::time::Instant::now() < deadline {
                std::thread::sleep(std::time::Duration::from_millis(1));
            }
        }
        #[cfg(feature = "shuttle")]
        while reads.heap_output_bytes() != 0 {
            crate::io::sync::thread::yield_now();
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
        let _ = reads.take_outgoing().unwrap();
        assert_eq!(reads.heap_output_bytes(), 0);
    });
}
