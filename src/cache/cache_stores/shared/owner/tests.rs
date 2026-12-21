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
#[test]
fn acceptor_rejects_mismatched_peer_uid_and_caps_and_reaps_live_sessions() {
    use crate::io::sync::atomic::{AtomicBool, Ordering};
    use std::io::Read;
    use std::num::NonZeroU32;
    use std::os::unix::net::UnixListener;
    use std::sync::PoisonError;
    use std::time::Duration;

    use rustix::fs::Uid;
    use rustix::process::geteuid;

    use super::{Acceptor, Session};
    use crate::cache::policy::{ClockPolicy, PlacementPolicy};
    use crate::cache::storage::ObjectCache;
    use crate::io::file_system::FileIdentity;
    use crate::io::sync::{Arc, Mutex, thread};

    let dir = tempfile::tempdir().unwrap();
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

    // 1. Mismatched peer UID is rejected before spawning any `"t4-session"` thread.
    let mismatch_sock = dir.path().join("mismatch.sock");
    let listener = UnixListener::bind(&mismatch_sock).unwrap();
    let stopping = std::sync::Arc::new(AtomicBool::new(false));
    let sessions: std::sync::Arc<Mutex<Vec<Session>>> = std::sync::Arc::default();
    let other_uid = Uid::from_raw(geteuid().as_raw().wrapping_add(1));
    let acceptor = Acceptor {
        listener,
        user: other_uid,
        max_live_sessions: 4,
        stopping: std::sync::Arc::clone(&stopping),
        sessions: std::sync::Arc::clone(&sessions),
        cache: Arc::clone(&cache),
        first_file: FileIdentity::new(1, 1),
    };
    let accept_thread = thread::spawn(move || acceptor.run());

    let mut rejected = UnixStream::connect(&mismatch_sock).unwrap();
    rejected
        .set_read_timeout(Some(Duration::from_secs(2)))
        .unwrap();
    let mut buf = [0_u8; 1];
    assert_eq!(rejected.read(&mut buf).unwrap(), 0);
    assert!(
        sessions
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .is_empty(),
        "no session thread may spawn for another UID"
    );
    stopping.store(true, Ordering::Release);
    let _ = UnixStream::connect(&mismatch_sock);
    accept_thread.join().unwrap();

    // 2. Live-session cap drops excess connections cleanly, and finished sessions are reaped.
    let capped_sock = dir.path().join("capped.sock");
    let listener = UnixListener::bind(&capped_sock).unwrap();
    let stopping = std::sync::Arc::new(AtomicBool::new(false));
    let sessions: std::sync::Arc<Mutex<Vec<Session>>> = std::sync::Arc::default();
    let acceptor = Acceptor {
        listener,
        user: geteuid(),
        max_live_sessions: 1,
        stopping: std::sync::Arc::clone(&stopping),
        sessions: std::sync::Arc::clone(&sessions),
        cache: Arc::clone(&cache),
        first_file: FileIdentity::new(1, 1),
    };
    let accept_thread = thread::spawn(move || acceptor.run());

    // Hold `first` open waiting for `Hello` so it occupies the single live session slot.
    let first = UnixStream::connect(&capped_sock).unwrap();
    while sessions
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .is_empty()
    {
        std::thread::sleep(Duration::from_millis(1));
    }

    let mut excess = UnixStream::connect(&capped_sock).unwrap();
    excess
        .set_read_timeout(Some(Duration::from_secs(2)))
        .unwrap();
    assert_eq!(
        excess.read(&mut buf).unwrap(),
        0,
        "excess connection dropped"
    );
    assert_eq!(
        sessions
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .len(),
        1
    );

    // Dropping `first` finishes its session thread; the next connection reaps it and takes the slot.
    drop(first);
    loop {
        let finished = sessions
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .iter()
            .all(|s| s.thread.is_finished());
        if finished {
            break;
        }
        std::thread::sleep(Duration::from_millis(1));
    }
    let _admitted_after_reap = UnixStream::connect(&capped_sock).unwrap();
    loop {
        let guard = sessions.lock().unwrap_or_else(PoisonError::into_inner);
        if guard.len() == 1 && !guard[0].thread.is_finished() {
            break;
        }
        drop(guard);
        std::thread::sleep(Duration::from_millis(1));
    }

    stopping.store(true, Ordering::Release);
    let _ = UnixStream::connect(&capped_sock);
    accept_thread.join().unwrap();
    for session in std::mem::take(&mut *sessions.lock().unwrap_or_else(PoisonError::into_inner)) {
        if let Some(socket) = session.socket.upgrade() {
            socket.shut_down();
        }
        session.thread.join().unwrap();
    }

    // 3. Shutdown triggered during accept-error backoff (when `wake()` also fails under `EMFILE`)
    // exits immediately without blocking in another `accept()`.
    let backoff_sock = dir.path().join("backoff.sock");
    let listener = UnixListener::bind(&backoff_sock).unwrap();
    let stopping = std::sync::Arc::new(AtomicBool::new(false));
    let acceptor = Acceptor {
        listener,
        user: geteuid(),
        max_live_sessions: 1,
        stopping: std::sync::Arc::clone(&stopping),
        sessions: std::sync::Arc::default(),
        cache,
        first_file: FileIdentity::new(1, 1),
    };
    let mut attempts = 0usize;
    let mut scripted = std::iter::from_fn(|| {
        attempts += 1;
        match attempts {
            1 => Some(Err(std::io::Error::from_raw_os_error(libc::EMFILE))),
            _ => panic!("acceptor must not re-enter accept after stopping is set during backoff"),
        }
    });
    acceptor.accept_loop(&mut scripted, || {
        stopping.store(true, Ordering::Release);
    });
    assert_eq!(attempts, 1);
}
