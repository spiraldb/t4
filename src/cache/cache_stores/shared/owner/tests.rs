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
    use crate::io::sync::{Arc, Mutex, MutexGuard, thread};

    fn wait_until(mut ready: impl FnMut() -> bool) {
        while !ready() {
            std::thread::sleep(Duration::from_millis(1));
        }
    }
    fn lock_sessions(sessions: &Mutex<Vec<Session>>) -> MutexGuard<'_, Vec<Session>> {
        sessions.lock().unwrap_or_else(PoisonError::into_inner)
    }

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
    let make_acceptor = |name: &str, user: Uid, max_live_sessions: usize| {
        let sock = dir.path().join(name);
        let stopping = std::sync::Arc::new(AtomicBool::new(false));
        let sessions: std::sync::Arc<Mutex<Vec<Session>>> = std::sync::Arc::default();
        let acceptor = Acceptor {
            listener: UnixListener::bind(&sock).unwrap(),
            user,
            max_live_sessions,
            stopping: std::sync::Arc::clone(&stopping),
            sessions: std::sync::Arc::clone(&sessions),
            cache: Arc::clone(&cache),
            first_file: FileIdentity::new(1, 1),
        };
        (sock, stopping, sessions, acceptor)
    };
    let mut buf = [0_u8; 1];

    // 1. Mismatched peer UID is rejected before spawning any `"t4-session"` thread.
    let other_uid = Uid::from_raw(geteuid().as_raw().wrapping_add(1));
    let (mismatch_sock, stopping, sessions, acceptor) =
        make_acceptor("mismatch.sock", other_uid, 4);
    let accept_thread = thread::spawn(move || acceptor.run());

    let mut rejected = UnixStream::connect(&mismatch_sock).unwrap();
    rejected
        .set_read_timeout(Some(Duration::from_secs(2)))
        .unwrap();
    assert_eq!(rejected.read(&mut buf).unwrap(), 0);
    assert!(
        lock_sessions(&sessions).is_empty(),
        "no session thread may spawn for another UID"
    );
    stopping.store(true, Ordering::Release);
    let _ = UnixStream::connect(&mismatch_sock);
    accept_thread.join().unwrap();

    // 2. Live-session cap drops excess connections cleanly, and finished sessions are reaped.
    let (capped_sock, stopping, sessions, acceptor) = make_acceptor("capped.sock", geteuid(), 1);
    let accept_thread = thread::spawn(move || acceptor.run());

    let first = UnixStream::connect(&capped_sock).unwrap();
    wait_until(|| !lock_sessions(&sessions).is_empty());

    let mut excess = UnixStream::connect(&capped_sock).unwrap();
    excess
        .set_read_timeout(Some(Duration::from_secs(2)))
        .unwrap();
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
    let _ = UnixStream::connect(&capped_sock);
    accept_thread.join().unwrap();
    for session in std::mem::take(&mut *lock_sessions(&sessions)) {
        if let Some(socket) = session.socket.upgrade() {
            socket.shut_down();
        }
        session.thread.join().unwrap();
    }

    // 3. Shutdown during accept-error backoff exits immediately without re-entering `accept()`.
    let (_backoff_sock, stopping, _sessions, acceptor) =
        make_acceptor("backoff.sock", geteuid(), 1);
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
