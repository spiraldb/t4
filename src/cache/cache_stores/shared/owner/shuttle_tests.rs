//! Drive the production session loop through the shutdown ordering of 57bf283.
use std::num::NonZeroU32;
use std::sync::Arc as Shared;
use std::sync::atomic::Ordering;

use bytes::Bytes;

use super::ClientSession;
use super::FrameReceiver;
use super::FrameSocket;
use crate::cache::cache_stores::shared::protocol::ClientFrame;
use crate::cache::cache_stores::shared::protocol::NextStep;
use crate::cache::cache_stores::shared::protocol::OwnerFrame;
use crate::cache::policy::ClockPolicy;
use crate::cache::policy::PlacementPolicy;
use crate::cache::policy::PlannedGet;
use crate::cache::policy::ReadPlan;
use crate::cache::storage::CacheFiles;
use crate::cache::storage::ObjectCache;
use crate::io::error as io_error;
use crate::io::file_system::FileIdentity;
use crate::io::sync::Arc;
use crate::io::sync::atomic::AtomicBool;
use crate::io::sync::thread;
use crate::io::test_schedule::TestSchedule;

struct SessionPeer {
    socket: FrameSocket,
    frames: FrameReceiver,
    serving: thread::JoinHandle<()>,
}
impl SessionPeer {
    fn start(cache: Arc<ObjectCache>, stopping: Shared<AtomicBool>) -> Self {
        let (socket, owner) = FrameSocket::pair().unwrap();
        let serving = thread::spawn(move || {
            let session = ClientSession {
                socket: Shared::new(owner),
                stopping,
                cache,
                first_file: FileIdentity::new(1, 1),
            };
            let mut frames = FrameReceiver::new(session.socket.try_clone().unwrap());
            session
                .serve_reads(&mut frames, Some(super::OwnerRegion::test_page()))
                .unwrap();
            session.socket.shut_down();
        });
        Self {
            frames: FrameReceiver::new(socket.try_clone().unwrap()),
            socket,
            serving,
        }
    }
    fn send(&self, frame: ClientFrame) {
        self.socket.send(&frame.encode()).unwrap();
    }
    fn answer(&mut self) -> Option<OwnerFrame> {
        self.frames
            .receive(FrameSocket::MOST_BYTES)
            .unwrap()
            .map(|body| OwnerFrame::decode(body).unwrap())
    }
    fn start_read(&self) {
        self.send(ClientFrame::StartRead {
            call: 1,
            read: 1,
            path: Bytes::from_static(b"a"),
            e_tag: "v1".into(),
            size: 64,
            spans: std::iter::once(0..64).collect(),
            intent: None,
            output: None,
        });
    }
    fn cache() -> Arc<ObjectCache> {
        let disk = CacheFiles::in_memory(NonZeroU32::MIN, NonZeroU32::MIN, 1).unwrap();
        let policy: Arc<dyn PlacementPolicy> = Arc::new(ClockPolicy::new(1, NonZeroU32::MIN));
        Arc::new(ObjectCache::new(NonZeroU32::MIN, disk, policy).unwrap())
    }
}

#[test]
fn a_stopping_owner_never_hands_a_departing_sessions_claim_to_another_client() {
    TestSchedule::iterations(16, || {
        let cache = SessionPeer::cache();
        let stopping = Shared::new(AtomicBool::new(false));
        let mut fetching = SessionPeer::start(Arc::clone(&cache), Shared::clone(&stopping));
        fetching.start_read();
        assert!(matches!(
            fetching.answer(),
            Some(OwnerFrame::Started {
                next: NextStep::Plan(_),
                ..
            })
        ));
        fetching.send(ClientFrame::TakeGets {
            call: 2,
            read: 1,
            plan: ReadPlan::new(vec![PlannedGet::once(0..1)]),
        });
        assert!(matches!(
            fetching.answer(),
            Some(OwnerFrame::Next {
                next: NextStep::Fetch(_),
                ..
            })
        ));

        let mut waiting = SessionPeer::start(Arc::clone(&cache), Shared::clone(&stopping));
        waiting.start_read();
        assert!(matches!(
            waiting.answer(),
            Some(OwnerFrame::Started {
                next: NextStep::Plan(_),
                ..
            })
        ));
        waiting.send(ClientFrame::TakeGets {
            call: 2,
            read: 1,
            plan: ReadPlan::new(vec![]),
        });
        assert!(matches!(
            waiting.answer(),
            Some(OwnerFrame::Next {
                next: NextStep::Fetch(_),
                ..
            })
        ));
        waiting.send(ClientFrame::Finish { call: 3, read: 1 });
        // A claim already in flight is found while locating the read. The
        // waiting session must register before the claiming session ends.
        while cache.waiting_reads() == 0 {
            thread::yield_now();
        }
        stopping.store(true, Ordering::Release);
        fetching.socket.shut_down();
        fetching.serving.join().unwrap();

        // Keep the later socket open. This is a legal pause between the
        // listener's successive shutdowns. The fixed loop closes it; the
        // reverted loop sends a fresh fetch for the abandoned claim.
        let answer = waiting.answer();
        waiting.socket.shut_down();
        waiting.serving.join().unwrap();
        drop(fetching.socket);
        drop(fetching.frames);
        drop(waiting.socket);
        drop(waiting.frames);
        drop(cache);
        assert_eq!(
            answer, None,
            "a departing owner must not authorize another GET"
        );
    });
}

#[test]
fn closing_client_trailing_forget_after_pending_reply_always_retires_path() {
    use crate::cache::cache_stores::shared::protocol::OwnedPathRetirement;

    TestSchedule::iterations(32, || {
        let cache = SessionPeer::cache();
        let _ = cache.resolve(b"p1", Some("v1"), 4096).unwrap();
        let _ = cache.resolve(b"p2", Some("v1"), 8192).unwrap();
        let stopping = Shared::new(AtomicBool::new(false));
        let (client_socket, owner_socket) = FrameSocket::pair().unwrap();

        let owner_cache = Arc::clone(&cache);
        let serving = thread::spawn(move || {
            let session = ClientSession {
                socket: Shared::new(owner_socket),
                stopping,
                cache: owner_cache,
                first_file: FileIdentity::new(1, 1),
            };
            let mut frames = FrameReceiver::new(session.socket.try_clone().unwrap());
            let result = session.serve_reads(&mut frames, None);
            assert!(
                result.is_ok()
                    || matches!(
                        &result,
                        Err(io_error::Error::Io(e))
                            if e.kind() == std::io::ErrorKind::BrokenPipe
                    ),
                "unexpected owner session result: {result:?}"
            );
            session.socket.shut_down();
        });

        let client = thread::spawn(move || {
            client_socket
                .send(
                    &ClientFrame::KnownSize {
                        call: 1,
                        path: b"p1".as_slice().into(),
                        e_tag: None,
                    }
                    .encode(),
                )
                .unwrap();
            client_socket
                .send(
                    &ClientFrame::ForgetPath {
                        path: b"p1".as_slice().into(),
                        scope: OwnedPathRetirement::All,
                    }
                    .encode(),
                )
                .unwrap();
            drop(client_socket);
        });

        client.join().unwrap();
        serving.join().unwrap();
        assert_eq!(cache.known_size(b"p1", None), None);
        assert_eq!(cache.known_size(b"p2", None), Some(8192));
    });
}
