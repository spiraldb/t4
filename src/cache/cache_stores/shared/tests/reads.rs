use super::*;
use crate::cache::cache_stores::CacheStoreFetch;
use crate::cache::cache_stores::RoundEnd;
#[cfg(feature = "shuttle")]
use crate::cache::cache_stores::StoreRound;
#[cfg(feature = "shuttle")]
use crate::io::sync::Mutex;
use crate::io::sync::thread;
use crate::io::test_schedule::TestSchedule;

/// The owner limits the requested range independently of the object size.
#[cfg(feature = "shuttle")]
#[test]
fn a_read_longer_than_a_client_asks_fails_at_once() {
    TestSchedule::check(|| {
        let dir = TestDirectory::new();
        let inner = Arc::new(InMemory::new());
        let (_data, mut meta) = put_file(&inner, &Path::from("a"), MIB);
        let _owner = shared(&inner, &dir)
            .with_bypass_below(u64::MAX)
            .build()
            .unwrap();
        let (mut client, region) = RawClient::admitted_with_region(&dir);
        meta.size = MOST_READ_BYTES + 1;

        client.send(&start_read(1, &meta, 0..meta.size));
        assert_eq!(client.answer(), OwnerFrame::Failed { call: 100 });
        assert!(client.quiet(), "the client is still served");

        let span = region.span(crate::PAGE_SIZE_U64).unwrap();
        client.send(&start_read_into(2, &meta, 0..16, span.name()));
        assert_eq!(client.answer(), OwnerFrame::Bypass { call: 200 });
        client.send(&ClientFrame::EndRead { read: 2 });
        assert_eq!(client.answer(), OwnerFrame::Ended { read: 2 });

        // A span skips the heap limit. The owner must reject this range before bypass resolution.
        client.send(&start_read_into(3, &meta, 0..meta.size, span.name()));
        assert_eq!(
            client.frames.receive(FrameSocket::MOST_BYTES).unwrap(),
            None
        );
    });
}

#[test]
fn an_oversized_e_tag_bypasses_client_ipc_and_is_refused_by_owner() {
    TestSchedule::check(|| {
        let dir = TestDirectory::new();
        let inner = Arc::new(InMemory::new());
        let _owner = shared(&inner, &dir).build().unwrap();
        let client = shared(&inner, &dir).build().unwrap();

        let store = client.cache_store();
        let before = socket_bytes(&client);
        let long_e_tag = "e".repeat(PathTable::MAX_ETAG_LEN + 1);
        assert!(matches!(
            block_on(store.start_read(b"a", &long_e_tag, MIB, 0..64, None, &FetchRuns::default()))
                .unwrap(),
            Err(ReadFallback::Uncacheable)
        ));
        assert_eq!(socket_bytes(&client), before);
        #[cfg(feature = "shuttle")]
        assert!(store.owner_connection().unwrap().region_all_free());

        let mut raw = RawClient::admitted(&dir);
        raw.send(&ClientFrame::StartRead {
            call: 1,
            read: 1,
            path: Bytes::from_static(b"a"),
            e_tag: long_e_tag,
            size: MIB,
            range: 0..64,
            intent: None,
            output: None,
        });
        assert_eq!(raw.answer(), OwnerFrame::Uncacheable { call: 1 });
    });
}

#[cfg(feature = "shuttle")]
#[test]
fn the_owner_serves_and_caches_a_clients_cold_read() {
    TestSchedule::check(|| {
        let dir = TestDirectory::new();
        let inner = Arc::new(InMemory::new());
        let path = Path::from("a");
        let (data, meta) = put_file(&inner, &path, 2 * MIB);
        let owner = shared(&inner, &dir).build().unwrap();
        let mut client = RawClient::admitted(&dir);

        client.send(&start_read(1, &meta, 10..2 * MIB));
        let OwnerFrame::Started {
            call: 100,
            version,
            next,
        } = client.answer()
        else {
            panic!("the read started");
        };
        let remote = vec![BlockSource::Remote, BlockSource::Remote];
        assert_eq!(
            next,
            NextStep::Plan(LocatedRun::new(0, 10..2 * MIB, remote))
        );
        assert_eq!(version.size(), 2 * MIB);
        let plan = ReadPlan::new(vec![PlannedGet::once(0..2)]);
        client.send(&ClientFrame::TakeGets {
            call: 2,
            read: 1,
            plan,
        });
        let fetch = FetchSpec::new(0..2 * MIB, NonZeroU8::MIN, None);
        let next = NextStep::Fetch(vec![fetch]);
        assert_eq!(client.answer(), OwnerFrame::Next { call: 2, next });

        client.send(&ClientFrame::Finish { call: 4, read: 1 });
        for piece in [0..MIB / 3, MIB / 3..2 * MIB] {
            let bytes = data.slice(piece.start as usize..piece.end as usize);
            client.send(&ClientFrame::Land {
                read: 1,
                fetch: 0,
                bytes,
            });
        }
        client.send(&ClientFrame::Commit {
            call: 3,
            read: 1,
            fetch: 0,
        });
        assert_eq!(client.answer(), OwnerFrame::Committed { call: 3 });
        let bytes = Some(data.slice(10..2 * MIB as usize));
        assert_eq!(client.answer(), OwnerFrame::Served { call: 4, bytes });
        client.send(&ClientFrame::EndRead { read: 1 });

        block_on(inner.delete(&path)).unwrap();
        assert_eq!(read_listed(&owner, &meta, 0..2 * MIB).unwrap(), data);
    });
}

#[cfg(feature = "shuttle")]
#[test]
fn a_clients_cold_read_moves_only_control_over_its_socket() {
    TestSchedule::check(|| {
        let dir = TestDirectory::new();
        let inner = Arc::new(InMemory::new());
        let (data, meta) = put_file(&inner, &Path::from("a"), 2 * MIB);
        let owner = shared(&inner, &dir).build().unwrap();
        let client = shared(&inner, &dir).build().unwrap();

        let (sent, taken) = socket_bytes(&client);
        assert_eq!(read_listed(&client, &meta, 0..2 * MIB).unwrap(), data);
        let (sent, taken) = {
            let (now_sent, now_taken) = socket_bytes(&client);
            (now_sent - sent, now_taken - taken)
        };
        assert!(sent + taken < 64 << 10, "{sent} bytes sent, {taken} taken");
        block_on(inner.delete(&meta.location)).unwrap();
        assert_eq!(read_listed(&owner, &meta, 0..2 * MIB).unwrap(), data);

        let (data, meta) = put_file(&inner, &Path::from("b"), 2 * MIB);
        let cache_store = client.cache_store();
        let connection = cache_store.owner_connection().expect("a client");
        let region = connection.region().unwrap();
        wait_until(|| region.free_pages() == ClientRegion::BYTES / crate::PAGE_SIZE_U64);
        let held = region.span(ClientRegion::BYTES).unwrap();
        let (sent, taken) = socket_bytes(&client);
        assert_eq!(read_listed(&client, &meta, 0..2 * MIB).unwrap(), data);
        let (now_sent, now_taken) = socket_bytes(&client);
        assert!(now_sent - sent > 2 * MIB, "the GET's bytes in frames");
        assert!(now_taken - taken > 2 * MIB, "the read's bytes in a frame");
        drop(held);
    });
}

#[cfg(feature = "shuttle")]
#[test]
fn the_owner_serves_a_clients_hits_and_tells_it_of_its_disk_reads() {
    TestSchedule::check(|| {
        let dir = TestDirectory::new();
        let inner = Arc::new(InMemory::new());
        let path = Path::from("a");
        let (data, meta) = put_file(&inner, &path, 2 * MIB);
        let owner = shared(&inner, &dir)
            .with_placement_policy(|sizes| FixedPlacementPolicy::new(sizes, Admit::Disk))
            .build()
            .unwrap();
        assert_eq!(read_listed(&owner, &meta, 0..2 * MIB).unwrap(), data);
        let mut client = RawClient::admitted(&dir);

        client.send(&start_read(1, &meta, 5..2 * MIB - 5));
        let OwnerFrame::Started {
            call: 100, next, ..
        } = client.answer()
        else {
            panic!("the read started");
        };
        assert_eq!(next, NextStep::Fetch(Vec::new()), "nothing to fetch");
        client.send(&ClientFrame::Finish { call: 1, read: 1 });
        let bytes = Some(data.slice(5..2 * MIB as usize - 5));
        assert_eq!(client.answer(), OwnerFrame::Served { call: 1, bytes });
        client.send(&ClientFrame::EndRead { read: 1 });

        let phases: Vec<_> = client
            .news
            .iter()
            .map(|news| match news {
                OwnerFrame::DiskRead {
                    read: 1,
                    drive: 0,
                    phase,
                    ..
                } => match phase {
                    IoPhase::Started => "started",
                    IoPhase::Finished { .. } => "finished",
                    _ => "other",
                },
                _ => "not a disk read of drive 0",
            })
            .collect();
        assert_eq!(phases, ["started", "started", "finished", "finished"]);
    });
}

#[cfg(feature = "shuttle")]
#[test]
fn the_owner_answers_a_hot_read_started_and_finished_at_once() {
    TestSchedule::check(|| {
        let dir = TestDirectory::new();
        let inner = Arc::new(InMemory::new());
        let (data, meta) = put_file(&inner, &Path::from("a"), 2 * MIB);
        let owner = shared(&inner, &dir).build().unwrap();
        assert_eq!(read_listed(&owner, &meta, 0..2 * MIB).unwrap(), data);
        let started_with_nothing_to_fetch = |answer: OwnerFrame, call| match answer {
            OwnerFrame::Started { call: of, next, .. } => {
                of == call && next == NextStep::Fetch(vec![])
            }
            _ => false,
        };

        let mut client = RawClient::admitted(&dir);
        client.send(&start_read(1, &meta, 5..MIB));
        client.send(&ClientFrame::Finish { call: 1, read: 1 });
        assert!(started_with_nothing_to_fetch(client.answer(), 100));
        let bytes = Some(data.slice(5..MIB as usize));
        assert_eq!(client.answer(), OwnerFrame::Served { call: 1, bytes });

        let (mut client, region) = RawClient::admitted_with_region(&dir);
        let span = region
            .span(ReadOutput::padded_len(&(5..MIB)).unwrap())
            .unwrap();
        client.send(&start_read_into(2, &meta, 5..MIB, span.name()));
        client.send(&ClientFrame::Finish { call: 3, read: 2 });
        assert!(started_with_nothing_to_fetch(client.answer(), 200));
        let asked = 5..MIB;
        assert_eq!(client.answer(), OwnerFrame::ServedInSpan { call: 3, asked });
        assert_eq!(
            span.into_bytes(5..MIB as usize),
            data.slice(5..MIB as usize)
        );
    });
}

#[cfg(feature = "shuttle")]
#[test]
fn the_owner_holds_a_finish_sent_while_it_plans() {
    TestSchedule::check(|| {
        let dir = TestDirectory::new();
        let inner = Arc::new(InMemory::new());
        let (data, meta) = put_file(&inner, &Path::from("a"), 2 * MIB);
        let _owner = shared(&inner, &dir).build().unwrap();
        let mut client = RawClient::admitted(&dir);

        client.send(&start_read(1, &meta, 10..2 * MIB));
        client.send(&ClientFrame::Finish { call: 1, read: 1 });
        let OwnerFrame::Started {
            call: 100,
            next: NextStep::Plan(_),
            ..
        } = client.answer()
        else {
            panic!("a run to plan");
        };
        let plan = ReadPlan::new(vec![PlannedGet::once(0..2)]);
        client.send(&ClientFrame::TakeGets {
            call: 2,
            read: 1,
            plan,
        });
        let OwnerFrame::Next {
            call: 2,
            next: NextStep::Fetch(fetches),
        } = client.answer()
        else {
            panic!("the read's GETs");
        };
        assert_eq!(fetches.len(), 1);
        client.send(&ClientFrame::Land {
            read: 1,
            fetch: 0,
            bytes: data.clone(),
        });
        client.send(&ClientFrame::Commit {
            call: 3,
            read: 1,
            fetch: 0,
        });
        assert_eq!(client.answer(), OwnerFrame::Committed { call: 3 });
        let bytes = Some(data.slice(10..2 * MIB as usize));
        assert_eq!(client.answer(), OwnerFrame::Served { call: 1, bytes });
    });
}

#[cfg(feature = "shuttle")]
#[test]
fn a_second_finish_in_a_round_closes_the_connection() {
    TestSchedule::check(|| {
        let dir = TestDirectory::new();
        let inner = Arc::new(InMemory::new());
        let (_data, meta) = put_file(&inner, &Path::from("a"), 2 * MIB);
        let _owner = shared(&inner, &dir).build().unwrap();
        let mut client = RawClient::admitted(&dir);

        client.send(&start_read(1, &meta, 0..2 * MIB));
        client.send(&ClientFrame::Finish { call: 1, read: 1 });
        client.send(&ClientFrame::Finish { call: 2, read: 1 });
        assert!(client.closed());
    });
}

#[test]
fn a_failed_or_abandoned_fetch_fails_the_read() {
    TestSchedule::check(|| {
        let dir = TestDirectory::new();
        let inner = Arc::new(InMemory::new());
        let (data, meta) = put_file(&inner, &Path::from("a"), MIB);
        let _owner = shared(&inner, &dir).build().unwrap();

        let mut client = RawClient::admitted(&dir);
        client.start_remote_read(1, 10, &meta, 0..MIB, None);
        client.send(&ClientFrame::Abandon { read: 1, fetch: 0 });
        assert_eq!(client.answer(), OwnerFrame::Failed { call: 10 });
        assert!(client.quiet());

        client.start_remote_read(2, 20, &meta, 0..MIB, None);
        client.send(&ClientFrame::Land {
            read: 2,
            fetch: 0,
            bytes: data.slice(..16),
        });
        client.send(&ClientFrame::Commit {
            call: 21,
            read: 2,
            fetch: 0,
        });
        assert_eq!(client.answer(), OwnerFrame::Failed { call: 21 });
        assert_eq!(client.answer(), OwnerFrame::Failed { call: 20 });
        assert!(client.quiet());

        let (mut client, region) = RawClient::admitted_with_region(&dir);
        let span = region
            .span(ReadOutput::padded_len(&(0..MIB)).unwrap())
            .unwrap();
        client.start_remote_read(3, 30, &meta, 0..MIB, Some(span.name()));
        client.send(&ClientFrame::Abandon { read: 3, fetch: 0 });
        assert_eq!(client.answer(), OwnerFrame::Failed { call: 30 });
        assert!(client.quiet());
        drop(span);
    });
}

/// The test controls each reply while the peer holds the cache file lock.
struct ReadPeer {
    _lock: OpenFile,
    socket: FrameSocket,
    frames: FrameReceiver,
}

impl ReadPeer {
    fn connect<T>(dir: &TestDirectory, builder: CacheBuilder<T>, region: bool) -> (Self, T) {
        let file = dir
            .file_system
            .open_cache_file(&dir.path().join("cache"), false)
            .unwrap();
        file.try_lock().unwrap();
        let identity = file.identity().unwrap();
        let address = OwnerAddress::of(
            identity,
            #[cfg(feature = "shuttle")]
            &dir.transport,
        )
        .unwrap();
        let listener = address.listen().unwrap();
        let handshake = thread::spawn(move || {
            let socket = FrameSocket::new(listener.accept().unwrap().0).unwrap();
            let hello = Hello::receive(&socket).unwrap();
            hello.admit(identity).unwrap();
            assert!(hello.into_region().is_some());
            let welcome = OwnerFrame::Welcome {
                version: PROTOCOL_VERSION,
                region,
            };
            socket.send(&welcome.encode()).unwrap();
            socket
        });
        let client = dir.configure(builder).build().unwrap();
        let socket = handshake.join().unwrap();
        address.remove();
        socket.set_read_timeout(Some(Hello::WAIT)).unwrap();
        let frames = FrameReceiver::new(socket.try_clone().unwrap());
        (
            Self {
                _lock: file,
                socket,
                frames,
            },
            client,
        )
    }

    fn receive(&mut self) -> ClientFrame {
        ClientFrame::decode(
            self.frames
                .receive(FrameSocket::MOST_BYTES)
                .unwrap()
                .unwrap(),
        )
        .unwrap()
    }

    fn send(&self, reply: OwnerFrame) {
        self.socket.send(&reply.encode()).unwrap();
    }

    fn start(&mut self, size: u64, fetches: Vec<FetchSpec>) -> u64 {
        let ClientFrame::StartRead {
            call, read, output, ..
        } = self.receive()
        else {
            panic!("expected StartRead");
        };
        assert!(output.is_some());
        // The finish must follow the start before the first reply.
        let ClientFrame::Finish {
            call: finish,
            read: id,
        } = self.receive()
        else {
            panic!("expected Finish");
        };
        assert_eq!(id, read);
        self.send(OwnerFrame::Started {
            call,
            version: FileVersion::named(FileVersionId::new(0), size).unwrap(),
            next: NextStep::Fetch(fetches),
        });
        finish
    }
}

#[test]
fn a_client_skips_read_frames_when_the_owner_declines_the_region() {
    use futures_util::FutureExt;

    TestSchedule::check(|| {
        let dir = TestDirectory::new();
        let (_peer, client) =
            ReadPeer::connect(&dir, T4Caching::builder(Arc::new(InMemory::new())), false);
        let store = client.cache_store();
        let connection = store.owner_connection().unwrap();
        assert!(!connection.has_region());
        let policy = FetchRuns::default();
        let before = connection.socket_bytes();
        for range in [0..64, 7..23] {
            let read = store.start_read(b"a", "v1", 64, range, None, &policy);
            assert!(matches!(
                read.now_or_never(),
                Some(Ok(Err(ReadFallback::Uncacheable)))
            ));
        }
        assert_eq!(connection.socket_bytes(), before);
        assert!(!connection.owner_gone());
    });
}

#[test]
fn short_replies_and_wrong_version_sizes_fetch_the_full_range_directly() {
    struct Source;

    #[async_trait::async_trait]
    impl crate::RemoteStorage for Source {
        async fn get(
            &self,
            _: &str,
            _: Option<&str>,
            range: Range<u64>,
        ) -> crate::RemoteResult<crate::RemoteByteStream> {
            assert_eq!(range, 2..6);
            Ok(Box::pin(futures_util::stream::iter([Ok(
                Bytes::from_static(b"full"),
            )])))
        }
    }

    TestSchedule::check(|| {
        let dir = TestDirectory::new();
        let (mut peer, client) =
            ReadPeer::connect(&dir, crate::RemoteCache::builder(Arc::new(Source)), true);
        let file = client.open("file", "v1", 8);
        let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
        for (size, span) in [(8, false), (8, true), (9, false)] {
            let mut read = std::pin::pin!(file.read(2..6, None));
            assert!(read.as_mut().poll(&mut cx).is_pending());
            let call = peer.start(size, vec![]);
            peer.send(if span {
                OwnerFrame::ServedInSpan { call, asked: 2..5 }
            } else {
                let len = if size == 8 { 3 } else { 4 };
                OwnerFrame::Served {
                    call,
                    bytes: Some(Bytes::from(vec![99; len])),
                }
            });
            assert_eq!(block_on(read).unwrap(), "full");
            let ClientFrame::EndRead { read } = peer.receive() else {
                panic!("expected EndRead");
            };
            peer.send(OwnerFrame::Ended { read });
        }
    });
}

#[test]
fn only_an_acknowledged_oversized_abort_skips_retirement_replay() {
    TestSchedule::check(|| {
        for acknowledge in [true, false] {
            let dir = TestDirectory::new();
            let (mut peer, client) =
                ReadPeer::connect(&dir, T4Caching::builder(Arc::new(InMemory::new())), true);
            let store = client.cache_store();
            let role = store.shared_role().unwrap();
            let policy = FetchRuns::default();
            let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
            let mut start = std::pin::pin!(store.start_read(b"file", "v1", 4, 0..4, None, &policy));
            assert!(start.as_mut().poll(&mut cx).is_pending());
            peer.start(4, vec![FetchSpec::new(0..4, NonZeroU8::MIN, None)]);
            let round = block_on(start).unwrap().unwrap();
            let mut work = block_on(round.plan_gets()).unwrap();
            {
                let mut abort = std::pin::pin!(work.fetches[0].abort_oversized(true));
                assert!(abort.as_mut().poll(&mut cx).is_pending());
                let ClientFrame::Oversized { call, .. } = peer.receive() else {
                    panic!("expected Oversized");
                };
                assert!(role.unconfirmed_generation().is_none());
                if acknowledge {
                    peer.send(OwnerFrame::Failed { call });
                    block_on(abort);
                    assert!(role.unconfirmed_generation().is_none());
                    continue;
                }
                // Cancellation drops the future before the owner replies.
            }
            assert!(role.unconfirmed_generation().is_some());
            let mut sync = std::pin::pin!(store.sync_forgets());
            assert!(sync.as_mut().poll(&mut cx).is_pending());
            assert_eq!(
                peer.receive(),
                ClientFrame::ForgetPath {
                    path: b"file".as_slice().into(),
                    scope: protocol::OwnedPathRetirement::All,
                }
            );
            let ClientFrame::KnownSize { call, .. } = peer.receive() else {
                panic!("expected the retirement barrier");
            };
            peer.send(OwnerFrame::KnownSize { call, size: None });
            block_on(sync);
            assert!(role.unconfirmed_generation().is_none());
        }
    });
}

#[cfg(feature = "shuttle")]
#[test]
fn a_clients_read_sends_its_finish_with_its_start() {
    TestSchedule::check(|| {
        let dir = TestDirectory::new();
        let inner = Arc::new(InMemory::new());
        let (data, meta) = put_file(&inner, &Path::from("a"), MIB);
        let (mut peer, client) = ReadPeer::connect(&dir, T4Caching::builder(inner), true);
        let file = client.open_listed(meta);
        let mut read = std::pin::pin!(file.read(0..MIB, None));
        let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
        assert!(read.as_mut().poll(&mut cx).is_pending());
        let call = peer.start(MIB, vec![]);
        peer.send(OwnerFrame::Served {
            call,
            bytes: Some(data.clone()),
        });
        assert_eq!(block_on(read).unwrap(), data);
    });
}

#[cfg(feature = "shuttle")]
#[test]
fn a_client_gone_mid_read_hands_its_claims_to_their_waiters() {
    TestSchedule::check(|| {
        let dir = TestDirectory::new();
        let inner = Arc::new(InMemory::new());
        let path = Path::from("a");
        let (data, meta) = put_file(&inner, &path, MIB);
        let owner = Arc::new(shared(&inner, &dir).build().unwrap());
        let mut client = RawClient::admitted(&dir);
        client.send(&start_read(1, &meta, 0..MIB));
        assert!(matches!(client.answer(), OwnerFrame::Started { .. }));
        let plan = ReadPlan::new(vec![PlannedGet::once(0..1)]);
        client.send(&ClientFrame::TakeGets {
            call: 2,
            read: 1,
            plan,
        });
        assert!(matches!(client.answer(), OwnerFrame::Next { .. }));

        let (done, finished) = mpsc::channel();
        let waiting = Arc::clone(&owner);
        thread::spawn(move || {
            drop(done.send(read_listed(&waiting, &meta, 0..MIB)));
        });
        wait_until(|| owner.cache_store().local_cache().unwrap().waiting_reads() == 1);
        assert!(finished.try_recv().is_err());

        drop(client);
        let read = finished.recv();
        assert_eq!(read.expect("the waiter fetches").unwrap(), data);
    });
}

#[cfg(feature = "shuttle")]
#[test]
fn a_clients_misuse_closes_its_connection() {
    TestSchedule::check(|| {
        let dir = TestDirectory::new();
        let inner = Arc::new(InMemory::new());
        let path = Path::from("a");
        let (data, meta) = put_file(&inner, &path, MIB);
        let owner = shared(&inner, &dir).build().unwrap();
        let plan = || ReadPlan::new(vec![PlannedGet::once(0..1)]);
        let land = || ClientFrame::Land {
            read: 1,
            fetch: 0,
            bytes: data.clone(),
        };
        let take_gets = || ClientFrame::TakeGets {
            call: 2,
            read: 1,
            plan: plan(),
        };
        let misuses: Vec<(&str, Vec<ClientFrame>, ClientFrame)> = vec![
            ("GETs of no read", vec![], take_gets()),
            ("bytes of no read", vec![], land()),
            (
                "a read's number twice",
                vec![start_read(1, &meta, 0..1)],
                start_read(1, &meta, 0..1),
            ),
            (
                "bytes before the GETs",
                vec![start_read(1, &meta, 0..1)],
                land(),
            ),
            (
                "GETs twice",
                vec![start_read(1, &meta, 0..1), take_gets()],
                take_gets(),
            ),
            (
                "bytes of no fetch",
                vec![start_read(1, &meta, 0..1), take_gets()],
                ClientFrame::Land {
                    read: 1,
                    fetch: 1,
                    bytes: data.clone(),
                },
            ),
            (
                "bytes after the commit",
                vec![
                    start_read(1, &meta, 0..1),
                    take_gets(),
                    land(),
                    ClientFrame::Commit {
                        call: 3,
                        read: 1,
                        fetch: 0,
                    },
                ],
                land(),
            ),
            (
                "a second hello",
                vec![],
                ClientFrame::Hello {
                    version: PROTOCOL_VERSION,
                    region: false,
                },
            ),
            (
                "a read ended twice",
                vec![start_read(1, &meta, 0..1), ClientFrame::EndRead { read: 1 }],
                ClientFrame::EndRead { read: 1 },
            ),
        ];
        for (misuse, setup, breaking) in misuses {
            let mut client = RawClient::admitted(&dir);
            let mut answered = vec![];
            for frame in setup {
                let answers = !matches!(
                    frame,
                    ClientFrame::Land { .. } | ClientFrame::EndRead { .. }
                );
                client.send(&frame);
                if answers {
                    answered.push(client.answer());
                }
            }
            client.send(&breaking);
            assert!(client.closed(), "{misuse}: closed, after {answered:?}");
        }
        assert_eq!(read_listed(&owner, &meta, 0..MIB).unwrap(), data);
        let mut client = RawClient::admitted(&dir);
        client.send(&start_read(1, &meta, 0..MIB));
        assert!(matches!(client.answer(), OwnerFrame::Started { .. }));
    });
}

#[test]
fn a_sparse_retry_plans_both_distant_gets_in_one_shared_round() {
    use crate::cache::cache_stores::RoundEnd;
    TestSchedule::check(|| {
        let dir = TestDirectory::new();
        let inner = Arc::new(InMemory::new());
        let owner = shared(&inner, &dir).build().unwrap();
        let client = shared(&inner, &dir).build().unwrap();
        let owned = owner.cache_store();
        let remote = client.cache_store();
        let policy = FetchRuns::default();
        let size = 258 * MIB;
        let ends = [0..MIB, size - MIB..size];
        let leaders = ends.clone().map(|range| {
            let round = block_on(owned.start_read(b"sparse", "v1", size, range, None, &policy))
                .unwrap()
                .unwrap();
            block_on(round.plan_gets()).unwrap()
        });
        let round = block_on(remote.start_read(b"sparse", "v1", size, 0..size, None, &policy))
            .unwrap()
            .unwrap();
        let first = block_on(round.plan_gets()).unwrap();
        drop(leaders);
        let block = Bytes::from(vec![7; MIB as usize]);
        for mut fetch in first.fetches {
            let range = fetch.range();
            assert!(range.start >= MIB && range.end <= size - MIB);
            for _ in range.step_by(MIB as usize) {
                block_on(fetch.land(block.clone())).unwrap();
            }
            block_on(fetch.finish()).unwrap();
        }
        let RoundEnd::Retry(retry) = block_on(first.ended).unwrap() else {
            panic!("the two abandoned claims require a retry");
        };
        let retry = block_on(retry.plan_gets()).unwrap();
        assert_eq!(
            retry
                .fetches
                .iter()
                .map(|fetch| fetch.range())
                .collect::<Vec<_>>(),
            ends
        );
        for mut fetch in retry.fetches {
            block_on(fetch.land(block.clone())).unwrap();
            block_on(fetch.finish()).unwrap();
        }
        assert!(matches!(
            block_on(retry.ended).unwrap(),
            RoundEnd::Served(_)
        ));
    });
}

impl TestDirectory {
    fn truncated_disk_hit(&self) -> (T4Caching, ObjectMeta, Bytes) {
        let inner = Arc::new(InMemory::new());
        let (data, meta) = put_file(&inner, &Path::from("mixed"), 2 * MIB);
        let owner = shared(&inner, self)
            .with_placement_policy(|sizes| FixedPlacementPolicy::new(sizes, Admit::Disk))
            .build()
            .unwrap();
        read_listed(&owner, &meta, 0..MIB).unwrap();
        self.file_system
            .open_existing(&self.path().join("cache"), true)
            .unwrap()
            .set_size(0)
            .unwrap();

        (owner, meta, data)
    }
}

#[cfg(not(feature = "shuttle"))]
#[test]
fn disk_failure_releases_claims_before_a_late_finish_and_defers_ended() {
    let dir = TestDirectory::new();
    let (owner, meta, _) = dir.truncated_disk_hit();
    let (mut client, region) = RawClient::admitted_with_region(&dir);
    let output = region.span(2 * MIB).unwrap();
    client.send(&start_read_into(1, &meta, 0..2 * MIB, output.name()));
    assert!(matches!(client.answer(), OwnerFrame::Started { .. }));
    client.send(&ClientFrame::TakeGets {
        call: 2,
        read: 1,
        plan: ReadPlan::new(vec![PlannedGet::once(1..2)]),
    });
    assert!(matches!(client.answer(), OwnerFrame::Next { .. }));
    let frame = client
        .frames
        .receive(FrameSocket::MOST_BYTES)
        .unwrap()
        .unwrap();
    assert!(matches!(
        OwnerFrame::decode(frame).unwrap(),
        OwnerFrame::DiskRead {
            phase: IoPhase::Failed { .. },
            ..
        }
    ));
    assert!(
        owner
            .cache_store()
            .local_cache()
            .unwrap()
            .in_flight_is_empty()
    );

    // The failed round ignores a late commit. Only Finish reports the tier error.
    client.send(&ClientFrame::Commit {
        call: 3,
        read: 1,
        fetch: 0,
    });
    client.send(&ClientFrame::Finish { call: 4, read: 1 });
    assert_eq!(client.answer(), OwnerFrame::Failed { call: 4 });
    assert!(client.quiet());
    client.send(&ClientFrame::EndRead { read: 1 });
    assert_eq!(client.answer(), OwnerFrame::Ended { read: 1 });
    assert!(client.quiet());
}

#[test]
fn disk_failure_cancels_a_stalled_client_get_and_keeps_the_session_usable() {
    use crate::cache::RemoteByteStream;
    use crate::cache::RemoteCache;
    use crate::cache::RemoteResult;
    use crate::cache::RemoteStorage;
    use crate::io::sync::Mutex;

    struct StalledGet {
        data: Bytes,
        requests: Mutex<Vec<Range<u64>>>,
    }

    #[async_trait::async_trait]
    impl RemoteStorage for StalledGet {
        async fn get(
            &self,
            _: &str,
            _: Option<&str>,
            range: Range<u64>,
        ) -> RemoteResult<RemoteByteStream> {
            let first = {
                let mut requests = self.requests.lock().unwrap();
                requests.push(range.clone());
                requests.len() == 1
            };
            if first {
                assert_eq!(range, MIB..2 * MIB);
                return std::future::pending().await;
            }
            assert_eq!(range, 0..2 * MIB);
            let data = self.data.clone();
            Ok(Box::pin(futures_util::stream::iter([Ok(data)])))
        }
    }

    TestSchedule::check(|| {
        let dir = TestDirectory::new();
        let (owner, meta, data) = dir.truncated_disk_hit();
        let remote = Arc::new(StalledGet {
            data: data.clone(),
            requests: Mutex::default(),
        });
        let client = dir
            .configure(RemoteCache::builder(Arc::<StalledGet>::clone(&remote)))
            .build()
            .unwrap();
        let file = client.open("mixed", meta.e_tag.as_deref().unwrap(), meta.size);
        let (done, result) = mpsc::channel();
        let reader = thread::spawn(move || {
            done.send(block_on(file.read(0..2 * MIB, None))).unwrap();
            file
        });
        #[cfg(not(feature = "shuttle"))]
        let result = result.recv_timeout(Duration::from_secs(5)).unwrap();
        #[cfg(feature = "shuttle")]
        let result = result.recv().unwrap();
        assert_eq!(result.unwrap(), data);
        let file = reader.join().unwrap();
        // The owner can reclaim block 1. The client must read it without another GET.
        read_listed(&owner, &meta, MIB..2 * MIB).unwrap();
        assert_eq!(
            block_on(file.read(MIB..2 * MIB, None)).unwrap(),
            data.slice(MIB as usize..)
        );
        assert_eq!(*remote.requests.lock().unwrap(), [MIB..2 * MIB, 0..2 * MIB]);
    });
}

#[test]
fn oversized_and_invalid_client_plans_use_default_gets_on_the_same_connection() {
    use crate::cache::policy::IoEvent;
    use crate::cache::policy::LocatedRead;
    use crate::cache::policy::ReadPolicy;

    struct Fragmented;
    impl ReadPolicy for Fragmented {
        fn plan(&self, read: &LocatedRead<'_>) -> ReadPlan {
            let gets = (0..read.file_blocks().max(1024))
                .map(|i| PlannedGet::once(i..i + 1))
                .collect();
            ReadPlan::new(gets)
        }
        fn on_io(&self, _: &IoEvent<'_>) {}
    }

    TestSchedule::once(|| {
        let dir = TestDirectory::new();
        let inner = Arc::new(InMemory::new());
        let _owner = shared(&inner, &dir).build().unwrap();
        let client = shared(&inner, &dir).build().unwrap();
        let store = client.cache_store();
        let connection = store.owner_connection().unwrap();
        // The wide file permits all GETs but the frame exceeds 4 MiB.
        // The short file rejects the extra GETs even though the frame fits.
        for (path, size) in [(&b"wide"[..], 420_000 * MIB), (b"short", 2 * MIB)] {
            let before = connection.socket_bytes().0;
            let round = block_on(store.start_read(path, "v", size, 0..2 * MIB, None, &Fragmented))
                .unwrap()
                .unwrap();
            let mut work = block_on(round.plan_gets()).unwrap();
            assert!(connection.socket_bytes().0 - before < 4096);
            assert_eq!(work.fetches.len(), 1);
            let mut fetch = work.fetches.pop().unwrap();
            assert_eq!(fetch.range(), 0..2 * MIB);
            let data = Bytes::from(vec![5; 2 * MIB as usize]);
            block_on(fetch.land(data.clone())).unwrap();
            block_on(fetch.finish()).unwrap();
            let RoundEnd::Served(output) = block_on(work.ended).unwrap() else {
                panic!("the default plan covers both blocks");
            };
            assert_eq!(output.into_bytes().unwrap(), data);
        }
        block_on(connection.sync_barrier()).unwrap();
    });
}

#[test]
fn arbtest_arbitrary_client_plans_preserve_connection_and_serve_exact_bytes() {
    use arbtest::arbitrary::Unstructured;

    use crate::cache::policy::Io;
    use crate::cache::policy::IoEvent;
    use crate::cache::policy::LocatedRead;
    use crate::cache::policy::ReadPolicy;

    #[derive(Clone)]
    enum Choice {
        ValidSplit {
            reverse: bool,
            race: NonZeroU8,
            late: Option<Duration>,
        },
        Invalid(Vec<PlannedGet>),
    }

    #[derive(Default)]
    struct PolicyState {
        choice: Option<Choice>,
        expected_fetches: Vec<(Range<u64>, NonZeroU8, Option<Duration>)>,
        started_racer0: Vec<Range<u64>>,
    }

    #[derive(Clone, Default)]
    struct ScriptedPolicy(Arc<std::sync::Mutex<PolicyState>>);

    impl ReadPolicy for ScriptedPolicy {
        fn plan(&self, read: &LocatedRead<'_>) -> ReadPlan {
            let mut state = self.0.lock().unwrap();
            let candidate = match state.choice.clone().expect("choice armed") {
                Choice::ValidSplit {
                    reverse,
                    race,
                    late,
                } => {
                    let mut gets: Vec<PlannedGet> = read
                        .remote_runs()
                        .flat_map(|run| {
                            (run.start..run.end).map(move |b| {
                                let mut get = PlannedGet::new(b..b + 1, race);
                                if let Some(delay) = late {
                                    get = get.with_late_race(delay);
                                }
                                get
                            })
                        })
                        .collect();
                    if reverse {
                        gets.reverse();
                    }
                    let plan = ReadPlan::new(gets);
                    assert!(read.accepts(&plan) && ClientFrame::plan_fits(&plan));
                    plan
                }
                Choice::Invalid(gets) => ReadPlan::new(gets),
            };
            let effective = if read.accepts(&candidate) && ClientFrame::plan_fits(&candidate) {
                candidate.clone()
            } else {
                FetchRuns::default().plan(read)
            };
            state.expected_fetches = effective
                .gets()
                .iter()
                .map(|get| {
                    let blocks = get.blocks();
                    let start = read.block_bytes(blocks.start).start;
                    let end = read.block_bytes(blocks.end - 1).end;
                    (start..end, get.race(), get.late_race())
                })
                .collect();
            candidate
        }

        fn on_io(&self, event: &IoEvent<'_>) {
            if let (
                Io::Get {
                    bytes, racer: 0, ..
                },
                IoPhase::Started,
            ) = (event.io(), event.phase())
            {
                self.0.lock().unwrap().started_racer0.push(bytes.clone());
            }
        }
    }

    TestSchedule::once(|| {
        let dir = TestDirectory::new();
        let inner = Arc::new(InMemory::new());
        let policy = ScriptedPolicy::default();
        let _owner = shared(&inner, &dir).build().unwrap();
        let client = shared(&inner, &dir)
            .with_read_policy(policy.clone())
            .build()
            .unwrap();
        let store = client.cache_store();
        let connection = store.owner_connection().unwrap();
        let files: Vec<(Bytes, ObjectMeta)> = (2u64..=3)
            .map(|blocks| put_file(&inner, &Path::from(format!("arb-{blocks}")), blocks * MIB))
            .collect();

        let arm = |choice: Choice| {
            let mut state = policy.0.lock().unwrap();
            state.choice = Some(choice);
            state.expected_fetches.clear();
            state.started_racer0.clear();
        };
        let forget = |meta: &ObjectMeta| {
            store.forget_path(
                meta.location.as_ref().as_bytes(),
                crate::cache::storage::PathRetirement::All,
            );
            block_on(store.sync_forgets());
        };

        // Deterministic prefix scenarios guarantee 100% mutation kills independent of CPU load:
        // 1. Wire preservation of reversed ranges, `race = 2`, and `late_race` on a cold 3-block read.
        let (three_bytes, three_meta) = &files[1];
        let race_two = NonZeroU8::new(2).unwrap();
        let delay = Some(Duration::from_millis(37));
        arm(Choice::ValidSplit {
            reverse: true,
            race: race_two,
            late: delay,
        });
        let round = block_on(store.start_read(
            three_meta.location.as_ref().as_bytes(),
            three_meta.e_tag.as_deref().unwrap(),
            three_meta.size,
            0..3 * MIB,
            None,
            &policy,
        ))
        .unwrap()
        .unwrap();
        let work = block_on(round.plan_gets()).unwrap();
        let actual: Vec<_> = work
            .fetches
            .iter()
            .map(|f| (f.range(), f.race(), f.late_race()))
            .collect();
        assert_eq!(
            actual,
            [
                (2 * MIB..3 * MIB, race_two, delay),
                (MIB..2 * MIB, race_two, delay),
                (0..MIB, race_two, delay),
            ]
        );
        for mut fetch in work.fetches {
            let r = fetch.range();
            block_on(fetch.land(three_bytes.slice(r.start as usize..r.end as usize))).unwrap();
            block_on(fetch.finish()).unwrap();
        }
        let RoundEnd::Served(out) = block_on(work.ended).unwrap() else {
            panic!("split plan covers all three blocks");
        };
        assert_eq!(out.into_bytes().unwrap(), *three_bytes);

        // 2. End-to-end `read_listed` dispatch order for accepted reversed split vs. invalid fallback.
        forget(three_meta);
        arm(Choice::ValidSplit {
            reverse: true,
            race: NonZeroU8::MIN,
            late: None,
        });
        assert_eq!(
            read_listed(&client, three_meta, 0..3 * MIB).unwrap(),
            *three_bytes
        );
        assert_eq!(
            policy.0.lock().unwrap().started_racer0,
            [2 * MIB..3 * MIB, MIB..2 * MIB, 0..MIB]
        );

        forget(three_meta);
        arm(Choice::Invalid(vec![
            PlannedGet::once(0..2),
            PlannedGet::once(1..3),
        ]));
        assert_eq!(
            read_listed(&client, three_meta, 0..3 * MIB).unwrap(),
            *three_bytes
        );
        assert_eq!(
            policy.0.lock().unwrap().started_racer0,
            std::slice::from_ref(&(0..3 * MIB))
        );

        let check_plan = |u: &mut Unstructured<'_>| {
            let idx = u.int_in_range(0usize..=1)?;
            let blocks = (idx + 2) as u32;
            let (file_bytes, meta) = &files[idx];
            let size = meta.size;
            let force_cold = u.arbitrary::<bool>()?;
            if force_cold {
                forget(meta);
            }
            let (start, end) = if force_cold {
                (0, u64::from(u.int_in_range(2u32..=blocks)?) * MIB)
            } else {
                let s = u.int_in_range(0u64..=size - 1)?;
                (s, u.int_in_range(s + 1..=size)?)
            };

            let choice = if u.arbitrary::<bool>()? {
                let late = if u.arbitrary::<bool>()? {
                    Some(Duration::from_millis(u.int_in_range(1u64..=50)?))
                } else {
                    None
                };
                Choice::ValidSplit {
                    reverse: u.arbitrary()?,
                    race: NonZeroU8::new(u.int_in_range(1u8..=2)?).unwrap(),
                    late,
                }
            } else {
                let count = u.int_in_range(0usize..=5)?;
                let mut gets = Vec::with_capacity(count);
                for _ in 0..count {
                    let a = u.int_in_range(0u32..=blocks + 2)?;
                    let b = u.int_in_range(0u32..=blocks + 2)?;
                    gets.push(PlannedGet::once(a..b));
                }
                Choice::Invalid(gets)
            };
            arm(choice);

            let got = read_listed(&client, meta, start..end).unwrap();
            assert_eq!(got, file_bytes.slice(start as usize..end as usize));
            let state = policy.0.lock().unwrap();
            let expected_ranges: Vec<_> = state
                .expected_fetches
                .iter()
                .map(|(range, ..)| range.clone())
                .collect();
            assert_eq!(state.started_racer0, expected_ranges);
            drop(state);

            assert!(
                Arc::ptr_eq(&store.owner_connection().unwrap(), &connection),
                "client ReadPlan handling must never drop or replace the shared connection"
            );
            Ok(())
        };
        // Reuse one connection without a clock-dependent number of Shuttle steps.
        #[cfg(feature = "shuttle")]
        {
            let env_mix = std::env::var("T4_SHUTTLE_SEED").ok().map_or(0_u32, |raw| {
                let parsed = u64::from_str_radix(raw.trim().trim_start_matches("0x"), 16)
                    .expect("T4_SHUTTLE_SEED must be hexadecimal");
                (parsed as u32) ^ ((parsed >> 32) as u32)
            });
            for case in 1..=16u32 {
                let seed = u64::from(case.wrapping_mul(0x517c_c1b7) ^ env_mix) << 32 | 128;
                arbtest::arbtest(check_plan).seed(seed).run();
            }
        }
        #[cfg(not(feature = "shuttle"))]
        arbtest::arbtest(check_plan).budget_ms(100).run();

        block_on(connection.sync_barrier()).unwrap();
    });
}

#[cfg(feature = "shuttle")]
#[test]
fn arbtest_sparse_plans_collect_every_run_before_fetch() {
    if TestSchedule::concurrent_only() {
        return;
    }
    arbtest::arbtest(|u| {
        let count = u.int_in_range(2..=4u32)?;
        let stride = u.int_in_range(258..=320u32)?;
        TestSchedule::once(move || {
            let (socket, peer) = FrameSocket::pair().unwrap();
            let frames = FrameReceiver::new(socket.try_clone().unwrap());
            let connection = Arc::new(
                OwnerConnection::start_with_call_timeout(
                    socket,
                    frames,
                    Some(ClientRegion::with_bytes(crate::PAGE_SIZE_U64).unwrap()),
                    ClientRetirements::new(16),
                    1,
                    Duration::from_secs(5),
                )
                .unwrap(),
            );
            let size = u64::from((count - 1) * stride + 1) * MIB;
            // The stand-in owner sends only the sparse retry's control frames.
            let owner = thread::spawn(move || {
                let mut frames = FrameReceiver::new(peer.try_clone().unwrap());
                let mut receive = || {
                    ClientFrame::decode(frames.receive(FrameSocket::MOST_BYTES).unwrap().unwrap())
                        .unwrap()
                };
                let ClientFrame::StartRead { mut call, read, .. } = receive() else {
                    panic!("expected StartRead")
                };
                assert!(matches!(receive(), ClientFrame::Finish { read: id, .. } if id == read));
                let version = FileVersion::named(FileVersionId::new(0), size).unwrap();
                let mut specs = Vec::new();
                for i in 0..count {
                    let block = i * stride;
                    let start = u64::from(block) * MIB;
                    let range = start..start + MIB;
                    let next = NextStep::Plan(LocatedRun::new(
                        block,
                        range.clone(),
                        vec![BlockSource::Remote],
                    ));
                    let reply = if i == 0 {
                        OwnerFrame::Started {
                            call,
                            version,
                            next,
                        }
                    } else {
                        OwnerFrame::Next { call, next }
                    };
                    peer.send(&reply.encode()).unwrap();
                    let ClientFrame::TakeGets {
                        call: next_call,
                        read: id,
                        plan,
                    } = receive()
                    else {
                        panic!("expected TakeGets")
                    };
                    assert_eq!(id, read);
                    assert_eq!(
                        plan,
                        ReadPlan::new(vec![PlannedGet::once(block..block + 1)])
                    );
                    call = next_call;
                    specs.push(FetchSpec::new(range, NonZeroU8::MIN, None));
                }
                peer.send(
                    &OwnerFrame::Next {
                        call,
                        next: NextStep::Fetch(specs),
                    }
                    .encode(),
                )
                .unwrap();
                peer
            });
            let policy = FetchRuns::default();
            let round = block_on(ClientRead::start(
                Arc::clone(&connection),
                b"sparse",
                "v1",
                size,
                0..size,
                None,
                &policy,
            ))
            .unwrap()
            .unwrap();
            let work = block_on(StoreRound::Client(round).plan_gets()).unwrap();
            assert_eq!(work.fetches.len(), count as usize);
            for (i, fetch) in work.fetches.iter().enumerate() {
                let start = i as u64 * u64::from(stride) * MIB;
                assert_eq!(fetch.range(), start..start + MIB);
            }
            assert!(!connection.owner_gone());
            drop(work);
            drop(owner.join().unwrap());
        });
        Ok(())
    })
    .budget_ms(200);
}

#[cfg(feature = "shuttle")]
#[test]
fn dropping_a_client_during_handoff_prevents_late_listener_bind() {
    TestSchedule::check(|| {
        let dir = TestDirectory::new();
        let inner = Arc::new(InMemory::new());
        let owner = shared(&inner, &dir).build().unwrap();

        let (entered_tx, entered_rx) = mpsc::channel();
        let (release_tx, release_rx) = mpsc::channel();
        let release_rx = Mutex::new(release_rx);
        let client = shared(&inner, &dir)
            .with_placement_policy(move |sizes| {
                let _ = entered_tx.send(());
                let _ = release_rx.lock().unwrap().recv();
                FixedPlacementPolicy::new(sizes, Admit::Memory)
            })
            .build()
            .unwrap();
        assert!(client.cache_store().owner_connection().is_some());

        block_on(owner.shutdown()).unwrap();
        drop(owner);
        wait_until(|| owner_gone(&client));

        {
            let store = client.cache_store();
            store.forget_all_paths();
            loop {
                let mut sync = std::pin::pin!(store.sync_forgets());
                let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
                let _ = sync.as_mut().poll(&mut cx);
                if entered_rx.try_recv().is_ok() {
                    break;
                }
                thread::yield_now();
            }
        }
        drop(client);
        dir.transport.fail_next_listen();
        release_tx.send(()).unwrap();

        let next = shared(&inner, &dir).build();
        assert!(
            matches!(next, Err(crate::Error::Io(_))),
            "dropped client's handoff worker must not consume fail_next_listen after drop"
        );
    });
}

#[test]
fn a_lost_owner_only_excuses_a_missing_commit_reply_for_a_complete_fetch() {
    TestSchedule::check(|| {
        for len in [4095, 4096] {
            let dir = TestDirectory::new();
            let inner = Arc::new(InMemory::new());
            let owner = shared(&inner, &dir).build().unwrap();
            let client = shared(&inner, &dir).build().unwrap();
            let store = client.cache_store();
            let policy = FetchRuns::default();
            let round = block_on(store.start_read(b"file", "v1", 4096, 0..4096, None, &policy))
                .unwrap()
                .unwrap();
            let mut work = block_on(round.plan_gets()).unwrap();
            let mut fetch = work.fetches.pop().unwrap();
            drop(owner);
            wait_until(|| owner_gone(&client));
            block_on(fetch.land(Bytes::from(vec![1; len]))).unwrap();
            let result = block_on(fetch.finish());
            if len == 4096 {
                result.unwrap();
            } else {
                assert!(
                    matches!(result, Err(crate::Error::Io(error)) if error.kind() == std::io::ErrorKind::InvalidData)
                );
            }
        }
    });
}

#[test]
fn a_lost_oversized_abort_retires_the_disk_prefix_on_handoff() {
    #[derive(Clone, Copy, PartialEq, Eq, Debug)]
    enum Successor {
        Peer,
        ClientAfterAbort,
        ClientBeforeAbort,
    }

    TestSchedule::check(|| {
        for successor in [
            Successor::Peer,
            Successor::ClientAfterAbort,
            Successor::ClientBeforeAbort,
        ] {
            let dir = TestDirectory::new();
            let inner = Arc::new(InMemory::new());
            let owner = shared(&inner, &dir)
                .with_placement_policy(|sizes| FixedPlacementPolicy::new(sizes, Admit::Disk))
                .build()
                .unwrap();
            let client = shared(&inner, &dir).build().unwrap();
            let store = client.cache_store();
            let policy = FetchRuns::default();
            let size = MIB + 1;
            let start = |range| store.start_read(b"file", "v1", size, range, None, &policy);
            let round = block_on(start(0..size)).unwrap().unwrap();
            let mut work = block_on(round.plan_gets()).unwrap();
            let mut fetch = work.fetches.pop().unwrap();
            assert_eq!(fetch.range(), 0..size);
            block_on(fetch.land(Bytes::from(vec![1; MIB as usize]))).unwrap();
            // The second probe follows the poll that processes the first block.
            block_on(store.known_size(b"file", None));
            assert_eq!(block_on(store.known_size(b"file", None)), Some(size));
            owner
                .cache_store()
                .local_cache()
                .unwrap()
                .wait_for_disk_writes();
            drop(owner);
            wait_until(|| owner_gone(&client));
            let peer =
                (successor == Successor::Peer).then(|| shared(&inner, &dir).build().unwrap());
            if successor != Successor::ClientAfterAbort {
                // The successor adopts the settled block with the file's name.
                let adopted = peer.as_ref().unwrap_or(&client).cache_store();
                assert_eq!(block_on(adopted.known_size(b"file", None)), Some(size));
            }
            assert!(block_on(fetch.land(Bytes::from_static(b"xx"))).is_err());
            let role = store.shared_role().unwrap();
            assert_eq!(
                role.unconfirmed_generation().is_some(),
                successor != Successor::ClientBeforeAbort,
                "{successor:?}"
            );
            block_on(store.sync_forgets());
            assert!(role.unconfirmed_generation().is_none());
            assert_eq!(store.local_cache().is_none(), successor == Successor::Peer);
            let retry = block_on(start(0..MIB)).unwrap().unwrap();
            let retry = block_on(retry.plan_gets()).unwrap();
            assert_eq!(retry.fetches.len(), 1, "{successor:?}");
            assert_eq!(retry.fetches[0].range(), 0..MIB);
        }
    });
}
