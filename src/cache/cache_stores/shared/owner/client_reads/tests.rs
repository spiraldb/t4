#![expect(
    clippy::cast_possible_truncation,
    reason = "The test fixtures use bounded ranges and low bytes for data patterns."
)]
#[cfg(not(feature = "shuttle"))]
use std::io::Write;
#[cfg(not(feature = "shuttle"))]
use std::os::unix::net::UnixStream;

use super::super::tests::cache_with_two_paths;
use super::SessionWaker;
use crate::cache::cache_stores::shared::protocol::ClientFrame;
#[cfg(not(feature = "shuttle"))]
use crate::cache::cache_stores::shared::protocol::FrameSocket;
use crate::cache::cache_stores::shared::protocol::OwnerRegion;
#[cfg(feature = "shuttle")]
use crate::io::file_system::FileSystem;
#[cfg(not(feature = "shuttle"))]
use crate::io::file_system::OpenFile;
use crate::io::sync::Arc;
use crate::io::sync::thread;
use crate::io::test_schedule::TestSchedule;
use crate::io::time::Clock;

impl super::ClientReads<'_> {
    pub(in super::super) fn take_outgoing(&self) -> crate::Result<Vec<super::OwnerFrame>> {
        self.take_outbound()?
            .into_iter()
            .map(|frame| {
                let wire: Vec<_> = frame.parts().flatten().copied().collect();
                super::OwnerFrame::decode(bytes::Bytes::from(wire).slice(8..))
            })
            .collect()
    }
}

#[test]
fn multi_span_heap_reply_holds_one_padded_reservation_until_drop() {
    use std::task::Context;
    use std::task::Waker;

    use bytes::Bytes;
    #[cfg(not(feature = "shuttle"))]
    use pollster::block_on;
    #[cfg(feature = "shuttle")]
    use shuttle::future::block_on;

    use super::ClientReads;
    use crate::cache::policy::ClockPolicy;
    use crate::cache::storage::ObjectCache;

    TestSchedule::once(|| {
        const MIB: u64 = 1 << 20;
        let cache = ObjectCache::open(
            21,
            None,
            Arc::new(ClockPolicy::new(21, None)),
            None,
            Clock::default(),
            #[cfg(feature = "simulation")]
            None,
        )
        .unwrap();
        let blocks: Vec<_> = (0..21)
            .map(|i| Bytes::from(vec![i; MIB as usize]))
            .collect();
        let size = 21 * MIB;
        block_on(cache.admit_written(b"large", "v1", size, &blocks)).unwrap();
        let mut reads = ClientReads::new(
            &cache,
            Some(OwnerRegion::test_page()),
            Arc::new(SessionWaker::new().unwrap()),
        );
        // The first span starts one byte into a page and ends one byte into the gap.
        let reserved = 20 * MIB + crate::PAGE_SIZE_U64;
        assert!(reserved > ClientReads::MAX_HEAP_OUTPUT_BYTES / 2);
        reads
            .take(ClientFrame::StartRead {
                call: 1,
                read: 1,
                path: Bytes::from_static(b"large"),
                e_tag: "v1".into(),
                size,
                spans: vec![1..19 * MIB + 1, 20 * MIB..21 * MIB],
                intent: None,
                output: None,
            })
            .unwrap();
        assert_eq!(reads.heap_output_bytes(), reserved);
        reads
            .take(ClientFrame::Finish { call: 2, read: 1 })
            .unwrap();
        reads.run(&mut Context::from_waker(Waker::noop()));
        assert_eq!(reads.heap_output_bytes(), reserved);
        let mut frames = reads.take_outbound().unwrap();
        let reply = frames.pop().unwrap();
        drop(frames);
        reads.take(ClientFrame::EndRead { read: 1 }).unwrap();
        assert_eq!(reads.heap_output_bytes(), reserved);
        let parts: Vec<_> = reply.parts().collect();
        let [header, first, last] = parts.as_slice() else {
            panic!("the owner must send two separate spans");
        };
        assert_eq!(reply.len(), 26 + 20 * MIB as usize);
        assert_eq!(&header[..8], &(18 + 20 * MIB).to_le_bytes());
        assert_eq!(header[8], 7);
        assert_eq!(&header[9..17], &2u64.to_le_bytes());
        assert_eq!(header[17], 1);
        assert_eq!(&header[18..], &(20 * MIB).to_le_bytes());
        let expected = blocks.iter().flatten().skip(1).take(19 * MIB as usize);
        assert!(first.iter().eq(expected));
        assert_eq!(*last, blocks[20].as_ref());
        drop(reply);
        assert_eq!(reads.heap_output_bytes(), 0);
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
            1,
            None,
            Arc::new(ClockPolicy::new(1, NonZeroU32::MIN)),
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
            spans: std::iter::once(0..4096).collect(),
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

        let policy: Arc<dyn PlacementPolicy> = Arc::new(ClockPolicy::new(1, NonZeroU32::MIN));
        let cache = Arc::new(
            ObjectCache::open(
                1,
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
            spans: std::iter::once(0..bytes).collect(),
            intent: None,
            output: None,
        };

        let mut sparse = start(90, 90, 1 << 20);
        let ClientFrame::StartRead { spans, .. } = &mut sparse else {
            unreachable!()
        };
        *spans = vec![0..1, 8192..8193];
        reads.take(sparse).unwrap();
        assert_eq!(reads.heap_output_bytes(), 8192);
        // One byte per page consumes the entire budget before the last page.
        let pages = ClientReads::MAX_HEAP_OUTPUT_BYTES / crate::PAGE_SIZE_U64;
        let mut batch = start(91, 91, pages * 8192);
        let ClientFrame::StartRead { spans, .. } = &mut batch else {
            unreachable!()
        };
        *spans = (0..pages - 1).map(|i| i * 8192..i * 8192 + 1).collect();
        reads.take(batch).unwrap();
        assert_eq!(
            reads.take_outgoing().unwrap(),
            [OwnerFrame::Failed { call: 91 }]
        );
        assert_eq!(reads.heap_output_bytes(), 8192);
        reads.take(ClientFrame::EndRead { read: 91 }).unwrap();
        assert_eq!(
            reads.take_outgoing().unwrap(),
            [OwnerFrame::Ended { read: 91 }]
        );
        reads.take(ClientFrame::EndRead { read: 90 }).unwrap();
        assert_eq!(reads.heap_output_bytes(), 0);
        assert_eq!(
            reads.take_outgoing().unwrap(),
            [OwnerFrame::Ended { read: 90 }]
        );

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
                spans: std::iter::once(0..(16 << 20)).collect(),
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
            TierSizes::new(1, NonZeroU32::new(4)),
            Admit::Disk,
        ));
        let cache = Arc::new(
            ObjectCache::open(
                1,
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
                spans: std::iter::once(0..BLOCK_SIZE_U64).collect(),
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
                spans: std::iter::once(0..ClientReads::MAX_HEAP_OUTPUT_BYTES).collect(),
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
                spans: std::iter::once(0..ClientReads::MAX_HEAP_OUTPUT_BYTES).collect(),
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
                spans: std::iter::once(0..4096).collect(),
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

        let policy: Arc<dyn PlacementPolicy> = Arc::new(ClockPolicy::new(1, NonZeroU32::MIN));
        let cache = Arc::new(
            ObjectCache::open(
                1,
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
            spans: std::iter::once(0..4096).collect(),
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
            use super::super::ClientSession;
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
        let probes = [
            (1, b"p1", None, None),
            (2, b"p2", None, Some(8192)),
            (3, b"p2", Some("v1"), Some(8192)),
            (4, b"p2", Some("v2"), None),
            (5, b"p2", Some(""), None),
        ];
        for (call, path, e_tag, _) in probes {
            reads
                .take(ClientFrame::KnownSize {
                    call,
                    path: path.as_slice().into(),
                    e_tag: e_tag.map(Into::into),
                })
                .unwrap();
        }
        reads.run(&mut cx);
        assert_eq!(
            reads.take_outgoing().unwrap(),
            probes.map(|(call, _, _, size)| OwnerFrame::KnownSize { call, size })
        );

        reads.take(ClientFrame::ForgetAllPaths).unwrap();
        reads
            .take(ClientFrame::KnownSize {
                call: 6,
                path: b"p2".as_slice().into(),
                e_tag: None,
            })
            .unwrap();
        reads.run(&mut cx);
        assert_eq!(
            reads.take_outgoing().unwrap(),
            vec![OwnerFrame::KnownSize {
                call: 6,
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
                    spans: std::iter::once(0..4096).collect(),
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
            assert_eq!(cache.known_size(b"p1", None), replace.then_some(8192));
            reads.run(&mut cx);
            assert_eq!(
                reads.take_outgoing().unwrap(),
                [OwnerFrame::Failed { call: 4 }]
            );
            reads.take(ClientFrame::EndRead { read: 1 }).unwrap();
        }
    });
}

mod joined_read {
    use std::task::Context;
    use std::task::Waker;

    use super::super::ClientReads;
    use super::super::NextStep;
    use super::super::OwnerFrame;
    use super::*;
    use crate::cache::policy::PlannedGet;
    use crate::cache::policy::ReadPlan;
    use crate::cache::storage::ObjectCache;

    impl<'c> ClientReads<'c> {
        /// Read 1 holds the claim on the file's block. Read 2 joins it and sends the whole of its
        /// round, then `extra` in the same pass.
        fn with_a_joined_read(cache: &'c ObjectCache, extra: Option<ClientFrame>) -> Self {
            let mut reads = Self::new(
                cache,
                Some(OwnerRegion::test_page()),
                Arc::new(SessionWaker::new().unwrap()),
            );
            let mut cx = Context::from_waker(Waker::noop());
            for read in [1, 2] {
                let start = ClientFrame::StartRead {
                    call: read,
                    read,
                    path: bytes::Bytes::from_static(b"p1"),
                    e_tag: "v1".into(),
                    size: 4096,
                    spans: std::iter::once(0..4096).collect(),
                    intent: None,
                    output: None,
                };
                let finish = ClientFrame::Finish {
                    call: read + 10,
                    read,
                };
                reads.take(start).unwrap();
                reads.take(finish).unwrap();
                reads.run(&mut cx);
                assert!(matches!(
                    reads.take_outgoing().unwrap().as_slice(),
                    [OwnerFrame::Started {
                        next: NextStep::Plan(_),
                        ..
                    }]
                ));
                let gets = match read {
                    1 => vec![PlannedGet::once(0..1)],
                    _ => Vec::new(),
                };
                let plan = ReadPlan::new(gets);
                let call = read + 20;
                reads
                    .take(ClientFrame::TakeGets { call, read, plan })
                    .unwrap();
                if read == 2
                    && let Some(extra) = extra.clone()
                {
                    reads.take(extra).unwrap();
                }
                reads.run(&mut cx);
                if read == 1 {
                    assert!(matches!(
                        reads.take_outgoing().unwrap().as_slice(),
                        [OwnerFrame::Next { next: NextStep::Fetch(specs), .. }] if specs.len() == 1
                    ));
                }
            }
            reads
        }
    }

    #[test]
    fn a_joined_read_rejects_frames_after_its_round_before_the_inbox_stalls() {
        TestSchedule::once(|| {
            let cache = cache_with_two_paths();
            let mut reads = ClientReads::with_a_joined_read(&cache, None);
            assert!(matches!(
                reads.take_outgoing().unwrap().as_slice(),
                [OwnerFrame::Next { next: NextStep::Fetch(specs), .. }] if specs.is_empty()
            ));
            assert_eq!(cache.waiting_reads(), 1);
            let extra = ClientFrame::Abandon { read: 2, fetch: 0 };
            assert!(reads.take(extra).is_err());
            assert_eq!(reads.queued_inbox.get(), (0, 0));

            // A frame sent with the round's last waits in the queue until the round closes.
            let cache = cache_with_two_paths();
            let extra = ClientFrame::Abandon { read: 2, fetch: 0 };
            let reads = ClientReads::with_a_joined_read(&cache, Some(extra));
            assert!(reads.take_outgoing().is_err());
            assert_eq!(reads.queued_inbox.get(), (0, 0));
        });
    }

    #[test]
    fn a_retried_round_takes_frames_again() {
        TestSchedule::once(|| {
            let cache = cache_with_two_paths();
            let mut reads = ClientReads::with_a_joined_read(&cache, None);
            let mut cx = Context::from_waker(Waker::noop());
            reads.take_outgoing().unwrap();
            reads
                .take(ClientFrame::Abandon { read: 1, fetch: 0 })
                .unwrap();
            reads.run(&mut cx);
            assert!(matches!(
                reads.take_outgoing().unwrap().as_slice(),
                [
                    OwnerFrame::Failed { call: 11 },
                    OwnerFrame::Retry {
                        call: 12,
                        next: NextStep::Plan(_)
                    }
                ]
            ));
            let finish = ClientFrame::Finish { call: 32, read: 2 };
            reads.take(finish).unwrap();
            let plan = ReadPlan::new(vec![PlannedGet::once(0..1)]);
            let (call, read) = (42, 2);
            reads
                .take(ClientFrame::TakeGets { call, read, plan })
                .unwrap();
            reads.run(&mut cx);
            assert!(matches!(
                reads.take_outgoing().unwrap().as_slice(),
                [OwnerFrame::Next { call: 42, next: NextStep::Fetch(specs) }] if specs.len() == 1
            ));
        });
    }
}
