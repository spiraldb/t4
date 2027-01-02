use super::*;
use crate::cache::cache_stores::CacheStoreFetch;
#[cfg(not(feature = "shuttle"))]
use crate::cache::cache_stores::RoundEnd;
use crate::cache::cache_stores::StoreRound;
#[cfg(feature = "shuttle")]
use crate::io::test_schedule::TestSchedule;

#[cfg(not(feature = "shuttle"))]
#[test]
fn concurrent_reads_past_owner_cap_fall_back_without_disconnecting() {
    let dir = TestDirectory::new();
    let inner = Arc::new(InMemory::new());
    let _owner = shared(&inner, &dir).build().unwrap();
    let client = shared(&inner, &dir).build().unwrap();
    let store = client.cache_store();
    let policy = FetchRuns::default();
    let connection = store.owner_connection().unwrap();

    let mut rounds = Vec::new();
    for _ in 0..protocol::MAX_OPEN_READS {
        let round = block_on(store.start_read(b"a", "v1", MIB, 0..4096, None, &policy)).unwrap();
        assert!(round.is_ok(), "reads within cap use the shared owner");
        rounds.push(round.unwrap());
    }
    let overflow = block_on(store.start_read(b"a", "v1", MIB, 0..4096, None, &policy)).unwrap();
    assert!(
        matches!(overflow, Err(ReadFallback::Uncacheable)),
        "257th concurrent read must bypass to remote storage"
    );
    assert!(
        !connection.owner_gone(),
        "excess concurrent read must not disconnect 256 healthy sibling reads"
    );

    // Dropping one open read frees its slot for a new shared read after EndRead is queued.
    rounds.pop();
    let reused = block_on(store.start_read(b"a", "v1", MIB, 0..4096, None, &policy)).unwrap();
    assert!(
        reused.is_ok(),
        "releasing an open read restores shared-cache admission"
    );
    assert!(!connection.owner_gone());
    drop(reused);
    drop(rounds);
}

#[cfg(not(feature = "shuttle"))]
#[test]
fn slow_shared_fetch_survives_recheck_without_disconnecting() {
    for streaming in [false, true] {
        let dir = TestDirectory::new();
        let inner = Arc::new(InMemory::new());
        let owner = shared(&inner, &dir).build().unwrap();
        let client = shared(&inner, &dir).build().unwrap();
        let store = client.cache_store();
        let policy = FetchRuns::default();
        let size = 2 * MIB;
        let round = block_on(store.start_read(b"a", "v1", size, 0..size, None, &policy))
            .unwrap()
            .unwrap();
        let mut planned = block_on(round.plan_gets()).unwrap();
        assert_eq!(planned.fetches.len(), 1);
        let mut get = planned.fetches.pop().unwrap();
        let connection = store.owner_connection().unwrap();
        let owner_store = owner.cache_store();
        let owned = owner_store.local_cache().unwrap();
        assert!(!owned.in_flight_is_empty());

        // Cross `FrameSocket::RECHECK` (1 s) while holding an open fetch quietly or streaming.
        // Landing 4 * 384 KiB = 1.5 MiB crosses block 0 (sending `LandStaged`) while leaving
        // block 1 open until the final 512 KiB lands below.
        for _ in 0..4 {
            thread::sleep(Duration::from_millis(300));
            if streaming {
                block_on(get.land(Bytes::from(vec![1; 384 << 10]))).unwrap();
            }
        }
        assert!(!connection.owner_gone());
        assert!(!owned.in_flight_is_empty());

        let remaining = if streaming { 512 << 10 } else { size as usize };
        block_on(get.land(Bytes::from(vec![1; remaining]))).unwrap();
        block_on(get.finish()).unwrap();
        assert!(block_on(planned.ended).is_ok());
    }
}

#[cfg(not(feature = "shuttle"))]
#[test]
fn inline_land_past_sender_cap_chunks_and_backpressures_without_disconnecting_sibling_reads() {
    use crate::cache::policy::IoEvent;
    use crate::cache::policy::LocatedRead;
    use crate::cache::policy::ReadIntent;
    use crate::cache::policy::ReadPolicy;

    struct OneGet;

    impl ReadPolicy for OneGet {
        fn plan(&self, read: &LocatedRead<'_>) -> ReadPlan {
            ReadPlan::new(vec![PlannedGet::once(read.blocks())])
        }

        fn on_io(&self, _: &IoEvent<'_>) {}
    }

    let dir = TestDirectory::new();
    let inner = Arc::new(InMemory::new());
    let _owner = shared(&inner, &dir).build().unwrap();
    let client = shared(&inner, &dir).build().unwrap();
    let store = client.cache_store();
    let policy = FetchRuns::default();
    let connection = store.owner_connection().unwrap();

    // Exhaust the 1 GiB shared region across a 968 MiB sibling read and a 56 MiB victim output
    // span so `victim`'s 56 MiB fetch falls back to inline `ClientFrame::Land` (`CR-D-44`),
    // exceeding both the 32 MiB client sender cap and `4 MiB RAM + 16 MiB PendingDisk + 32 MiB`
    // owner `ClientReads` inbox budget so owner socket backpressure must throttle `PollFlags::IN`.
    let size = 56 * MIB;
    let held_size = ClientRegion::BYTES - size;
    let held = block_on(store.start_read(
        b"held",
        "v1",
        held_size,
        0..held_size,
        Some(ReadIntent::Throughput),
        &policy,
    ))
    .unwrap()
    .unwrap();
    let round = block_on(store.start_read(
        b"victim",
        "v1",
        size,
        0..size,
        Some(ReadIntent::Throughput),
        &OneGet,
    ))
    .unwrap()
    .unwrap();
    let mut planned = block_on(round.plan_gets()).unwrap();
    assert_eq!(planned.fetches.len(), 1);
    let mut fetch = planned.fetches.pop().unwrap();

    block_on(fetch.land(Bytes::from(vec![7; size as usize]))).unwrap();
    block_on(fetch.finish()).unwrap();
    match block_on(planned.ended).unwrap() {
        RoundEnd::Served(output) => {
            let served = output.into_bytes().unwrap();
            assert_eq!(served.len(), size as usize);
            assert!(served.iter().all(|&b| b == 7));
        }
        _ => panic!("expected Served after landing 56 MiB"),
    }
    assert!(
        !connection.owner_gone(),
        "56 MiB inline Land must chunk and backpressure without disconnecting the owner"
    );

    // Sibling read on the same connection remains completely healthy.
    let sibling = block_on(held.plan_gets());
    assert!(sibling.is_ok(), "sibling read must stay connected");
    drop(sibling);
}

#[cfg(feature = "shuttle")]
#[test]
fn tiny_staged_pieces_preserve_sibling_reads_while_disk_landing_stalls() {
    use std::num::NonZeroU32;

    use crate::cache::cache_stores::RoundEnd;
    use crate::cache::policy::TierSizes;
    use crate::cache::storage::CacheFiles;
    use crate::cache::storage::ObjectCache;
    use crate::io::io_worker::IoWorker;

    TestSchedule::once(|| {
        let dir = TestDirectory::new();
        let path = dir.path().join("cache");
        let file = dir.file_system.open_cache_file(&path, false).unwrap();
        let identity = file.identity().unwrap();
        let pause = file.pausing_next_write();
        let worker = IoWorker::new(NonZeroU32::MIN, vec![file]).unwrap();
        let disk = CacheFiles::on(worker, NonZeroU32::MIN, 8).unwrap();
        let sizes = TierSizes::new(1, NonZeroU32::new(8));
        let placement = Arc::new(FixedPlacementPolicy::new(sizes, Admit::Disk));
        let cache = ObjectCache::new(NonZeroU32::MIN, disk, placement).unwrap();
        let _owner = OwnerListener::listen(Arc::new(cache), identity, &dir.transport)
            .unwrap()
            .unwrap();
        let policy = FetchRuns::default();
        let connection = Arc::new(
            OwnerConnection::connect(
                &dir.file_system,
                &path,
                ClientRetirements::new(16),
                1,
                true,
                &dir.transport,
            )
            .unwrap()
            .unwrap(),
        );
        let start = |path, size| {
            StoreRound::Client(
                block_on(ClientRead::start(
                    Arc::clone(&connection),
                    path,
                    "v1",
                    size,
                    std::slice::from_ref(&(0..size)),
                    None,
                    &policy,
                ))
                .unwrap()
                .unwrap(),
            )
        };

        let sibling = start(b"sibling", 1);
        let size = 3 * MIB + 8192;
        let mut round = block_on(start(b"slow", size).plan_gets()).unwrap();
        let mut fetch = round.fetches.pop().unwrap();
        assert_eq!(fetch.range(), 0..size);
        // One block waits on disk, one fills the queue, and the third stalls the read.
        block_on(fetch.land(Bytes::from(vec![7; 3 * MIB as usize]))).unwrap();
        pause.wait_until_started();
        let before = connection.socket_bytes().0;
        for _ in 0..8192 {
            block_on(fetch.land(Bytes::from_static(&[9]))).unwrap();
        }
        let sent = connection.socket_bytes().0 - before;
        // The sibling round trip fences all pieces before the disk resumes.
        let mut other = block_on(sibling.plan_gets()).unwrap();
        pause.resume();
        assert!(
            sent > 0 && sent < 64,
            "one staged tail frame, got {sent} bytes"
        );
        block_on(fetch.finish()).unwrap();
        let RoundEnd::Served(output) = block_on(round.ended).unwrap() else {
            panic!("slow read retried")
        };
        let bytes = output.into_bytes().unwrap();
        assert_eq!(bytes.len(), size as usize);
        let (prefix, tail) = bytes.split_at(3 * MIB as usize);
        assert!(prefix.iter().all(|&b| b == 7));
        assert!(tail.iter().all(|&b| b == 9));
        let mut fetch = other.fetches.pop().unwrap();
        block_on(fetch.land(Bytes::from_static(b"x"))).unwrap();
        block_on(fetch.finish()).unwrap();
        let RoundEnd::Served(output) = block_on(other.ended).unwrap() else {
            panic!("sibling retried")
        };
        assert_eq!(output.into_bytes().unwrap(), "x");
        assert!(!connection.owner_gone());
    });
}

#[cfg(not(feature = "shuttle"))]
#[test]
fn a_shared_claim_outlives_the_waiting_clients_call_timeout() {
    use crate::cache::cache_stores::RoundEnd;

    let dir = TestDirectory::new();
    let inner = Arc::new(InMemory::new());
    let owner = shared(&inner, &dir).build().unwrap();
    let holder = shared(&inner, &dir).build().unwrap();
    let store = holder.cache_store();
    let policy = FetchRuns::default();
    let round = block_on(store.start_read(b"a", "v1", 1, 0..1, None, &policy))
        .unwrap()
        .unwrap();
    let mut first = block_on(round.plan_gets()).unwrap();
    let mut fetch = first.fetches.pop().unwrap();

    let (client, region) = RawClient::admitted_with_region(&dir);
    client
        .socket
        .set_read_timeout(Some(Duration::from_millis(15)))
        .unwrap();
    let timeout = Duration::from_millis(100);
    let waiting = Arc::new(
        OwnerConnection::start_with_call_timeout(
            client.socket,
            client.frames,
            Some(region),
            ClientRetirements::new(16),
            2,
            timeout,
        )
        .unwrap(),
    );
    let read = block_on(ClientRead::start(
        Arc::clone(&waiting),
        b"a",
        "v1",
        1,
        std::slice::from_ref(&(0..1)),
        None,
        &policy,
    ))
    .unwrap()
    .unwrap();
    let second = block_on(StoreRound::Client(read).plan_gets()).unwrap();
    assert!(second.fetches.is_empty());
    assert_eq!(
        owner.cache_store().local_cache().unwrap().waiting_reads(),
        1
    );
    let before = waiting.socket_bytes().1;
    let deadline = std::time::Instant::now() + Duration::from_secs(3);
    while waiting.socket_bytes().1 == before {
        assert!(
            !waiting.owner_gone() && std::time::Instant::now() < deadline,
            "no heartbeat reply"
        );
        thread::sleep(Duration::from_millis(5));
    }
    block_on(fetch.land(Bytes::from_static(b"x"))).unwrap();
    block_on(fetch.finish()).unwrap();
    for result in [first.ended, second.ended] {
        let RoundEnd::Served(output) = block_on(result).unwrap() else {
            panic!("claim retried")
        };
        assert_eq!(output.into_bytes().unwrap(), "x");
    }
    assert_eq!(block_on(waiting.known_size(b"a", None)).unwrap(), Some(1));
}
