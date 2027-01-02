use super::*;
use crate::io::sync::thread;
use crate::io::test_schedule::TestSchedule;

#[cfg(feature = "shuttle")]
#[test]
fn the_owner_serves_a_read_into_its_clients_span() {
    TestSchedule::check(|| {
        let dir = TestDirectory::new();
        let inner = Arc::new(InMemory::new());
        let path = Path::from("a");
        let (data, meta) = put_file(&inner, &path, 2 * MIB);
        let _owner = shared(&inner, &dir).build().unwrap();
        let (mut client, region) = RawClient::admitted_with_region(&dir);

        let range = 100..MIB + 50;
        let span = region
            .span(ReadOutput::padded_len(&range).unwrap())
            .unwrap();
        client.send(&start_read_into(1, &meta, range.clone(), span.name()));
        assert!(matches!(client.answer(), OwnerFrame::Started { .. }));
        let plan = ReadPlan::new(vec![PlannedGet::once(0..2)]);
        client.send(&ClientFrame::TakeGets {
            call: 2,
            read: 1,
            plan,
        });
        assert!(matches!(client.answer(), OwnerFrame::Next { .. }));
        client.send(&ClientFrame::Finish { call: 4, read: 1 });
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
        assert_eq!(client.answer(), OwnerFrame::ServedInSpan { call: 4 });
        let within = 100..100 + (range.end - range.start) as usize;
        assert_eq!(span.into_bytes(within), data.slice(100..MIB as usize + 50));

        assert!(client.quiet(), "no end before the client's");
        client.send(&ClientFrame::EndRead { read: 1 });
        assert_eq!(client.answer(), OwnerFrame::Ended { read: 1 });

        let short = region.span(1).unwrap();
        client.send(&start_read_into(2, &meta, 0..2 * MIB, short.name()));
        assert!(client.closed());
    });
}

#[cfg(feature = "shuttle")]
#[test]
fn an_output_span_off_a_page_boundary_closes_the_connection() {
    TestSchedule::check(|| {
        let dir = TestDirectory::new();
        let inner = Arc::new(InMemory::new());
        let (_data, meta) = put_file(&inner, &Path::from("a"), MIB);
        let _owner = shared(&inner, &dir).build().unwrap();
        let (mut client, region) = RawClient::admitted_with_region(&dir);

        let page = crate::PAGE_SIZE_U64;
        let span = region
            .span(ReadOutput::padded_len(&(0..MIB)).unwrap() + page)
            .unwrap();
        let whole = span.name();
        let off_a_page = SpanName::new(whole.offset() + 512, whole.len() - 512);
        client.send(&start_read_into(1, &meta, 0..MIB, off_a_page));
        assert!(client.closed());
    });
}

/// Landed from its output's own bytes, a fetch would copy them onto themselves: undefined, and
/// a panic where debug assertions check it.
#[cfg(feature = "shuttle")]
#[test]
fn a_fetch_staged_in_its_reads_output_closes_the_connection() {
    TestSchedule::check(|| {
        let dir = TestDirectory::new();
        let inner = Arc::new(InMemory::new());
        let path = Path::from("a");
        let (data, meta) = put_file(&inner, &path, MIB);
        let owner = shared(&inner, &dir).build().unwrap();
        let (mut client, region) = RawClient::admitted_with_region(&dir);

        let mut output = region
            .span(ReadOutput::padded_len(&(0..MIB)).unwrap())
            .unwrap();
        client.send(&start_read_into(1, &meta, 0..MIB, output.name()));
        assert!(matches!(client.answer(), OwnerFrame::Started { .. }));
        let plan = ReadPlan::new(vec![PlannedGet::once(0..1)]);
        client.send(&ClientFrame::TakeGets {
            call: 2,
            read: 1,
            plan,
        });
        assert!(matches!(client.answer(), OwnerFrame::Next { .. }));
        output.copy_in(0, &data);
        let staged = SpanName::new(output.name().offset(), MIB);
        client.send(&ClientFrame::LandStaged {
            read: 1,
            fetch: 0,
            staged,
        });
        assert!(client.closed());
        assert_eq!(read_listed(&owner, &meta, 0..MIB).unwrap(), data);
    });
}

#[cfg(feature = "shuttle")]
#[test]
fn the_owner_lands_a_fetch_staged_in_its_clients_region() {
    TestSchedule::check(|| {
        let dir = TestDirectory::new();
        let inner = Arc::new(InMemory::new());
        let path = Path::from("a");
        let (data, meta) = put_file(&inner, &path, 2 * MIB);
        let (_, other) = put_file(&inner, &Path::from("b"), MIB);
        let owner = shared(&inner, &dir).build().unwrap();
        let (mut client, region) = RawClient::admitted_with_region(&dir);

        client.send(&start_read(1, &meta, 10..2 * MIB));
        assert!(matches!(client.answer(), OwnerFrame::Started { .. }));
        let plan = ReadPlan::new(vec![PlannedGet::once(0..2)]);
        client.send(&ClientFrame::TakeGets {
            call: 2,
            read: 1,
            plan,
        });
        assert!(matches!(client.answer(), OwnerFrame::Next { .. }));
        client.send(&ClientFrame::Finish { call: 4, read: 1 });
        let mut span = region.span(2 * MIB).unwrap();
        span.copy_in(0, &data);
        let at = span.name().offset();
        for piece in [0..MIB / 3, MIB / 3..2 * MIB] {
            client.send(&ClientFrame::LandStaged {
                read: 1,
                fetch: 0,
                staged: SpanName::new(at + piece.start, piece.end - piece.start),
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
        assert_eq!(client.answer(), OwnerFrame::Ended { read: 1 });
        drop(span);
        block_on(inner.delete(&path)).unwrap();
        assert_eq!(read_listed(&owner, &meta, 0..2 * MIB).unwrap(), data);

        client.send(&start_read(2, &other, 0..MIB));
        assert!(matches!(client.answer(), OwnerFrame::Started { .. }));
        let plan = ReadPlan::new(vec![PlannedGet::once(0..1)]);
        client.send(&ClientFrame::TakeGets {
            call: 5,
            read: 2,
            plan,
        });
        assert!(matches!(client.answer(), OwnerFrame::Next { .. }));
        client.send(&ClientFrame::LandStaged {
            read: 2,
            fetch: 0,
            staged: SpanName::new(ClientRegion::BYTES - 10, 20),
        });
        assert!(client.closed());
    });
}

#[test]
fn oversized_or_settled_staged_land_is_rejected_without_copying() {
    TestSchedule::check(|| {
        let dir = TestDirectory::new();
        let inner = Arc::new(InMemory::new());
        let (_small_data, small_meta) = put_file(&inner, &Path::from("small"), 4 << 10);
        let (multi_data, multi_meta) = put_file(&inner, &Path::from("multi"), 2 * MIB);
        let _owner = shared(&inner, &dir).build().unwrap();
        let (mut client, region) = RawClient::admitted_with_region(&dir);

        // An oversized staged span (16 MiB for a 4 KiB fetch) transitions to Overflowed
        // without copying, and a follow-up LandStaged while Overflowed is ignored.
        let oversized = region.span(16 * MIB).unwrap();
        client.start_remote_read(1, 10, &small_meta, 0..4 << 10, None);
        for _ in 0..2 {
            client.send(&ClientFrame::LandStaged {
                read: 1,
                fetch: 0,
                staged: oversized.name(),
            });
        }
        client.send(&ClientFrame::Commit {
            call: 11,
            read: 1,
            fetch: 0,
        });
        assert_eq!(client.answer(), OwnerFrame::Failed { call: 11 });
        assert_eq!(client.answer(), OwnerFrame::Failed { call: 10 });
        assert!(client.quiet(), "overflowed fetch keeps the connection open");
        client.send(&ClientFrame::EndRead { read: 1 });
        assert_eq!(client.answer(), OwnerFrame::Ended { read: 1 });

        // A valid multi-block LandStaged (> 1 MiB) lands accurately in bounded chunks.
        client.send(&start_read(2, &multi_meta, 0..2 * MIB));
        assert!(matches!(client.answer(), OwnerFrame::Started { .. }));
        client.send(&ClientFrame::TakeGets {
            call: 201,
            read: 2,
            plan: ReadPlan::new(vec![PlannedGet::once(0..2)]),
        });
        assert!(matches!(client.answer(), OwnerFrame::Next { .. }));
        client.send(&ClientFrame::Finish { call: 20, read: 2 });
        let mut multi_span = region.span(2 * MIB).unwrap();
        multi_span.copy_in(0, &multi_data);
        client.send(&ClientFrame::LandStaged {
            read: 2,
            fetch: 0,
            staged: multi_span.name(),
        });
        client.send(&ClientFrame::Commit {
            call: 21,
            read: 2,
            fetch: 0,
        });
        assert_eq!(client.answer(), OwnerFrame::Committed { call: 21 });
        assert_eq!(
            client.answer(),
            OwnerFrame::Served {
                call: 20,
                bytes: Some(multi_data.clone()),
            }
        );
        client.send(&ClientFrame::EndRead { read: 2 });
        assert_eq!(client.answer(), OwnerFrame::Ended { read: 2 });
        drop(multi_span);

        // LandStaged after Settled (committed before Finish) closes the connection.
        client.send(&start_read(3, &small_meta, 0..4 << 10));
        assert!(matches!(client.answer(), OwnerFrame::Started { .. }));
        client.send(&ClientFrame::TakeGets {
            call: 301,
            read: 3,
            plan: ReadPlan::new(vec![PlannedGet::once(0..1)]),
        });
        assert!(matches!(client.answer(), OwnerFrame::Next { .. }));
        client.send(&ClientFrame::LandStaged {
            read: 3,
            fetch: 0,
            staged: oversized.name(),
        });
        client.send(&ClientFrame::Commit {
            call: 31,
            read: 3,
            fetch: 0,
        });
        assert_eq!(client.answer(), OwnerFrame::Failed { call: 31 });
        client.send(&ClientFrame::LandStaged {
            read: 3,
            fetch: 0,
            staged: oversized.name(),
        });
        assert!(client.closed());
        drop(oversized);

        // Out-of-region LandStaged while already Overflowed still breaks the protocol.
        let (mut client, region) = RawClient::admitted_with_region(&dir);
        let oversized = region.span(16 * MIB).unwrap();
        client.start_remote_read(1, 40, &small_meta, 0..4 << 10, None);
        client.send(&ClientFrame::LandStaged {
            read: 1,
            fetch: 0,
            staged: oversized.name(),
        });
        client.send(&ClientFrame::LandStaged {
            read: 1,
            fetch: 0,
            staged: SpanName::new(ClientRegion::BYTES - 10, 20),
        });
        assert!(client.closed());
        drop(oversized);
    });
}

#[test]
fn staged_discarded_pieces_survive_region_span_reuse_for_waiters() {
    TestSchedule::check(|| {
        let dir = TestDirectory::new();
        let inner = Arc::new(InMemory::new());
        let path = Path::from("discarded");
        let (data, meta) = put_file(&inner, &path, MIB);
        let _owner = shared(&inner, &dir)
            .with_placement_policy(|sizes| FixedPlacementPolicy::new(sizes, Admit::Discard))
            .build()
            .unwrap();
        let (mut fetcher, region) = RawClient::admitted_with_region(&dir);
        let mut waiter = RawClient::admitted(&dir);

        // Fetcher claims block 0 via Admit::Discard.
        fetcher.send(&start_read(1, &meta, 0..10));
        assert!(matches!(fetcher.answer(), OwnerFrame::Started { .. }));
        fetcher.send(&ClientFrame::TakeGets {
            call: 2,
            read: 1,
            plan: ReadPlan::new(vec![PlannedGet::once(0..1)]),
        });
        assert!(matches!(fetcher.answer(), OwnerFrame::Next { .. }));

        // Waiter joins block 0 while in flight and pauses before TakeGets, holding BlockFetch.
        let waiter_range = 4109..MIB;
        waiter.send(&start_read(1, &meta, waiter_range.clone()));
        let OwnerFrame::Started {
            next: NextStep::Plan(run),
            ..
        } = waiter.answer()
        else {
            panic!("waiter expected a plan naming the in-flight block");
        };
        assert_eq!(
            run,
            LocatedRun::new(
                0,
                waiter_range.clone(),
                vec![BlockSource::InFlight { requests: 1 }]
            )
        );

        // Fetcher stages block 0 in its shared region and lands it in 3 LandStaged pieces.
        fetcher.send(&ClientFrame::Finish { call: 4, read: 1 });
        let mut span = region.span(MIB).unwrap();
        span.copy_in(0, &data);
        let at = span.name().offset();
        for piece in [0..8193, 8193..16385, 16385..MIB] {
            fetcher.send(&ClientFrame::LandStaged {
                read: 1,
                fetch: 0,
                staged: SpanName::new(at + piece.start, piece.end - piece.start),
            });
        }
        fetcher.send(&ClientFrame::Commit {
            call: 3,
            read: 1,
            fetch: 0,
        });
        assert_eq!(fetcher.answer(), OwnerFrame::Committed { call: 3 });
        assert_eq!(
            fetcher.answer(),
            OwnerFrame::Served {
                call: 4,
                bytes: Some(data.slice(0..10)),
            }
        );
        fetcher.send(&ClientFrame::EndRead { read: 1 });
        assert_eq!(fetcher.answer(), OwnerFrame::Ended { read: 1 });

        // Overwrite and reuse the region span before the waiter reads FetchEnd::Pieces.
        span.copy_in(0, &vec![0xAA; MIB as usize]);
        drop(span);
        assert_eq!(
            region.free_pages(),
            ClientRegion::BYTES / crate::PAGE_SIZE_U64
        );
        let mut reused = region.span(MIB).unwrap();
        assert_eq!(reused.name().offset(), at, "region span reused");
        reused.copy_in(0, &vec![0xBB; MIB as usize]);

        // Waiter now finishes and receives the original bytes via FetchEnd::Pieces.
        waiter.send(&ClientFrame::TakeGets {
            call: 2,
            read: 1,
            plan: ReadPlan::new(vec![]),
        });
        assert_eq!(
            waiter.answer(),
            OwnerFrame::Next {
                call: 2,
                next: NextStep::Fetch(vec![]),
            }
        );
        waiter.send(&ClientFrame::Finish { call: 3, read: 1 });
        assert_eq!(
            waiter.answer(),
            OwnerFrame::Served {
                call: 3,
                bytes: Some(data.slice(waiter_range.start as usize..waiter_range.end as usize)),
            }
        );
        waiter.send(&ClientFrame::EndRead { read: 1 });
        assert_eq!(waiter.answer(), OwnerFrame::Ended { read: 1 });

        // Discarded blocks are not cached: another read sees BlockSource::Remote.
        waiter.send(&start_read(2, &meta, 0..10));
        let OwnerFrame::Started {
            next: NextStep::Plan(run),
            ..
        } = waiter.answer()
        else {
            panic!("expected remote plan for uncached discarded block");
        };
        assert_eq!(run, LocatedRun::new(0, 0..10, vec![BlockSource::Remote]));
        waiter.send(&ClientFrame::EndRead { read: 2 });
        assert_eq!(waiter.answer(), OwnerFrame::Ended { read: 2 });
        drop(reused);
    });
}

#[test]
fn overlapping_active_spans_across_reads_close_the_connection() {
    TestSchedule::check(|| {
        let dir = TestDirectory::new();
        let inner = Arc::new(InMemory::new());
        let (_data_a, meta_a) = put_file(&inner, &Path::from("a"), MIB);
        let (_data_b, meta_b) = put_file(&inner, &Path::from("b"), MIB);
        let _owner = shared(&inner, &dir).build().unwrap();

        // 1. Two concurrent `StartRead`s claiming overlapping `output` spans close the connection.
        let (mut client, region) = RawClient::admitted_with_region(&dir);
        let span = region
            .span(ReadOutput::padded_len(&(0..MIB)).unwrap() + crate::PAGE_SIZE_U64)
            .unwrap();
        let first_span = SpanName::new(span.name().offset(), MIB);
        let overlapping_span = SpanName::new(span.name().offset() + crate::PAGE_SIZE_U64, MIB);
        client.start_remote_read(1, 10, &meta_a, 0..MIB, Some(first_span));
        client.send(&start_read_into(2, &meta_b, 0..MIB, overlapping_span));
        assert!(client.closed());
        drop(span);

        // 2. Read 2 staging bytes via `LandStaged` from Read 1's active `output` span closes too.
        let (mut client, region) = RawClient::admitted_with_region(&dir);
        let active_output = region
            .span(ReadOutput::padded_len(&(0..MIB)).unwrap())
            .unwrap();
        client.start_remote_read(1, 10, &meta_a, 0..MIB, Some(active_output.name()));
        client.start_remote_read(2, 20, &meta_b, 0..MIB, None);
        client.send(&ClientFrame::LandStaged {
            read: 2,
            fetch: 0,
            staged: SpanName::new(active_output.name().offset(), 4096),
        });
        assert!(client.closed());
    });
}

#[test]
fn zero_copy_minimum_follows_the_client_from_shared_spans_to_local_hits() {
    use crate::PAGE_SIZE_U64 as PAGE;

    TestSchedule::check(|| {
        let dir = TestDirectory::new();
        let inner = Arc::new(InMemory::new());
        let (data, meta) = put_file(&inner, &Path::from("warm"), MIB);
        let owner = shared(&inner, &dir).build().unwrap();
        assert_eq!(read_listed(&owner, &meta, 0..MIB).unwrap(), data);
        let client = shared(&inner, &dir)
            .with_zero_copy_min_bytes(16 * 1024)
            .build()
            .unwrap();
        let store = client.cache_store();
        let connection = store.owner_connection().unwrap();
        let region = connection.region().unwrap();
        let total = ClientRegion::BYTES / PAGE;
        let before = connection.socket_bytes().1;
        let small = read_listed(&client, &meta, 137..4233).unwrap();
        assert!(connection.socket_bytes().1 - before < small.len() as u64);
        assert_eq!(small.as_ptr() as u64 % PAGE, 137);
        #[cfg(feature = "shuttle")]
        assert!(!region.holds(&small));
        // The reply to this call follows Ended on the same connection.
        assert_eq!(
            block_on(connection.known_size(b"warm", None)).unwrap(),
            Some(MIB)
        );
        assert_eq!(region.free_pages(), total);
        let large = read_listed(&client, &meta, 0..16384).unwrap();
        assert_eq!(
            block_on(connection.known_size(b"warm", None)).unwrap(),
            Some(MIB)
        );
        assert_eq!(region.free_pages(), total - 4);
        #[cfg(feature = "shuttle")]
        assert!(region.holds(&large));
        assert_eq!(large, data[..16384]);
        assert_eq!(small, data[137..4233]);
        drop(large);
        assert_eq!(region.free_pages(), total);
        drop(connection);

        drop(owner);
        wait_until(|| owner_gone(&client));
        let (data, meta) = put_file(&inner, &Path::from("local"), MIB);
        assert_eq!(read_listed(&client, &meta, 0..MIB).unwrap(), data);
        assert!(store.local_cache().is_some());
        let file = client.open_listed(meta);
        let large = file.try_read_memory(0..16384).unwrap();
        let again = file.try_read_memory(0..16384).unwrap();
        assert_eq!(large.as_ptr(), again.as_ptr());
        let small = file.try_read_memory(4090..4110).unwrap();
        assert_ne!(small.as_ptr(), large[4090..].as_ptr());
        assert_eq!(small.as_ptr() as u64 % PAGE, 4090);
        assert_eq!(small, data[4090..4110]);
    });
}

#[cfg(feature = "shuttle")]
#[test]
fn retained_warm_hits_reuse_the_transport_reserve_after_ended() {
    use crate::PAGE_SIZE_U64 as PAGE;
    use crate::cache::cache_stores::RoundEnd;

    TestSchedule::check(|| {
        let mut dir = TestDirectory::new();
        dir.transport = dir.transport.with_region_bytes(16 * PAGE);
        let inner = Arc::new(InMemory::new());
        let (data, meta) = put_file(&inner, &Path::from("warm"), MIB);
        let owner = shared(&inner, &dir).build().unwrap();
        assert_eq!(read_listed(&owner, &meta, 0..MIB).unwrap(), data);
        let client = shared(&inner, &dir).build().unwrap();
        let store = client.cache_store();
        let connection = store.owner_connection().unwrap();
        let region = connection.region().unwrap();
        let policy = FetchRuns::default();
        let mut held = Vec::new();

        // Fourteen one-page hits leave exactly two pages for transport.
        for i in 0..34 {
            let range = i * PAGE + 19..(i + 1) * PAGE;
            let before = connection.socket_bytes().1;
            // Inspect the round before the object store can retry a failed read.
            let round = block_on(store.start_read(
                b"warm",
                meta.e_tag.as_deref().unwrap(),
                meta.size,
                range.clone(),
                None,
                &policy,
            ))
            .unwrap()
            .unwrap();
            let work = block_on(round.plan_gets()).unwrap();
            assert!(work.fetches.is_empty(), "a warm hit needs no GET");
            let RoundEnd::Served(output) = block_on(work.ended).unwrap() else {
                panic!("the owner retried a warm hit");
            };
            let free_before = 16 - i.min(14);
            assert_eq!(region.free_pages(), free_before - 1);
            let bytes = output.into_bytes().unwrap();
            assert!(
                connection.socket_bytes().1 - before < bytes.len() as u64,
                "inline reply"
            );
            assert_eq!(region.holds(&bytes), i < 14, "hit {i}");
            assert_eq!(bytes.as_ptr() as u64 % PAGE, range.start % PAGE);
            let expected = data.slice(range.start as usize..range.end as usize);
            assert_eq!(bytes, expected);
            held.push((bytes, expected));

            // The reply follows Ended on the same connection.
            assert_eq!(
                block_on(connection.known_size(b"warm", None)).unwrap(),
                Some(MIB)
            );
            assert_eq!(region.free_pages(), (free_before - 1).max(2));
        }
        assert!(
            held.iter()
                .map(|(bytes, _)| bytes.len() as u64)
                .sum::<u64>()
                > 2 * region.total_pages() * PAGE
        );
        for (bytes, expected) in held {
            assert_eq!(bytes, expected);
        }
        assert!(connection.region_all_free());
    });
}

#[test]
fn served_in_span_retains_output_span_until_both_bytes_drop_and_owner_sends_ended() {
    TestSchedule::check(|| {
        for owner_sends_ended in [true, false] {
            let dir = TestDirectory::new();
            let inner = Arc::new(InMemory::new());
            let (data, meta) = put_file(&inner, &Path::from("span-lifetime"), 2 * MIB);
            let holder = T4Caching::builder(Arc::clone(&inner) as Arc<dyn ObjectStore>)
                .with_memory_capacity(4 * MIB)
                .with_disk_file(dir.path().join("cache"), 8 * MIB);
            #[cfg(feature = "shuttle")]
            let holder = holder.with_test_file_system(dir.file_system.clone());
            let _holder = holder.build().unwrap();

            let first_file = dir
                .file_system
                .open_existing(&dir.path().join("cache"), false)
                .and_then(|file| file.identity())
                .unwrap();
            let address = OwnerAddress::of(
                first_file,
                #[cfg(feature = "shuttle")]
                &dir.transport,
            )
            .unwrap();
            let listener = address.listen().unwrap();
            let (release_ended_tx, release_ended_rx) = mpsc::channel::<()>();
            let (end_read_seen_tx, end_read_seen_rx) = mpsc::channel::<u64>();
            let served_data = data.clone();

            let stand_in = thread::spawn(move || {
                let socket = FrameSocket::new(listener.accept().unwrap().0).unwrap();
                let hello = Hello::receive(&socket).unwrap();
                hello.admit(first_file).unwrap();
                let region_fd = hello.into_region().expect("client sent region");
                let owner_region = Arc::new(protocol::OwnerRegion::accept(region_fd).unwrap());
                socket
                    .send(
                        &OwnerFrame::Welcome {
                            version: PROTOCOL_VERSION,
                            region: true,
                        }
                        .encode(),
                    )
                    .unwrap();
                let mut frames = FrameReceiver::new(socket.try_clone().unwrap());
                let mut next_frame = || {
                    ClientFrame::decode(frames.receive(FrameSocket::MOST_BYTES).unwrap().unwrap())
                        .unwrap()
                };
                let ClientFrame::StartRead {
                    call: start_call,
                    read,
                    size,
                    spans,
                    output: Some(span),
                    ..
                } = next_frame()
                else {
                    panic!("expected StartRead with output span");
                };
                let ClientFrame::Finish {
                    call: finish_call, ..
                } = next_frame()
                else {
                    panic!("expected pipelined Finish");
                };

                let mut out = owner_region.output(span, spans[0].clone(), ()).unwrap();
                out.copy_in(0, &served_data);
                drop(out);

                let version = FileVersion::named(FileVersionId::new(0), size).unwrap();
                socket
                    .send(
                        &OwnerFrame::Started {
                            call: start_call,
                            version,
                            next: NextStep::Fetch(Vec::new()),
                        }
                        .encode(),
                    )
                    .unwrap();
                socket
                    .send(&OwnerFrame::ServedInSpan { call: finish_call }.encode())
                    .unwrap();

                let ClientFrame::EndRead { read: ended_read } = next_frame() else {
                    panic!("expected EndRead");
                };
                assert_eq!(ended_read, read);
                end_read_seen_tx.send(read).unwrap();

                release_ended_rx.recv().unwrap();
                if owner_sends_ended {
                    socket.send(&OwnerFrame::Ended { read }.encode()).unwrap();
                } else {
                    socket.shut_down();
                }
            });

            let client = shared(&inner, &dir).build().unwrap();
            let store = client.cache_store();
            let connection = store.owner_connection().unwrap();
            let all_pages = ClientRegion::BYTES / crate::PAGE_SIZE_U64;

            let returned = read_listed(&client, &meta, 0..2 * MIB).unwrap();
            assert_eq!(returned, data);
            let _read_id = end_read_seen_rx.recv().unwrap();

            // Drop caller `Bytes` BEFORE the owner sends `OwnerFrame::Ended` (`A5.2`).
            drop(returned);
            let pages_while_unended = connection.region().unwrap().free_pages();
            assert!(
                pages_while_unended < all_pages,
                "dropping Bytes before OwnerFrame::Ended must NOT return output span to FreeSpans"
            );

            release_ended_tx.send(()).unwrap();
            stand_in.join().unwrap();
            address.remove();

            if owner_sends_ended {
                wait_until(|| connection.region().unwrap().free_pages() == all_pages);
            } else {
                wait_until(|| connection.owner_gone());
                let region = Arc::clone(connection.region().unwrap());
                drop((connection, store, client));
                assert_eq!(
                    region.free_pages(),
                    pages_while_unended,
                    "disconnect before OwnerFrame::Ended must leave output span unfreed"
                );
            }
        }
    });
}

#[cfg(feature = "shuttle")]
#[test]
fn sparse_hits_pack_consecutive_pages_or_one_heap_reply() {
    use crate::PAGE_SIZE_U64 as PAGE;
    for pages in [1, 2, 16] {
        TestSchedule::check(move || {
            let mut dir = TestDirectory::new();
            dir.transport = dir.transport.with_region_bytes(pages * PAGE);
            let inner = Arc::new(InMemory::new());
            let (data, meta) = put_file(&inner, &Path::from("packed"), 3 * MIB);
            let owner = shared(&inner, &dir).build().unwrap();
            let ranges = [
                2 * MIB + 23..2 * MIB + 3061,
                7..3000,
                7..3000,
                11..27,
                17..145,
            ];
            let warm = owner.open_listed(meta.clone());
            drop(block_on(warm.read_ranges(&ranges, None)).unwrap());
            let client = shared(&inner, &dir)
                .with_zero_copy_min_bytes(128)
                .build()
                .unwrap();
            let file = client.open_listed(meta);
            let connection = client.cache_store().owner_connection().unwrap();
            let region = connection.region().unwrap();
            let before = connection.socket_bytes().1;
            let parts = block_on(file.read_ranges(&ranges, None)).unwrap();
            let payload = connection.socket_bytes().1 - before;
            assert_eq!(payload > 6000, pages == 1, "only a heap reply carries data");
            assert_eq!(client.stats().remote_gets(), 0);
            for (range, bytes) in ranges.iter().zip(&parts) {
                assert_eq!(bytes, &data[range.start as usize..range.end as usize]);
                assert_eq!(bytes.as_ptr() as u64 % PAGE, range.start % PAGE);
                assert_eq!(region.holds(bytes), pages == 16 && bytes.len() >= 128);
            }
            assert_eq!(parts[1].as_ptr(), parts[2].as_ptr());
            // Two pages exhaust the reserve. The split still shares the private copy.
            assert_eq!(parts[4].as_ptr(), parts[1].as_ptr().wrapping_add(10));
            assert_eq!(
                block_on(client.known_size(&Path::from("packed"))),
                Some(3 * MIB)
            );
            if pages == 16 {
                assert_eq!(
                    parts[0].as_ptr() as u64 - parts[1].as_ptr() as u64,
                    PAGE + 16
                );
                assert_eq!(region.free_pages(), pages - 2);
            } else {
                assert_eq!(region.free_pages(), pages);
            }
            drop(parts);
            assert_eq!(region.free_pages(), pages);
        });
    }
}
