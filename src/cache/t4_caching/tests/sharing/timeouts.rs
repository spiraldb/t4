use super::*;

#[test]
fn stalled_owner_claim_times_out_for_remote_client_without_calling_sleep_on_session_thread() {
    crate::io::test_schedule::TestSchedule::check(|| {
        StalledClaimsScenario {
            path: Path::from("stalled_shared"),
            data: &file_bytes(MIB, 32),
            capacity: 4 * MIB,
            intent: None,
        }
        .run();
    });
}

#[test]
fn stalled_owner_over_thirty_blocks_times_out_for_remote_client() {
    let data = file_bytes(36 * MIB, 33);
    crate::io::test_schedule::TestSchedule::iterations(16, move || {
        StalledClaimsScenario {
            path: Path::from("stalled_shared_36"),
            data: &data,
            capacity: 40 * MIB,
            intent: Some(ReadIntent::Throughput),
        }
        .run();
    });
}

struct StalledClaimsScenario<'a> {
    path: Path,
    data: &'a Bytes,
    capacity: u64,
    intent: Option<ReadIntent>,
}

impl StalledClaimsScenario<'_> {
    fn run(self) {
        let dir = CacheDirectory::new();
        let transport = crate::cache::cache_stores::TestTransport::default();
        let len = self.data.len() as u64;
        let blocks = len / MIB;
        let capacity = self.capacity;
        let intent = self.intent;

        let (owner, owners, owners_meta) = process(&self.path, self.data, |inner| {
            sharing_builder(inner, &dir, &transport)
                .with_memory_capacity(capacity)
                .with_read_policy(FetchRuns::default())
                .with_sleep(|_| panic!("owner Sleep must never run on t4-session"))
                .with_in_flight_wait_timeout(Duration::from_millis(50))
        });
        let (client, clients, clients_meta) = process(&self.path, self.data, |inner| {
            sharing_builder(inner, &dir, &transport)
                .with_memory_capacity(capacity)
                .with_read_policy(FetchRuns::default())
        });
        assert!(client.cache_store().owner_connection().is_some());

        let first_gate = Arc::new(ManualGate::default());
        let gate_for_body = Arc::clone(&first_gate);
        owners.next_body(move |bytes| {
            Box::pin(stream::unfold(Some(bytes), move |pending| {
                let gate = Arc::clone(&gate_for_body);
                async move {
                    let bytes = pending?;
                    gate.wait().await;
                    Some((Ok(bytes), None))
                }
            }))
        });

        let owner_file = owner.open_listed(owners_meta);
        let mut stalled = Box::pin(owner_file.read(0..len, intent));
        let waker = futures_util::task::noop_waker_ref();
        let mut cx = std::task::Context::from_waker(waker);
        assert!(stalled.as_mut().poll(&mut cx).is_pending());
        assert_eq!(owners.gets_out_now(), 1);

        let (client_done, client_read) = mpsc::channel();
        let client_handle = crate::io::sync::thread::spawn(move || {
            let file = client.open_listed(clients_meta);
            let bytes = block_on(file.read(0..len, intent)).unwrap();
            let _ = client_done.send(bytes);
        });

        let owner_store = owner.cache_store();
        let owned = owner_store.owned().unwrap();
        wait_until(
            || owned.waiting_reads() == blocks as usize,
            "the remote client registered on all stalled claims",
        );
        assert!(client_read.try_recv().is_err());

        transport.advance_clock(Duration::from_millis(50));
        assert_eq!(client_read.recv().unwrap(), *self.data);
        client_handle.join().unwrap();
        assert_eq!(clients.take_asked(), [bounded(0..len)]);

        first_gate.open();
        assert_eq!(block_on(stalled).unwrap(), *self.data);
        owned.check_at_rest().unwrap();
    }
}

#[test]
fn client_only_timeout_waits_under_unbounded_owner_then_governs_after_takeover() {
    crate::io::test_schedule::TestSchedule::check(|| {
        let dir = CacheDirectory::new();
        let transport = crate::cache::cache_stores::TestTransport::default();
        let path1 = Path::from("before_takeover");
        let data1 = file_bytes(MIB, 34);
        let path2 = Path::from("after_takeover");
        let data2 = file_bytes(MIB, 35);

        let (owner, owners, owners_meta) = process(&path1, &data1, |inner| {
            sharing_builder(inner, &dir, &transport).with_read_policy(FetchRuns::default())
        });
        let (client, clients, clients_meta) = process(&path1, &data1, |inner| {
            sharing_builder(inner, &dir, &transport)
                .with_read_policy(FetchRuns::default())
                .with_sleep(|_| panic!("owner Sleep must never run on t4-session"))
                .with_in_flight_wait_timeout(Duration::from_millis(50))
        });
        assert!(reads_through_an_owner(&client));

        // Phase 1: owner has no timeout, so the client's shared block wait does not time out.
        let first_gate = Arc::new(ManualGate::default());
        let gate_for_first = Arc::clone(&first_gate);
        owners.next_body(move |bytes| {
            Box::pin(stream::unfold(Some(bytes), move |pending| {
                let gate = Arc::clone(&gate_for_first);
                async move {
                    let bytes = pending?;
                    gate.wait().await;
                    Some((Ok(bytes), None))
                }
            }))
        });

        let owner_file = owner.open_listed(owners_meta);
        let mut stalled1 = Box::pin(owner_file.read(0..MIB, None));
        let waker = futures_util::task::noop_waker_ref();
        let mut cx = std::task::Context::from_waker(waker);
        assert!(stalled1.as_mut().poll(&mut cx).is_pending());
        assert_eq!(owners.gets_out_now(), 1);

        let (client_done, client_read) = mpsc::channel();
        let client_for_read = client.clone();
        let clients_meta_for_read = clients_meta.clone();
        let client_handle = crate::io::sync::thread::spawn(move || {
            let _ = client_done.send(read_listed(
                &client_for_read,
                &clients_meta_for_read,
                0..MIB,
            ));
        });

        let owner_store = owner.cache_store();
        let owned = owner_store.owned().unwrap();
        wait_until(
            || owned.waiting_reads() == 1,
            "the client registered on the unbounded owner's claim",
        );

        transport.advance_clock(Duration::from_millis(200));
        for _ in 0..8 {
            thread::yield_now();
        }
        assert!(
            client_read.try_recv().is_err(),
            "client-only timeout must not fire while active owner has no timeout"
        );
        assert_eq!(owned.waiting_reads(), 1);
        assert_eq!(clients.take_asked(), Vec::<Asked>::new());

        first_gate.open();
        assert_eq!(block_on(stalled1).unwrap(), data1);
        assert_eq!(client_read.recv().unwrap(), data1);
        client_handle.join().unwrap();
        assert_eq!(clients.take_asked(), Vec::<Asked>::new());

        // Phase 2: original owner drops and client takes over; its timeout now governs shared waits.
        drop(owner_file);
        drop(owner_store);
        drop(owner);
        wait_until(
            || {
                transport.advance_clock(Duration::from_millis(10));
                assert_eq!(read_listed(&client, &clients_meta, 0..MIB), data1);
                owns(&client)
            },
            "client takes over cache ownership",
        );

        put(clients.as_ref(), &path2, &data2);
        let new_owner_meta = listed(&clients, &path2);
        let (second_client, second_clients, _) = process(&path1, &data1, |inner| {
            sharing_builder(inner, &dir, &transport).with_read_policy(FetchRuns::default())
        });
        put(second_clients.as_ref(), &path2, &data2);
        let second_meta = listed(&second_clients, &path2);
        assert_eq!(
            new_owner_meta.e_tag, second_meta.e_tag,
            "same file version across new owner and second client"
        );
        assert!(reads_through_an_owner(&second_client));

        let second_gate = Arc::new(ManualGate::default());
        let gate_for_second = Arc::clone(&second_gate);
        clients.next_body(move |bytes| {
            Box::pin(stream::unfold(Some(bytes), move |pending| {
                let gate = Arc::clone(&gate_for_second);
                async move {
                    let bytes = pending?;
                    gate.wait().await;
                    Some((Ok(bytes), None))
                }
            }))
        });

        let new_owner_file = client.open_listed(new_owner_meta);
        let mut stalled2 = Box::pin(new_owner_file.read(0..MIB, None));
        assert!(stalled2.as_mut().poll(&mut cx).is_pending());
        assert_eq!(clients.gets_out_now(), 1);

        let (second_done, second_read) = mpsc::channel();
        let second_handle = crate::io::sync::thread::spawn(move || {
            let _ = second_done.send(read_listed(&second_client, &second_meta, 0..MIB));
        });

        let new_owner_store = client.cache_store();
        let new_owned = new_owner_store.owned().unwrap();
        wait_until(
            || new_owned.waiting_reads() == 1,
            "the second client registered on the new owner's stalled claim",
        );
        assert!(second_read.try_recv().is_err());

        transport.advance_clock(Duration::from_millis(50));
        assert_eq!(second_read.recv().unwrap(), data2);
        second_handle.join().unwrap();
        assert_eq!(second_clients.take_asked(), [bounded(0..MIB)]);

        second_gate.open();
        assert_eq!(block_on(stalled2).unwrap(), data2);
        new_owned.check_at_rest().unwrap();
    });
}
