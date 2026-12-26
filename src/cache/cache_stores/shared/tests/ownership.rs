use super::*;

#[cfg(feature = "shuttle")]
#[test]
fn a_cache_built_for_sharing_on_owned_files_is_their_owners_client() {
    crate::io::test_schedule::TestSchedule::check(|| {
        let dir = TestDirectory::new();
        let inner = Arc::new(InMemory::new());
        let path = Path::from("a");
        let data = Bytes::from((0..2 * MIB).map(|at| at as u8).collect::<Vec<_>>());
        block_on(inner.put(&path, data.clone().into())).unwrap();

        let owner = shared(&inner, &dir).build().unwrap();
        assert!(owner.cache_store().owned().is_some());
        let client = shared(&inner, &dir).build().unwrap();
        assert!(!owner_gone(&client));
        let clients_store = client.cache_store();
        assert!(
            clients_store
                .owner_connection()
                .expect("a client")
                .has_region()
        );
        for store in [&owner, &client] {
            let read = block_on(store.get_range(&path, 10..2 * MIB - 10)).unwrap();
            assert_eq!(read, data.slice(10..2 * MIB as usize - 10));
        }

        let unshared = T4Caching::builder(Arc::clone(&inner) as Arc<dyn ObjectStore>)
            .with_memory_capacity(4 * MIB)
            .with_disk_file(dir.path().join("cache"), 8 * MIB)
            .with_test_file_system(dir.file_system.clone())
            .build()
            .unwrap_err();
        assert!(matches!(unshared, crate::Error::Busy), "{unshared}");
    });
}

#[cfg(feature = "shuttle")]
#[test]
fn an_owner_dropped_hands_its_files_to_the_next_cache() {
    crate::io::test_schedule::TestSchedule::check(|| {
        let dir = Arc::new(TestDirectory::new());
        let inner = Arc::new(InMemory::new());
        let owner = shared(&inner, &dir).build().unwrap();
        let client = shared(&inner, &dir).build().unwrap();

        drop(owner);
        wait_until(|| owner_gone(&client));
        let kept = Arc::clone(&dir);
        let (next_owner, next_client) = {
            let next_owner = shared(&inner, &dir).build().unwrap();
            let next_client = shared(&inner, &dir).build().unwrap();
            (next_owner, next_client)
        };
        assert!(next_owner.cache_store().owned().is_some());
        assert!(!owner_gone(&next_client));
        drop((next_client, next_owner, kept));
    });
}

/// No other user keeps a user from caching.
#[cfg(not(feature = "shuttle"))]
#[test]
fn an_owner_whose_address_is_held_still_owns_its_cache() {
    let dir = TestDirectory::new();
    let inner = Arc::new(InMemory::new());
    let (data, meta) = put_file(&inner, &Path::from("a"), 2 * MIB);
    let cache_file = (dir.file_system)
        .open_cache_file(&dir.path().join("cache"), false)
        .unwrap();
    let address = OwnerAddress::of(
        cache_file.identity().unwrap(),
        #[cfg(feature = "shuttle")]
        &dir.transport,
    )
    .unwrap();
    let _holder = address.listen().unwrap();

    let owner = shared(&inner, &dir).build().unwrap();
    assert!(owner.cache_store().owned().is_some());
    let read = block_on(owner.get_range(&meta.location, 0..MIB)).unwrap();
    assert_eq!(read, data.slice(..MIB as usize));
}

#[cfg(feature = "shuttle")]
#[test]
fn an_absent_owner_exhausts_the_builders_wait_on_the_manual_clock() {
    crate::io::test_schedule::TestSchedule::check(|| {
        let dir = TestDirectory::new();
        let inner = Arc::new(InMemory::new());
        let _holder = T4Caching::builder(inner.clone())
            .with_memory_capacity(MIB)
            .with_disk_file(dir.path().join("cache"), MIB)
            .with_test_file_system(dir.file_system.clone())
            .build()
            .unwrap();
        let clock = dir.transport.clock();
        let started = clock.now();
        assert!(matches!(
            shared(&inner, &dir).build(),
            Err(crate::Error::Busy)
        ));
        assert_eq!(clock.now() - started, T4CachingBuilder::OWNER_WAIT);
    });
}

#[test]
fn shared_cache_store_drops_dead_client_connection_when_owner_is_gone() {
    crate::io::test_schedule::TestSchedule::check(|| {
        let dir = TestDirectory::new();
        let inner = Arc::new(InMemory::new());
        let path = Path::from("gone");
        let (data, meta) = put_file(&inner, &path, MIB);

        let owner = shared(&inner, &dir).build().unwrap();
        let client = shared(&inner, &dir).build().unwrap();
        assert!(client.cache_store().owner_connection().is_some());

        drop(owner);
        wait_until(|| owner_gone(&client));

        // Hold the cache files with an unshared cache so failover cannot reconnect or take over.
        let holder = T4Caching::builder(Arc::clone(&inner) as Arc<dyn ObjectStore>)
            .with_memory_capacity(4 * MIB)
            .with_disk_file(dir.path().join("cache"), 8 * MIB)
            .with_log_file(dir.path().join("cache.log"));
        #[cfg(feature = "shuttle")]
        let holder = holder.with_test_file_system(dir.file_system.clone());
        let _holder = holder.build().unwrap();

        assert_eq!(read_listed(&client, &meta, 0..MIB).unwrap(), data);
        assert!(
            client.cache_store().owner_connection().is_none(),
            "dead OwnerConnection (and its 1 GiB region) must be dropped instead of retained"
        );
    });
}

#[cfg(not(feature = "shuttle"))]
#[test]
fn stalled_silent_owner_times_out_waiting_call_and_marks_owner_gone() {
    let (_stalled_owner, client_end) = UnixStream::pair().unwrap();
    let socket = FrameSocket::new(client_end).unwrap();
    let call_timeout = Duration::from_millis(60);
    socket
        .set_read_timeout(Some(Duration::from_millis(15)))
        .unwrap();
    let frames = FrameReceiver::new(socket.try_clone().unwrap());
    let connection = super::OwnerConnection::start_with_call_timeout(
        socket,
        frames,
        None,
        super::ClientRetirements::new(16),
        1,
        call_timeout,
    )
    .unwrap();

    let result = block_on(connection.known_size(b"stalled-key"));
    assert!(
        result.is_err(),
        "stalled owner must fail known_size after call_timeout"
    );
    assert!(connection.owner_gone());
}
