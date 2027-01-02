//! Owner and client in one process: the lock conflicts within a process too.

use std::time::Duration;

use super::*;
use crate::cache::cache_stores::RoundFetches;
use crate::cache::cache_stores::TestTransport;
use crate::cache::policy::FixedPlacementPolicy;
use crate::io::sync::mpsc;
use crate::io::test_schedule::TestSchedule;

mod timeouts;

fn process(
    path: &Path,
    data: &Bytes,
    build: impl FnOnce(&Arc<CountingStore>) -> CacheBuilder<T4Caching>,
) -> (T4Caching, Arc<CountingStore>, ObjectMeta) {
    let inner = Arc::new(CountingStore::default());
    put(inner.as_ref(), path, data);
    let cache = build(&inner).build().unwrap();
    let meta = listed(&inner, path);
    (cache, inner, meta)
}

fn listed(store: &CountingStore, path: &Path) -> ObjectMeta {
    let meta = block_on(store.head(path)).unwrap();
    store.take_asked();
    meta
}

fn read_listed(cache: &T4Caching, meta: &ObjectMeta, range: Range<u64>) -> Bytes {
    let bytes = block_on(cache.open_listed(meta.clone()).read(range, None)).unwrap();
    if let Some(cache) = cache.cache_store().local_cache() {
        cache.wait_for_disk_writes();
    }
    bytes
}

#[test]
fn a_clients_cold_read_is_cached_for_its_owner() {
    TestSchedule::check(|| {
        let dir = CacheDirectory::new();
        let transport = TestTransport::default();
        let path = Path::from("a");
        let data = file_bytes(2 * MIB, 1);
        let shared = |inner: &Arc<CountingStore>| sharing_builder(inner, &dir, &transport);
        let (owner, owners, owners_meta) = process(&path, &data, shared);
        let (client, clients, clients_meta) = process(&path, &data, shared);
        assert_eq!(
            owners_meta.e_tag, clients_meta.e_tag,
            "one file, one version"
        );
        assert!(client.cache_store().owner_connection().is_some());

        let read = read_listed(&client, &clients_meta, 10..2 * MIB);
        assert_eq!(read, data.slice(10..));
        assert_eq!(clients.take_asked(), [bounded(0..2 * MIB)]);
        let stats = client.stats();
        assert_eq!(stats.mode(), CacheMode::SharedClient);
        assert_eq!(stats.memory_capacity_bytes(), 0);
        assert_eq!(stats.disk_capacity_bytes(), 0);
        assert_eq!(
            client.known_files_capacity(),
            PathTable::DEFAULT_MIN_CAPACITY
        );
        assert_eq!(client.known_files_len(), 1);
        assert!(client.cache_store().local_cache().is_none());
        assert_eq!(stats.remote_gets(), 1);
        assert_eq!(stats.remote_bytes_read(), 2 * MIB);
        assert_eq!(owner.stats().remote_gets(), 0);
        assert_eq!(read_listed(&owner, &owners_meta, 0..2 * MIB), data);
        assert_eq!(
            owners.take_asked(),
            Vec::<Asked>::new(),
            "the owner holds the client's fetch"
        );
    });
}

#[test]
fn a_block_the_owner_holds_is_served_to_its_client() {
    TestSchedule::check(|| {
        let dir = CacheDirectory::new();
        let transport = TestTransport::default();
        let path = Path::from("a");
        let data = file_bytes(2 * MIB, 2);
        let shared = |inner: &Arc<CountingStore>| sharing_builder(inner, &dir, &transport);
        let (owner, owners, owners_meta) = process(&path, &data, shared);
        let (client, clients, clients_meta) = process(&path, &data, shared);
        assert_eq!(read_listed(&owner, &owners_meta, 0..2 * MIB), data);
        assert_eq!(owners.take_asked(), [bounded(0..2 * MIB)]);

        let read = read_listed(&client, &clients_meta, 4097..MIB + 3);
        assert_eq!(read, data.slice(4097..MIB as usize + 3));
        assert_eq!(read.as_ptr() as u64 % 4096, 4097 % 4096);
        assert_eq!(clients.take_asked(), Vec::<Asked>::new());
    });
}

#[test]
fn reads_of_one_block_across_owner_and_client_fetch_it_once() {
    TestSchedule::check(|| {
        let dir = CacheDirectory::new();
        let transport = TestTransport::default();
        let path = Path::from("a");
        let data = file_bytes(MIB, 3);
        let shared = |inner: &Arc<CountingStore>| sharing_builder(inner, &dir, &transport);
        let (owner, owners, owners_meta) = process(&path, &data, shared);
        let (client, clients, clients_meta) = process(&path, &data, shared);
        let open = clients.gate_next_get();
        let (client_done, client_read) = mpsc::channel();
        thread::spawn(move || {
            drop(client_done.send(read_listed(&client, &clients_meta, 0..MIB)));
        });
        wait_until(|| clients.gets_out_now() == 1, "the client's GET goes out");

        let observed_owner = owner.clone();
        let (owner_done, owner_read) = mpsc::channel();
        thread::spawn(move || {
            drop(owner_done.send(read_listed(&owner, &owners_meta, 0..MIB)));
        });
        wait_until(
            || {
                observed_owner
                    .cache_store()
                    .local_cache()
                    .unwrap()
                    .waiting_reads()
                    == 1
            },
            "the owner's read registered on the claim",
        );
        assert!(owner_read.try_recv().is_err());
        drop(open);
        assert_eq!(client_read.recv().unwrap(), data);
        assert_eq!(owner_read.recv().unwrap(), data);
        assert_eq!(owners.take_asked(), [], "one GET, the client's");
    });
}

#[test]
fn a_clients_read_policy_hears_its_gets_and_its_owners_disk_reads() {
    TestSchedule::check(|| {
        let dir = CacheDirectory::new();
        let transport = TestTransport::default();
        let path = Path::from("on_disk");
        let data = file_bytes(MIB, 4);
        let on_disk = |inner: &Arc<CountingStore>| {
            sharing_builder(inner, &dir, &transport)
                .with_placement_policy(|sizes| FixedPlacementPolicy::new(sizes, Admit::Disk))
        };
        let (owner, _, owners_meta) = process(&path, &data, on_disk);
        let reads = ScriptedReads::new(|read| FetchRuns::default().plan(read));
        let (client, clients, clients_meta) = process(&path, &data, |inner| {
            on_disk(inner).with_read_policy(reads.clone())
        });
        assert_eq!(read_listed(&owner, &owners_meta, 0..MIB), data);

        assert_eq!(read_listed(&client, &clients_meta, 0..MIB), data);
        let disk_read = |phase| Heard::DiskRead {
            drive: 0,
            bytes: MIB as u32,
            phase,
        };
        assert_eq!(reads.heard(), [disk_read("started"), disk_read("finished")]);

        let fetched = Path::from("fetched");
        let other = file_bytes(MIB, 5);
        put(clients.as_ref(), &fetched, &other);
        let meta = listed(&clients, &fetched);
        reads.heard.lock().unwrap().clear();
        assert_eq!(read_listed(&client, &meta, 0..MIB), other);
        let get = |phase| Heard::Get {
            bytes: 0..MIB,
            racer: 0,
            phase,
        };
        let phases = ["started", "answered", "finished", "landed"].map(get);
        assert_eq!(reads.heard(), phases);
    });
}

#[test]
fn a_client_whose_owner_went_reads_from_its_store() {
    TestSchedule::check(|| {
        let dir = CacheDirectory::new();
        let transport = TestTransport::default();
        let path = Path::from("a");
        let data = file_bytes(MIB, 6);
        let shared = |inner: &Arc<CountingStore>| sharing_builder(inner, &dir, &transport);
        let (owner, _, owners_meta) = process(&path, &data, shared);
        let (client, clients, clients_meta) = process(&path, &data, shared);
        assert_eq!(read_listed(&owner, &owners_meta, 0..MIB), data);
        assert_eq!(read_listed(&client, &clients_meta, 0..MIB), data);
        assert_eq!(clients.take_asked(), [], "served by its owner");

        drop(owner);
        assert_eq!(read_listed(&client, &clients_meta, 0..MIB), data);
        assert_eq!(clients.take_asked(), [bounded(0..MIB)]);
    });
}

fn read_on_thread(cache: &T4Caching, meta: ObjectMeta, range: Range<u64>) -> mpsc::Receiver<Bytes> {
    let cache = cache.clone();
    let (done, read) = mpsc::channel();
    thread::spawn(move || {
        drop(done.send(read_listed(&cache, &meta, range)));
    });
    read
}

/// Its GET's bytes had nowhere to go but the owner, so it reads again from its store.
#[test]
fn a_clients_read_whose_owner_goes_mid_get_reads_from_its_store() {
    TestSchedule::check(|| {
        let dir = CacheDirectory::new();
        let transport = TestTransport::default();
        let path = Path::from("a");
        let data = file_bytes(MIB, 7);
        let shared = |inner: &Arc<CountingStore>| sharing_builder(inner, &dir, &transport);
        let (owner, ..) = process(&path, &data, shared);
        let (client, clients, clients_meta) = process(&path, &data, shared);
        let open = clients.gate_next_get();
        let read = read_on_thread(&client, clients_meta, 0..MIB);
        wait_until(|| clients.gets_out_now() == 1, "the client's GET goes out");

        drop(owner);
        drop(open);
        assert_eq!(read.recv().unwrap(), data);
        assert_eq!(
            clients.take_asked(),
            [bounded(0..MIB), bounded(0..MIB)],
            "its GET, then the read from its store"
        );
    });
}

#[test]
fn a_clients_stalled_round_get_aborts_immediately_when_owner_disconnects() {
    TestSchedule::iterations(16, || {
        for multi_fetch in [false, true] {
            let dir = CacheDirectory::new();
            let transport = TestTransport::default();
            let path = Path::from("stalled_disconnect");
            let len = if multi_fetch { 3 * MIB } else { MIB };
            let data = file_bytes(len, 29);
            let shared = |inner: &Arc<CountingStore>| sharing_builder(inner, &dir, &transport);
            let (owner, _, owners_meta) = process(&path, &data, shared);
            let (client, clients, clients_meta) = process(&path, &data, shared);

            if multi_fetch {
                // Warm the middle block on the owner so the client plans two disjoint round GETs
                // (`0..MIB` and `2 * MIB..3 * MIB`), exercising the `Vec` multi-fetch path too.
                assert_eq!(
                    read_listed(&owner, &owners_meta, MIB..2 * MIB),
                    data.slice(MIB as usize..2 * MIB as usize)
                );
                clients.stall_next_body(MIB as usize / 2);
            }
            clients.stall_next_body(MIB as usize / 2);

            let expected_stalled = if multi_fetch { 2 } else { 1 };
            let read = read_on_thread(&client, clients_meta, 0..len);
            wait_until(
                || {
                    clients.stalled.load(Ordering::Relaxed)
                        && clients.gets_out_now() == expected_stalled
                },
                "the client's round GETs are active and stalled mid-body",
            );

            // Disconnect the owner without ever unblocking the stalled round GET streams:
            // `read_through_slow` must drop them immediately and fall back to a fresh direct GET.
            drop(owner);
            assert_eq!(read.recv().unwrap(), data);
            assert_eq!(
                clients.gets_out_now(),
                0,
                "dead owner round's stalled GET streams must be dropped before read returns"
            );
            let asked = clients.take_asked();
            if multi_fetch {
                assert_eq!(
                    asked,
                    [
                        bounded(0..MIB),
                        bounded(2 * MIB..3 * MIB),
                        bounded(0..3 * MIB),
                    ]
                );
            } else {
                assert_eq!(asked, [bounded(0..MIB), bounded(0..MIB)]);
            }
        }
    });
}

#[test]
fn a_clients_read_waiting_on_another_when_the_owner_goes_reads_from_its_store() {
    TestSchedule::iterations(16, || {
        let dir = CacheDirectory::new();
        let transport = TestTransport::default();
        let path = Path::from("a");
        let data = file_bytes(MIB, 8);
        let shared = |inner: &Arc<CountingStore>| sharing_builder(inner, &dir, &transport);
        let (owner, ..) = process(&path, &data, shared);
        let (fetching, fetchings, fetchings_meta) = process(&path, &data, shared);
        let (waiting, waitings, waitings_meta) = process(&path, &data, shared);
        let open = fetchings.gate_next_get();
        let fetched = read_on_thread(&fetching, fetchings_meta, 0..MIB);
        wait_until(
            || fetchings.gets_out_now() == 1,
            "the fetching GET goes out",
        );
        let waited = read_on_thread(&waiting, waitings_meta, 0..MIB);
        wait_until(
            || owner.cache_store().local_cache().unwrap().waiting_reads() == 1,
            "the other session registered its wait",
        );
        assert!(waited.try_recv().is_err());

        drop(owner);
        assert_eq!(waited.recv().unwrap(), data);
        assert_eq!(waitings.take_asked(), [bounded(0..MIB)]);
        drop(open);
        assert_eq!(fetched.recv().unwrap(), data);
        assert_eq!(fetchings.take_asked(), [bounded(0..MIB), bounded(0..MIB)]);
    });
}

#[test]
fn direct_reads_share_the_client_budget_after_owner_disconnect() {
    TestSchedule::iterations(16, || {
        let dir = CacheDirectory::new();
        let transport = TestTransport::default();
        let path = Path::from("disconnect");
        let data = file_bytes(128, 8);
        let shared = |inner: &Arc<CountingStore>| {
            sharing_builder(inner, &dir, &transport).with_network_bytes_in_flight(64)
        };
        let (owner, ..) = process(&path, &data, shared);
        let (client, store, _) = process(&path, &data, shared);
        let handle = block_on(client.open(&path)).unwrap();
        assert!(handle.meta().e_tag.is_some());
        store.take_asked();
        store.stall_next_body(1);
        let first = thread::spawn(move || block_on(handle.read(0..64, None)).unwrap());
        wait_until(
            || store.stalled.load(Ordering::Relaxed),
            "the block GET stalls",
        );
        let observer = client.clone();
        let second =
            thread::spawn(move || block_on(client.get_ranges(&path, &[64..96, 96..128])).unwrap());
        wait_until(
            || owner.cache_store().local_cache().unwrap().waiting_reads() == 1,
            "the pinned read waits for the same block",
        );

        let (entered, release) = store.gate_next_get_signaled();
        drop(owner);
        entered.recv().unwrap();
        wait_until(
            || observer.network().gets_waiting() == 1 || store.most_gets_out() > 1,
            "both reads fall back to the store",
        );
        drop(release);
        assert_eq!(first.join().unwrap(), data.slice(..64));
        assert_eq!(
            second.join().unwrap(),
            [data.slice(64..96), data.slice(96..)]
        );
        assert_eq!(store.most_gets_out(), 1);
        let mut requests = store.take_asked();
        assert_eq!(requests.remove(0), bounded(0..128));
        assert_eq!(requests.len(), 2);
        assert!(requests.contains(&bounded(0..64)));
        assert!(requests.contains(&bounded(64..128)));
    });
}

fn owns(cache: &T4Caching) -> bool {
    cache.cache_store().local_cache().is_some()
}

fn reads_through_an_owner(cache: &T4Caching) -> bool {
    (cache.cache_store().owner_connection()).is_some_and(|owner| !owner.owner_gone())
}

#[test]
fn a_client_whose_owner_went_comes_to_own_the_cache() {
    TestSchedule::check(|| {
        let dir = CacheDirectory::new();
        let transport = TestTransport::default();
        let path = Path::from("a");
        let data = file_bytes(MIB, 9);
        let shared = |inner: &Arc<CountingStore>| sharing_builder(inner, &dir, &transport);
        let (owner, ..) = process(&path, &data, shared);
        let (client, clients, clients_meta) = process(&path, &data, shared);

        drop(owner);
        wait_until(
            || {
                assert_eq!(read_listed(&client, &clients_meta, 0..MIB), data);
                owns(&client)
            },
            "a read makes the client the owner",
        );
        clients.take_asked();
        assert_eq!(read_listed(&client, &clients_meta, 0..MIB), data);
        assert_eq!(clients.take_asked(), [], "the read that took over cached");

        let (next, nexts, nexts_meta) = process(&path, &data, shared);
        assert!(reads_through_an_owner(&next));
        assert_eq!(read_listed(&next, &nexts_meta, 0..MIB), data);
        assert_eq!(
            nexts.take_asked(),
            Vec::<Asked>::new(),
            "served by the client that took over"
        );
    });
}

#[test]
fn two_clients_whose_owner_went_one_owns_and_the_other_reads_through_it() {
    TestSchedule::check(|| {
        let dir = CacheDirectory::new();
        let transport = TestTransport::default();
        let path = Path::from("a");
        let data = file_bytes(MIB, 10);
        let shared = |inner: &Arc<CountingStore>| sharing_builder(inner, &dir, &transport);
        let (owner, ..) = process(&path, &data, shared);
        let (first, firsts, firsts_meta) = process(&path, &data, shared);
        let (second, seconds, seconds_meta) = process(&path, &data, shared);

        drop(owner);
        wait_until(
            || {
                assert_eq!(read_listed(&first, &firsts_meta, 0..MIB), data);
                assert_eq!(read_listed(&second, &seconds_meta, 0..MIB), data);
                let first_owns = owns(&first) && reads_through_an_owner(&second);
                first_owns || owns(&second) && reads_through_an_owner(&first)
            },
            "one owns the cache, and the other reads through it",
        );
        let (owning, owners) = if owns(&first) {
            (&first, &firsts)
        } else {
            (&second, &seconds)
        };
        let (reading, readers) = if owns(&first) {
            (&second, &seconds)
        } else {
            (&first, &firsts)
        };
        let fresh = Path::from("b");
        let other = file_bytes(MIB, 11);
        put(owners.as_ref(), &fresh, &other);
        put(readers.as_ref(), &fresh, &other);
        let (owners_meta, readers_meta) = (listed(owners, &fresh), listed(readers, &fresh));
        readers.take_asked();
        assert_eq!(read_listed(owning, &owners_meta, 0..MIB), other);
        assert_eq!(read_listed(reading, &readers_meta, 0..MIB), other);
        assert_eq!(readers.take_asked(), [], "served by the new owner");
    });
}

/// A forced cold start lets the client's own cache name `c` with the id the
/// owner gave `b`, so a merge would mix files.
#[test]
fn a_get_waiting_as_its_owner_goes_merges_with_none_of_the_next_cache() {
    TestSchedule::check(|| {
        let dir = CacheDirectory::new();
        let transport = TestTransport::default();
        let (b, c) = (Path::from("b"), Path::from("c"));
        let (b_data, c_data) = (file_bytes(3 * MIB, 13), file_bytes(3 * MIB, 14));
        // Two blocks' GETs out at a time: room for two waiting to go as one.
        let shared = |inner: &Arc<CountingStore>| {
            sharing_builder(inner, &dir, &transport).with_network_bytes_in_flight(2 * MIB)
        };
        let (owner, ..) = process(&b, &b_data, shared);
        let (client, clients, b_meta) = process(&b, &b_data, shared);
        put(clients.as_ref(), &c, &c_data);
        let c_meta = listed(&clients, &c);

        let open = clients.gate_next_get();
        let first = read_on_thread(&client, b_meta.clone(), 0..2 * MIB);
        wait_until(|| clients.gets_out_now() == 1, "b's first blocks go out");
        // Park `third` in `GetQueue` without re-polling across `drop(owner)` so its old-owner
        // `WaitingGet` is still queued when `second` queues under the new local cache.
        let third_file = client.open_listed(b_meta);
        let mut third = Box::pin(third_file.read(2 * MIB..3 * MIB, None));
        let mut noop_cx = Context::from_waker(std::task::Waker::noop());
        wait_until(
            || {
                assert!(third.as_mut().poll(&mut noop_cx).is_pending());
                client.network().gets_waiting() == 1
            },
            "b's third block waits",
        );

        drop(owner);
        dir.file_system.remove(&dir.log()).unwrap();
        wait_until(
            || {
                // A size probe can trigger takeover while the first GET holds the full budget.
                block_on(client.known_size(&c));
                owns(&client)
            },
            "the size probe makes the client the owner",
        );
        // `c`'s second block, just before `b`'s third.
        let second = read_on_thread(&client, c_meta, MIB..2 * MIB);
        wait_until(
            || client.network().gets_waiting() == 2,
            "c's second block waits",
        );

        drop(open);
        // If the reads merged, the second read must wait for a poll of the third read.
        assert_eq!(
            second.recv().unwrap(),
            c_data.slice(MIB as usize..2 * MIB as usize)
        );
        // The first read needs the full budget for its direct retry.
        assert_eq!(block_on(third).unwrap(), b_data.slice(2 * MIB as usize..));
        assert_eq!(first.recv().unwrap(), b_data.slice(..2 * MIB as usize));
    });
}

#[test]
fn a_client_that_comes_to_own_the_cache_takes_its_owners_disk_tier() {
    TestSchedule::check(|| {
        let dir = CacheDirectory::new();
        let transport = TestTransport::default();
        let path = Path::from("a");
        let data = file_bytes(2 * MIB, 16);
        let on_disk = |inner: &Arc<CountingStore>| {
            sharing_builder(inner, &dir, &transport)
                .with_placement_policy(|sizes| FixedPlacementPolicy::new(sizes, Admit::Disk))
        };
        let (owner, _, owners_meta) = process(&path, &data, on_disk);
        let (client, clients, clients_meta) = process(&path, &data, on_disk);
        // Too long to cache: a read of it hands the cache over and caches nothing.
        let long = Path::from("l".repeat(1025));
        let long_data = file_bytes(10, 17);
        put(clients.as_ref(), &long, &long_data);
        let long_meta = listed(&clients, &long);
        assert_eq!(read_listed(&owner, &owners_meta, 0..2 * MIB), data);

        drop(owner);
        wait_until(
            || {
                assert_eq!(read_listed(&client, &long_meta, 0..10), long_data);
                owns(&client)
            },
            "a read makes the client the owner",
        );
        clients.take_asked();
        assert_eq!(block_on(client.known_size(&path)), Some(2 * MIB));
        assert_eq!(read_listed(&client, &clients_meta, 0..2 * MIB), data);
        assert_eq!(
            clients.take_asked(),
            [],
            "the owner's disk tier, taken over"
        );
    });
}

#[test]
fn a_client_asks_its_owner_the_size_it_knows() {
    TestSchedule::check(|| {
        let dir = CacheDirectory::new();
        let transport = TestTransport::default();
        let path = Path::from("a");
        let data = file_bytes(MIB + 3, 18);
        let shared = |inner: &Arc<CountingStore>| sharing_builder(inner, &dir, &transport);
        let (owner, _, owners_meta) = process(&path, &data, shared);
        let (client, clients, _) = process(&path, &data, shared);
        assert!(reads_through_an_owner(&client));
        assert_eq!(block_on(client.known_size(&path)), None);

        assert_eq!(
            read_listed(&owner, &owners_meta, 0..MIB),
            data.slice(..MIB as usize)
        );
        assert_eq!(block_on(client.known_size(&path)), Some(MIB + 3));
        assert_eq!(clients.take_asked(), [], "asked of the owner alone");
    });
}

/// A cache not built for sharing takes the files once the owner goes.
#[test]
fn a_client_that_finds_no_owner_reads_from_its_store_without_waiting() {
    TestSchedule::check(|| {
        let dir = CacheDirectory::new();
        let transport = TestTransport::default();
        let path = Path::from("a");
        let data = file_bytes(MIB, 12);
        let shared = |inner: &Arc<CountingStore>| sharing_builder(inner, &dir, &transport);
        let (owner, ..) = process(&path, &data, shared);
        let (client, clients, clients_meta) = process(&path, &data, shared);
        drop(owner);
        // Another test's child process may hold the dropped owner's lock until it execs.
        let others = Arc::new(CountingStore::default());
        let mut _unshared = None;
        wait_until(
            || {
                _unshared = dir.builder(&others).build().ok();
                _unshared.is_some()
            },
            "the dropped owner's files come free",
        );

        for _ in 0..3 {
            assert_eq!(read_listed(&client, &clients_meta, 0..MIB), data);
        }
        assert!(!owns(&client) && !reads_through_an_owner(&client));
        assert_eq!(clients.take_asked().len(), 3, "each read from its store");
    });
}

fn region_free_pages(cache: &T4Caching) -> u64 {
    cache
        .cache_store()
        .owner_connection()
        .expect("a client")
        .region_free_pages()
        .expect("a region mapped")
}

fn in_region(cache: &T4Caching, bytes: &Bytes) -> bool {
    cache
        .cache_store()
        .owner_connection()
        .expect("a client")
        .region_holds(bytes)
}

#[test]
fn a_clients_reads_are_served_in_its_region() {
    TestSchedule::check(|| {
        let dir = CacheDirectory::new();
        let transport = TestTransport::default();
        let path = Path::from("a");
        let data = file_bytes(3 * MIB, 21);
        let shared = |inner: &Arc<CountingStore>| sharing_builder(inner, &dir, &transport);
        let (_owner, ..) = process(&path, &data, shared);
        let (client, _, clients_meta) = process(&path, &data, shared);
        let all = region_free_pages(&client);

        let cold = 10..2 * MIB + 20;
        let hot = 4096 + 3..MIB;
        let reads: Vec<_> = [cold, hot]
            .into_iter()
            .map(|range| {
                let read = read_listed(&client, &clients_meta, range.clone());
                assert_eq!(read, data.slice(range.start as usize..range.end as usize));
                assert!(in_region(&client, &read), "{range:?} in a span");
                assert_eq!(read.as_ptr() as u64 % 4096, range.start % 4096);
                read
            })
            .collect();
        assert!(
            region_free_pages(&client) < all,
            "the reads hold their spans"
        );
        drop(reads);
        wait_until(|| region_free_pages(&client) == all, "every span is free");
    });
}

#[test]
fn a_clients_lent_spans_stay_taken_once_its_owner_goes() {
    TestSchedule::check(|| {
        let dir = CacheDirectory::new();
        let transport = TestTransport::default();
        let path = Path::from("a");
        let data = file_bytes(MIB, 22);
        let shared = |inner: &Arc<CountingStore>| sharing_builder(inner, &dir, &transport);
        let (owner, ..) = process(&path, &data, shared);
        let (client, clients, clients_meta) = process(&path, &data, shared);
        // The retry can take ownership. Inspect the region of the original connection.
        let connection = client.cache_store().owner_connection().unwrap();
        let all = connection.region_free_pages().unwrap();
        let open = clients.gate_next_get();
        let read = read_on_thread(&client, clients_meta, 0..MIB);
        wait_until(|| clients.gets_out_now() == 1, "the client's GET goes out");
        let free_while_lent = connection.region_free_pages().unwrap();
        assert!(free_while_lent < all, "the read's span is lent");

        drop(owner);
        drop(open);
        assert_eq!(read.recv().unwrap(), data);
        wait_until(|| connection.owner_gone(), "the owner is gone");
        assert_eq!(connection.region_free_pages().unwrap(), free_while_lent);
    });
}

/// The owner ends a read only once its last fetch drops: abandoning a read the owner ended
/// breaks the protocol.
#[test]
fn a_fetch_dropped_after_its_read_gives_its_span_back() {
    TestSchedule::check(|| {
        let dir = CacheDirectory::new();
        let transport = TestTransport::default();
        let path = Path::from("a");
        let data = file_bytes(MIB, 23);
        let shared = |inner: &Arc<CountingStore>| sharing_builder(inner, &dir, &transport);
        let (_owner, ..) = process(&path, &data, shared);
        let (client, _, meta) = process(&path, &data, shared);
        let all = region_free_pages(&client);
        let cache_store = client.cache_store();
        let e_tag = meta.e_tag.clone().unwrap();
        let reads = FetchRuns::default();
        let path = path.as_ref().as_bytes();
        let started = cache_store.start_read(path, &e_tag, meta.size, 0..MIB, None, &reads);
        let round = block_on(started).unwrap().expect("a cacheable file");
        let RoundFetches { fetches, ended } = block_on(round.plan_gets()).unwrap();
        assert!(!fetches.is_empty(), "the read fetches its block");

        drop(ended);
        thread::yield_now();
        drop(fetches);
        wait_until(|| region_free_pages(&client) == all, "every span is free");
        let owner = cache_store.owner_connection().expect("a client");
        assert!(!owner.owner_gone(), "the connection kept");
    });
}

fn calls_waiting(cache: &T4Caching) -> Vec<u64> {
    cache
        .cache_store()
        .owner_connection()
        .expect("a client")
        .calls_waiting()
}

#[test]
fn a_clients_read_whose_wait_ends_uncached_fetches_in_a_second_round() {
    TestSchedule::check(|| {
        let dir = CacheDirectory::new();
        let transport = TestTransport::default();
        let path = Path::from("a");
        let data = file_bytes(MIB, 17);
        let shared = |inner: &Arc<CountingStore>| sharing_builder(inner, &dir, &transport);
        let (owner, owners, owners_meta) = process(&path, &data, shared);
        let (client, clients, clients_meta) = process(&path, &data, shared);
        let open = owners.gate_next_get();
        let (owned, owners_read) = mpsc::channel();
        let file = owner.open_listed(owners_meta.clone());
        thread::spawn(move || {
            let _ = owned.send(block_on(file.read(0..MIB, None)).is_err());
        });
        wait_until(|| owners.gets_out_now() == 1, "the owner's GET goes out");

        let clients_read = read_on_thread(&client, clients_meta, 0..MIB);
        wait_until(
            || calls_waiting(&client) == [1],
            "the client's finish waits",
        );
        // The owner's GET fails transiently, so its fetch caches nothing and the client fetches
        // the block in a second round.
        owners.script_get_errors([Some(object_store::Error::Generic {
            store: "test",
            source: "transient".into(),
        })]);
        drop(open);
        assert_eq!(owners_read.recv(), Ok(true));
        let read = clients_read.recv();
        assert_eq!(read.unwrap(), data);
        assert_eq!(
            clients.take_asked(),
            [bounded(0..MIB)],
            "fetched once, itself"
        );
        assert!(reads_through_an_owner(&client));
        // Remove the file from the owner's store now: only the client's fetch could have cached it.
        block_on(owners.delete(&path)).unwrap();
        assert_eq!(read_listed(&owner, &owners_meta, 0..MIB), data);
    });
}

#[test]
fn a_clients_read_given_up_leaves_no_call_waiting() {
    TestSchedule::check(|| {
        let dir = CacheDirectory::new();
        let transport = TestTransport::default();
        let path = Path::from("a");
        let data = file_bytes(MIB, 13);
        let shared = |inner: &Arc<CountingStore>| sharing_builder(inner, &dir, &transport);
        let (owner, owners, owners_meta) = process(&path, &data, shared);
        let (client, clients, clients_meta) = process(&path, &data, shared);
        let open = owners.gate_next_get();
        let owned = read_on_thread(&owner, owners_meta, 0..MIB);
        wait_until(|| owners.gets_out_now() == 1, "the owner's GET goes out");

        let file = client.open_listed(clients_meta.clone());
        let mut read = Box::pin(file.read(0..MIB, None));
        let mut context = Context::from_waker(std::task::Waker::noop());
        // Its `Finish` is call 1, sent with its start; it waits on the owner's GET.
        wait_until(
            || {
                assert!(read.as_mut().poll(&mut context).is_pending());
                calls_waiting(&client) == [1]
            },
            "the read's Finish waits",
        );
        drop(read);
        assert_eq!(
            calls_waiting(&client),
            Vec::<u64>::new(),
            "the call given up with its read"
        );

        drop(open);
        assert_eq!(owned.recv().unwrap(), data);
        assert!(reads_through_an_owner(&client));
        assert_eq!(read_listed(&client, &clients_meta, 0..MIB), data);
        assert_eq!(clients.take_asked(), [], "served by the owner");
    });
}

#[test]
fn a_clients_read_given_up_mid_get_abandons_its_claim() {
    TestSchedule::check(|| {
        let dir = CacheDirectory::new();
        let transport = TestTransport::default();
        let path = Path::from("a");
        let data = file_bytes(MIB, 14);
        let shared = |inner: &Arc<CountingStore>| sharing_builder(inner, &dir, &transport);
        let (owner, owners, owners_meta) = process(&path, &data, shared);
        let (client, clients, clients_meta) = process(&path, &data, shared);
        clients.stall_next_body(MIB as usize / 2);

        let file = client.open_listed(clients_meta.clone());
        let mut read = Box::pin(file.read(0..MIB, None));
        let mut context = Context::from_waker(std::task::Waker::noop());
        wait_until(
            || {
                assert!(read.as_mut().poll(&mut context).is_pending());
                clients.stalled.load(Ordering::Relaxed)
            },
            "the client's GET stalls halfway",
        );
        drop(read);
        assert_eq!(calls_waiting(&client), Vec::<u64>::new());

        let owned = read_on_thread(&owner, owners_meta, 0..MIB);
        assert_eq!(owned.recv().unwrap(), data);
        assert_eq!(
            owners.take_asked(),
            [bounded(0..MIB)],
            "the owner's own GET"
        );
        assert!(reads_through_an_owner(&client));
        clients.take_asked();
        assert_eq!(read_listed(&client, &clients_meta, 0..MIB), data);
        assert_eq!(clients.take_asked(), [], "served by the owner");
    });
}

#[test]
fn a_clients_failed_get_abandons_its_fetch() {
    TestSchedule::check(|| {
        let dir = CacheDirectory::new();
        let transport = TestTransport::default();
        let path = Path::from("a");
        let data = file_bytes(MIB, 15);
        let shared = |inner: &Arc<CountingStore>| sharing_builder(inner, &dir, &transport);
        let (_owner, ..) = process(&path, &data, shared);
        let (client, clients, clients_meta) = process(&path, &data, shared);
        put(clients.as_ref(), &path, &file_bytes(MIB, 16));

        let (done, read) = mpsc::channel();
        thread::spawn(move || {
            let file = client.open_listed(clients_meta);
            drop(done.send(block_on(file.read(0..MIB, None))));
        });
        let read = read.recv().unwrap();
        assert!(
            matches!(read, Err(object_store::Error::Precondition { .. })),
            "{read:?}"
        );
    });
}

#[test]
fn try_read_memory_hits_on_owner_and_returns_none_on_client() {
    TestSchedule::check(|| {
        let dir = CacheDirectory::new();
        let transport = TestTransport::default();
        let path = Path::from("a");
        let data = file_bytes(2 * MIB, 17);
        let shared = |inner: &Arc<CountingStore>| sharing_builder(inner, &dir, &transport);
        let (owner, owners, owners_meta) = process(&path, &data, shared);
        let (client, clients, clients_meta) = process(&path, &data, shared);
        assert_eq!(read_listed(&owner, &owners_meta, 0..2 * MIB), data);
        owners.take_asked();

        let owner_file = owner.open_listed(owners_meta);
        let hit = owner_file.try_read_memory(4097..MIB + 3).unwrap();
        assert_eq!(hit, data.slice(4097..MIB as usize + 3));
        assert!(agrees_with_its_offset(&hit, 4097));
        assert_eq!(owners.take_asked(), Vec::<Asked>::new());

        let client_file = client.open_listed(clients_meta);
        assert_eq!(client_file.try_read_memory(4097..MIB + 3), None);
        assert_eq!(clients.take_asked(), Vec::<Asked>::new());
    });
}

#[test]
fn bypass_reads_exact_spans_before_and_after_takeover() {
    TestSchedule::check(|| {
        for region in [0, 8 * MIB] {
            let dir = CacheDirectory::new();
            let transport = TestTransport::default().with_region_bytes(region);
            let inner = Arc::new(CountingStore::default());
            let build = || sharing_builder(&inner, &dir, &transport).build().unwrap();
            let owner = build();
            let client = build();
            let connection = client.cache_store().owner_connection().unwrap();
            assert_eq!(connection.has_region(), region != 0);
            drop(connection);
            let path = Path::from("bypass");
            let data = file_bytes(3 * MIB, 19);
            put(inner.as_ref(), &path, &data);
            let file = block_on(client.open(&path)).unwrap();
            inner.take_asked();
            let tag = file.meta().e_tag.clone().unwrap();
            inner.on_get(move |mem, path, options| {
                assert_eq!(options.if_match.as_ref(), Some(&tag));
                mem.get_opts(path, options)
            });
            let intent = Some(ReadIntent::Bypass);
            let check = |local: &T4Caching| {
                let end = 2 * MIB + 7;
                let bytes = block_on(file.read(13..end, intent)).unwrap();
                assert_eq!(bytes, data.slice(13..end as usize));
                assert!(agrees_with_its_offset(&bytes, 13));
                assert_eq!(inner.take_asked(), [bounded(13..end)]);
                let ranges = [end..end + 11, 9..25];
                let parts = block_on(file.read_ranges(&ranges, intent)).unwrap();
                assert_eq!(parts.len(), ranges.len());
                let asked = inner.take_asked();
                assert_eq!(asked.len(), ranges.len());
                for (part, range) in parts.iter().zip(ranges) {
                    assert_eq!(part, &data.slice(range.start as usize..range.end as usize));
                    assert!(agrees_with_its_offset(part, range.start));
                    assert!(asked.contains(&bounded(range)));
                }
                assert_eq!(block_on(local.known_size(&path)), None);
                assert_eq!(local.stats().memory_used_bytes(), 0);
                assert_eq!(local.stats().disk_used_bytes(), 0);
            };
            check(&owner);
            drop(owner);
            wait_until(
                || {
                    assert_eq!(block_on(client.known_size(&path)), None);
                    owns(&client)
                },
                "client takes over",
            );
            check(&client);
        }
    });
}

#[test]
fn a_clients_bypass_read_fetches_exact_range_and_uses_owner_hits() {
    TestSchedule::check(|| {
        let dir = CacheDirectory::new();
        let transport = TestTransport::default();
        let path = Path::from("mixed");
        let data = file_bytes(4 * MIB, 18);
        let shared = |inner: &Arc<CountingStore>| {
            sharing_builder(inner, &dir, &transport).with_placement_policy(|tiers: TierSizes| {
                ScriptedPlacement::new(tiers, |read| match read.block().index() {
                    2 => Admit::Memory,
                    _ => Admit::Bypass,
                })
            })
        };
        let (owner, _owners, owners_meta) = process(&path, &data, shared);
        let (client, clients, clients_meta) = process(&path, &data, shared);

        // Pure exact bypass crossing the block 0 / block 1 boundary on client.
        let cross_boundary = MIB - 500..MIB + 500;
        let exact = read_listed(&client, &clients_meta, cross_boundary.clone());
        assert_eq!(
            exact,
            data.slice(cross_boundary.start as usize..cross_boundary.end as usize)
        );
        assert!(agrees_with_its_offset(&exact, cross_boundary.start));
        assert_eq!(clients.take_asked(), [bounded(cross_boundary)]);

        // Warm block 2 on owner, then client reads spanning cold block 1 (Bypass) + warm block 2
        // (Memory) + cold block 3 (Bypass).
        assert_eq!(
            read_listed(&owner, &owners_meta, 2 * MIB..3 * MIB),
            data.slice(2 * MIB as usize..3 * MIB as usize)
        );
        let range = MIB + 500..3 * MIB + 700;
        let mixed = read_listed(&client, &clients_meta, range.clone());
        assert_eq!(mixed, data.slice(range.start as usize..range.end as usize));
        assert!(agrees_with_its_offset(&mixed, range.start));
        let mut asked = clients.take_asked();
        asked.sort_by_key(|item| format!("{item:?}"));
        let mut expected = vec![bounded(MIB + 500..2 * MIB), bounded(3 * MIB..3 * MIB + 700)];
        expected.sort_by_key(|item| format!("{item:?}"));
        assert_eq!(asked, expected);
    });
}

#[test]
fn late_client_provisional_commit_does_not_regress_newer_published_version() {
    TestSchedule::check(|| {
        let dir = CacheDirectory::new();
        let transport = TestTransport::default();
        let inner = Arc::new(CountingStore::default());
        let path = Path::from("provisional_fence");
        let (v1, v2) = (file_bytes(4096, 0x11), file_bytes(8192, 0x22));
        put(inner.as_ref(), &path, &v1);
        let meta_v1 = listed(&inner, &path);

        let owner = sharing_builder(&inner, &dir, &transport).build().unwrap();
        let client_a = sharing_builder(&inner, &dir, &transport).build().unwrap();
        let client_b = sharing_builder(&inner, &dir, &transport).build().unwrap();
        assert!(reads_through_an_owner(&client_a));
        assert!(reads_through_an_owner(&client_b));

        let v1_gate = Arc::new(ManualGate::default());
        let gate_for_v1 = Arc::clone(&v1_gate);
        let (v1_entered_tx, v1_entered_rx) = mpsc::channel();
        inner.next_body(move |bytes| {
            let first = Some((bytes, v1_entered_tx));
            Box::pin(stream::unfold(first, move |pending| {
                let gate = Arc::clone(&gate_for_v1);
                async move {
                    let (bytes, v1_entered_tx) = pending?;
                    // At the first body poll, the owner already processed ExceptVersion(v1).
                    let _ = v1_entered_tx.send(());
                    gate.wait().await;
                    Some((Ok(bytes), None))
                }
            }))
        });

        let meta_v1_for_a = meta_v1.clone();
        let handle_a = thread::spawn(move || read_listed(&client_a, &meta_v1_for_a, 0..4096));
        v1_entered_rx.recv().unwrap();

        put(inner.as_ref(), &path, &v2);
        let meta_v2 = listed(&inner, &path);
        assert_eq!(get_range(&client_b, &path, 0..8192), v2);

        v1_gate.open();
        assert_eq!(handle_a.join().unwrap(), v1);
        let owner_store = owner.cache_store();
        let owned = owner_store.local_cache().unwrap();
        owned.wait_for_disk_writes();

        assert_eq!(
            block_on(owner_store.known_size(path.as_ref().as_bytes(), None)),
            Some(8192)
        );
        inner.take_asked();
        assert_eq!(read_listed(&owner, &meta_v2, 0..8192), v2);
        assert_eq!(
            inner.take_asked(),
            Vec::<Asked>::new(),
            "late V1 commit must not displace warm V2 mapping on owner"
        );
        assert!(matches!(
            block_on(owner.open_listed(meta_v1).read(0..4096, None)),
            Err(object_store::Error::Precondition { .. })
        ));
        owned.check_at_rest().unwrap();
    });
}

fn sharing_builder(
    inner: &Arc<CountingStore>,
    dir: &CacheDirectory,
    transport: &TestTransport,
) -> CacheBuilder<T4Caching> {
    dir.builder(inner)
        .with_multiprocess_sharing()
        .with_test_transport(transport.clone())
}

#[test]
#[expect(
    clippy::cognitive_complexity,
    reason = "The assertions follow one scenario in execution order."
)]
fn a_clients_forget_path_delete_and_put_retire_its_owners_path_table() {
    TestSchedule::check(|| {
        use crate::cache::storage::PathRetirement;

        let dir = CacheDirectory::new();
        let transport = TestTransport::default();
        let inner = Arc::new(CountingStore::default());
        let (a, b) = (Path::from("retire-a"), Path::from("retire-b"));
        let (a_v1, a_v2, b_v1) = (
            file_bytes(4096, 0x41),
            file_bytes(8192, 0x42),
            file_bytes(2048, 0x43),
        );
        put(inner.as_ref(), &a, &a_v1);
        put(inner.as_ref(), &b, &b_v1);
        let a_v1_meta = listed(&inner, &a);

        let owner = sharing_builder(&inner, &dir, &transport).build().unwrap();
        let client = sharing_builder(&inner, &dir, &transport).build().unwrap();
        let sibling = sharing_builder(&inner, &dir, &transport).build().unwrap();
        assert!(reads_through_an_owner(&client));
        assert!(reads_through_an_owner(&sibling));

        // Warm both `a` and `b` on the owner before `client` performs any read.
        assert_eq!(get_range(&owner, &a, 0..4096), a_v1);
        assert_eq!(get_range(&owner, &b, 0..2048), b_v1);
        assert_eq!(block_on(owner.known_size(&a)), Some(4096));
        assert_eq!(block_on(client.known_size(&a)), Some(4096));

        // 1. Overwrite `a` via `client.put`, which sends `ClientFrame::ForgetPath` to retire `a`
        // on the owner's `PathTable`, then verify `client.known_size(&a)` recovers once re-warmed.
        block_on(client.put(&a, a_v2.clone().into())).unwrap();
        assert_eq!(block_on(client.known_size(&a)), None);
        assert_eq!(block_on(owner.known_size(&a)), None);
        assert!(
            matches!(
                block_on(sibling.open_listed(a_v1_meta).read(0..64, None)),
                Err(object_store::Error::Precondition { .. })
            ),
            "sibling with stale listed metadata must miss retired owner PathTable entry"
        );
        assert_eq!(get_range(&client, &a, 0..8192), a_v2);
        assert_eq!(
            block_on(client.known_size(&a)),
            Some(8192),
            "synced live-owner forget must not leave client.known_size permanently returning None"
        );

        // 2. Delete `a` via `deleter.delete` on a fresh client that has performed zero prior reads.
        let deleter = sharing_builder(&inner, &dir, &transport).build().unwrap();
        block_on(deleter.delete(&a)).unwrap();
        assert_eq!(block_on(deleter.known_size(&a)), None);
        assert_eq!(block_on(owner.known_size(&a)), None);
        assert_eq!(block_on(owner.known_size(&b)), Some(2048));

        // 3. `delete_stream` on a tiny `max_tracked_paths(2)` client retires >2 paths in one batch
        // without latching `known_size` or `open_listed` into permanent unverified degradation.
        let tiny_client = sharing_builder(&inner, &dir, &transport)
            .with_max_tracked_paths(2)
            .build()
            .unwrap();
        let batch_paths: Vec<Path> = (0..4).map(|i| Path::from(format!("batch-{i}"))).collect();
        for p in &batch_paths {
            put(inner.as_ref(), p, &b_v1);
            assert_eq!(get_range(&owner, p, 0..2048), b_v1);
            assert_eq!(block_on(owner.known_size(p)), Some(2048));
        }
        let deleted: Vec<_> = block_on(
            tiny_client
                .delete_stream(stream::iter(batch_paths.clone().into_iter().map(Ok)).boxed())
                .try_collect(),
        )
        .unwrap();
        assert_eq!(deleted.len(), 4);
        for p in &batch_paths {
            assert_eq!(block_on(owner.known_size(p)), None);
        }
        assert_eq!(
            block_on(tiny_client.known_size(&b)),
            Some(2048),
            "client_overflowed failover tracking must not disable live-owner known_size"
        );
        let b_meta = listed(&inner, &b);
        inner.take_asked();
        assert_eq!(read_listed(&tiny_client, &b_meta, 0..2048), b_v1);
        assert_eq!(
            inner.take_asked(),
            Vec::<Asked>::new(),
            "open_listed on tiny_client must still serve warm owner blocks without extra store calls"
        );

        // 4. `forget_all_paths` from a client retires every remaining path on the owner.
        client.cache_store().forget_all_paths();
        block_on(client.cache_store().sync_forgets());
        assert_eq!(block_on(client.known_size(&b)), None);
        assert_eq!(block_on(owner.known_size(&b)), None);

        // 5. Oversized paths and ETags on the client are safely normalized without disconnecting.
        let long_path = vec![b'p'; 1025];
        let long_etag = "e".repeat(1025);
        client
            .cache_store()
            .forget_path(&long_path, PathRetirement::All);
        client
            .cache_store()
            .forget_path(b"x", PathRetirement::OnlyETag(&long_etag));
        client
            .cache_store()
            .forget_path(b"x", PathRetirement::ExceptETag(&long_etag));
        assert!(reads_through_an_owner(&client));
    });
}

#[test]
fn a_ready_delete_batch_confirms_retirements_once_before_the_first_result() {
    use super::super::known_files::InFlightDeletes;
    use super::super::known_files::KnownFiles;
    use crate::cache::storage::PathRetirement;

    TestSchedule::check(|| {
        let dir = CacheDirectory::new();
        let transport = TestTransport::default();
        let inner = Arc::new(CountingStore::default());
        let build = || sharing_builder(&inner, &dir, &transport).build().unwrap();
        let _owner = build();
        let client = build();
        let store = client.cache_store();
        let known = Arc::new(KnownFiles::new(NonZeroUsize::MIN, Arc::downgrade(&store)));
        let input = stream::iter((0..64).map(|i| Ok(Path::from(format!("delete/{i}")))));
        let mut results = InFlightDeletes::wrap_stream(&known, input.boxed(), |paths| {
            paths
                .map(|_| {
                    std::future::ready(Err(object_store::Error::Generic {
                        store: "test",
                        source: "delete failed".into(),
                    }))
                })
                .buffered(32)
                .boxed()
        });
        for _ in 0..2 {
            assert!(block_on(results.next()).unwrap().is_err());
            assert_eq!(client.unconfirmed_client_retirements(), 0);
            // A second barrier for this batch also confirms this unrelated retirement.
            store.forget_path(b"later", PathRetirement::All);
            assert_eq!(block_on(results.by_ref().take(31).count()), 31);
            assert_eq!(client.unconfirmed_client_retirements(), 1);
        }
        assert!(block_on(results.next()).is_none());
    });
}

#[test]
fn standalone_heads_and_forwarded_reads_confirm_only_superseded_versions() {
    TestSchedule::check(|| {
        let dir = CacheDirectory::new();
        let transport = TestTransport::default();
        let inner = Arc::new(CountingStore::default());
        let build = || {
            sharing_builder(&inner, &dir, &transport)
                .with_max_tracked_paths(4)
                .build()
                .unwrap()
        };
        let owner = build();
        let client = build();
        let connection = client.cache_store().owner_connection().unwrap();
        let warm = Path::from("warm");
        let bytes = file_bytes(64, 1);
        put(inner.as_ref(), &warm, &bytes);
        assert_eq!(get_range(&owner, &warm, 0..64), bytes);
        for forwarded in [false, true] {
            let probe = |path: &Path| {
                let meta = if forwarded {
                    let options = GetOptions::new().with_if_none_match(Some("different"));
                    block_on(client.get_opts(path, options)).unwrap().meta
                } else {
                    block_on(client.head(path)).unwrap()
                };
                assert_eq!(client.unconfirmed_client_retirements(), 0);
                meta
            };
            for i in 0..16 {
                let path = Path::from(format!("cold-{forwarded}-{i}"));
                put(inner.as_ref(), &path, &bytes);
                let meta = probe(&path);
                let before = connection.socket_bytes();
                assert_eq!(probe(&path), meta);
                assert_eq!(connection.socket_bytes(), before);
            }
            let changed = Path::from(format!("changed-{forwarded}"));
            put(inner.as_ref(), &changed, &bytes);
            assert_eq!(get_range(&owner, &changed, 0..64), bytes);
            assert_eq!(block_on(owner.known_size(&changed)), Some(64));
            put(inner.as_ref(), &changed, &file_bytes(128, 2));
            assert_eq!(probe(&changed).size, 128);
            assert_eq!(block_on(owner.known_size(&changed)), None);
            inner.take_asked();
            assert_eq!(get_range(&owner, &warm, 0..64), bytes);
            assert!(inner.take_asked().is_empty());
        }
    });
}

#[test]
fn a_listed_handle_tracks_retirements_after_verification() {
    use super::super::known_files::KnownFiles;

    TestSchedule::check(|| {
        let dir = CacheDirectory::new();
        let transport = TestTransport::default();
        let inner = Arc::new(CountingStore::default());
        let build = || sharing_builder(&inner, &dir, &transport).build().unwrap();
        let _owner = build();
        let client = build();
        let store = client.cache_store();
        let known = KnownFiles::new(NonZeroUsize::MIN, Arc::downgrade(&store));
        let path = Path::from("listed");
        put(inner.as_ref(), &path, &file_bytes(64, 1));
        let listed = known.remember_listed(listed(&inner, &path));
        assert!(!listed.needs_retirement_sync(&store));

        let before = known.before(&path);
        let head = block_on(inner.get_opts(&path, GetOptions::new().with_head(true))).unwrap();
        let verified = known.remember_answer(&path, &head, &before);
        assert!(listed.is_live_verified());
        let check_barrier = || {
            assert!(verified.needs_retirement_sync(&store));
            assert!(listed.needs_retirement_sync(&store));
            block_on(listed.sync_retirement(&store));
            assert!(!listed.needs_retirement_sync(&store));
            assert!(!verified.needs_retirement_sync(&store));
        };
        check_barrier();

        // A late error for another version advances the same lease again.
        let mut rejected = head.meta;
        rejected.e_tag = Some("rejected".into());
        known.forget_rejected_read(&rejected);
        check_barrier();
    });
}

// Model cancellation between remember_answer and sync_forgets.
fn interrupt_head(client: &T4Caching, inner: &CountingStore, path: &Path) {
    use super::super::known_files::KnownFiles;

    let store = client.cache_store();
    let known = KnownFiles::new(NonZeroUsize::MIN, Arc::downgrade(&store));
    let before = known.before(path);
    let head = block_on(inner.get_opts(path, GetOptions::new().with_head(true))).unwrap();
    known.remember_answer(path, &head, &before);
}

#[test]
fn interrupted_reads_replay_overflow_once_after_reconnect() {
    TestSchedule::check(|| {
        let dir = CacheDirectory::new();
        let transport = TestTransport::default();
        let inner = Arc::new(CountingStore::default());
        let build = || sharing_builder(&inner, &dir, &transport);
        let first = build().build().unwrap();
        let client = build().with_max_tracked_paths(1).build().unwrap();
        let old = client.cache_store().owner_connection().unwrap();
        for name in ["first", "second"] {
            let path = Path::from(name);
            put(inner.as_ref(), &path, &file_bytes(64, 1));
            interrupt_head(&client, &inner, &path);
        }
        drop(first);
        wait_until(|| old.owner_gone(), "first owner disconnects");
        let next = build().build().unwrap();
        let path = Path::from("keep");
        let bytes = file_bytes(64, 2);
        put(inner.as_ref(), &path, &bytes);
        assert_eq!(get_range(&next, &path, 0..64), bytes);
        assert_eq!(block_on(client.known_size(&path)), None);
        assert_eq!(block_on(next.known_size(&path)), None);
        assert_eq!(get_range(&next, &path, 0..64), bytes);
        assert_eq!(block_on(client.known_size(&path)), Some(64));
    });
}

#[test]
fn a_size_probe_replays_other_paths_after_reconnect() {
    TestSchedule::check(|| {
        let dir = CacheDirectory::new();
        let transport = TestTransport::default();
        let inner = Arc::new(CountingStore::default());
        let build = || sharing_builder(&inner, &dir, &transport).build().unwrap();
        let first = build();
        let client = build();
        let old = client.cache_store().owner_connection().unwrap();
        let path = Path::from("changed");
        drop(first);
        wait_until(|| old.owner_gone(), "first owner disconnects");
        let next = build();
        block_on(next.cache_store().local_cache().unwrap().admit_written(
            b"changed",
            "v1",
            64,
            &[file_bytes(64, 1)],
        ));
        put(inner.as_ref(), &path, &file_bytes(64, 2));
        interrupt_head(&client, &inner, &path);
        assert_eq!(client.unconfirmed_client_retirements(), 1);
        assert_eq!(block_on(next.known_size(&path)), Some(64));
        assert_eq!(block_on(client.known_size(&Path::from("other"))), None);
        assert_eq!(client.unconfirmed_client_retirements(), 0);
        assert_eq!(block_on(next.known_size(&path)), None);
    });
}

#[test]
fn first_size_probe_after_takeover_waits_for_local_retirement() {
    TestSchedule::check(|| {
        let dir = CacheDirectory::new();
        let transport = TestTransport::default();
        let inner = Arc::new(CountingStore::default());
        let build = || {
            sharing_builder(&inner, &dir, &transport)
                .with_placement_policy(|sizes| FixedPlacementPolicy::new(sizes, Admit::Disk))
                .build()
                .unwrap()
        };
        let owner = build();
        let client = build();
        let connection = client.cache_store().owner_connection().unwrap();
        let path = Path::from("warm");
        let bytes = file_bytes(64, 1);
        put(inner.as_ref(), &path, &bytes);
        assert_eq!(get_range(&owner, &path, 0..64), bytes);
        assert_eq!(block_on(client.known_size(&path)), Some(64));
        assert_eq!(owner.stats().mode(), CacheMode::SharedOwner);
        assert_eq!(client.stats().mode(), CacheMode::SharedClient);
        drop(owner);
        wait_until(|| connection.owner_gone(), "the owner disconnects");
        let disconnected = client.stats();
        assert_eq!(disconnected.mode(), CacheMode::SharedDisconnected);
        assert_eq!(
            client.known_files_capacity(),
            PathTable::DEFAULT_MIN_CAPACITY
        );
        // After takeover, `own()` must apply the retirement before `known_size` reads the log.
        put(inner.as_ref(), &path, &file_bytes(128, 2));
        interrupt_head(&client, &inner, &path);
        assert!(!owns(&client));
        assert_eq!(block_on(client.known_size(&path)), None);
        assert!(owns(&client));
        assert_eq!(client.stats().mode(), CacheMode::SharedOwner);
        assert_eq!(client.stats().disk_capacity_bytes(), 8 * MIB);
    });
}

#[test]
fn a_list_retires_the_old_version_before_it_returns_the_new_metadata() {
    use futures_util::TryStreamExt;

    TestSchedule::check(|| {
        let dir = CacheDirectory::new();
        let transport = TestTransport::default();
        let inner = Arc::new(CountingStore::default());
        let build = || sharing_builder(&inner, &dir, &transport).build().unwrap();
        let owner = build();
        let client = build();
        let sibling = build();
        for method in 0..3 {
            let prefix = Path::from(format!("list-{method}"));
            let path = prefix.clone().join("object");
            let bytes = file_bytes(64, method);
            put(inner.as_ref(), &path, &bytes);
            let stale = listed(&inner, &path);
            assert_eq!(read_listed(&owner, &stale, 0..64), bytes);
            assert_eq!(block_on(client.head(&path)).unwrap(), stale);
            block_on(client.cache_store().sync_forgets());
            assert_eq!(block_on(owner.known_size(&path)), Some(64));
            put(inner.as_ref(), &path, &file_bytes(128, method + 1));
            let fresh = match method {
                0 => block_on(client.list(Some(&prefix)).try_next())
                    .unwrap()
                    .unwrap(),
                1 => block_on(
                    client
                        .list_with_offset(Some(&prefix), &prefix.clone().join("a"))
                        .try_next(),
                )
                .unwrap()
                .unwrap(),
                _ => block_on(client.list_with_delimiter(Some(&prefix)))
                    .unwrap()
                    .objects
                    .pop()
                    .unwrap(),
            };
            assert_ne!(fresh.e_tag, stale.e_tag);
            assert_eq!(client.unconfirmed_client_retirements(), 0);
            assert_eq!(block_on(owner.known_size(&path)), None);
            assert!(matches!(
                block_on(sibling.open_listed(stale).read(0..64, None)),
                Err(object_store::Error::Precondition { .. })
            ));
        }
    });
}

#[test]
fn large_list_drains_confirmed_retirements_and_preserves_warm_cache_across_reconnect() {
    use futures_util::TryStreamExt;

    TestSchedule::check(|| {
        let dir = CacheDirectory::new();
        let transport = TestTransport::default();
        let inner = Arc::new(CountingStore::default());
        let build = || sharing_builder(&inner, &dir, &transport).build().unwrap();
        let first = build();
        let client = build();
        let old = client.cache_store().owner_connection().unwrap();

        for idx in 0..320usize {
            put(
                inner.as_ref(),
                &Path::from(format!("listed-a/{idx:04}")),
                &file_bytes(32, 1),
            );
        }
        let listed_a: Vec<_> =
            block_on(client.list(Some(&Path::from("listed-a"))).try_collect()).unwrap();
        assert_eq!(listed_a.len(), 320);
        assert_eq!(client.unconfirmed_client_retirements(), 0);

        // A HEAD that adds attributes to the same bytes needs no retirement.
        let before = old.socket_bytes();
        block_on(client.head(&listed_a[0].location)).unwrap();
        assert_eq!(old.socket_bytes(), before);

        // A warm HEAD must leave unrelated retirements alone.
        client
            .cache_store()
            .forget_path(b"other", crate::cache::storage::PathRetirement::All);
        let before = old.socket_bytes();
        assert_eq!(
            block_on(client.head(&listed_a[0].location)).unwrap(),
            listed_a[0]
        );
        assert_eq!(old.socket_bytes(), before);
        assert_eq!(client.unconfirmed_client_retirements(), 1);
        block_on(client.head(&listed_a[1].location)).unwrap();
        assert_eq!(client.unconfirmed_client_retirements(), 0);

        // A duplicate list needs no IPC.
        let before = old.socket_bytes();
        let repeated: Vec<_> =
            block_on(client.list(Some(&Path::from("listed-a"))).try_collect()).unwrap();
        assert_eq!(listed_a, repeated);
        assert_eq!(old.socket_bytes(), before);

        // Replay a batch of unconfirmed paths on the next connection.
        let store = client.cache_store();
        for idx in 0..320usize {
            store.forget_path(
                format!("listed-b/{idx:04}").as_bytes(),
                crate::cache::storage::PathRetirement::All,
            );
        }
        assert_eq!(client.unconfirmed_client_retirements(), 320);

        drop(first);
        wait_until(|| old.owner_gone(), "first owner disconnects");
        let next = build();
        let keep = Path::from("keep");
        let keep_bytes = file_bytes(64, 7);
        put(inner.as_ref(), &keep, &keep_bytes);
        assert_eq!(get_range(&next, &keep, 0..64), keep_bytes);

        assert_eq!(
            block_on(client.known_size(&keep)),
            Some(64),
            "reconnecting after 320 path retirements must preserve warm files on the new owner"
        );
        assert_eq!(block_on(next.known_size(&keep)), Some(64));
        assert_eq!(client.unconfirmed_client_retirements(), 0);
    });
}

#[test]
fn client_invalidation_revokes_owners_delayed_write_through_admission() {
    use std::pin::pin;
    use std::task::Context;
    use std::task::Waker;

    TestSchedule::check(|| {
        let dir = CacheDirectory::new();
        let transport = TestTransport::default();
        let inner = Arc::new(CountingStore::default());
        let build = || {
            sharing_builder(&inner, &dir, &transport)
                .with_write_through(64 << 20)
                .build()
                .unwrap()
        };
        let owner = build();
        let client = build();
        let path = Path::from("shared-wt-race");
        let v1 = file_bytes(4096, 41);
        let v2 = file_bytes(4096, 42);

        // 1. Owner starts a staged PUT of V1; remote commits V1 while its ack stays pending.
        inner.ack_writes_late(true);
        let mut owner_put = pin!(owner.put(&path, v1.into()));
        let mut cx = Context::from_waker(Waker::noop());
        assert!(owner_put.as_mut().poll(&mut cx).is_pending());
        let v1_meta = block_on(inner.head(&path)).unwrap();

        // 2. Client commits V2 and waits for `ForgetPath` acknowledgment on the owner.
        inner.ack_writes_late(false);
        put(&client, &path, &v2);

        // 3. Delayed owner PUT(V1) response completes; revoked `PathTable` ticket forbids V1 admission.
        block_on(owner_put).unwrap();
        assert_eq!(
            owner.open_listed(v1_meta.clone()).try_read_memory(0..64),
            None
        );
        assert!(matches!(
            block_on(client.open_listed(v1_meta).read(0..64, None)),
            Err(object_store::Error::Precondition { .. })
        ));
        assert_eq!(get_range(&client, &path, 0..4096), v2);
    });
}

#[test]
fn panicking_policy_releases_read_queue_and_keeps_connection_healthy() {
    use std::sync::atomic::AtomicBool;
    use std::sync::atomic::Ordering;
    struct PanicOnce(Arc<AtomicBool>, Arc<Mutex<Vec<Heard>>>);
    impl ReadPolicy for PanicOnce {
        fn plan(&self, read: &LocatedRead<'_>) -> ReadPlan {
            FetchRuns::default().plan(read)
        }

        fn on_io(&self, event: &IoEvent<'_>) {
            assert!(
                self.0.swap(true, Ordering::SeqCst),
                "the policy panics on its first disk event"
            );
            self.1.lock().unwrap().push(Heard::of(event));
        }
    }

    TestSchedule::check(|| {
        let dir = CacheDirectory::new();
        let transport = TestTransport::default();
        let path = Path::from("on_disk");
        let data = file_bytes(MIB, 4);
        let on_disk = |inner: &Arc<CountingStore>| {
            sharing_builder(inner, &dir, &transport)
                .with_placement_policy(|sizes| FixedPlacementPolicy::new(sizes, Admit::Disk))
        };
        let (owner, _, owners_meta) = process(&path, &data, on_disk);
        let panicked = Arc::new(AtomicBool::new(false));
        let heard: Arc<Mutex<Vec<Heard>>> = Arc::default();
        let (client, _clients, clients_meta) = process(&path, &data, |inner| {
            on_disk(inner).with_read_policy(PanicOnce(Arc::clone(&panicked), Arc::clone(&heard)))
        });
        assert_eq!(read_listed(&owner, &owners_meta, 0..MIB), data);

        let first = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            read_listed(&client, &clients_meta, 0..MIB)
        }));
        assert!(first.is_err(), "the policy's panic reaches the caller");
        let connection = client.cache_store().owner_connection().unwrap();
        assert_eq!(connection.open_read_count(), 0);
        #[cfg(feature = "shuttle")]
        assert!(connection.calls_waiting().is_empty());
        assert!(!connection.owner_gone());

        assert_eq!(read_listed(&client, &clients_meta, 0..MIB), data);
        let disk_read = |phase| Heard::DiskRead {
            drive: 0,
            bytes: MIB as u32,
            phase,
        };
        assert_eq!(
            *heard.lock().unwrap(),
            [disk_read("started"), disk_read("finished")]
        );
        assert_eq!(connection.open_read_count(), 0);
    });
}
