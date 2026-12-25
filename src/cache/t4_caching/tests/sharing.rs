//! Owner and client in one process: the lock conflicts within a process too.

use crate::io::sync::mpsc;
use std::time::Duration;

use super::*;
use crate::cache::policy::FixedPlacementPolicy;

fn process(
    path: &Path,
    data: &Bytes,
    build: impl FnOnce(&Arc<CountingStore>) -> T4CachingBuilder,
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
    if let Some(cache) = cache.cache_store().owned() {
        cache.wait_for_disk_writes();
    }
    bytes
}

#[test]
fn a_clients_cold_read_is_cached_for_its_owner() {
    crate::io::test_schedule::TestSchedule::check(|| {
        let dir = CacheDirectory::new();
        let transport = crate::cache::cache_stores::TestTransport::default();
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
    crate::io::test_schedule::TestSchedule::check(|| {
        let dir = CacheDirectory::new();
        let transport = crate::cache::cache_stores::TestTransport::default();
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
    crate::io::test_schedule::TestSchedule::check(|| {
        let dir = CacheDirectory::new();
        let transport = crate::cache::cache_stores::TestTransport::default();
        let path = Path::from("a");
        let data = file_bytes(MIB, 3);
        let shared = |inner: &Arc<CountingStore>| sharing_builder(inner, &dir, &transport);
        let (owner, owners, owners_meta) = process(&path, &data, shared);
        let (client, clients, clients_meta) = process(&path, &data, shared);
        let open = clients.gate_next_get();
        let (client_done, client_read) = mpsc::channel();
        crate::io::sync::thread::spawn(move || {
            let _ = client_done.send(read_listed(&client, &clients_meta, 0..MIB));
        });
        wait_until(|| clients.gets_out_now() == 1, "the client's GET goes out");

        let observed_owner = owner.clone();
        let (owner_done, owner_read) = mpsc::channel();
        crate::io::sync::thread::spawn(move || {
            let _ = owner_done.send(read_listed(&owner, &owners_meta, 0..MIB));
        });
        wait_until(
            || {
                observed_owner
                    .cache_store()
                    .owned()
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
    crate::io::test_schedule::TestSchedule::check(|| {
        let dir = CacheDirectory::new();
        let transport = crate::cache::cache_stores::TestTransport::default();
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
    crate::io::test_schedule::TestSchedule::check(|| {
        let dir = CacheDirectory::new();
        let transport = crate::cache::cache_stores::TestTransport::default();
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

fn read_on_thread(cache: T4Caching, meta: ObjectMeta, range: Range<u64>) -> mpsc::Receiver<Bytes> {
    let (done, read) = mpsc::channel();
    crate::io::sync::thread::spawn(move || {
        let _ = done.send(read_listed(&cache, &meta, range));
    });
    read
}

/// Its GET's bytes had nowhere to go but the owner, so it reads again from its store.
#[test]
fn a_clients_read_whose_owner_goes_mid_get_reads_from_its_store() {
    crate::io::test_schedule::TestSchedule::check(|| {
        let dir = CacheDirectory::new();
        let transport = crate::cache::cache_stores::TestTransport::default();
        let path = Path::from("a");
        let data = file_bytes(MIB, 7);
        let shared = |inner: &Arc<CountingStore>| sharing_builder(inner, &dir, &transport);
        let (owner, _, _) = process(&path, &data, shared);
        let (client, clients, clients_meta) = process(&path, &data, shared);
        let open = clients.gate_next_get();
        let read = read_on_thread(client, clients_meta, 0..MIB);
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
    crate::io::test_schedule::TestSchedule::iterations(16, || {
        for multi_fetch in [false, true] {
            let dir = CacheDirectory::new();
            let transport = crate::cache::cache_stores::TestTransport::default();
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
            let read = read_on_thread(client.clone(), clients_meta, 0..len);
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
    crate::io::test_schedule::TestSchedule::iterations(16, || {
        let dir = CacheDirectory::new();
        let transport = crate::cache::cache_stores::TestTransport::default();
        let path = Path::from("a");
        let data = file_bytes(MIB, 8);
        let shared = |inner: &Arc<CountingStore>| sharing_builder(inner, &dir, &transport);
        let (owner, _, _) = process(&path, &data, shared);
        let (fetching, fetchings, fetchings_meta) = process(&path, &data, shared);
        let (waiting, waitings, waitings_meta) = process(&path, &data, shared);
        let open = fetchings.gate_next_get();
        let fetched = read_on_thread(fetching, fetchings_meta, 0..MIB);
        wait_until(
            || fetchings.gets_out_now() == 1,
            "the fetching GET goes out",
        );
        let waited = read_on_thread(waiting, waitings_meta, 0..MIB);
        wait_until(
            || owner.cache_store().owned().unwrap().waiting_reads() == 1,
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

fn owns(cache: &T4Caching) -> bool {
    cache.cache_store().owned().is_some()
}

fn reads_through_an_owner(cache: &T4Caching) -> bool {
    (cache.cache_store().owner_connection()).is_some_and(|owner| !owner.owner_gone())
}

#[test]
fn a_client_whose_owner_went_comes_to_own_the_cache() {
    crate::io::test_schedule::TestSchedule::check(|| {
        let dir = CacheDirectory::new();
        let transport = crate::cache::cache_stores::TestTransport::default();
        let path = Path::from("a");
        let data = file_bytes(MIB, 9);
        let shared = |inner: &Arc<CountingStore>| sharing_builder(inner, &dir, &transport);
        let (owner, _, _) = process(&path, &data, shared);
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
    crate::io::test_schedule::TestSchedule::check(|| {
        let dir = CacheDirectory::new();
        let transport = crate::cache::cache_stores::TestTransport::default();
        let path = Path::from("a");
        let data = file_bytes(MIB, 10);
        let shared = |inner: &Arc<CountingStore>| sharing_builder(inner, &dir, &transport);
        let (owner, _, _) = process(&path, &data, shared);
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
    crate::io::test_schedule::TestSchedule::check(|| {
        let dir = CacheDirectory::new();
        let transport = crate::cache::cache_stores::TestTransport::default();
        let (b, c) = (Path::from("b"), Path::from("c"));
        let (b_data, c_data) = (file_bytes(3 * MIB, 13), file_bytes(3 * MIB, 14));
        // Two blocks' GETs out at a time: room for two waiting to go as one.
        let shared = |inner: &Arc<CountingStore>| {
            sharing_builder(inner, &dir, &transport)
                .with_network_rate(2 * MIB, Duration::from_secs(1))
        };
        let (owner, _, _) = process(&b, &b_data, shared);
        let (client, clients, b_meta) = process(&b, &b_data, shared);
        put(clients.as_ref(), &c, &c_data);
        // Too long to cache: a read of it hands the cache over and names no version.
        let long = Path::from("l".repeat(1025));
        let long_data = file_bytes(10, 15);
        put(clients.as_ref(), &long, &long_data);
        let (c_meta, long_meta) = (listed(&clients, &c), listed(&clients, &long));

        let open = clients.gate_next_get();
        let first = read_on_thread(client.clone(), b_meta.clone(), 0..2 * MIB);
        wait_until(|| clients.gets_out_now() == 1, "b's first blocks go out");
        // Park `third` in `GetQueue` without re-polling across `drop(owner)` so its old-owner
        // `WaitingGet` is still queued when `second` queues under the new local cache.
        let third_file = client.open_listed(b_meta);
        let mut third = Box::pin(third_file.read(2 * MIB..3 * MIB, None));
        let mut noop_cx = std::task::Context::from_waker(std::task::Waker::noop());
        wait_until(
            || {
                assert!(third.as_mut().poll(&mut noop_cx).is_pending());
                client.gets_waiting() == 1
            },
            "b's third block waits",
        );

        drop(owner);
        dir.file_system.remove(&dir.log()).unwrap();
        wait_until(
            || {
                assert_eq!(read_listed(&client, &long_meta, 0..10), long_data);
                owns(&client)
            },
            "a read makes the client the owner",
        );
        // `c`'s second block, just before `b`'s third.
        let second = read_on_thread(client.clone(), c_meta, MIB..2 * MIB);
        wait_until(|| client.gets_waiting() == 2, "c's second block waits");

        drop(open);
        assert_eq!(first.recv().unwrap(), b_data.slice(..2 * MIB as usize));
        assert_eq!(
            second.recv().unwrap(),
            c_data.slice(MIB as usize..2 * MIB as usize)
        );
        assert_eq!(block_on(third).unwrap(), b_data.slice(2 * MIB as usize..));
    });
}

#[test]
fn a_client_that_comes_to_own_the_cache_takes_its_owners_disk_tier() {
    crate::io::test_schedule::TestSchedule::check(|| {
        let dir = CacheDirectory::new();
        let transport = crate::cache::cache_stores::TestTransport::default();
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
    crate::io::test_schedule::TestSchedule::check(|| {
        let dir = CacheDirectory::new();
        let transport = crate::cache::cache_stores::TestTransport::default();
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
    crate::io::test_schedule::TestSchedule::check(|| {
        let dir = CacheDirectory::new();
        let transport = crate::cache::cache_stores::TestTransport::default();
        let path = Path::from("a");
        let data = file_bytes(MIB, 12);
        let shared = |inner: &Arc<CountingStore>| sharing_builder(inner, &dir, &transport);
        let (owner, _, _) = process(&path, &data, shared);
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
    crate::io::test_schedule::TestSchedule::check(|| {
        let dir = CacheDirectory::new();
        let transport = crate::cache::cache_stores::TestTransport::default();
        let path = Path::from("a");
        let data = file_bytes(3 * MIB, 21);
        let shared = |inner: &Arc<CountingStore>| sharing_builder(inner, &dir, &transport);
        let (_owner, _, _) = process(&path, &data, shared);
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
    crate::io::test_schedule::TestSchedule::check(|| {
        let dir = CacheDirectory::new();
        let transport = crate::cache::cache_stores::TestTransport::default();
        let path = Path::from("a");
        let data = file_bytes(MIB, 22);
        let shared = |inner: &Arc<CountingStore>| sharing_builder(inner, &dir, &transport);
        let (owner, _, _) = process(&path, &data, shared);
        let (client, clients, clients_meta) = process(&path, &data, shared);
        // The retry can take ownership. Inspect the region of the original connection.
        let connection = client.cache_store().owner_connection().unwrap();
        let all = connection.region_free_pages().unwrap();
        let open = clients.gate_next_get();
        let read = read_on_thread(client.clone(), clients_meta, 0..MIB);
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
    crate::io::test_schedule::TestSchedule::check(|| {
        let dir = CacheDirectory::new();
        let transport = crate::cache::cache_stores::TestTransport::default();
        let path = Path::from("a");
        let data = file_bytes(MIB, 23);
        let shared = |inner: &Arc<CountingStore>| sharing_builder(inner, &dir, &transport);
        let (_owner, _, _) = process(&path, &data, shared);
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
    crate::io::test_schedule::TestSchedule::check(|| {
        let dir = CacheDirectory::new();
        let transport = crate::cache::cache_stores::TestTransport::default();
        let path = Path::from("a");
        let data = file_bytes(MIB, 17);
        let shared = |inner: &Arc<CountingStore>| sharing_builder(inner, &dir, &transport);
        let (owner, owners, owners_meta) = process(&path, &data, shared);
        let (client, clients, clients_meta) = process(&path, &data, shared);
        let open = owners.gate_next_get();
        let (owned, owners_read) = mpsc::channel();
        let file = owner.open_listed(owners_meta.clone());
        crate::io::sync::thread::spawn(move || {
            let _ = owned.send(block_on(file.read(0..MIB, None)).is_err());
        });
        wait_until(|| owners.gets_out_now() == 1, "the owner's GET goes out");

        let clients_read = read_on_thread(client.clone(), clients_meta, 0..MIB);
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
    crate::io::test_schedule::TestSchedule::check(|| {
        let dir = CacheDirectory::new();
        let transport = crate::cache::cache_stores::TestTransport::default();
        let path = Path::from("a");
        let data = file_bytes(MIB, 13);
        let shared = |inner: &Arc<CountingStore>| sharing_builder(inner, &dir, &transport);
        let (owner, owners, owners_meta) = process(&path, &data, shared);
        let (client, clients, clients_meta) = process(&path, &data, shared);
        let open = owners.gate_next_get();
        let owned = read_on_thread(owner.clone(), owners_meta, 0..MIB);
        wait_until(|| owners.gets_out_now() == 1, "the owner's GET goes out");

        let file = client.open_listed(clients_meta.clone());
        let mut read = Box::pin(file.read(0..MIB, None));
        let mut context = std::task::Context::from_waker(std::task::Waker::noop());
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
    crate::io::test_schedule::TestSchedule::check(|| {
        let dir = CacheDirectory::new();
        let transport = crate::cache::cache_stores::TestTransport::default();
        let path = Path::from("a");
        let data = file_bytes(MIB, 14);
        let shared = |inner: &Arc<CountingStore>| sharing_builder(inner, &dir, &transport);
        let (owner, owners, owners_meta) = process(&path, &data, shared);
        let (client, clients, clients_meta) = process(&path, &data, shared);
        clients.stall_next_body(MIB as usize / 2);

        let file = client.open_listed(clients_meta.clone());
        let mut read = Box::pin(file.read(0..MIB, None));
        let mut context = std::task::Context::from_waker(std::task::Waker::noop());
        wait_until(
            || {
                assert!(read.as_mut().poll(&mut context).is_pending());
                clients.stalled.load(Ordering::Relaxed)
            },
            "the client's GET stalls halfway",
        );
        drop(read);
        assert_eq!(calls_waiting(&client), Vec::<u64>::new());

        let owned = read_on_thread(owner.clone(), owners_meta, 0..MIB);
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
    crate::io::test_schedule::TestSchedule::check(|| {
        let dir = CacheDirectory::new();
        let transport = crate::cache::cache_stores::TestTransport::default();
        let path = Path::from("a");
        let data = file_bytes(MIB, 15);
        let shared = |inner: &Arc<CountingStore>| sharing_builder(inner, &dir, &transport);
        let (_owner, _, _) = process(&path, &data, shared);
        let (client, clients, clients_meta) = process(&path, &data, shared);
        put(clients.as_ref(), &path, &file_bytes(MIB, 16));

        let (done, read) = mpsc::channel();
        crate::io::sync::thread::spawn(move || {
            let file = client.open_listed(clients_meta);
            let _ = done.send(block_on(file.read(0..MIB, None)));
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
    crate::io::test_schedule::TestSchedule::check(|| {
        let dir = CacheDirectory::new();
        let transport = crate::cache::cache_stores::TestTransport::default();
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
fn a_clients_bypass_read_fetches_exact_range_and_uses_owner_hits() {
    crate::io::test_schedule::TestSchedule::check(|| {
        let dir = CacheDirectory::new();
        let transport = crate::cache::cache_stores::TestTransport::default();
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

        transport.clock().advance(Duration::from_millis(50));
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

        transport.clock().advance(Duration::from_millis(200));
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
                transport.clock().advance(Duration::from_millis(10));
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

        transport.clock().advance(Duration::from_millis(50));
        assert_eq!(second_read.recv().unwrap(), data2);
        second_handle.join().unwrap();
        assert_eq!(second_clients.take_asked(), [bounded(0..MIB)]);

        second_gate.open();
        assert_eq!(block_on(stalled2).unwrap(), data2);
        new_owned.check_at_rest().unwrap();
    });
}

#[test]
fn late_client_provisional_commit_does_not_regress_newer_published_version() {
    crate::io::test_schedule::TestSchedule::once(|| {
        let dir = CacheDirectory::new();
        let transport = crate::cache::cache_stores::TestTransport::default();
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
            let _ = v1_entered_tx.send(());
            Box::pin(stream::unfold(Some(bytes), move |pending| {
                let gate = Arc::clone(&gate_for_v1);
                async move {
                    let bytes = pending?;
                    gate.wait().await;
                    Some((Ok(bytes), None))
                }
            }))
        });

        let meta_v1_for_a = meta_v1.clone();
        let handle_a =
            crate::io::sync::thread::spawn(move || read_listed(&client_a, &meta_v1_for_a, 0..4096));
        v1_entered_rx.recv().unwrap();

        put(inner.as_ref(), &path, &v2);
        let meta_v2 = listed(&inner, &path);
        assert_eq!(get_range(&client_b, &path, 0..8192), v2);

        v1_gate.open();
        assert_eq!(handle_a.join().unwrap(), v1);
        let owner_store = owner.cache_store();
        let owned = owner_store.owned().unwrap();
        owned.wait_for_disk_writes();

        assert_eq!(
            block_on(owner_store.known_size(path.as_ref().as_bytes())),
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
    transport: &crate::cache::cache_stores::TestTransport,
) -> T4CachingBuilder {
    dir.builder(inner)
        .with_multiprocess_sharing()
        .with_test_transport(transport.clone())
}

#[test]
fn a_clients_forget_path_delete_and_put_retire_its_owners_path_table() {
    crate::io::test_schedule::TestSchedule::check(|| {
        use crate::cache::storage::PathRetirement;

        let dir = CacheDirectory::new();
        let transport = crate::cache::cache_stores::TestTransport::default();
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
fn read_only_client_replays_overflow_once_after_reconnect() {
    crate::io::test_schedule::TestSchedule::once(|| {
        let dir = CacheDirectory::new();
        let transport = crate::cache::cache_stores::TestTransport::default();
        let inner = Arc::new(CountingStore::default());
        let build = || sharing_builder(&inner, &dir, &transport);
        let first = build().build().unwrap();
        let client = build().with_max_tracked_paths(1).build().unwrap();
        let old = client.cache_store().owner_connection().unwrap();
        for name in ["first", "second"] {
            let path = Path::from(name);
            put(inner.as_ref(), &path, &file_bytes(64, 1));
            block_on(client.head(&path)).unwrap();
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
    crate::io::test_schedule::TestSchedule::once(|| {
        let dir = CacheDirectory::new();
        let transport = crate::cache::cache_stores::TestTransport::default();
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
        block_on(client.head(&path)).unwrap();
        assert_eq!(client.unconfirmed_client_retirements(), 1);
        assert_eq!(block_on(next.known_size(&path)), Some(64));
        assert_eq!(block_on(client.known_size(&Path::from("other"))), None);
        assert_eq!(client.unconfirmed_client_retirements(), 0);
        assert_eq!(block_on(next.known_size(&path)), None);
    });
}

#[test]
fn first_size_probe_after_takeover_waits_for_local_retirement() {
    crate::io::test_schedule::TestSchedule::once(|| {
        let dir = CacheDirectory::new();
        let transport = crate::cache::cache_stores::TestTransport::default();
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
        drop(owner);
        wait_until(|| connection.owner_gone(), "the owner disconnects");
        // Overwrite remotely while disconnected: `client.head` records `ExceptVersion(v2, 128)`
        // before takeover, which `own()` must apply to the replayed log before `known_size` reads.
        put(inner.as_ref(), &path, &file_bytes(128, 2));
        block_on(client.head(&path)).unwrap();
        assert!(!owns(&client));
        assert_eq!(block_on(client.known_size(&path)), None);
        assert!(owns(&client));
    });
}

#[test]
fn a_list_retires_the_old_version_before_it_returns_the_new_metadata() {
    use futures_util::TryStreamExt;

    crate::io::test_schedule::TestSchedule::check(|| {
        let dir = CacheDirectory::new();
        let transport = crate::cache::cache_stores::TestTransport::default();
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

    crate::io::test_schedule::TestSchedule::once(|| {
        let dir = CacheDirectory::new();
        let transport = crate::cache::cache_stores::TestTransport::default();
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
    use std::task::{Context, Waker};

    crate::io::test_schedule::TestSchedule::once(|| {
        let dir = CacheDirectory::new();
        let transport = crate::cache::cache_stores::TestTransport::default();
        let inner = Arc::new(CountingStore::default());
        let build = || {
            sharing_builder(&inner, &dir, &transport)
                .with_write_through()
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
    use std::sync::atomic::{AtomicBool, Ordering};
    struct PanicOnce(Arc<AtomicBool>, Arc<Mutex<Vec<Heard>>>);
    impl ReadPolicy for PanicOnce {
        fn plan(&self, read: &LocatedRead<'_>) -> ReadPlan {
            FetchRuns::default().plan(read)
        }

        fn on_io(&self, event: &IoEvent<'_>) {
            if !self.0.swap(true, Ordering::SeqCst) {
                panic!("the policy panics on its first disk event");
            }
            self.1.lock().unwrap().push(Heard::of(event));
        }
    }

    crate::io::test_schedule::TestSchedule::check(|| {
        let dir = CacheDirectory::new();
        let transport = crate::cache::cache_stores::TestTransport::default();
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
            on_disk(inner).with_read_policy(PanicOnce(panicked.clone(), heard.clone()))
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
