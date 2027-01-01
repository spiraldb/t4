use super::*;
#[cfg(feature = "shuttle")]
use crate::cache::cache_stores::TestTransport;

#[cfg(feature = "shuttle")]
#[test]
fn shared_client_open_listed_recovers_caching_after_write_overflow() {
    TestSchedule::check(|| {
        let dir = CacheDirectory::new();
        let inner = Arc::new(CountingStore::default());
        let transport = TestTransport::default();
        let build = || {
            dir.builder(&inner)
                .with_max_tracked_paths(1)
                .with_test_transport(transport.clone())
                .with_multiprocess_sharing()
                .build()
                .unwrap()
        };
        let (owner, client) = (build(), build());
        assert!(client.cache_store().owner_connection().is_some());

        let (pa, pb) = (Path::from("shared-a"), Path::from("shared-b"));
        let (a1, a2, b1) = (
            file_bytes(4096, 1),
            file_bytes(4096, 2),
            file_bytes(4096, 3),
        );
        put(inner.as_ref(), &pa, &a1);
        let meta_a1 = head(inner.as_ref(), &pa);
        assert_eq!(get_range(&owner, &pa, 0..4096), a1);
        put(&client, &pa, &a2);
        put(&client, &pb, &b1);
        let meta_a2 = head(inner.as_ref(), &pa);
        inner.take_asked();

        assert_precondition(block_on(client.open_listed(meta_a1).read(0..64, None)));
        assert_eq!(inner.take_asked(), [bounded(0..4096)]);
        let h = client.open_listed(meta_a2);
        assert_eq!(block_on(h.read(0..64, None)).unwrap(), a2.slice(0..64));
        assert_eq!(block_on(h.read(64..128, None)).unwrap(), a2.slice(64..128));
        // The live owner can cache the first read after the rejected ETag.
        assert_eq!(inner.take_asked(), [bounded(0..4096)]);
        assert_eq!(
            block_on(h.read(128..192, None)).unwrap(),
            a2.slice(128..192)
        );
        assert_eq!(inner.take_asked(), Vec::<Asked>::new());
    });
}

#[test]
fn failed_stale_read_preserves_warm_v2_in_process_and_shared_owner() {
    TestSchedule::check(|| {
        let dir = CacheDirectory::new();
        let inner = Arc::new(CountingStore::default());
        let build = || {
            let b = dir
                .builder(&inner)
                .with_max_tracked_paths(2)
                .with_direct_io(false);
            #[cfg(all(unix, not(feature = "shuttle")))]
            let b = b.with_multiprocess_sharing();
            b.build().unwrap()
        };
        let store = build();
        let (path, ev1, ev2) = (
            Path::from("versioned"),
            Path::from("ev1"),
            Path::from("ev2"),
        );
        let (v1, v2) = (file_bytes(100, 1), file_bytes(200, 2));
        put(inner.as_ref(), &path, &v1);
        put(inner.as_ref(), &ev1, &file_bytes(64, 3));
        put(inner.as_ref(), &ev2, &file_bytes(64, 4));
        let meta_v1 = head(inner.as_ref(), &path);
        let stale_v1 = block_on(store.open(&path)).unwrap();

        put(inner.as_ref(), &path, &v2);
        let meta_v2 = head(inner.as_ref(), &path);
        assert_eq!(get_range(&store, &path, 0..200), v2);
        assert_eq!(get_range(&store, &path, 0..200), v2);
        inner.take_asked();

        // Case A (`KnownFiles` has `Verified(v2)`) & Case B (evicted -> `PathTable::stage_read`).
        assert_precondition(block_on(stale_v1.read(0..50, None)));
        assert_eq!(inner.take_asked(), [bounded(0..50)]);
        head(&store, &ev1);
        head(&store, &ev2);
        inner.take_asked();
        assert_precondition(block_on(stale_v1.read(0..50, None)));
        assert_eq!(inner.take_asked(), [bounded(0..100)]);
        assert_eq!(block_on(store.known_size(&path)), Some(200));
        assert_eq!(
            store.open_listed(meta_v2.clone()).try_read_memory(0..200),
            Some(v2.clone())
        );

        // Case C: Shared-mode client stale `v1` read goes through owner `ServedRead::serve`
        // (`resolve_provisional`) without displacing owner's warm `v2` or `known_size`.
        #[cfg(all(unix, not(feature = "shuttle")))]
        {
            let (client1, client2) = (build(), build());
            assert!(client1.cache_store().owner_connection().is_some());
            assert_precondition(block_on(client1.open_listed(meta_v1).read(0..50, None)));
            assert_eq!(block_on(store.known_size(&path)), Some(200));
            assert_eq!(
                store.open_listed(meta_v2.clone()).try_read_memory(0..200),
                Some(v2.clone())
            );
            inner.take_asked();
            assert_eq!(
                block_on(client2.open_listed(meta_v2).read(0..200, None)).unwrap(),
                v2
            );
            assert_eq!(inner.take_asked(), Vec::<Asked>::new());
        }
        #[cfg(not(all(unix, not(feature = "shuttle"))))]
        drop((meta_v1, meta_v2, v2));
    });
}

#[test]
fn shared_client_write_protection_survives_head_eviction_and_owner_takeover() {
    let run = || {
        let dir = CacheDirectory::new();
        let inner = Arc::new(CountingStore::default());
        #[cfg(feature = "shuttle")]
        let transport = TestTransport::default();
        let build = |max_paths: usize| {
            let b = dir
                .builder(&inner)
                .with_max_tracked_paths(max_paths)
                .with_direct_io(false)
                .with_placement_policy(|sizes| FixedPlacementPolicy::new(sizes, Admit::Disk))
                .with_multiprocess_sharing();
            #[cfg(feature = "shuttle")]
            let b = b.with_test_transport(transport.clone());
            b.build().unwrap()
        };
        let (owner, client) = (build(4), build(2));
        assert!(owner.cache_store().local_cache().is_some());
        assert!(client.cache_store().owner_connection().is_some());

        let (pa, pb, pc, pkeep) = (
            Path::from("shared-write-a"),
            Path::from("shared-write-b"),
            Path::from("shared-write-c"),
            Path::from("shared-write-keep"),
        );
        let (a1, a2, b1, c1, keep_data) = (
            file_bytes(4096, 0x11),
            file_bytes(4096, 0x22),
            file_bytes(4096, 0x33),
            file_bytes(4096, 0x34),
            file_bytes(4096, 0x44),
        );
        put(inner.as_ref(), &pa, &a1);
        put(inner.as_ref(), &pb, &b1);
        put(inner.as_ref(), &pc, &c1);
        put(inner.as_ref(), &pkeep, &keep_data);
        let meta_a1 = head(inner.as_ref(), &pa);
        let meta_keep = head(inner.as_ref(), &pkeep);

        // Warm A/V1 and keep/V1 on disk in the owner (and in the persistence log).
        assert_eq!(get_range(&owner, &pa, 0..4096), a1);
        assert_eq!(get_range(&owner, &pkeep, 0..4096), keep_data);

        // (a) Client writes A/V2, runs HEAD(A), then evicts A from its 2-slot `KnownFiles`:
        // `client_unverified` must NOT have been cleared by `HEAD(A)`, so `open_listed(A/V1)`
        // still returns `Precondition` rather than serving the owner's stale V1 bytes, and
        // `client.known_size(&pa)` returns `None`.
        put(&client, &pa, &a2);
        assert_eq!(block_on(client.known_size(&pa)), None);
        let meta_a2 = head(&client, &pa);
        assert_ne!(meta_a1.e_tag, meta_a2.e_tag);
        // Evict metadata without a third verified path that forces full replay.
        drop(head(&client, &pb));
        client.open_listed(head(inner.as_ref(), &pc));
        inner.take_asked();
        assert_precondition(block_on(
            client.open_listed(meta_a1.clone()).read(0..64, None),
        ));
        assert_eq!(inner.take_asked(), [bounded(0..4096)]);

        // (b) Owner drops (sealing the persistence log containing A/V1 and keep/V1), and client
        // takes over as the new owner, replaying keep/V1 warm while flushing pre-takeover
        // `client_unverified` (`pa`) out of its local `PathTable`.
        drop(owner);
        wait_until(
            || {
                let _ = block_on(client.known_size(&pkeep));
                client.cache_store().local_cache().is_some()
            },
            "client takes over ownership after owner drops",
        );
        assert_eq!(block_on(client.known_size(&pkeep)), Some(4096));
        assert_eq!(block_on(client.known_size(&pa)), None);
        inner.take_asked();
        assert_eq!(
            block_on(client.open_listed(meta_keep).read(0..4096, None)).unwrap(),
            keep_data
        );
        assert_eq!(inner.take_asked(), Vec::<Asked>::new());

        // Evict `KnownFiles` to ensure `can_read_cache` / `get_if_match` fall back to
        // `is_client_unverified`, which must still protect against log-replayed A/V1.
        drop(head(&client, &pb));
        drop(head(&client, &pc));
        inner.take_asked();
        assert_precondition(block_on(
            client.open_listed(meta_a1.clone()).read(0..64, None),
        ));
        assert_precondition(block_on(
            client.get_opts(&pa, if_match_opts(meta_a1.e_tag, 0..64)),
        ));
    };
    #[cfg(feature = "shuttle")]
    TestSchedule::check(run);
    #[cfg(not(feature = "shuttle"))]
    TestSchedule::once(run);
}

#[test]
fn shared_client_not_modified_and_late_not_found_block_stale_owner_blocks() {
    TestSchedule::check(|| {
        let dir = CacheDirectory::new();
        let inner = Arc::new(CountingStore::default());
        #[cfg(feature = "shuttle")]
        let transport = TestTransport::default();
        let build = || {
            let b = dir
                .builder(&inner)
                .with_max_tracked_paths(1)
                .with_direct_io(false)
                .with_multiprocess_sharing();
            #[cfg(feature = "shuttle")]
            let b = b.with_test_transport(transport.clone());
            b.build().unwrap()
        };
        let (owner, client) = (build(), build());
        assert!(owner.cache_store().local_cache().is_some());
        assert!(client.cache_store().owner_connection().is_some());

        let (p1, p2, pevict) = (
            Path::from("sc-304"),
            Path::from("sc-404"),
            Path::from("sc-evict"),
        );
        let (v1, v2) = (file_bytes(4096, 0x11), file_bytes(4096, 0x22));
        put(inner.as_ref(), &p1, &v1);
        put(inner.as_ref(), &p2, &v1);
        put(inner.as_ref(), &pevict, &file_bytes(64, 0x33));
        let (meta1_v1, meta2_v1) = (head(inner.as_ref(), &p1), head(inner.as_ref(), &p2));

        // Owner caches V1 blocks for both paths.
        assert_eq!(get_range(&owner, &p1, 0..4096), v1);
        assert_eq!(get_range(&owner, &p2, 0..4096), v1);

        // 1. Cold shared client receives `304 NotModified` on `If-None-Match: V2`: `open_listed(V1)`
        // must NOT serve the owner's stale V1 blocks.
        put(inner.as_ref(), &p1, &v2);
        let meta1_v2 = head(inner.as_ref(), &p1);
        assert!(matches!(
            block_on(client.get_opts(
                &p1,
                GetOptions {
                    if_none_match: meta1_v2.e_tag,
                    ..GetOptions::default()
                }
            )),
            Err(object_store::Error::NotModified { .. })
        ));
        assert_precondition(block_on(client.open_listed(meta1_v1).read(0..64, None)));

        // 2. Delayed `404 NotFound` on shared client completing behind `Verified(V2)` still marks
        // the path unverified so evicting `Verified(V2)` cannot expose the owner's stale V1 blocks.
        block_on(inner.delete(&p2)).unwrap();
        let (erx, rtx) = inner.pause_next_not_found();
        let (caller, target) = (client.clone(), p2.clone());
        let job = thread::spawn(move || block_on(caller.head(&target)));
        erx.recv().unwrap();
        put(inner.as_ref(), &p2, &v2);
        let meta2_v2 = block_on(independent_head(&client, &p2));
        assert_ne!(meta2_v1.e_tag, meta2_v2.e_tag);
        drop(rtx);
        assert_not_found(job.join().unwrap());
        inner.clear_on_get();
        assert_eq!(head(&client, &p2).e_tag, meta2_v2.e_tag);
        head(&client, &pevict);
        assert_precondition(block_on(client.open_listed(meta2_v1).read(0..64, None)));
    });
}

#[test]
fn mc28_client_write_racing_takeover_and_compatible_304_preserve_coherence() {
    let run = || {
        let dir = CacheDirectory::new();
        let inner = Arc::new(CountingStore::default());
        #[cfg(feature = "shuttle")]
        let transport = TestTransport::default();
        let build = |max_paths: usize, disk_only: bool| {
            let b = dir
                .builder(&inner)
                .with_memory_capacity(4 * MIB)
                .with_max_tracked_paths(max_paths)
                .with_direct_io(false)
                .with_multiprocess_sharing();
            let b = if disk_only {
                b.with_placement_policy(|sizes| FixedPlacementPolicy::new(sizes, Admit::Disk))
            } else {
                b
            };
            #[cfg(feature = "shuttle")]
            let b = b.with_test_transport(transport.clone());
            b.build().unwrap()
        };
        let (owner, client) = (build(4, true), build(2, false));
        assert!(owner.cache_store().local_cache().is_some());
        assert!(client.cache_store().owner_connection().is_some());

        let (pa, pkeep, pevict1, pevict2) = (
            Path::from("mc28-a"),
            Path::from("mc28-keep"),
            Path::from("mc28-ev1"),
            Path::from("mc28-ev2"),
        );
        let (a1, a2, keep_bytes) = (
            file_bytes(4096, 101),
            file_bytes(4096, 201),
            file_bytes(4096, 77),
        );
        put(inner.as_ref(), &pa, &a1);
        put(inner.as_ref(), &pkeep, &keep_bytes);
        put(inner.as_ref(), &pevict1, &file_bytes(64, 1));
        put(inner.as_ref(), &pevict2, &file_bytes(64, 2));
        let meta_a1 = head(inner.as_ref(), &pa);
        let meta_keep = head(inner.as_ref(), &pkeep);

        // 1a. A timestamp-only `304` cannot verify the ETag of an unverified caller hint (`MC-32`),
        // so it retires `pkeep` and forces one refetch.
        assert_eq!(get_range(&owner, &pa, 0..4096), a1);
        assert_eq!(get_range(&owner, &pkeep, 0..4096), keep_bytes);
        let keep_client_handle = client.open_listed(meta_keep.clone());
        assert!(matches!(
            block_on(client.get_opts(
                &pkeep,
                GetOptions {
                    if_modified_since: Some(meta_keep.last_modified),
                    ..Default::default()
                }
            )),
            Err(object_store::Error::NotModified { .. })
        ));
        // A listed hint evicts metadata without another retirement.
        head(&client, &pevict1);
        client.open_listed(head(inner.as_ref(), &pevict2));
        inner.take_asked();
        assert_eq!(
            block_on(keep_client_handle.read(0..4096, None)).unwrap(),
            keep_bytes
        );
        assert_eq!(inner.take_asked(), [bounded(0..4096)]);

        // A timestamp alone cannot protect a verified ETag from rollback.
        assert_eq!(head(&client, &pkeep), meta_keep);
        assert!(matches!(
            block_on(client.get_opts(
                &pkeep,
                GetOptions {
                    if_modified_since: Some(meta_keep.last_modified),
                    ..Default::default()
                }
            )),
            Err(object_store::Error::NotModified { .. })
        ));
        head(&client, &pevict1);
        client.open_listed(head(inner.as_ref(), &pevict2));
        inner.take_asked();
        assert_eq!(
            block_on(keep_client_handle.read(0..4096, None)).unwrap(),
            keep_bytes
        );
        assert_eq!(inner.take_asked(), [bounded(0..4096)]);

        // 2. MC-28 race: `open(A)` obtains V1 metadata while `put(A, V2)` races owner shutdown +
        // client->owner takeover. After `put(A, V2)` finishes, no handle may serve stale V1 bytes.
        drop(head(&client, &pa));
        let client_writer = client.clone();
        let pa_writer = pa;
        let a2_writer = a2;
        let client_opener = client.clone();

        let open_job = thread::spawn(move || {
            let _ = block_on(client_opener.known_size(&Path::from("mc28-keep")));
            client_opener.open_listed(meta_a1)
        });
        let write_job = thread::spawn(move || {
            put(&client_writer, &pa_writer, &a2_writer);
        });
        drop(owner);
        write_job.join().unwrap();
        let stale_handle = open_job.join().unwrap();
        wait_until(
            || {
                // A probe before owner shutdown can defer the next takeover attempt.
                #[cfg(feature = "shuttle")]
                transport.advance_clock(Duration::from_millis(10));
                let _ = block_on(client.known_size(&pkeep));
                client.cache_store().local_cache().is_some()
            },
            "client takes over ownership",
        );

        assert_eq!(stale_handle.try_read_memory(0..64), None);
        assert_precondition(block_on(stale_handle.read(0..64, None)));

        // Refilled `pkeep` stays warm across the verified `304` and takeover (0 backend calls),
        // promotes to RAM on second hit, and recovers local-owner memory reads.
        inner.take_asked();
        let keep_after = client.open_listed(meta_keep);
        for _ in 0..2 {
            assert_eq!(
                block_on(keep_after.read(0..4096, None)).unwrap(),
                keep_bytes
            );
        }
        assert_eq!(
            keep_after.try_read_memory(0..4096),
            Some(keep_bytes),
            "post-takeover handle recovers local-owner memory reads"
        );
        assert_eq!(inner.take_asked(), Vec::<Asked>::new());
    };
    #[cfg(feature = "shuttle")]
    TestSchedule::iterations(32, run);
    #[cfg(not(feature = "shuttle"))]
    TestSchedule::once(run);
}

#[test]
fn failed_updates_cannot_expose_stale_owner_bytes_after_overflow() {
    TestSchedule::check(|| {
        let (_dir, inner, owner, client) = shared_pair();
        let mut warm = Vec::new();
        for name in ["first", "second"] {
            let path = Path::from(name);
            let tag = block_on(inner.put(&path, "v0".into())).unwrap().e_tag;
            put(inner.as_ref(), &path, &file_bytes(64, 1));
            let old = head(inner.as_ref(), &path);
            assert_eq!(get_range(&owner, &path, 0..64), file_bytes(64, 1));
            put(inner.as_ref(), &path, &file_bytes(64, 2));
            let update = object_store::UpdateVersion {
                e_tag: tag,
                version: None,
            };
            assert_precondition(block_on(client.put_opts(
                &path,
                "v3".into(),
                PutOptions {
                    mode: object_store::PutMode::Update(update),
                    ..Default::default()
                },
            )));
            warm.push(old);
        }
        for old in warm {
            assert_precondition(block_on(client.open_listed(old).read(0..64, None)));
        }
    });
}

#[test]
fn shared_head_retires_the_old_owner_version_before_metadata_eviction() {
    TestSchedule::check(|| {
        let (_dir, inner, owner, client) = shared_pair();
        let path = Path::from("changed");
        put(inner.as_ref(), &path, &file_bytes(64, 101));
        assert_eq!(get_range(&owner, &path, 0..64)[0], 101);
        let old = head(&client, &path);
        put(inner.as_ref(), &path, &file_bytes(64, 201));
        let current = block_on(client.get_opts(
            &path,
            GetOptions {
                head: true,
                if_none_match: Some("other".into()),
                ..Default::default()
            },
        ))
        .unwrap()
        .meta;
        assert_ne!(current.e_tag, old.e_tag);
        let mut other = current;
        other.location = Path::from("evict");
        client.open_listed(other);
        client.open_listed(old.clone());
        assert_precondition(block_on(
            client.get_opts(&path, if_match_opts(old.e_tag, 0..16)),
        ));
    });
}

#[test]
fn oversized_known_size_sends_no_frame() {
    TestSchedule::check(|| {
        let (_dir, _inner, _owner, client) = shared_pair();
        let connection = client.cache_store().owner_connection().unwrap();
        let before = connection.socket_bytes().0;
        assert_eq!(
            block_on(client.known_size(&Path::from("x".repeat(1025)))),
            None
        );
        assert_eq!(connection.socket_bytes().0, before);
        assert!(!connection.owner_gone());
    });
}

#[cfg(feature = "shuttle")]
#[test]
fn warm_head_confirms_a_cancelled_probes_retirement() {
    TestSchedule::check(|| {
        let dir = CacheDirectory::new();
        let inner = Arc::new(CountingStore::default());
        let transport = TestTransport::default();
        let build = || {
            dir.builder(&inner)
                .with_multiprocess_sharing()
                .with_test_transport(transport.clone())
                .build()
                .unwrap()
        };
        let owner = build();
        let client = build();
        let sibling = build();
        let path = Path::from("mc38");
        let bytes = file_bytes(64, 1);
        put(inner.as_ref(), &path, &bytes);
        let old = head(inner.as_ref(), &path);
        assert_eq!(get_range(&owner, &path, 0..64), bytes);
        put(inner.as_ref(), &path, &file_bytes(64, 2));
        let answer = block_on(inner.get_opts(&path, GetOptions::new().with_head(true))).unwrap();
        // Cancel after metadata publication and before the first sync poll.
        client.remember_without_sync(&path, &answer);
        assert_eq!(client.unconfirmed_client_retirements(), 1);
        inner.take_asked();
        assert_eq!(head(&client, &path), answer.meta);
        assert!(inner.take_asked().is_empty());
        assert_eq!(client.unconfirmed_client_retirements(), 0);
        assert_precondition(block_on(sibling.open_listed(old).read(0..64, None)));

        // The GET that promotes the listed hint must confirm its own retirement.
        assert_eq!(get_range(&owner, &path, 0..64), file_bytes(64, 2));
        let v2_bytes = file_bytes(64, 3);
        put(inner.as_ref(), &path, &v2_bytes);
        let v2_meta = head(inner.as_ref(), &path);
        assert_eq!(
            block_on(client.open_listed(v2_meta.clone()).read(0..64, None)).unwrap(),
            v2_bytes
        );
        assert_eq!(client.unconfirmed_client_retirements(), 0);
        inner.take_asked();
        assert_eq!(head(&client, &path), v2_meta);
        assert!(inner.take_asked().is_empty());
        assert_eq!(client.unconfirmed_client_retirements(), 0);
        assert_precondition(block_on(sibling.open_listed(answer.meta).read(0..64, None)));

        // A warm `head` while no shared owner is reachable must not mark the retirement
        // confirmed; a later warm `head` after a successor starts must still deliver it.
        drop(sibling);
        block_on(owner.shutdown()).unwrap();
        drop(owner);
        let holder = dir.builder(&inner).build().unwrap();
        assert_eq!(get_range(&holder, &path, 0..64), v2_bytes);
        put(inner.as_ref(), &path, &file_bytes(64, 4));
        let v3 = block_on(inner.get_opts(&path, GetOptions::new().with_head(true))).unwrap();
        client.remember_without_sync(&path, &v3);
        assert_eq!(client.unconfirmed_client_retirements(), 1);
        assert_eq!(head(&client, &path), v3.meta);
        assert_eq!(client.unconfirmed_client_retirements(), 1);

        block_on(holder.shutdown()).unwrap();
        drop(holder);
        let successor = build();
        let sibling2 = build();
        inner.take_asked();
        assert_eq!(head(&client, &path), v3.meta);
        assert!(inner.take_asked().is_empty());
        assert_eq!(client.unconfirmed_client_retirements(), 0);
        assert_precondition(block_on(sibling2.open_listed(v2_meta).read(0..64, None)));
        drop(successor);
    });
}

#[cfg(feature = "shuttle")]
#[test]
fn bulk_delete_flushes_the_last_inputs_before_eof() {
    use std::num::NonZeroUsize;

    use crate::cache::t4_caching::known_files::InFlightDeletes;
    use crate::cache::t4_caching::known_files::KnownFiles;

    TestSchedule::check(|| {
        let dir = CacheDirectory::new();
        let inner = Arc::new(CountingStore::default());
        let transport = TestTransport::default();
        let build = || {
            dir.builder(&inner)
                .with_test_transport(transport.clone())
                .with_multiprocess_sharing()
                .build()
                .unwrap()
        };
        let (owner, client) = (build(), build());
        let known = Arc::new(KnownFiles::new(
            NonZeroUsize::new(6).unwrap(),
            Arc::downgrade(&client.cache_store()),
        ));
        let paths: Vec<_> = (0..6).map(|i| Path::from(format!("bulk/{i}"))).collect();
        for path in &paths {
            put(inner.as_ref(), path, &file_bytes(64, 1));
        }
        let inputs = stream::iter(paths.clone().into_iter().map(Ok)).boxed();
        let mut output = InFlightDeletes::wrap_stream(&known, inputs, |inputs| {
            let inner = Arc::clone(&inner);
            let known = Arc::clone(&known);
            let owner = owner.clone();
            inputs
                .chunks(3)
                .enumerate()
                .filter_map(move |(i, batch)| {
                    // Reads can repopulate both tiers after the store takes each batch.
                    for path in batch {
                        let path = path.unwrap();
                        let meta = head(inner.as_ref(), &path);
                        known.remember_list_result(&meta, &known.before_listing());
                        get_range(&owner, &path, 0..64);
                        assert_eq!(block_on(owner.known_size(&path)), Some(64));
                    }
                    // The store reports one bulk error, then ends without another output.
                    ready((i == 0).then_some(Err(object_store::Error::Generic {
                        store: "bulk",
                        source: "chunk failed".into(),
                    })))
                })
                .boxed()
        });
        assert!(block_on(output.next()).unwrap().is_err());
        assert_eq!(client.unconfirmed_client_retirements(), 0);
        // The first error leaves two inputs with no known result. A read can refill
        // either path before the store ends its stream.
        let pending = &paths[1];
        let meta = head(inner.as_ref(), pending);
        known.remember_list_result(&meta, &known.before_listing());
        get_range(&owner, pending, 0..64);
        assert_eq!(block_on(owner.known_size(pending)), Some(64));
        assert!(block_on(output.next()).is_none());
        assert_eq!(client.unconfirmed_client_retirements(), 0);
        for path in &paths {
            assert!(known.get(path).is_none());
            assert_eq!(block_on(owner.known_size(path)), None);
        }
    });
}

#[test]
fn verified_empty_reads_skip_data_requests_across_takeover() {
    TestSchedule::check(|| {
        let (_dir, inner, owner, client) = shared_pair();
        let (_local_dir, local, local_inner) = t4_caching();
        let check = |store: &T4Caching, cache: &T4Caching, origin: &CountingStore| {
            let tiers = cache.cache_store();
            let cache = tiers.local_cache().unwrap();
            #[cfg(not(feature = "shuttle"))]
            let before = cache.next_version_id();
            for size in [0, 32] {
                let path = Path::from(format!("empty-{size}"));
                put(origin, &path, &file_bytes(size, 1));
                let meta = head(store, &path);
                origin.take_asked();
                for pinned in [false, true] {
                    let opts = GetOptions {
                        if_match: pinned.then(|| meta.e_tag.clone().unwrap()),
                        range: (size != 0).then_some(GetRange::Suffix(0)),
                        ..Default::default()
                    };
                    let answer = store.get_opts(&path, opts).now_or_never().unwrap().unwrap();
                    assert_eq!(answer.meta, meta);
                    assert_eq!(answer.range, size..size);
                    assert!(block_on(answer.bytes()).unwrap().is_empty());
                }
                assert!(origin.take_asked().is_empty());
                assert_eq!(cache.tracked_paths_len(), 0);
            }
            #[cfg(not(feature = "shuttle"))]
            assert_eq!(cache.next_version_id(), before);
        };
        check(&local, &local, &local_inner);
        check(&owner, &owner, &inner);
        check(&client, &owner, &inner);
        drop(owner);
        let probe = Path::from("probe");
        wait_until(
            || {
                let _ = block_on(client.known_size(&probe));
                client.cache_store().local_cache().is_some()
            },
            "client takes over ownership",
        );
        check(&client, &client, &inner);

        #[cfg(feature = "shuttle")]
        {
            let (_dir, inner, owner, client) =
                shared_pair_with_transport(TestTransport::default().with_region_bytes(0));
            let connection = client.cache_store().owner_connection().unwrap();
            assert_eq!(connection.region_free_pages(), None);
            check(&client, &owner, &inner);
        }
    });
}
