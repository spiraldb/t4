use super::*;

#[cfg(feature = "shuttle")]
#[test]
fn canceled_client_invalidation_reaches_the_next_owner() {
    check_canceled_invalidation(0, true);
}

#[cfg(feature = "shuttle")]
#[test]
fn canceled_invalidation_on_a_connected_client_retires_both_keys() {
    for region_bytes in [0, 1 << 20] {
        check_canceled_invalidation(region_bytes, false);
    }
}

#[cfg(feature = "shuttle")]
fn check_canceled_invalidation(region_bytes: u64, replace_owner: bool) {
    use std::task::Context;
    use std::task::Waker;

    use shuttle::future::block_on;

    use crate::cache::cache_stores::TestTransport;
    use crate::io::file_system::FileSystem;
    use crate::io::sync::thread;
    use crate::io::test_schedule::TestSchedule;

    for all in [false, true] {
        TestSchedule::check(move || {
            let transport = TestTransport::default().with_region_bytes(region_bytes);
            let files = FileSystem::default();
            let source = TestStorage::split_bytes(Bytes::from_static(b"data"));
            let build = || {
                source
                    .builder()
                    .with_disk_file("cache", 4 << 20)
                    .with_multiprocess_sharing()
                    .with_test_transport(transport.clone())
                    .with_test_file_system(files.clone())
                    .build()
                    .unwrap()
            };
            let mut owner = build();
            let client = build();
            let store = &client.inner.cache_store;
            assert_eq!(client.stats().mode(), crate::CacheMode::SharedClient);
            assert_eq!(
                store.owner_connection().unwrap().has_region(),
                region_bytes != 0
            );
            if replace_owner {
                drop(owner);
                while !store.owner_connection().unwrap().owner_gone() {
                    thread::yield_now();
                }
                owner = build();
            }
            let tagged = owner.open("file", "", 4);
            let immutable = owner.open("file", ObjectVersion::Immutable, 4);
            let other = owner.open("other", "v1", 4);
            for file in [&tagged, &immutable, &other] {
                assert_eq!(block_on(file.read(0..4, None)).unwrap(), "data");
                assert_eq!(file.try_read_memory(0..4).unwrap(), "data");
            }

            // Stop a reconnect at the handshake or a live session before its barrier reply.
            let hold = if replace_owner {
                transport.hold_handshakes();
                None
            } else {
                let local = owner.inner.local_cache().unwrap();
                Some(local.hold_unlogged_retirements())
            };
            {
                let mut invalidate = std::pin::pin!(async {
                    if all {
                        client.invalidate_all().await;
                    } else {
                        client.invalidate("file").await;
                    }
                });
                let mut cx = Context::from_waker(Waker::noop());
                assert!(invalidate.as_mut().poll(&mut cx).is_pending());
            }
            assert_eq!(store.unconfirmed_retirements(), if all { 1 } else { 2 });
            drop(hold);
            if replace_owner {
                transport.release_handshakes();
            }
            for file in [&tagged, &immutable] {
                assert_eq!(
                    block_on(client.known_size(file.path(), file.object_version())),
                    None
                );
                assert_eq!(store.unconfirmed_retirements(), 0);
                assert_eq!(
                    block_on(owner.known_size(file.path(), file.object_version())),
                    None
                );
                assert!(file.try_read_memory(0..4).is_none());
            }
            assert_eq!(other.try_read_memory(0..4).is_none(), all);
            assert_eq!(owner.stats().evicted_blocks(), 0);
            for file in [&tagged, &immutable] {
                assert_eq!(block_on(file.read(0..4, None)).unwrap(), "data");
            }
            assert_eq!(owner.stats().remote_gets(), 5);
        });
    }
}

#[cfg(not(feature = "shuttle"))]
#[test]
fn invalidation_after_shutdown_retires_log_only_versions() {
    block_on(async {
        for all in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let source = TestStorage::bytes(Bytes::from_static(b"data"));
            let build = |limit| {
                source
                    .disk_builder(&dir)
                    .with_direct_io(false)
                    .with_max_tracked_paths(limit)
                    .with_placement_policy(|sizes| FixedPlacementPolicy::new(sizes, Admit::Disk))
                    .build()
                    .unwrap()
            };
            let versions = [ObjectVersion::Immutable, "".into()];
            {
                let cache = build(1);
                for version in &versions {
                    let file = cache.open("file", version.clone(), 4);
                    assert_eq!(file.read(0..4, None).await.unwrap(), "data");
                    cache.inner.local_cache().unwrap().wait_for_disk_writes();
                }
                // Displace both keys from the path table before shutdown.
                cache.admit_committed("other", "v1", []).await;
                cache.shutdown().await.unwrap();
                assert!(cache.stats().persistence_healthy());
                for version in &versions {
                    assert_eq!(cache.known_size("file", version).await, None);
                }
                if all {
                    cache.invalidate_all().await;
                } else {
                    cache.invalidate("file").await;
                }
                assert!(cache.stats().disk_healthy());
                assert!(!cache.stats().persistence_healthy());
                assert!(cache.shutdown().await.is_err());
            }
            let reopened = build(4);
            for version in versions {
                assert_eq!(reopened.known_size("file", &version).await, None);
                let file = reopened.open("file", version, 4);
                assert_eq!(file.read(0..4, None).await.unwrap(), "data");
            }
            assert_eq!(reopened.stats().remote_gets(), 2);
        }
    });
}
