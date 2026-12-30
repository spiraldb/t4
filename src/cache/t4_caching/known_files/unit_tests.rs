use super::*;

pub(super) fn verified(path: &str) -> ObjectMeta {
    ObjectMeta {
        location: Path::from(path),
        size: 16,
        e_tag: Some("v1".to_owned()),
        last_modified: std::time::UNIX_EPOCH.into(),
        version: None,
    }
}

pub(super) fn test_store() -> Arc<CacheStore> {
    use std::num::NonZeroU32;

    use crate::cache::cache_stores::InProcessCacheStore;
    use crate::cache::cache_stores::TierSettings;
    use crate::io::file_system::FileSystem;

    let mut tiers = TierSettings::for_test(
        FileSystem::default(),
        NonZeroU32::new(2).unwrap(),
        Vec::new(),
        None,
        NonZeroU32::MIN,
        false,
        None,
    );
    Arc::new(CacheStore::InProcess(
        InProcessCacheStore::open(&mut tiers).unwrap(),
    ))
}

pub(super) fn staged(path: &Path) -> Option<StagedWrite> {
    use super::super::write_staging::WriteStagingBudget;
    let budget = WriteStagingBudget::new(128);
    budget.stage_payload(KnownFiles::key(path), &Bytes::from(vec![1; 128]).into())
}

#[test]
fn cold_probe_can_replace_a_caller_hint_without_a_store_contradiction() {
    crate::io::test_schedule::TestSchedule::once(|| {
        let known = KnownFiles::with_capacity(NonZeroUsize::MIN);
        let answer = verified("cold");
        let path = &answer.location;
        let before = known.before(path);
        let mut hint = answer.clone();
        hint.e_tag = Some("caller".into());
        known.remember_listed(hint);
        known.remember_meta(&answer, &before);
        assert_eq!(known.get(path).unwrap().meta, answer);
    });
}

#[test]
fn input_errors_repeat_invalidation_only_after_new_work_or_an_observation() {
    crate::io::test_schedule::TestSchedule::once(|| {
        let known = Arc::new(KnownFiles::with_capacity(NonZeroUsize::MIN));
        let deletes = InFlightDeletes::new(&known);
        let meta = verified("pending");
        let path = &meta.location;
        let epoch = || known.before(path).epoch;
        deletes.started(path);
        deletes.failed_input();
        let first = epoch();
        for _ in 0..64 {
            deletes.failed_input();
        }
        assert_eq!(epoch(), first);
        known.remember_meta(&meta, &known.before(path));
        deletes.failed_input();
        assert!(known.get(path).is_none());
        assert_eq!(epoch(), first + 1);
        deletes.started(path);
        deletes.failed_input();
        assert_eq!(epoch(), first + 3);
        drop(deletes);
        assert_eq!(epoch(), first + 4);
    });
}

#[test]
fn ready_delete_errors_retire_each_pending_path_once_per_batch() {
    use futures_util::FutureExt;
    use futures_util::stream;

    crate::io::test_schedule::TestSchedule::once(|| {
        let known = Arc::new(KnownFiles::with_capacity(NonZeroUsize::new(64).unwrap()));
        let metas: Vec<_> = (0..64).map(|i| verified(&format!("delete/{i}"))).collect();
        let inputs = metas
            .iter()
            .map(|m| Ok(m.location.clone()))
            .collect::<Vec<_>>();
        let mut results =
            InFlightDeletes::wrap_stream(&known, stream::iter(inputs).boxed(), |paths| {
                let paths = paths.collect::<Vec<_>>().now_or_never().unwrap();
                for meta in &metas {
                    known.remember_meta(meta, &known.before(&meta.location));
                }
                stream::iter(paths.into_iter().enumerate().map(|(i, path)| {
                    if i % 4 == 0 {
                        path
                    } else {
                        Err(object_store::Error::Generic {
                            store: "test",
                            source: "failed".into(),
                        })
                    }
                }))
                .boxed()
            });
        let before = known.before_listing();
        let mut expected = before.epochs;
        for meta in &metas {
            assert!(known.get(&meta.location).is_some());
            expected[KnownFiles::stripe(KnownFiles::key(&meta.location))] += 1;
        }
        for i in 0..metas.len() {
            let item = results.next().now_or_never().unwrap().unwrap();
            assert_eq!(item.is_ok(), i % 4 == 0);
        }
        assert!(metas.iter().all(|meta| known.get(&meta.location).is_none()));
        assert_eq!(known.before_listing().epochs, expected);
    });
}

#[test]
fn observed_stream_counts_the_error_until_sync_finishes() {
    use futures_util::FutureExt;
    use futures_util::stream;

    crate::io::test_schedule::TestSchedule::once(|| {
        let known = KnownFiles::with_capacity(NonZeroUsize::MIN);
        let file = known.remember_listed(verified("stream"));
        let mut observed =
            known.observe_file_stream(&file, stream::iter([Ok(Bytes::new())]).boxed());
        assert_eq!(observed.size_hint(), (1, Some(1)));
        observed.syncing = Some(Box::pin(std::future::ready(object_store::Error::Generic {
            store: "test",
            source: "failed".into(),
        })));
        assert_eq!(observed.size_hint(), (2, Some(2)));
        assert!(observed.next().now_or_never().unwrap().unwrap().is_err());
        assert_eq!(observed.size_hint(), (1, Some(1)));
    });
}

#[test]
fn in_flight_deletes_bound_memory_and_clear_only_on_overflowed_error_or_drop() {
    crate::io::test_schedule::TestSchedule::once(|| {
        let known = Arc::new(KnownFiles::with_capacity(NonZeroUsize::new(8).unwrap()));
        let deletes = InFlightDeletes::new(&known);

        // An input error while an earlier valid delete is pending must not poison later clean
        // overflows once that pending delete completes.
        let pre = Path::from("pre");
        deletes.started(&pre);
        deletes.failed_input();
        deletes.failed_outputs(1);
        assert_eq!(deletes.lock_state().pending, 1);
        deletes.completed(&pre);
        deletes.started(&pre);
        deletes.failed_outputs(1);
        assert_eq!(deletes.lock_state().pending, 0);

        let keep = Path::from("keep");
        known.remember_meta(&verified("keep"), &known.before(&keep));
        let burst = InFlightDeletes::MAX_IN_FLIGHT + 8;
        for i in 0..burst {
            deletes.started(&Path::from(format!("ok/{i}")));
        }
        assert!(deletes.lock_state().paths.is_empty(), "bounded on overflow");
        for i in 0..burst {
            deletes.completed(&Path::from(format!("ok/{i}")));
        }
        drop(deletes);
        assert!(known.get(&keep).is_some(), "clean overflow keeps unrelated");

        let failing = InFlightDeletes::new(&known);
        for i in 0..burst {
            failing.started(&Path::from(format!("err/{i}")));
        }
        let stale_before = known.before(&keep);
        let stale_list = known.before_listing();
        failing.failed_outputs(1);
        let after_clear = known.before_listing();
        assert!(
            stale_list
                .epochs
                .iter()
                .zip(after_clear.epochs.iter())
                .all(|(old, new)| old < new)
        );
        assert!(known.get(&keep).is_none(), "overflowed error clears metas");
        known.remember_meta(&verified("keep"), &stale_before);
        assert!(
            known.get(&keep).is_none(),
            "cold HEAD started before overflowed error must not install stale entry"
        );
    });
}

#[test]
fn verification_of_a_listed_hint_retires_old_bytes() {
    #[cfg(not(feature = "shuttle"))]
    use pollster::block_on;
    #[cfg(feature = "shuttle")]
    use shuttle::future::block_on;

    crate::io::test_schedule::TestSchedule::once(|| {
        let store = test_store();
        let known = KnownFiles::new(NonZeroUsize::MIN, Arc::downgrade(&store));
        let cache = store.local_cache().unwrap();
        let mut meta = verified("a");
        let bytes = Bytes::from(vec![1; meta.size as usize]);
        block_on(cache.admit_written(b"a", "v1", meta.size, std::slice::from_ref(&bytes)));
        let old_bytes = || cache.try_read_memory(b"a", "v1", meta.size, 0..meta.size, None);

        meta.e_tag = Some("v2".into());
        known.remember_listed(meta.clone());
        assert_eq!(old_bytes(), Some(bytes));
        known.remember_meta(&meta, &known.before(&meta.location));
        assert_eq!(old_bytes(), None);
    });
}

#[test]
fn compatible_snapshots_share_one_observation_until_displacement() {
    crate::io::test_schedule::TestSchedule::once(|| {
        for evict in [false, true] {
            let store = test_store();
            let known = KnownFiles::new(NonZeroUsize::MIN, Arc::downgrade(&store));
            let cache = store.local_cache().unwrap();
            let mut meta = verified("a");
            let path = &meta.location;
            let listed = known.remember_listed(meta.clone());
            assert!(!listed.is_live_verified());
            cache.admit_written_metadata(b"a", "v1", meta.size);
            let _ = cache.try_read_memory(b"a", "v1", meta.size, 0..1, Some(&listed.version_hint));
            let hint = listed.version_hint.get().unwrap();
            let before_refresh = known.before(path);
            let mut snapshots = vec![listed];
            for generation in 1..=3 {
                meta.last_modified =
                    (std::time::UNIX_EPOCH + std::time::Duration::from_secs(generation)).into();
                snapshots.push(known.remember_list_result(&meta, &known.before_listing()));
                let obs = known.metas.observation_of(KnownFiles::key(path)).unwrap();
                for snapshot in &snapshots {
                    assert_eq!(snapshot.live_observation(), obs);
                    assert_eq!(snapshot.version_hint.get(), Some(hint));
                }
            }
            // The same bytes do not grant a late answer the current lease.
            let rejected = known.remember_meta(&verified("a"), &before_refresh);
            assert!(!rejected.is_live_verified());

            let error = object_store::Error::Precondition {
                path: path.to_string(),
                source: "wrong tag".into(),
            };
            let condition = GetOptions::new().with_if_match(Some("other"));
            let before = snapshots[0].live_observation();
            assert!(known.forget_on_error(path, &condition, &error));
            let bumped = known.metas.observation_of(KnownFiles::key(path)).unwrap();
            assert!(bumped > before);
            assert!(!rejected.is_live_verified());
            assert!(
                snapshots
                    .iter()
                    .all(|file| file.live_observation() == bumped)
            );

            let mut other = verified(if evict { "b" } else { "a" });
            other.e_tag = Some("v2".into());
            known.remember_list_result(&other, &known.before_listing());
            assert!(snapshots.iter().all(|file| !file.is_live_verified()));
            let reused = known.remember_list_result(&meta, &known.before_listing());
            assert!(reused.is_live_verified());
            assert_eq!(reused.version_hint.get(), None);
            assert!(snapshots.iter().all(|file| !file.is_live_verified()));
        }
    });
}

#[test]
fn clear_and_map_drop_revoke_all_retained_snapshots() {
    crate::io::test_schedule::TestSchedule::once(|| {
        let known = KnownFiles::with_capacity(NonZeroUsize::new(2).unwrap());
        let populate = || {
            let mut retained = Vec::new();
            for meta in [verified("a"), verified("b")] {
                retained.push(known.remember_listed(meta.clone()));
                known.remember_meta(&meta, &known.before(&meta.location));
                retained.push(known.get(&meta.location).unwrap());
            }
            assert!(retained.iter().all(|file| file.is_live_verified()));
            retained
        };
        let cleared = populate();
        known.forget_in_flight(true, []);
        assert!(cleared.iter().all(|file| !file.is_live_verified()));
        let current = populate();
        assert!(cleared.iter().all(|file| !file.is_live_verified()));
        drop(known);
        assert!(current.iter().all(|file| !file.is_live_verified()));
    });
}

#[test]
fn cold_probe_before_admitted_write_cannot_install() {
    crate::io::test_schedule::TestSchedule::once(|| {
        let store = test_store();
        let known = KnownFiles::new(NonZeroUsize::MIN, Arc::downgrade(&store));
        let stale_v1 = verified("write");
        let path = &stale_v1.location;
        let probes = [known.before(path), known.before_listing().for_path(path)];
        let mut reservation = known.reserve_write(path, staged(path));
        let fill = reservation
            .resolve(Some("v2"), Some(PathRetirement::All))
            .unwrap();
        assert_eq!(fill.version.size(), 128);

        for before in probes {
            known.remember_meta(&stale_v1, &before);
            assert!(known.get(path).is_none());
            assert_eq!(store.local_cache().unwrap().known_size(b"write"), Some(128));
        }
    });
}

#[test]
fn cancelled_and_revoked_writes_release_both_tickets() {
    use futures_util::FutureExt;

    crate::io::test_schedule::TestSchedule::once(|| {
        let store = test_store();
        let known = KnownFiles::new(NonZeroUsize::MIN, Arc::downgrade(&store));
        let path = Path::from("write");
        let writes = &known.stripe_for(KnownFiles::key(&path)).writes;
        let reserve = || known.reserve_write(&path, staged(&path));
        let cache = store.local_cache().unwrap();
        let assert_released = || {
            assert!(writes.no_active_admissions());
            assert_eq!(writes.lock().track_count(), 0);
            assert_eq!(cache.write_admission_tracks(), 0);
        };
        let oversized = "x".repeat(crate::cache::storage::PathTable::MAX_ETAG_LEN + 1);
        let all = Some(PathRetirement::All);
        assert!(reserve().resolve(Some(&oversized), all).is_none());
        assert_released();
        drop(reserve());
        assert_released();

        // A weak tag cannot identify the bytes of a committed write.
        let weak = PutResult {
            e_tag: Some(r#"W/"v1""#.into()),
            version: None,
            extensions: Default::default(),
        };
        let result = reserve().complete(Ok(weak.clone()), None).now_or_never();
        assert_eq!(result.unwrap().unwrap(), weak);
        assert_eq!(cache.known_size(b"write"), None);
        assert_released();

        // A failed conditional update retires only the rejected tag.
        for (tag, expected) in [("v1", None), ("v2", Some(16))] {
            let update = reserve();
            cache.admit_written_metadata(b"write", tag, 16);
            let failure = object_store::Error::Precondition {
                path: path.to_string(),
                source: "wrong tag".into(),
            };
            let result = update.complete(Err(failure), Some("v1")).now_or_never();
            assert!(matches!(
                result,
                Some(Err(object_store::Error::Precondition { .. }))
            ));
            assert_eq!(cache.known_size(b"write"), expected);
            assert_released();
        }

        let mut first = reserve();
        let mut second = reserve();
        // Independent probes detect a missing clear in either ticket table.
        let local = writes.lock().begin(b"local");
        let owner = cache.begin_write_admission(b"owner");
        known.forget_in_flight(true, []);
        assert!(!writes.lock().complete(b"local", local));
        assert!(
            cache
                .begin_admit_written(b"owner", "stale", 128, owner)
                .is_none()
        );
        assert!(second.resolve(Some("second"), all).is_none());
        assert!(first.resolve(Some("first"), all).is_none());
        assert_released();
        assert_eq!(cache.known_size(b"write"), None);
        let mut pending = reserve();
        store.forget_all_paths();
        assert!(pending.resolve(Some("revoked-by-owner"), all).is_none());
        assert_released();
        assert!(reserve().resolve(Some("fresh"), all).is_some());
        assert_released();
    });
}

#[test]
fn open_listed_retains_live_verified_across_get_opts_attributes_upgrade() {
    use futures_util::stream;
    use object_store::Attribute;
    use object_store::AttributeValue;
    use object_store::Extensions;

    crate::io::test_schedule::TestSchedule::once(|| {
        for listed_first in [false, true] {
            let known = KnownFiles::with_capacity(NonZeroUsize::MIN);
            let meta = verified("a");
            let path = &meta.location;
            let mut handles = Vec::new();
            if listed_first {
                let hint = known.remember_listed(meta.clone());
                assert!(!hint.is_live_verified());
                handles.push(hint);
            }
            known.remember_list_result(&meta, &known.before_listing());
            handles.push(known.remember_listed(meta.clone()));
            assert!(handles.iter().all(|h| h.is_live_verified()));

            // Another caller's `get_opts` / `HEAD` upgrades the entry with `Attributes`.
            let mut attributes = Attributes::new();
            attributes.insert(
                Attribute::ContentType,
                AttributeValue::from("application/octet-stream"),
            );
            let answer = GetResult {
                payload: GetResultPayload::Stream(Box::pin(stream::empty())),
                meta: meta.clone(),
                range: 0..meta.size,
                attributes: attributes.clone(),
                extensions: Extensions::default(),
            };
            known.remember_answer(path, &answer, &known.before(path));
            assert_eq!(known.get(path).unwrap().attributes(), Some(&attributes));
            assert!(handles.iter().all(|h| h.is_live_verified()));

            known.forget_path(path);
            assert!(handles.iter().all(|h| !h.is_live_verified()));
        }
    });
}
