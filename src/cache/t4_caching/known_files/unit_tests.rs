#![expect(
    clippy::cast_possible_truncation,
    reason = "The test fixtures use bounded ranges and low bytes for data patterns."
)]
use std::time::Duration;

use async_trait::async_trait;
use object_store::CopyOptions;
use object_store::ListResult;
use object_store::MultipartUpload;
use object_store::ObjectStoreExt;
use object_store::PutMultipartOptions;
use object_store::PutOptions;
use object_store::PutPayload;
#[cfg(not(feature = "shuttle"))]
use pollster::block_on;
#[cfg(feature = "shuttle")]
use shuttle::future::block_on;

use super::*;
use crate::cache::storage::PathTable;
use crate::cache::t4_caching::T4Caching;
use crate::io::sync::thread;
use crate::io::test_schedule::TestSchedule;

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
    TestSchedule::once(|| {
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
    TestSchedule::once(|| {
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

    TestSchedule::once(|| {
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

    TestSchedule::once(|| {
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
    TestSchedule::once(|| {
        let known = Arc::new(KnownFiles::with_capacity(NonZeroUsize::new(8).unwrap()));
        let deletes = InFlightDeletes::new(&known);

        // An input error while an earlier valid delete is pending must not poison later clean
        // overflows once that pending delete completes.
        let pre = Path::from("pre");
        deletes.started(&pre);
        deletes.failed_input();
        deletes.finish_batch(&[Err(object_store::Error::NotFound {
            path: pre.to_string(),
            source: "forwarded input".into(),
        })]);
        assert_eq!(deletes.lock_state().pending, 1);
        assert!(deletes.lock_state().paths.contains_key(&pre));
        deletes.completed(&pre);
        assert!(!deletes.lock_state().had_input_error);
        deletes.started(&pre);
        deletes.failed_input();
        deletes.completed(&pre);
        assert!(deletes.lock_state().had_input_error);
        deletes.failed_outputs(1);
        assert!(!deletes.lock_state().had_input_error);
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
        known.remember_meta(&verified("keep"), &known.before(&keep));
        failing.failed_outputs(1);
        assert!(
            known.get(&keep).is_none(),
            "unresolved overflow still applies"
        );
        assert!(failing.lock_state().overflowed);
        failing.failed_outputs(burst - 2);
        assert!(!failing.lock_state().overflowed);
        known.remember_meta(&verified("keep"), &known.before(&keep));
        failing.started(&pre);
        failing.failed_outputs(1);
        drop(failing);
        assert!(
            known.get(&keep).is_some(),
            "the completed burst no longer applies"
        );
    });
}

#[test]
fn verification_of_a_listed_hint_retires_old_bytes() {
    TestSchedule::once(|| {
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
    TestSchedule::once(|| {
        for evict in [false, true] {
            let store = test_store();
            let known = KnownFiles::new(NonZeroUsize::MIN, Arc::downgrade(&store));
            let cache = store.local_cache().unwrap();
            let mut meta = verified("a");
            let path = &meta.location;
            let listed = known.remember_listed(meta.clone());
            assert!(!listed.is_live_verified());
            cache.admit_written_metadata(b"a", "v1", meta.size);
            drop(cache.try_read_memory(b"a", "v1", meta.size, 0..1, Some(&listed.version_hint)));
            let hint = listed.version_hint.get().unwrap();
            let before_refresh = known.before(path);
            let mut snapshots = vec![listed];
            for generation in 1..=3 {
                meta.last_modified =
                    (std::time::UNIX_EPOCH + Duration::from_secs(generation)).into();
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
    TestSchedule::once(|| {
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
        known.forget_all_paths();
        assert!(cleared.iter().all(|file| !file.is_live_verified()));
        let current = populate();
        assert!(cleared.iter().all(|file| !file.is_live_verified()));
        drop(known);
        assert!(current.iter().all(|file| !file.is_live_verified()));
    });
}

#[test]
fn cold_probe_before_admitted_write_cannot_install() {
    TestSchedule::once(|| {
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
            assert_eq!(
                store.local_cache().unwrap().known_size(b"write", None),
                Some(128)
            );
        }
    });
}

#[test]
fn cancelled_and_revoked_writes_release_both_tickets() {
    use futures_util::FutureExt;

    TestSchedule::once(|| {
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
        let oversized = "x".repeat(PathTable::MAX_ETAG_LEN + 1);
        let all = Some(PathRetirement::All);
        assert!(reserve().resolve(Some(&oversized), all).is_none());
        assert_released();
        drop(reserve());
        assert_released();

        // A weak tag cannot identify the bytes of a committed write.
        let origin = object_store::memory::InMemory::new();
        let weak = PutResult {
            e_tag: Some(r#"W/"v1""#.into()),
            version: None,
            extensions: Default::default(),
        };
        let result = reserve()
            .complete(Ok(weak.clone()), None, &origin, Extensions::default())
            .now_or_never();
        assert_eq!(result.unwrap().unwrap(), weak);
        assert_eq!(cache.known_size(b"write", None), None);
        assert_released();

        // A failed conditional update retires only the rejected tag.
        for (tag, expected) in [("v1", None), ("v2", Some(16))] {
            let update = reserve();
            cache.admit_written_metadata(b"write", tag, 16);
            let failure = object_store::Error::Precondition {
                path: path.to_string(),
                source: "wrong tag".into(),
            };
            let result = update
                .complete(Err(failure), Some("v1"), &origin, Extensions::default())
                .now_or_never();
            assert!(matches!(
                result,
                Some(Err(object_store::Error::Precondition { .. }))
            ));
            assert_eq!(cache.known_size(b"write", None), expected);
            assert_released();
        }

        let mut first = reserve();
        let mut second = reserve();
        // Independent probes detect a missing clear in either ticket table.
        let local = writes.lock().begin(b"local");
        let owner = cache.begin_write_admission(b"owner");
        known.forget_all_paths();
        assert!(!writes.lock().complete(b"local", local));
        assert!(
            cache
                .begin_admit_written(b"owner", "stale", 128, owner)
                .is_none()
        );
        assert!(second.resolve(Some("second"), all).is_none());
        assert!(first.resolve(Some("first"), all).is_none());
        assert_released();
        assert_eq!(cache.known_size(b"write", None), None);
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

    TestSchedule::once(|| {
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

#[test]
fn strong_etags_agree_for_pins_and_if_match_lists() {
    for tag in [
        r#""a,b""#,
        r#""""#,
        "bare",
        r#""é""#,
        r#""never written""#,
        "\"a\tb\"",
    ] {
        assert_eq!(KnownFiles::single_etag(Some(tag)), Some(tag));
        assert!(EntityTag::matches(
            &format!("W/\"old\", {tag}, other"),
            Some(tag)
        ));
    }
    for tag in [
        "",
        "*",
        "a,b",
        "a b",
        "a\tb",
        "a\x7fb",
        "a\"b",
        "\"a\"b\"",
        "W/\"x\"",
        r#""a", "b""#,
        " \"x\"",
        "\"bad\x01tag\"",
        "\"bad\x7ftag\"",
        "\"bad\ntag\"",
    ] {
        assert_eq!(KnownFiles::single_etag(Some(tag)), None);
        assert!(!EntityTag::matches(&format!("other, {tag}"), Some(tag)));
    }
    assert!(!EntityTag::matches(r#""a,b", "c""#, Some("b")));
}

#[test]
fn a_failed_if_match_with_quoted_whitespace_preserves_a_different_verified_tag() {
    TestSchedule::once(|| {
        let known = KnownFiles::with_capacity(NonZeroUsize::MIN);
        let meta = verified("current");
        let path = &meta.location;
        let live = known.remember_meta(&meta, &known.before(path));
        for tag in [r#""never written""#, "\"never\twritten\""] {
            let options = GetOptions::new().with_if_match(Some(tag));
            let error = options.check_preconditions(&meta).unwrap_err();
            assert!(matches!(error, object_store::Error::Precondition { .. }));
            let before = live.live_observation();
            assert!(known.forget_on_error(path, &options, &error));
            assert!(Arc::ptr_eq(&known.get(path).unwrap(), &live));
            assert!(live.live_observation() > before);
        }
    });
}

#[test]
fn only_new_observations_cancel_admission() {
    TestSchedule::once(|| {
        let store = test_store();
        let known = KnownFiles::new(NonZeroUsize::MIN, Arc::downgrade(&store));
        let mut meta = verified("admission");
        meta.version = Some("1".into());
        let path = &meta.location;
        let stale = known.before(path);
        known.forget_path(path);
        let attrs = Attributes::default();
        let live = known.remember(path, &meta, Some(&attrs), &known.before(path));
        let mut write = known.reserve_write(path, staged(path));
        let mut changed = meta.clone();
        changed.e_tag = Some("new".into());
        known.remember_meta(&changed, &stale);
        known.remember(path, &meta, Some(&attrs), &known.before(path));
        let mut omitted = meta.clone();
        omitted.last_modified += Duration::from_millis(750);
        known.remember_list_result(&omitted, &known.before_listing());
        assert!(Arc::ptr_eq(&known.get(path).unwrap(), &live));
        omitted.e_tag = None;
        known.remember_list_result(&omitted, &known.before_listing());
        assert!(Arc::ptr_eq(&known.get(path).unwrap(), &live));
        assert!(
            write
                .resolve(Some("write"), Some(PathRetirement::All))
                .is_some()
        );

        let mut different_version = omitted.clone();
        different_version.version = Some("2".into());
        omitted.size += 1;
        for different in [different_version, omitted, changed] {
            let live = known.remember_meta(&meta, &known.before(path));
            let mut write = known.reserve_write(path, staged(path));
            known.remember_list_result(&different, &known.before_listing());
            assert!(!live.is_live_verified());
            assert_eq!(known.get(path).unwrap().meta(), &different);
            assert!(
                write
                    .resolve(Some("late"), Some(PathRetirement::All))
                    .is_none()
            );
        }
    });
}

#[test]
fn not_found_retires_one_occurrence_and_preserves_other_in_flight_paths() {
    TestSchedule::once(|| {
        let known = Arc::new(KnownFiles::with_capacity(NonZeroUsize::new(2).unwrap()));
        let deletes = InFlightDeletes::new(&known);
        let [a, b] = ["a", "b"].map(verified);
        for meta in [&a, &a, &b] {
            deletes.started(&meta.location);
            known.remember_meta(meta, &known.before(&meta.location));
        }
        deletes.finish_batch(&[Err(object_store::Error::NotFound {
            path: a.location.to_string(),
            source: "missing".into(),
        })]);
        assert!(known.get(&a.location).is_none());
        assert!(known.get(&b.location).is_some());
        known.remember_meta(&a, &known.before(&a.location));
        drop(deletes);
        assert!(known.get(&a.location).is_none());
        assert!(known.get(&b.location).is_none());
    });
}

#[test]
fn continuous_delete_errors_do_not_accumulate_old_paths() {
    TestSchedule::once(|| {
        let known = Arc::new(KnownFiles::with_capacity(NonZeroUsize::new(2).unwrap()));
        let hot = verified("hot");
        known.remember_meta(&hot, &known.before(&hot.location));
        let deletes = InFlightDeletes::new(&known);
        let path = |i: usize| Path::from(format!("missing/{i}"));
        for i in 0..10 {
            deletes.started(&path(i));
        }
        for i in 0..=InFlightDeletes::MAX_IN_FLIGHT {
            deletes.finish_batch(&[Err(object_store::Error::NotFound {
                path: path(i).to_string(),
                source: "missing".into(),
            })]);
            assert_eq!(deletes.lock_state().paths.len(), 9);
            deletes.started(&path(i + 10));
        }
        drop(deletes);
        assert!(known.get(&hot.location).is_some());
    });
}

#[test]
fn a_late_delete_error_or_drop_forgets_a_refill_after_an_earlier_error() {
    use std::future::poll_fn;

    use futures_util::FutureExt;
    use futures_util::task::AtomicWaker;

    // Each gate releases one buffered future.
    #[derive(Default)]
    struct Gate {
        open: AtomicBool,
        waiter: AtomicWaker,
    }

    impl Gate {
        async fn wait(&self) {
            poll_fn(|cx| {
                self.waiter.register(cx.waker());
                if self.open.load(Ordering::Acquire) {
                    Poll::Ready(())
                } else {
                    Poll::Pending
                }
            })
            .await
        }

        fn open(&self) {
            self.open.store(true, Ordering::Release);
            self.waiter.wake();
        }
    }

    TestSchedule::once(|| {
        for (forward_error, drop_early) in
            [(false, false), (false, true), (true, false), (true, true)]
        {
            let known = Arc::new(KnownFiles::with_capacity(NonZeroUsize::MIN));
            let second = verified("b");
            let path = &second.location;
            let mut inputs = vec![Ok(Path::from("a"))];
            if forward_error {
                inputs.push(Err(object_store::Error::NotFound {
                    path: path.to_string(),
                    source: "input failed".into(),
                }));
            }
            inputs.push(Ok(path.clone()));
            let inputs = stream::iter(inputs).boxed();
            let forwarded = Arc::new(Gate::default());
            let gate = Arc::new(Gate::default());
            let mut output = InFlightDeletes::wrap_stream(&known, inputs, |paths| {
                let gate = Arc::clone(&gate);
                let forwarded = Arc::clone(&forwarded);
                paths
                    .map(move |item| {
                        let gate = Arc::clone(&gate);
                        let forwarded = Arc::clone(&forwarded);
                        async move {
                            match item {
                                Err(error) => {
                                    forwarded.wait().await;
                                    return Err(error);
                                }
                                Ok(path) if path.as_ref() == "b" => gate.wait().await,
                                Ok(_) => {}
                            }
                            Err(object_store::Error::Generic {
                                store: "test",
                                source: "delete failed".into(),
                            })
                        }
                    })
                    .buffered(10)
                    .boxed()
            });
            known.remember_meta(&second, &known.before(path));
            assert!(matches!(
                output.next().now_or_never(),
                Some(Some(Err(object_store::Error::Generic { .. })))
            ));
            assert!(known.get(path).is_none());
            if forward_error {
                // A fails in a separate batch before the input error for B reaches the caller.
                forwarded.open();
                assert!(matches!(
                    output.next().now_or_never(),
                    Some(Some(Err(object_store::Error::NotFound { .. })))
                ));
            }
            known.remember_meta(&second, &known.before(path));
            assert!(known.get(path).is_some());
            if drop_early {
                drop(output);
            } else {
                gate.open();
                assert!(output.next().now_or_never().unwrap().unwrap().is_err());
            }
            assert!(known.get(path).is_none());
        }
    });
}

/// A single object with content-based tags on PUT, HEAD and GET. LIST omits the tag.
#[derive(Debug)]
struct ListingStore {
    current: Mutex<Option<(ObjectMeta, Bytes)>>,
    overwrite_delay: Duration,
    heads: Mutex<Vec<Option<String>>>,
}

impl ListingStore {
    fn new(overwrite_delay: Duration) -> Self {
        Self {
            current: Mutex::new(None),
            overwrite_delay,
            heads: Mutex::default(),
        }
    }

    fn take_heads(&self) -> Vec<Option<String>> {
        std::mem::take(&mut *self.heads.lock().unwrap())
    }

    fn object(&self) -> (ObjectMeta, Bytes) {
        self.current.lock().unwrap().clone().unwrap()
    }
}

impl fmt::Display for ListingStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("untagged LIST")
    }
}

#[async_trait]
impl ObjectStore for ListingStore {
    async fn put_opts(
        &self,
        path: &Path,
        payload: PutPayload,
        _: PutOptions,
    ) -> object_store::Result<PutResult> {
        let bytes = Bytes::from(payload);
        let (tag, elapsed) = match bytes.as_ref() {
            [1, ..] => ("\"md5-a\"", Duration::ZERO),
            [2, ..] => ("\"md5-b\"", self.overwrite_delay),
            _ => unreachable!(),
        };
        let meta = ObjectMeta {
            location: path.clone(),
            last_modified: (std::time::UNIX_EPOCH + elapsed).into(),
            size: bytes.len() as u64,
            e_tag: Some(tag.into()),
            version: None,
        };
        *self.current.lock().unwrap() = Some((meta, bytes));
        Ok(PutResult {
            e_tag: Some(tag.into()),
            version: None,
            extensions: Extensions::default(),
        })
    }

    async fn get_opts(&self, path: &Path, opts: GetOptions) -> object_store::Result<GetResult> {
        let (meta, bytes) = self.object();
        assert_eq!(path, &meta.location);
        opts.check_preconditions(&meta)?;
        if opts.head {
            self.heads.lock().unwrap().push(meta.e_tag.clone());
        }
        let range = 0..meta.size;
        if let Some(request) = opts.range {
            assert!(request.as_range(meta.size).is_ok_and(|span| span == range));
        }
        Ok(GetResult {
            payload: GetResultPayload::Stream(stream::once(async move { Ok(bytes) }).boxed()),
            meta,
            range,
            attributes: Attributes::default(),
            extensions: Extensions::default(),
        })
    }

    fn list(&self, _: Option<&Path>) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        let (mut meta, _) = self.object();
        meta.e_tag = None;
        stream::once(async move { Ok(meta) }).boxed()
    }

    async fn put_multipart_opts(
        &self,
        _: &Path,
        _: PutMultipartOptions,
    ) -> object_store::Result<Box<dyn MultipartUpload>> {
        unreachable!()
    }

    fn delete_stream(
        &self,
        _: BoxStream<'static, object_store::Result<Path>>,
    ) -> BoxStream<'static, object_store::Result<Path>> {
        unreachable!()
    }

    async fn list_with_delimiter(&self, _: Option<&Path>) -> object_store::Result<ListResult> {
        unreachable!()
    }

    async fn copy_opts(&self, _: &Path, _: &Path, _: CopyOptions) -> object_store::Result<()> {
        unreachable!()
    }
}

#[test]
fn a_later_untagged_list_refreshes_head_and_get_after_a_same_size_overwrite() {
    TestSchedule::once(|| {
        block_on(async {
            let delay = Duration::from_secs(5);
            let origin = Arc::new(ListingStore::new(delay));
            let store = T4Caching::builder(Arc::clone(&origin) as Arc<dyn ObjectStore>)
                .with_memory_capacity(4 << 20)
                .build()
                .unwrap();
            let path = Path::from("overwrite");
            let old = Bytes::from(vec![1; 128]);
            let new = Bytes::from(vec![2; 128]);
            origin.put(&path, old.clone().into()).await.unwrap();
            let first = store.get(&path).await.unwrap();
            let start = first.meta.last_modified;
            assert_eq!(first.meta.e_tag.as_deref(), Some("\"md5-a\""));
            assert_eq!(first.bytes().await.unwrap(), old);

            let put = origin.put(&path, new.clone().into()).await.unwrap();
            let mut listed = store.list(None).next().await.unwrap().unwrap();
            assert_eq!(listed.e_tag, None);
            assert_eq!(listed.last_modified, start + delay);
            listed.e_tag = put.e_tag;
            assert_eq!(store.head(&path).await.unwrap(), listed);
            let answer = store.get(&path).await.unwrap();
            assert_eq!(answer.meta, listed);
            assert_eq!(answer.bytes().await.unwrap(), new);
        });
    });
}

#[test]
fn tagged_lists_distinguish_two_precise_timestamps() {
    TestSchedule::once(|| {
        let known = KnownFiles::with_capacity(NonZeroUsize::MIN);
        let whole = verified("tagged");
        let path = &whole.location;
        let mut listed = whole.clone();
        listed.last_modified += Duration::from_millis(250);
        let first = known.remember_list_result(&listed, &known.before_listing());
        assert!(first.covers(&whole, None));
        assert!(!first.covers(&whole, Some(&Attributes::default())));
        listed.last_modified += Duration::from_millis(500);
        known.remember_list_result(&listed, &known.before_listing());
        assert_eq!(known.get(path).unwrap().meta(), &listed);

        let attrs = Attributes::default();
        let live = known.remember(path, &whole, Some(&attrs), &known.before(path));
        assert!(live.covers(&listed, None));
        listed.version = Some("one".into());
        assert!(!live.covers(&listed, None));
        known.remember_list_result(&listed, &known.before_listing());
        assert_eq!(known.get(path).unwrap().meta(), &listed);
        listed.version = None;
        listed.last_modified += Duration::from_secs(1);
        assert!(!live.covers(&listed, None));
    });
}

#[test]
fn an_untagged_list_preserves_verified_bytes_only_within_the_same_second() {
    TestSchedule::once(|| {
        let store = test_store();
        let known = KnownFiles::new(NonZeroUsize::MIN, Arc::downgrade(&store));
        let mut head = verified("clock");
        head.last_modified += Duration::from_secs(10 * 3600);
        let path = &head.location;
        let live = known.remember(
            path,
            &head,
            Some(&Attributes::default()),
            &known.before(path),
        );
        let cache = store.local_cache().unwrap();
        let bytes = Bytes::from(vec![1; head.size as usize]);
        block_on(cache.admit_written(b"clock", "v1", head.size, std::slice::from_ref(&bytes)));
        let cached = || cache.try_read_memory(b"clock", "v1", head.size, 0..head.size, None);

        let mut listed = head.clone();
        listed.e_tag = None;
        listed.last_modified += Duration::from_millis(750);
        assert!(live.covers(&listed, None));
        known.remember_list_result(&listed, &known.before_listing());
        assert!(Arc::ptr_eq(&known.get(path).unwrap(), &live));
        assert_eq!(cached(), Some(bytes));

        listed.last_modified = head.last_modified - Duration::from_millis(1);
        assert!(!live.covers(&listed, None));
        listed.last_modified = head.last_modified + Duration::from_secs(1);
        assert!(!live.covers(&listed, None));

        listed.last_modified = head.last_modified + Duration::from_secs(300);
        assert!(!live.covers(&listed, None));
        known.remember_list_result(&listed, &known.before_listing());
        assert!(!live.is_live_verified());
        assert_eq!(known.get(path).unwrap().meta(), &listed);
        assert_eq!(cached(), None);
    });
}

#[test]
fn an_untagged_list_requires_head_even_when_a_rewrite_reuses_the_tag() {
    TestSchedule::once(|| {
        let store = test_store();
        let known = KnownFiles::new(NonZeroUsize::MIN, Arc::downgrade(&store));
        let origin = ListingStore::new(Duration::from_millis(750));
        let path = Path::from("rewrite");
        let original = Bytes::from(vec![1; 128]);
        let tag = "\"md5-a\"";
        block_on(origin.put(&path, original.clone().into())).unwrap();
        let head = block_on(origin.head(&path)).unwrap();
        assert_eq!(origin.take_heads(), [Some(tag.into())]);

        let live = known.remember_meta(&head, &known.before(&path));
        let write = known.reserve_write(&path, staged(&path));
        let put = block_on(origin.put(&path, original.into())).unwrap();
        assert_eq!(put.e_tag.as_deref(), Some(tag));
        block_on(origin.put(&path, Bytes::from(vec![2; 128]).into())).unwrap();
        let listed = block_on(origin.list(None).next()).unwrap().unwrap();
        assert_eq!(listed.e_tag, None);
        known.remember_list_result(&listed, &known.before_listing());
        assert!(Arc::ptr_eq(&known.get(&path).unwrap(), &live));

        block_on(write.complete(Ok(put), None, &origin, Extensions::default())).unwrap();
        assert_eq!(origin.take_heads(), [Some("\"md5-b\"".into())]);
        let cache = store.local_cache().unwrap();
        assert_eq!(
            cache.try_read_memory(b"rewrite", tag, 128, 0..128, None),
            None
        );
    });
}

#[test]
fn a_tagged_duplicate_cannot_clear_an_untagged_list_fence() {
    TestSchedule::check(|| {
        let store = test_store();
        let known = Arc::new(KnownFiles::new(NonZeroUsize::MIN, Arc::downgrade(&store)));
        let tag = "\"md5-a\"";
        let head = ObjectMeta {
            e_tag: Some(tag.into()),
            size: 128,
            ..verified("rewrite")
        };
        let path = &head.location;
        for omit_tag in [false, true] {
            known.remember_meta(&head, &known.before(path));
            let write = known.reserve_write(path, staged(path));
            let reader = Arc::clone(&known);
            let duplicate = head.clone();
            let answer = thread::spawn(move || {
                reader.remember_list_result(&duplicate, &reader.before_listing());
            });
            let mut listed = head.clone();
            if omit_tag {
                listed.e_tag = None;
                listed.last_modified += Duration::from_millis(750);
            }
            known.remember_list_result(&listed, &known.before_listing());
            answer.join().unwrap();
            let size = write.recheck_size(&mut write.stripe.writes.lock(), tag);
            assert_eq!(size, omit_tag.then_some(128));
        }
    });
}

#[test]
fn an_untagged_list_after_an_external_revert_prevents_stale_admission() {
    use object_store::memory::InMemory;
    TestSchedule::once(|| {
        let store = test_store();
        let known = KnownFiles::new(NonZeroUsize::MIN, Arc::downgrade(&store));
        let origin = InMemory::new();
        let path = Path::from("revert");
        let old = Bytes::from(vec![2; 16]);
        block_on(origin.put(&path, old.clone().into())).unwrap();
        let mut initial = block_on(origin.head(&path)).unwrap();
        initial.last_modified = std::time::UNIX_EPOCH.into();
        let live = known.remember_meta(&initial, &known.before(&path));
        let write = known.reserve_write(&path, staged(&path));
        let committed = block_on(origin.put(&path, Bytes::from(vec![1; 128]).into())).unwrap();
        let tag = committed.e_tag.clone().unwrap();
        block_on(origin.put(&path, old.into())).unwrap();
        let mut listed = block_on(origin.head(&path)).unwrap();
        listed.e_tag = None;
        listed.last_modified = initial.last_modified + Duration::from_millis(750);
        known.remember_list_result(&listed, &known.before_listing());
        assert!(live.is_live_verified());
        block_on(write.complete(Ok(committed), None, &origin, Extensions::default())).unwrap();
        let cache = store.local_cache().unwrap();
        assert!(
            cache
                .try_read_memory(b"revert", &tag, 128, 0..128, None)
                .is_none()
        );
    });
}

#[test]
fn a_duplicate_races_the_write_decision_and_ticket_close() {
    TestSchedule::check(|| {
        let store = test_store();
        let known = Arc::new(KnownFiles::new(NonZeroUsize::MIN, Arc::downgrade(&store)));
        let mut old = verified("race");
        old.size = 128;
        let path = &old.location;
        let all = Some(PathRetirement::All);
        for tag in ["v1", "v2"] {
            known.remember_meta(&old, &known.before(path));
            let mut write = known.reserve_write(path, staged(path));
            let before = known.before(path);
            let reader = Arc::clone(&known);
            let duplicate = old.clone();
            let observer = thread::spawn(move || reader.remember_meta(&duplicate, &before));
            let decision = write.try_resolve(Some(tag), all);
            observer.join().unwrap();

            // Only a duplicate before the decision can require HEAD. A later
            // answer cannot slip between the decision and ticket close.
            let fill = match decision {
                Ok(fill) => fill,
                Err(expected) => {
                    assert_eq!(expected, ("v2", 128));
                    assert_eq!(tag, "v2");
                    write.resolve(Some(tag), all)
                }
            };
            assert_eq!(fill.unwrap().version.size(), 128);
            assert!(known.get(path).is_none());
            assert!(write.stripe.writes.no_active_admissions());
        }
    });
}

#[test]
fn a_fenced_answer_after_the_recheck_decision_prevents_admission() {
    TestSchedule::once(|| {
        for recheck in [false, true] {
            let store = test_store();
            let known = KnownFiles::new(NonZeroUsize::MIN, Arc::downgrade(&store));
            let old = verified("late");
            let path = &old.location;
            let before = known.before(path);
            known.remember_meta(&old, &before);
            let mut write = known.reserve_write(path, staged(path));
            if recheck {
                known.remember_meta(&old, &known.before(path));
            }
            let size = write.recheck_size(&mut write.stripe.writes.lock(), "v2");
            assert_eq!(size, recheck.then_some(128));

            // The answer can arrive after HEAD samples v2 but before the writer closes its ticket.
            known.remember_meta(&old, &before);
            assert!(
                write
                    .resolve(Some("v2"), Some(PathRetirement::All))
                    .is_none()
            );
        }
    });
}

#[test]
fn a_cold_head_observes_the_eviction_that_removed_its_slot() {
    TestSchedule::check(|| {
        let known = Arc::new(KnownFiles::with_capacity(NonZeroUsize::MIN));
        let meta = verified("first");
        let path = &meta.location;
        known.remember_meta(&meta, &known.before(path));
        let observed = known.metas.observation_of(KnownFiles::key(path)).unwrap();
        let writer = Arc::clone(&known);
        let evict = thread::spawn(move || {
            for name in ["second", "third"] {
                let next = verified(name);
                writer.remember_meta(&next, &writer.before(&next.location));
            }
        });
        let (before, generation) = known.before_head(path);
        if generation.slot.is_none() {
            assert!(generation.evicted >= observed);
            assert!(generation.evicted <= before.observation);
        }
        evict.join().unwrap();
        let (_, after) = known.before_head(path);
        assert_eq!(after.slot, None);
        assert!(after.evicted > observed);
    });
}
