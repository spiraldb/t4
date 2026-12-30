use super::unit_tests::verified;
use super::*;
use crate::io::test_schedule::TestSchedule;

#[test]
fn active_admissions_only_serialize_hits_on_their_stripe() {
    TestSchedule::once(|| {
        let store = unit_tests::test_store();
        let known = KnownFiles::new(NonZeroUsize::new(4).unwrap(), Arc::downgrade(&store));
        let a = Path::from("a");
        let stripe = |path: &Path| known.stripe_for(KnownFiles::key(path));
        let collision = (0..)
            .map(|i| verified(&format!("other/{i}")))
            .find(|m| std::ptr::eq(stripe(&a), stripe(&m.location)))
            .unwrap();
        let b = verified("b");
        let b_gate = &stripe(&b.location).writes;
        let a_gate = &stripe(&a).writes;
        let hint = verified("a");
        let listed_a = known.remember_listed(hint.clone());
        let pending = known.reserve_write(&a, unit_tests::staged(&a));
        {
            let _held = a_gate.lock();
            assert!(Arc::ptr_eq(&listed_a, &known.remember_listed(hint)));
        }
        assert!(!a_gate.no_active_admissions());
        assert!(b_gate.no_active_admissions());
        let listed = known.remember_listed(b.clone());
        {
            // Shuttle reports a deadlock if a warm hit takes this lock.
            let _held = b_gate.lock();
            assert!(Arc::ptr_eq(&listed, &known.remember_listed(b.clone())));
        }
        let before = known.before(&b.location);
        let file = known.remember_meta(&b, &before);
        {
            let _held = b_gate.lock();
            assert!(Arc::ptr_eq(&file, &known.remember_meta(&b, &before)));
            assert!(Arc::ptr_eq(&file, &known.remember_listed(b)));
        }
        let path = &collision.location;
        known.remember_meta(&collision, &known.before(path));
        let key = KnownFiles::key(path);
        let ticket = a_gate.lock().begin(key);
        known.remember_meta(&collision, &known.before(path));
        assert!(!a_gate.lock().complete(key, ticket));
        drop(pending);
        assert!(a_gate.no_active_admissions());
    });
}

#[test]
fn compatible_error_racing_fifo_eviction_keeps_the_fence() {
    TestSchedule::iterations(2_000, || {
        let files = Arc::new(KnownFiles::with_capacity(NonZeroUsize::MIN));
        let a = verified("a");
        let path = &a.location;
        let retained = files.remember_meta(&a, &files.before(path));
        let listing = files.before_listing();
        assert_ne!(KnownFiles::stripe(b"a"), KnownFiles::stripe(b"b"));
        let writer = Arc::clone(&files);
        let eviction = shuttle::thread::spawn(move || {
            let b = verified("b");
            writer.remember_meta(&b, &writer.before(&b.location));
        });
        let condition = GetOptions::new().with_if_match(Some("x"));
        let error = object_store::Error::Precondition {
            path: path.to_string(),
            source: "wrong tag".into(),
        };
        assert!(files.forget_on_error(path, &condition, &error));
        eviction.join().unwrap();
        assert!(!retained.is_live_verified());

        let mut contradicted_x = a;
        contradicted_x.e_tag = Some("x".into());
        assert!(
            !files
                .remember_list_result(&contradicted_x, &listing)
                .is_live_verified()
        );
    });
}

#[test]
fn compatible_refresh_and_fifo_eviction_agree_on_the_live_observation() {
    TestSchedule::check(|| {
        let files = Arc::new(KnownFiles::with_capacity(NonZeroUsize::MIN));
        let mut a = verified("a");
        let path = &a.location;
        let original = files.remember_meta(&a, &files.before(path));
        let before = files.before(path);
        let writer = Arc::clone(&files);
        let eviction = shuttle::thread::spawn(move || {
            let b = verified("b");
            writer.remember_meta(&b, &writer.before(&b.location));
        });
        a.version = Some("same bytes".into());
        let refreshed = files.remember_meta(&a, &before);
        eviction.join().unwrap();

        let live = files
            .metas
            .observation_of(KnownFiles::key(path))
            .unwrap_or(0);
        assert_eq!(original.live_observation(), live);
        assert_eq!(refreshed.live_observation(), live);
    });
}

#[test]
fn striped_fifo_eviction_never_revives_a_cold_probe() {
    TestSchedule::iterations(64, || {
        let files = Arc::new(KnownFiles::with_capacity(NonZeroUsize::MIN));
        let stale = verified("a");
        let path = &stale.location;
        let cold = files.before(path);
        let mut fresh = stale.clone();
        fresh.e_tag = Some("v2".into());
        let installed = files.remember_meta(&fresh, &cold);
        assert!(installed.is_live_verified());
        let other = verified("b");
        assert_ne!(KnownFiles::stripe(b"a"), KnownFiles::stripe(b"b"));
        let reader = Arc::clone(&files);
        let answer = stale.clone();
        let job = shuttle::thread::spawn(move || {
            assert!(!reader.remember_meta(&answer, &cold).is_live_verified());
        });
        files.remember_meta(&other, &files.before(&other.location));
        job.join().unwrap();
        assert!(!installed.is_live_verified());
        assert!(files.get(path).is_none());
        assert!(files.get(&other.location).is_some());
    });
}

#[test]
fn listed_if_match_read_concurrent_with_forget_write_never_deadlocks() {
    TestSchedule::dfs(|| {
        let files = Arc::new(KnownFiles::with_capacity(NonZeroUsize::MIN));
        for path in ["a", "b", "a"] {
            files.remember_listed(verified(path));
        }
        let reader = Arc::clone(&files);
        let job = shuttle::thread::spawn(move || {
            let _ = reader.get_if_match(&Path::from("a"), "v1");
        });
        files.forget_path(&Path::from("a"));
        job.join().unwrap();
    });
}

#[test]
fn duplicate_verified_remember_never_skips_ticket_revocation_during_admission_close() {
    TestSchedule::dfs(|| {
        let store = super::unit_tests::test_store();
        let known = Arc::new(KnownFiles::new(
            NonZeroUsize::new(4).unwrap(),
            Arc::downgrade(&store),
        ));
        let meta = verified("mc29-dfs");
        let path = meta.location.clone();
        let v1 = known.remember_meta(&meta, &known.before(&path));
        let mut guard = known.reserve_write(&path, super::unit_tests::staged(&path));
        let reader_known = Arc::clone(&known);
        let reader_v1 = Arc::clone(&v1);
        let reader_path = path.clone();
        let reader = shuttle::thread::spawn(move || {
            if reader_known
                .stripe_for(KnownFiles::key(&reader_path))
                .writes
                .no_active_admissions()
            {
                assert!(
                    !reader_v1.is_live_verified(),
                    "zero admissions must imply retirement of v1"
                );
            }
            let before = reader_known.before(&reader_path);
            reader_known.remember_meta(reader_v1.meta(), &before);
        });

        let admitted = guard.resolve(Some("v2"), Some(PathRetirement::All));
        reader.join().unwrap();
        // A later reader must retire v2. An earlier reader must revoke its tickets.
        if known.get(&path).is_some() {
            assert!(
                admitted.is_none()
                    || store
                        .local_cache()
                        .unwrap()
                        .known_size(path.as_ref().as_bytes())
                        != Some(128),
                "Verified(v1) in KnownFiles must never coexist with unretired v2 in PathTable"
            );
        }
    });
}
