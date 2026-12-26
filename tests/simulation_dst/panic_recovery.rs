use super::*;

#[test]
fn manual_simulation_writer_panic_recovers_slot_wakes_waiters_and_fails_shutdown() {
    let sim = Simulation::manual(777);
    let data = PatternBuilder::bytes(88, BLOCK as usize);
    let store = ReferenceStore::new([
        ("p0".into(), Some("v1".into()), data.clone()),
        ("p1".into(), Some("v1".into()), data.clone()),
        ("p2".into(), Some("v1".into()), data.clone()),
    ]);
    let cache = RemoteCache::builder(store)
        .with_memory_capacity(4 * BLOCK)
        .with_disk_file("sim_panic.cache", 2 * BLOCK)
        .with_log_file("sim_panic.log")
        .with_queue_depth(1)
        .with_placement_policy(|sizes| OnAdmitHookPolicy {
            inner: FixedPlacementPolicy::new(sizes, Admit::Disk),
            on_admit_hook: |tier, _, _| {
                if tier == t4::policy::Tier::Disk {
                    panic!("simulated disk writer on_admit panic");
                }
            },
        })
        .with_simulation(&sim)
        .build()
        .unwrap();

    let mut noop_cx = Context::from_waker(Waker::noop());
    // Fill the 1-slot DiskQueue (`p0`) so `p1` parks in `waiting_landings`.
    let f0 = cache.open("p0", Some("v1".into()), BLOCK);
    let mut fut0 = Box::pin(f0.read(0..4096, None));
    assert_eq!(
        match fut0.as_mut().poll(&mut noop_cx) {
            Poll::Ready(Ok(bytes)) => bytes,
            other => panic!("p0 should complete immediately from in-memory reference: {other:?}"),
        },
        data.slice(0..4096)
    );
    drop(fut0);
    drop(f0);

    let (read_woken, read_waker) = TestWaker::flag();
    let mut read_cx = Context::from_waker(&read_waker);
    let f1 = cache.open("p1", Some("v1".into()), BLOCK);
    let mut fut1 = Box::pin(f1.read(0..4096, None));
    assert!(fut1.as_mut().poll(&mut read_cx).is_pending());

    let (shut_woken, shut_waker) = TestWaker::flag();
    let mut shut_cx = Context::from_waker(&shut_waker);
    let mut shut_fut = Box::pin(cache.shutdown());
    assert!(shut_fut.as_mut().poll(&mut shut_cx).is_pending());

    // Step until `on_admit` panics inside `SimWriterSlot::step`.
    let mut caught_panic = false;
    for _ in 0..8 {
        match std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| sim.step())) {
            Ok(true) => {}
            Ok(false) => break,
            Err(_) => {
                caught_panic = true;
                break;
            }
        }
    }
    assert!(
        caught_panic,
        "expected SimDiskWriter::step to unwind on on_admit panic"
    );
    assert!(
        read_woken.is_woken(),
        "SimWriterSlot::step unwind must wake waiting_landings"
    );
    assert!(
        shut_woken.is_woken(),
        "SimWriterSlot::step unwind must wake shutdown_wakers"
    );

    assert_eq!(
        match fut1.as_mut().poll(&mut read_cx) {
            Poll::Ready(Ok(bytes)) => bytes,
            other => panic!("waiting read must complete after simulated writer panic: {other:?}"),
        },
        data.slice(0..4096)
    );
    assert!(
        matches!(
            shut_fut.as_mut().poll(&mut shut_cx),
            Poll::Ready(Err(Error::Io(_)))
        ),
        "simulated shutdown() must report writer panic error"
    );

    // Log mutex must remain unpoisoned so subsequent new-path reads still succeed.
    let exec = LocalExecutor::new(sim);
    let f2 = cache.open("p2", Some("v1".into()), BLOCK);
    assert_eq!(
        exec.drive(f2.read(0..4096, None)).unwrap(),
        data.slice(0..4096)
    );
    drop(shut_fut);
    drop(fut1);
    drop(f1);
    drop(f2);
    drop(cache);
}

#[test]
fn simulated_replay_panic_releases_locks_and_panicking_timer_wakes_siblings() {
    // 1. Policy panic during persistence replay must not leak the simulated writer or file locks.
    let sim = Simulation::new(808);
    let data = PatternBuilder::bytes(99, BLOCK as usize);
    let store = ReferenceStore::new([("persisted".into(), Some("v1".into()), data.clone())]);

    {
        let first = RemoteCache::builder(store.clone())
            .with_memory_capacity(BLOCK)
            .with_disk_file("replay_panic.cache", 2 * BLOCK)
            .with_log_file("replay_panic.log")
            .with_placement_policy(|sizes| FixedPlacementPolicy::new(sizes, Admit::Disk))
            .with_simulation(&sim)
            .build()
            .unwrap();
        pollster::block_on(async {
            let f = first.open("persisted", Some("v1".into()), BLOCK);
            assert_eq!(f.read(0..4096, None).await.unwrap(), data.slice(0..4096));
            first.shutdown().await.unwrap();
        });
    }

    let panic_open = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let _ = RemoteCache::builder(store.clone())
            .with_memory_capacity(BLOCK)
            .with_disk_file("replay_panic.cache", 2 * BLOCK)
            .with_log_file("replay_panic.log")
            .with_placement_policy(|sizes| OnAdmitHookPolicy {
                inner: FixedPlacementPolicy::new(sizes, Admit::Disk),
                on_admit_hook: |_, _, _| {
                    panic!("injected policy panic during startup persistence replay")
                },
            })
            .with_simulation(&sim)
            .build();
    }));
    assert!(panic_open.is_err(), "expected replay panic");

    // Reopening immediately without `crash_process()` must acquire file locks cleanly.
    let reopened = RemoteCache::builder(store)
        .with_memory_capacity(BLOCK)
        .with_disk_file("replay_panic.cache", 2 * BLOCK)
        .with_log_file("replay_panic.log")
        .with_placement_policy(|sizes| FixedPlacementPolicy::new(sizes, Admit::Disk))
        .with_simulation(&sim)
        .build()
        .expect("locks must be released when startup replay panics");
    pollster::block_on(async {
        let f = reopened.open("persisted", Some("v1".into()), BLOCK);
        assert_eq!(f.read(0..4096, None).await.unwrap(), data.slice(0..4096));
        reopened.shutdown().await.unwrap();
    });
    drop(reopened);

    // 2. A panicking timer waker at the same deadline must not strand sibling expired timers.
    let mut t1 = sim.sleep(Duration::from_millis(10));
    let mut t2 = sim.sleep(Duration::from_millis(10));
    let mut t3 = sim.sleep(Duration::from_millis(20));

    let (panic_flag, panic_waker) =
        TestWaker::with_callback(|| panic!("injected timer waker panic"));
    let (sibling_flag, sibling_waker) = TestWaker::flag();
    let (later_flag, later_waker) = TestWaker::flag();

    assert!(
        t1.as_mut()
            .poll(&mut Context::from_waker(&panic_waker))
            .is_pending()
    );
    assert!(
        t2.as_mut()
            .poll(&mut Context::from_waker(&sibling_waker))
            .is_pending()
    );
    assert!(
        t3.as_mut()
            .poll(&mut Context::from_waker(&later_waker))
            .is_pending()
    );

    assert_eq!(sim.advance_time(Duration::from_millis(10)), 2);
    assert!(panic_flag.is_woken());
    assert!(
        sibling_flag.is_woken(),
        "sibling timer at the same deadline must wake despite panicking timer waker"
    );
    assert!(!later_flag.is_woken());
    assert_eq!(sim.next_timer_deadline(), Some(Duration::from_millis(20)));
    assert!(
        t2.as_mut()
            .poll(&mut Context::from_waker(&sibling_waker))
            .is_ready()
    );

    assert_eq!(sim.advance_time(Duration::from_millis(10)), 1);
    assert!(later_flag.is_woken());
    assert!(
        t3.as_mut()
            .poll(&mut Context::from_waker(&later_waker))
            .is_ready()
    );
}
