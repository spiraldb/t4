#![expect(
    clippy::cast_possible_truncation,
    reason = "The test fixtures use bounded ranges and low bytes for data patterns."
)]
use std::sync::atomic::AtomicBool;

use t4::__internal::policy::BlockKey;
use t4::__internal::policy::BlockRead;
use t4::__internal::policy::BlockWrite;
use t4::__internal::policy::ChunkId;
use t4::__internal::policy::ClockPolicy;
use t4::__internal::policy::DiskHit;
use t4::__internal::policy::MemoryVictim;
use t4::__internal::policy::PlacementPolicy;
use t4::__internal::policy::Tier;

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
        .with_disk_queue_depth(1)
        .with_placement_policy(|sizes| OnAdmitHookPolicy {
            inner: FixedPlacementPolicy::new(sizes, Admit::Disk),
            on_admit_hook: |tier, _, _| {
                assert!(tier != Tier::Disk, "simulated disk writer on_admit panic");
            },
        })
        .with_simulation(&sim)
        .build()
        .unwrap();

    let mut noop_cx = Context::from_waker(Waker::noop());
    // Fill the 1-slot DiskQueue (`p0`) so `p1` parks in `waiting_landings`.
    let f0 = cache.open("p0", "v1", BLOCK);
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
    let f1 = cache.open("p1", "v1", BLOCK);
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

    assert!(!cache.stats().disk_healthy());
    assert!(!cache.stats().persistence_healthy());

    // Log mutex must remain unpoisoned so subsequent new-path reads still succeed.
    let exec = LocalExecutor::new(sim);
    let f2 = cache.open("p2", "v1", BLOCK);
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
        let first = RemoteCache::builder(Arc::<ReferenceStore>::clone(&store))
            .with_memory_capacity(BLOCK)
            .with_disk_file("replay_panic.cache", 2 * BLOCK)
            .with_log_file("replay_panic.log")
            .with_placement_policy(|sizes| FixedPlacementPolicy::new(sizes, Admit::Disk))
            .with_simulation(&sim)
            .build()
            .unwrap();
        pollster::block_on(async {
            let f = first.open("persisted", "v1", BLOCK);
            assert_eq!(f.read(0..4096, None).await.unwrap(), data.slice(0..4096));
            first.shutdown().await.unwrap();
        });
    }

    let panic_open = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        drop(
            RemoteCache::builder(Arc::<ReferenceStore>::clone(&store))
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
                .build(),
        );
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
        let f = reopened.open("persisted", "v1", BLOCK);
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

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Hook {
    MemoryHit,
    DiskHit,
    RemoteRead,
    Write,
    Admit(Tier),
    MemoryPick,
    DiskPick,
}

struct PanicPlan {
    hook: Hook,
    skip: usize,
    panic_span: usize,
    calls: AtomicUsize,
    spill: AtomicBool,
}

impl PanicPlan {
    fn before(&self, hook: Hook) {
        if hook == self.hook {
            let index = self.calls.fetch_add(1, Ordering::Relaxed);
            if (self.skip..self.skip + self.panic_span).contains(&index) {
                std::panic::resume_unwind(Box::new(hook));
            }
        }
    }
}

struct PanickingClockPolicy {
    clock: ClockPolicy,
    plan: Arc<PanicPlan>,
}

impl PlacementPolicy for PanickingClockPolicy {
    fn on_memory_hit(&self, chunk: ChunkId, read: &BlockRead<'_>) {
        self.plan.before(Hook::MemoryHit);
        self.clock.on_memory_hit(chunk, read);
    }

    fn on_disk_hit(&self, chunk: ChunkId, read: &BlockRead<'_>) -> DiskHit {
        self.plan.before(Hook::DiskHit);
        self.clock.on_disk_hit(chunk, read)
    }

    fn on_remote_read(&self, read: &BlockRead<'_>) -> Admit {
        self.plan.before(Hook::RemoteRead);
        self.clock.on_remote_read(read)
    }

    fn on_write(&self, write: &BlockWrite<'_>) -> Admit {
        self.plan.before(Hook::Write);
        self.clock.on_write(write)
    }

    fn on_admit(&self, tier: Tier, chunk: ChunkId, block: BlockKey) {
        self.plan.before(Hook::Admit(tier));
        self.clock.on_admit(tier, chunk, block);
    }

    fn pick_memory_victims(&self, count: usize) -> Vec<MemoryVictim> {
        self.plan.before(Hook::MemoryPick);
        self.clock.pick_memory_victims(count)
    }

    fn pick_disk_victims(&self, count: usize) -> Vec<ChunkId> {
        self.plan.before(Hook::DiskPick);
        self.clock.pick_disk_victims(count)
    }

    fn spill_to_disk_when_memory_full(&self) -> bool {
        self.plan.spill.load(Ordering::Relaxed) && self.clock.spill_to_disk_when_memory_full()
    }

    fn occupied_chunks_at_rest(&self, tier: Tier) -> Option<Vec<ChunkId>> {
        self.clock.occupied_chunks_at_rest(tier)
    }
}

struct PanicDstWorkload {
    sim: Simulation,
    exec: LocalExecutor,
    store: Arc<ReferenceStore>,
}

impl PanicDstWorkload {
    fn new(seed: u64) -> Self {
        let sim = Simulation::manual(seed);
        sim.set_completion_order(DstSeedRange::order(&mut SimRng::new(seed ^ 0x5ace)));
        Self {
            exec: LocalExecutor::new(sim.clone()),
            sim,
            store: ReferenceStore::new((0..42).map(|i| {
                (
                    i.to_string(),
                    Some("v".into()),
                    PatternBuilder::bytes(i, 4096),
                )
            })),
        }
    }

    fn open(&self, hook: Hook, skip: usize, panic_span: usize) -> (RemoteCache, Arc<PanicPlan>) {
        let plan = Arc::new(PanicPlan {
            hook,
            skip,
            panic_span,
            calls: AtomicUsize::new(0),
            spill: AtomicBool::new(false),
        });
        let policy_plan = Arc::clone(&plan);
        let cache = RemoteCache::builder(Arc::<ReferenceStore>::clone(&self.store))
            .with_memory_capacity(32 * BLOCK)
            .with_disk_file("batch.cache", 4 * BLOCK)
            .with_log_file("batch.log")
            .with_disk_queue_depth(4)
            .with_placement_policy(move |sizes| PanickingClockPolicy {
                clock: ClockPolicy::new(sizes.memory_chunks(), sizes.disk_chunks()),
                plan: policy_plan,
            })
            .with_simulation(&self.sim)
            .build()
            .unwrap();
        (cache, plan)
    }

    fn expect_panic(hook: Hook, run: impl FnOnce()) {
        let payload = std::panic::catch_unwind(std::panic::AssertUnwindSafe(run))
            .expect_err("policy hook did not fire");
        if payload.downcast_ref::<Hook>() != Some(&hook) {
            std::panic::resume_unwind(payload);
        }
    }

    fn read(&self, cache: &RemoteCache, indices: Range<usize>) {
        for i in indices {
            let path = i.to_string();
            let file = cache.open(&path, "v", 4096);
            assert_eq!(
                self.exec.drive(file.read(0..4096, None)).unwrap(),
                self.store.expected(&path, Some("v"), 0..4096)
            );
        }
    }

    fn drain(&self, cache: &RemoteCache) {
        self.sim.run_until_idle();
        CacheVerifier::check_remote_at_rest(cache).unwrap();
    }

    fn verify_front_end_hook_panics(seed: u64) {
        let workload = Self::new(seed ^ 0x517c_c1b7);
        let (cache, _) = workload.open(Hook::RemoteRead, 0, 1);
        Self::expect_panic(Hook::RemoteRead, || workload.read(&cache, 0..1));
        workload.read(&cache, 0..1);
        workload.drain(&cache);
        workload.exec.drive(cache.shutdown()).unwrap();
        drop(cache);

        let (cache, _) = workload.open(Hook::MemoryHit, 0, 1);
        workload.read(&cache, 0..1);
        Self::expect_panic(Hook::MemoryHit, || workload.read(&cache, 0..1));
        workload.read(&cache, 0..1);
        workload.drain(&cache);
        workload.exec.drive(cache.shutdown()).unwrap();
        drop(cache);

        let (cache, _) = workload.open(Hook::Write, 0, 1);
        Self::expect_panic(Hook::Write, || {
            drop(workload.exec.drive(cache.admit_committed(
                "wt",
                "v",
                [Bytes::from_static(b"abc")],
            )));
        });
        let file =
            workload
                .exec
                .drive(cache.admit_committed("wt", "v", [Bytes::from_static(b"abc")]));
        assert_eq!(file.try_read_memory(0..3).as_deref(), Some(&b"abc"[..]));
        workload.drain(&cache);
        workload.exec.drive(cache.shutdown()).unwrap();
    }

    #[expect(
        clippy::cognitive_complexity,
        reason = "The assertions follow one scenario in execution order."
    )]
    fn run(seed: u64) -> Option<usize> {
        let mut rng = SimRng::new(seed);
        let scenario = rng.next_usize(3);
        let k = rng.next_usize(4);
        let non_zero_k = 1 + rng.next_usize(3);
        let memory = Hook::Admit(Tier::Memory);
        let disk = Hook::Admit(Tier::Disk);
        if rng.next_usize(4) == 0 {
            Self::verify_front_end_hook_panics(seed);
        }
        if scenario == 0 {
            let workload = Self::new(seed);
            // Each miss after the first 32 selects two victims. The third miss must restore both.
            let (cache, plan) = workload.open(memory, 32, 1 + rng.next_usize(2));
            workload.read(&cache, 0..34);
            Self::expect_panic(memory, || workload.read(&cache, 34..35));
            assert_eq!(plan.calls.load(Ordering::Relaxed), 34);
            workload.drain(&cache);
            assert_eq!(workload.sim.io_stats().chunk_writes(), 4);
            workload.exec.drive(cache.shutdown()).unwrap();
            drop(cache);

            Self::expect_panic(disk, || {
                workload.open(disk, k, 1);
            });
            let (cache, _) = workload.open(Hook::DiskHit, 4, 1);
            workload.store.reset_gets();
            workload.read(&cache, 0..4);
            assert_eq!(workload.store.gets(), 0);
            Self::expect_panic(Hook::DiskHit, || {
                workload.read(&cache, non_zero_k..non_zero_k + 1)
            });
            workload.drain(&cache);
            workload.exec.drive(cache.shutdown()).unwrap();
            drop(cache);

            let (cache, _) = workload.open(memory, 0, 1);
            workload.read(&cache, non_zero_k..non_zero_k + 1);
            Self::expect_panic(memory, || workload.read(&cache, non_zero_k..non_zero_k + 1));
            workload.drain(&cache);
            workload.exec.drive(cache.shutdown()).unwrap();
            return None;
        }
        let writer_fault = if scenario == 1 {
            (disk, k, 36)
        } else {
            (Hook::DiskPick, 0, 41)
        };
        for (hook, skip, count) in [
            (memory, non_zero_k, non_zero_k),
            (Hook::MemoryPick, 0, 32),
            writer_fault,
        ] {
            let writer = matches!(hook, Hook::DiskPick | Hook::Admit(Tier::Disk));
            let workload = Self::new(seed);
            let (cache, plan) = workload.open(hook, skip, 1);
            if hook == Hook::DiskPick {
                workload.read(&cache, 0..34);
                workload.drain(&cache);
                workload.read(&cache, 34..count);
            } else if hook == disk {
                // Step the first 4-victim batch into flight, then enable spill so both `Victim`
                // and `Landed` items sit queued in `DiskQueue.blocks` when `on_admit(Disk)` panics.
                workload.read(&cache, 0..34);
                assert!(workload.sim.step());
                assert_eq!(workload.sim.pending_io_count(), 4);
                plan.spill.store(true, Ordering::Relaxed);
                workload.read(&cache, 34..35);
            } else {
                workload.read(&cache, 0..count);
            }
            Self::expect_panic(hook, || {
                if writer {
                    while workload.sim.step() {}
                } else {
                    workload.read(&cache, count..count + 1);
                }
            });
            workload.drain(&cache);
            assert_eq!(workload.exec.drive(cache.shutdown()).is_err(), writer);
            if writer {
                assert_eq!(
                    workload.sim.file_size("batch.log").unwrap(),
                    0,
                    "writer panic must invalidate the persistence log"
                );
                workload.store.reset_gets();
                workload.read(&cache, 31..32);
                assert_eq!(workload.store.gets(), 0);
            }
            if hook == disk {
                workload.store.reset_gets();
                workload.read(&cache, 0..k);
                assert_eq!(workload.store.gets(), 0);
                workload.read(&cache, k..4);
                assert_eq!(
                    workload.store.gets(),
                    4 - k,
                    "only the admitted prefix survives in the live table"
                );
                workload.drain(&cache);
            }
            if writer {
                // Retire the other versions so CLOCK cannot evict a probe in a two-victim batch.
                // Leave queued victims 4 and 5 alone. Only release_unwritten can free their slots.
                for idx in 0..count {
                    if hook == disk && (4..6).contains(&idx) {
                        continue;
                    }
                    workload
                        .exec
                        .drive(cache.admit_committed(idx.to_string(), "empty", []));
                }
                let files: Vec<_> = (0..32)
                    .map(|idx| {
                        workload.exec.drive(cache.admit_committed(
                            format!("reclaim_{idx}"),
                            "v",
                            [Bytes::from_static(b"ok")],
                        ))
                    })
                    .collect();
                for (idx, file) in files.iter().enumerate() {
                    assert_eq!(
                        file.try_read_memory(0..2).as_deref(),
                        Some(&b"ok"[..]),
                        "seed {seed}, {hook:?}, reclaim_{idx}"
                    );
                }
            }
            if hook == disk {
                drop(cache);

                // Reopening after an invalidated log starts completely cold.
                let (reopened, _) = workload.open(memory, 99, 1);
                workload.store.reset_gets();
                workload.read(&reopened, 0..4);
                assert_eq!(workload.store.gets(), 4);
                workload.drain(&reopened);
                return Some(k);
            }
        }
        None
    }
}

#[test]
fn seeded_policy_unwind_preserves_clock_and_log() {
    let defaults = [1, 2, 3, 4, 8, 33, 42];
    let seeds = DstSeedRange::resolve(&defaults);
    let mut live_skips = [false; 4];
    for &seed in &seeds {
        DstSeedRange::announce(seed);
        if let Some(skip) = PanicDstWorkload::run(seed) {
            live_skips[skip] = true;
        }
    }
    if seeds == defaults {
        assert_eq!(live_skips, [true; 4]);
    }
}
