#![expect(
    clippy::cast_possible_truncation,
    reason = "The test fixtures use bounded ranges and low bytes for data patterns."
)]
use std::future::Future;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;
use std::task::Context;
use std::task::Poll;
use std::task::Wake;
use std::task::Waker;

use futures_util::future::BoxFuture;
use t4::sim::SimRng;
use t4::sim::Simulation;

/// Minimal deterministic single-threaded cooperative executor (zero OS threads).
pub(super) struct LocalExecutor {
    sim: Simulation,
    rng: std::sync::Mutex<SimRng>,
}

/// Reusable test waker tracking wake notifications and running an optional callback on wake.
pub(super) struct TestWaker {
    woken: AtomicBool,
    on_wake: Box<dyn Fn() + Send + Sync>,
}

impl TestWaker {
    pub(super) fn flag() -> (Arc<Self>, Waker) {
        Self::with_callback(|| {})
    }

    pub(super) fn with_callback(on_wake: impl Fn() + Send + Sync + 'static) -> (Arc<Self>, Waker) {
        let state = Arc::new(Self {
            woken: AtomicBool::new(false),
            on_wake: Box::new(on_wake),
        });
        let waker = Waker::from(Arc::clone(&state));
        (state, waker)
    }

    pub(super) fn recording(
        id: usize,
        wakes: Arc<std::sync::Mutex<Vec<usize>>>,
    ) -> (Arc<Self>, Waker) {
        Self::with_callback(move || wakes.lock().unwrap().push(id))
    }

    pub(super) fn is_woken(&self) -> bool {
        self.woken.load(Ordering::Acquire)
    }

    fn take_woken(&self) -> bool {
        self.woken.swap(false, Ordering::AcqRel)
    }

    fn set_woken(&self) {
        self.woken.store(true, Ordering::Release);
    }
}

impl Wake for TestWaker {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        self.woken.store(true, Ordering::Release);
        (self.on_wake)();
    }
}

impl LocalExecutor {
    pub(super) fn new(sim: Simulation) -> Self {
        Self {
            rng: std::sync::Mutex::new(SimRng::new(sim.seed() ^ 0xab12_57ad)),
            sim,
        }
    }

    #[cfg(feature = "object-store")]
    pub(super) fn simulation(&self) -> &Simulation {
        &self.sim
    }

    /// Drives a single future to completion strictly via wake notifications (never issuing an
    /// unsolicited poll when the wake flag is clear).
    pub(super) fn drive<F: Future + Send>(&self, future: F) -> F::Output {
        self.drive_all(vec![Box::pin(future)])
            .into_iter()
            .next()
            .expect("single future returned one output")
    }

    /// Polls each ready batch in seeded order. If tasks remain, the simulator gets
    /// one step before the next batch. If that step makes no progress, the clock
    /// advances to the next timer, if any.
    pub(super) fn drive_all<'a, T>(&self, futures: Vec<BoxFuture<'a, T>>) -> Vec<T> {
        self.drive_all_recording(futures).0
    }

    /// Like [`Self::drive_all`], also returning the exact task-index wake order observed.
    pub(super) fn drive_all_recording<'a, T>(
        &self,
        futures: Vec<BoxFuture<'a, T>>,
    ) -> (Vec<T>, Vec<usize>) {
        let count = futures.len();
        let mut slots: Vec<Option<BoxFuture<'a, T>>> = futures.into_iter().map(Some).collect();
        let mut results: Vec<Option<T>> = (0..count).map(|_| None).collect();
        let mut remaining = count;
        let wakes = Arc::new(std::sync::Mutex::new(Vec::new()));
        let mut states = Vec::with_capacity(count);
        let mut wakers = Vec::with_capacity(count);
        for id in 0..count {
            let (state, waker) = TestWaker::recording(id, Arc::clone(&wakes));
            state.set_woken();
            states.push(state);
            wakers.push(waker);
        }

        let mut ready = Vec::with_capacity(count);
        for _ in 0..500_000 {
            ready.extend((0..count).filter(|&idx| slots[idx].is_some() && states[idx].is_woken()));
            let polled_any = !ready.is_empty();
            while !ready.is_empty() {
                let next = if ready.len() == 1 {
                    0
                } else {
                    self.rng.lock().unwrap().next_usize(ready.len())
                };
                let idx = ready.swap_remove(next);
                assert!(states[idx].take_woken());
                let mut cx = Context::from_waker(&wakers[idx]);
                if let Poll::Ready(out) = slots[idx].as_mut().unwrap().as_mut().poll(&mut cx) {
                    slots[idx] = None;
                    results[idx] = Some(out);
                    remaining -= 1;
                }
            }
            if remaining == 0 {
                let order = std::mem::take(&mut *wakes.lock().unwrap());
                return (results.into_iter().map(Option::unwrap).collect(), order);
            }
            if self.sim.step() {
                continue;
            }
            if let Some(deadline) = self.sim.next_timer_deadline() {
                self.sim
                    .advance_time(deadline.saturating_sub(self.sim.now()));
                continue;
            }
            if polled_any {
                continue;
            }
            panic!(
                "LocalExecutor stalled with {remaining} tasks left (pending_io={}, next_timer={:?})",
                self.sim.pending_io_count(),
                self.sim.next_timer_deadline()
            );
        }
        panic!("LocalExecutor exceeded step budget");
    }
}

#[test]
fn self_wakes_allow_the_disk_read_and_timer_to_advance_on_successive_turns() {
    use super::Admit;
    use super::BLOCK;
    use super::Bytes;
    use super::Duration;
    use super::FixedPlacementPolicy;
    use super::ReferenceStore;
    use super::RemoteCache;

    let sim = Simulation::manual(42);
    let exec = LocalExecutor::new(sim.clone());
    let data = Bytes::from(vec![42; BLOCK as usize]);
    let store = ReferenceStore::new([("key".into(), Some("v1".into()), data.clone())]);
    let cache = RemoteCache::builder(Arc::<ReferenceStore>::clone(&store))
        .with_memory_capacity(BLOCK)
        .with_disk_file("self-wake.cache", BLOCK)
        .with_placement_policy(|sizes| FixedPlacementPolicy::new(sizes, Admit::Disk))
        .with_simulation(&sim)
        .build()
        .unwrap();
    let file = cache.open("key", Some("v1".into()), BLOCK);
    assert_eq!(exec.drive(file.read(0..BLOCK, None)).unwrap(), data);
    sim.run_until_idle();

    let delay = Duration::from_millis(1);
    let mut polls = Vec::new();
    let busy = std::future::poll_fn(|cx| {
        let progress = (sim.io_stats().chunk_reads(), sim.now());
        polls.push(progress);
        if progress == (1, delay) {
            return Poll::Ready(());
        }
        assert!(polls.len() < 3, "the simulator stalled at {polls:?}");
        cx.waker().wake_by_ref();
        Poll::Pending
    });
    let read = async {
        assert_eq!(file.read(0..BLOCK, None).await.unwrap(), data);
    };
    exec.drive_all(vec![Box::pin(busy), sim.sleep(delay), Box::pin(read)]);
    assert_eq!(
        polls,
        [(0, Duration::ZERO), (1, Duration::ZERO), (1, delay)]
    );
    assert_eq!(store.gets(), 1);
    assert_eq!(sim.pending_io_count(), 0);
    assert_eq!(sim.next_timer_deadline(), None);
    exec.drive(cache.shutdown()).unwrap();
}

#[test]
fn seeded_polls_replay_across_ready_batches() {
    let run = |seed| {
        let exec = LocalExecutor::new(Simulation::manual(seed));
        let polls = std::sync::Mutex::new(Vec::new());
        let tasks = (0usize..4)
            .map(|id| {
                let polls = &polls;
                let mut first = true;
                Box::pin(std::future::poll_fn(move |cx| {
                    polls.lock().unwrap().push(id);
                    if std::mem::take(&mut first) {
                        cx.waker().wake_by_ref();
                        Poll::Pending
                    } else {
                        Poll::Ready(id)
                    }
                })) as BoxFuture<'_, usize>
            })
            .collect();
        assert_eq!(exec.drive_all(tasks), [0, 1, 2, 3]);
        polls.into_inner().unwrap()
    };
    let first = run(0);
    assert_eq!(first, run(0));
    assert_ne!(first[4..], run(1)[4..]);
}
