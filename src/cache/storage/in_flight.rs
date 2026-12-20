use std::collections::HashMap;
use std::future::{Future, poll_fn};
use std::num::NonZeroU8;
use std::pin::Pin;
use std::task::{Context, Poll, Waker};
use std::time::Duration;

use bytes::Bytes;
use futures_util::future::BoxFuture;

use super::index::Location;
use crate::cache::BlockKey;
use crate::cache::network::Sleep;
use crate::cache::policy::Admit;
use crate::io::sync::{Arc, Mutex, MutexGuard};
use crate::io::time::Clock;

#[derive(Debug, Default)]
pub(in crate::cache) struct InFlight {
    fetches: Mutex<HashMap<u64, Arc<BlockFetch>>>,
}

impl InFlight {
    #[cfg(all(test, any(unix, not(feature = "shuttle"))))]
    pub(in crate::cache) fn waiting_reads(&self) -> usize {
        self.fetches()
            .values()
            .map(|fetch| fetch.state().waiters.len())
            .sum()
    }

    pub(in crate::cache) fn get(&self, key: BlockKey) -> Option<Arc<BlockFetch>> {
        Self::live(&self.fetches(), key).cloned()
    }

    pub(in crate::cache) fn claim(
        self: &Arc<Self>,
        key: BlockKey,
        admit: Admit,
    ) -> Result<FetchClaim, Arc<BlockFetch>> {
        let mut fetches = self.fetches();
        if let Some(fetch) = Self::live(&fetches, key) {
            return Err(Arc::clone(fetch));
        }
        let fetch = Arc::new(BlockFetch {
            key,
            admit,
            state: Mutex::new(FetchState {
                requests: 1,
                ended: None,
                landed: None,
                waiters: Vec::new(),
            }),
        });
        fetches.insert(key.packed(), Arc::clone(&fetch));
        Ok(FetchClaim {
            in_flight: Arc::clone(self),
            fetch,
            requests: 1,
        })
    }

    pub(in crate::cache) fn wait_all<'a>(
        &'a self,
        fetches: &'a [Arc<BlockFetch>],
        timeout: Duration,
        wait_timer: WaitTimer<'a>,
        clock: &'a Clock,
    ) -> WaitBatch<'a> {
        let len = fetches.len();
        WaitBatch {
            in_flight: self,
            fetches,
            results: vec![None; len],
            pending: len,
            timeout,
            wait_timer,
            clock,
            deadline: None,
            sleep_timer: None,
        }
    }

    #[cfg(any(test, feature = "__fuzz"))]
    pub(in crate::cache) fn is_empty(&self) -> bool {
        self.fetches().is_empty()
    }

    /// An ended fetch stays until its thread removes it; a read must not wait on it. A landed one
    /// stays live until its write is done, so that no read fetches its block again meanwhile.
    fn live(fetches: &HashMap<u64, Arc<BlockFetch>>, key: BlockKey) -> Option<&Arc<BlockFetch>> {
        fetches
            .get(&key.packed())
            .filter(|fetch| fetch.state().ended.is_none())
    }

    /// A new fetch may have replaced this ended one.
    fn remove(&self, fetch: &Arc<BlockFetch>) {
        let mut fetches = self.fetches();
        if fetches
            .get(&fetch.key.packed())
            .is_some_and(|in_flight| Arc::ptr_eq(in_flight, fetch))
        {
            fetches.remove(&fetch.key.packed());
        }
    }

    fn fetches(&self) -> MutexGuard<'_, HashMap<u64, Arc<BlockFetch>>> {
        // Each change is one insert or remove: a panic leaves the map whole.
        self.fetches
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }
}

#[derive(Debug)]
pub(in crate::cache) struct BlockFetch {
    key: BlockKey,
    admit: Admit,
    state: Mutex<FetchState>,
}

#[derive(Debug)]
struct FetchState {
    requests: u32,
    ended: Option<FetchEnd>,
    /// A block bound for disk, all in, waiting for its write.
    landed: Option<Bytes>,
    waiters: Vec<Waker>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(in crate::cache) enum FetchEnd {
    Cached(Location),
    Passed(Bytes),
    Pieces(Arc<Vec<Bytes>>),
    Abandoned,
}

impl BlockFetch {
    pub(in crate::cache) fn admit(&self) -> Admit {
        self.admit
    }

    pub(in crate::cache) fn requests(&self) -> u32 {
        self.state().requests
    }

    pub(in crate::cache) fn join(
        self: &Arc<Self>,
        in_flight: &Arc<InFlight>,
        requests: u32,
    ) -> FetchClaim {
        self.state().requests += requests;
        FetchClaim {
            in_flight: Arc::clone(in_flight),
            fetch: Arc::clone(self),
            requests,
        }
    }

    pub(in crate::cache) fn landed(&self) -> Option<Bytes> {
        self.state().landed.clone()
    }

    /// A landed block ends a wait at once: its bytes are in, though not yet on disk.
    pub(in crate::cache) async fn ended(&self) -> FetchEnd {
        poll_fn(|cx| self.poll_ended(cx)).await
    }

    /// Evicts a stalled in-flight claim once a waiter times out, waking all concurrent waiters
    /// so they retry together. Preserves any result that ended or landed before the lock.
    fn abandon_if_stalled(self: &Arc<Self>, in_flight: &InFlight) -> FetchEnd {
        let waiters = {
            let mut state = self.state();
            if let Some(ended) = &state.ended {
                return ended.clone();
            }
            if let Some(landed) = &state.landed {
                return FetchEnd::Passed(landed.clone());
            }
            state.ended = Some(FetchEnd::Abandoned);
            std::mem::take(&mut state.waiters)
        };
        in_flight.remove(self);
        for waiter in waiters {
            waiter.wake();
        }
        FetchEnd::Abandoned
    }

    fn poll_ended(&self, cx: &mut Context<'_>) -> Poll<FetchEnd> {
        let mut state = self.state();
        if let Some(ended) = &state.ended {
            return Poll::Ready(ended.clone());
        }
        if let Some(landed) = &state.landed {
            return Poll::Ready(FetchEnd::Passed(landed.clone()));
        }
        if !state
            .waiters
            .iter()
            .any(|waiter| waiter.will_wake(cx.waker()))
        {
            state.waiters.push(cx.waker().clone());
        }
        Poll::Pending
    }

    fn end_requests(self: &Arc<Self>, in_flight: &InFlight, requests: u32, had: Option<FetchEnd>) {
        let waiters = {
            let mut state = self.state();
            state.requests -= requests;
            if state.ended.is_some() {
                return;
            }
            let ended = match had {
                Some(had) => had,
                None if state.requests == 0 => FetchEnd::Abandoned,
                None => return,
            };
            state.ended = Some(ended);
            std::mem::take(&mut state.waiters)
        };
        in_flight.remove(self);
        for waiter in waiters {
            waiter.wake();
        }
    }

    fn state(&self) -> MutexGuard<'_, FetchState> {
        // Each change sets a count or a field whole: a panic leaves the state whole.
        self.state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }
}

/// Shared deadline slot updated by [`WaitBatch`] while block waits are pending on a session
/// thread, so the session poll loop wakes at the exact same deadline and clears it once block
/// waits finish (even if disk reads or promotions continue).
#[cfg(unix)]
#[derive(Debug, Default)]
pub(in crate::cache) struct WaitDeadline {
    deadline: Mutex<Option<Duration>>,
}

#[cfg(unix)]
impl WaitDeadline {
    pub(in crate::cache) fn get(&self) -> Option<Duration> {
        *self
            .deadline
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    fn set(&self, deadline: Option<Duration>) {
        *self
            .deadline
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = deadline;
    }
}

/// How [`WaitBatch`] tracks its batch wait timeout.
#[derive(Clone, Copy)]
pub(in crate::cache) enum WaitTimer<'a> {
    /// No external timer: uses the cache clock directly (tests or timeouts disabled).
    Clock,
    /// Caller-supplied async timer (`CacheBuilder::with_sleep`).
    Sleep(&'a Sleep),
    /// Cache clock plus a shared deadline slot for an external poll loop (`t4-session`).
    #[cfg(unix)]
    Session(&'a WaitDeadline),
}

impl<'a> WaitTimer<'a> {
    fn sleep(self) -> Option<&'a Sleep> {
        match self {
            Self::Sleep(sleep) => Some(sleep),
            Self::Clock => None,
            #[cfg(unix)]
            Self::Session(_) => None,
        }
    }

    fn set_deadline(self, deadline: Option<Duration>) {
        #[cfg(unix)]
        if let Self::Session(slot) = self {
            slot.set(deadline);
        }
        #[cfg(not(unix))]
        let _ = deadline;
    }
}

/// Awaits a batch of in-flight block fetches directly under one waker and one shared timeout,
/// avoiding `join_all` / `FuturesOrdered` sub-waker stalls above 30 blocks.
pub(in crate::cache) struct WaitBatch<'a> {
    in_flight: &'a InFlight,
    fetches: &'a [Arc<BlockFetch>],
    results: Vec<Option<FetchEnd>>,
    pending: usize,
    timeout: Duration,
    wait_timer: WaitTimer<'a>,
    clock: &'a Clock,
    deadline: Option<Duration>,
    sleep_timer: Option<BoxFuture<'static, ()>>,
}

impl WaitBatch<'_> {
    fn clear_deadline(&mut self) {
        if self.deadline.take().is_some() {
            self.wait_timer.set_deadline(None);
        }
    }

    fn take_results(&mut self) -> Vec<FetchEnd> {
        self.results
            .drain(..)
            .map(|end| end.expect("every fetch resolved"))
            .collect()
    }
}

impl Future for WaitBatch<'_> {
    type Output = Vec<FetchEnd>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        if this.pending == 0 {
            return Poll::Ready(Vec::new());
        }
        // Sample the clock before registering any waiter so a concurrent clock advance
        // cannot push the first deadline past the caller's configured wait timeout.
        let poll_start = (this.wait_timer.sleep().is_none() && this.deadline.is_none())
            .then(|| this.clock.now());

        for (fetch, slot) in this.fetches.iter().zip(this.results.iter_mut()) {
            if slot.is_some() {
                continue;
            }
            if let Poll::Ready(end) = fetch.poll_ended(cx) {
                *slot = Some(end);
                this.pending -= 1;
            }
        }
        if this.pending == 0 {
            this.clear_deadline();
            return Poll::Ready(this.take_results());
        }

        let timed_out = if let Some(sleep) = this.wait_timer.sleep() {
            let timer = this.sleep_timer.get_or_insert_with(|| sleep(this.timeout));
            timer.as_mut().poll(cx).is_ready()
        } else {
            let is_new = this.deadline.is_none();
            let deadline = this.deadline.unwrap_or_else(|| {
                poll_start
                    .expect("sampled before registering waiters on first poll")
                    .saturating_add(this.timeout)
            });
            if this.clock.now() >= deadline {
                true
            } else {
                if is_new {
                    this.deadline = Some(deadline);
                    this.wait_timer.set_deadline(Some(deadline));
                }
                false
            }
        };

        if timed_out {
            for (fetch, slot) in this.fetches.iter().zip(this.results.iter_mut()) {
                if slot.is_none() {
                    *slot = Some(fetch.abandon_if_stalled(this.in_flight));
                    this.pending -= 1;
                }
            }
            this.clear_deadline();
            return Poll::Ready(this.take_results());
        }

        Poll::Pending
    }
}

impl Drop for WaitBatch<'_> {
    fn drop(&mut self) {
        self.clear_deadline();
    }
}

#[derive(Debug)]
pub(in crate::cache) struct FetchClaim {
    in_flight: Arc<InFlight>,
    fetch: Arc<BlockFetch>,
    requests: u32,
}

impl FetchClaim {
    #[cfg(all(test, feature = "shuttle"))]
    fn fetch(&self) -> &Arc<BlockFetch> {
        &self.fetch
    }

    pub(in crate::cache) fn fetched_by(&mut self, race: NonZeroU8) {
        let race = u32::from(race.get());
        let mut state = self.fetch.state();
        state.requests = state.requests - self.requests + race;
        self.requests = race;
    }

    pub(in crate::cache) fn ended(mut self, location: Option<Location>) {
        self.end(location.map(FetchEnd::Cached));
    }

    pub(in crate::cache) fn passed(mut self, mut pieces: Vec<Bytes>) {
        let block = if pieces.len() == 1 {
            FetchEnd::Passed(pieces.pop().unwrap())
        } else {
            FetchEnd::Pieces(Arc::new(pieces))
        };
        self.end(Some(block));
    }

    /// Serves the block's waiting reads, and the reads that find it, from `bytes` until it ends.
    pub(in crate::cache) fn landed(&self, bytes: Bytes) {
        let waiters = {
            let mut state = self.fetch.state();
            if state.ended.is_some() {
                return;
            }
            state.landed = Some(bytes);
            std::mem::take(&mut state.waiters)
        };
        waiters.into_iter().for_each(Waker::wake);
    }

    fn end(&mut self, had: Option<FetchEnd>) {
        let requests = std::mem::take(&mut self.requests);
        if requests > 0 {
            self.fetch.end_requests(&self.in_flight, requests, had);
        }
    }
}

impl Drop for FetchClaim {
    fn drop(&mut self) {
        self.end(None);
    }
}

#[cfg(all(test, feature = "shuttle"))]
mod tests {
    use futures_util::FutureExt;

    use super::*;
    use crate::cache::{ChunkId, FileVersionId};

    fn key(index: u32) -> BlockKey {
        BlockKey::new(FileVersionId::new(1), index)
    }

    fn memory(chunk: u32) -> Location {
        Location::Memory(ChunkId::new(chunk))
    }

    #[test]
    fn a_block_is_claimed_once_until_its_fetch_ends() {
        crate::io::test_schedule::TestSchedule::once(|| {
            let in_flight = Arc::new(InFlight::default());
            let claim = in_flight.claim(key(0), Admit::Memory).unwrap();
            let fetch = in_flight.claim(key(0), Admit::Disk).unwrap_err();
            assert!(Arc::ptr_eq(&fetch, claim.fetch()));
            assert_eq!(fetch.admit(), Admit::Memory, "the claim's");
            assert!(
                in_flight.claim(key(1), Admit::Memory).is_ok(),
                "another block"
            );

            claim.ended(Some(memory(3)));
            assert_eq!(
                fetch.ended().now_or_never(),
                Some(FetchEnd::Cached(memory(3)))
            );
            assert!(in_flight.get(key(0)).is_none());
            assert!(
                in_flight.claim(key(0), Admit::Memory).is_ok(),
                "fetched anew"
            );
        });
    }

    #[test]
    fn a_waiter_waits_until_the_fetch_ends() {
        crate::io::test_schedule::TestSchedule::once(|| {
            let in_flight = Arc::new(InFlight::default());
            let claim = in_flight.claim(key(0), Admit::Memory).unwrap();
            let fetch = in_flight.get(key(0)).unwrap();
            let mut ended = Box::pin(fetch.ended());
            assert_eq!((&mut ended).now_or_never(), None);
            claim.ended(Some(memory(1)));
            assert_eq!(ended.now_or_never(), Some(FetchEnd::Cached(memory(1))));
        });
    }

    #[test]
    fn a_discarded_blocks_fetch_passes_its_bytes_to_its_waiters() {
        crate::io::test_schedule::TestSchedule::once(|| {
            let in_flight = Arc::new(InFlight::default());
            let claim = in_flight.claim(key(0), Admit::Discard).unwrap();
            let fetch = in_flight.get(key(0)).unwrap();
            let mut ended = Box::pin(fetch.ended());
            assert_eq!((&mut ended).now_or_never(), None);
            claim.passed(vec![Bytes::from_static(b"the block")]);
            let passed = FetchEnd::Passed(Bytes::from_static(b"the block"));
            assert_eq!(ended.now_or_never(), Some(passed.clone()));
            assert_eq!(fetch.ended().now_or_never(), Some(passed), "every waiter");
            assert!(in_flight.get(key(0)).is_none());
        });
    }

    #[test]
    fn the_last_request_to_end_without_the_block_abandons_the_fetch() {
        crate::io::test_schedule::TestSchedule::once(|| {
            let in_flight = Arc::new(InFlight::default());
            let mut claim = in_flight.claim(key(0), Admit::Memory).unwrap();
            claim.fetched_by(NonZeroU8::new(2).unwrap());
            let fetch = in_flight.get(key(0)).unwrap();
            let racer = fetch.join(&in_flight, 1);
            assert_eq!(fetch.requests(), 3);

            drop(claim);
            assert_eq!(fetch.requests(), 1);
            assert_eq!(fetch.ended().now_or_never(), None, "a racer is in flight");
            racer.ended(None);
            assert_eq!(fetch.ended().now_or_never(), Some(FetchEnd::Abandoned));
            assert!(in_flight.get(key(0)).is_none());
        });
    }

    #[test]
    fn the_first_request_to_cache_the_block_ends_the_fetch() {
        crate::io::test_schedule::TestSchedule::once(|| {
            let in_flight = Arc::new(InFlight::default());
            let claim = in_flight.claim(key(0), Admit::Memory).unwrap();
            let fetch = in_flight.get(key(0)).unwrap();
            let racer = fetch.join(&in_flight, 1);
            racer.ended(Some(memory(2)));
            assert_eq!(
                fetch.ended().now_or_never(),
                Some(FetchEnd::Cached(memory(2)))
            );
            claim.ended(Some(memory(2)));
            assert_eq!(fetch.requests(), 0);
        });
    }

    #[test]
    fn a_losing_discarded_racer_drops_its_bytes_outside_the_fetch_lock() {
        struct LockCheckOwner {
            bytes: [u8; 6],
            fetch: Arc<BlockFetch>,
            dropped_unlocked: Arc<std::sync::atomic::AtomicBool>,
        }

        impl AsRef<[u8]> for LockCheckOwner {
            fn as_ref(&self) -> &[u8] {
                &self.bytes
            }
        }

        impl Drop for LockCheckOwner {
            fn drop(&mut self) {
                let unlocked = self.fetch.state.try_lock().is_ok();
                self.dropped_unlocked
                    .store(unlocked, std::sync::atomic::Ordering::Release);
            }
        }

        crate::io::test_schedule::TestSchedule::once(|| {
            let in_flight = Arc::new(InFlight::default());
            let claim = in_flight.claim(key(0), Admit::Discard).unwrap();
            let fetch = in_flight.get(key(0)).unwrap();
            let racer = fetch.join(&in_flight, 1);

            racer.passed(vec![Bytes::from_static(b"winner")]);

            let dropped_unlocked = Arc::new(std::sync::atomic::AtomicBool::new(false));
            let loser = Bytes::from_owner(LockCheckOwner {
                bytes: *b"losers",
                fetch: Arc::clone(&fetch),
                dropped_unlocked: Arc::clone(&dropped_unlocked),
            });
            claim.passed(vec![loser]);

            assert!(
                dropped_unlocked.load(std::sync::atomic::Ordering::Acquire),
                "losing Bytes owner must drop after releasing the fetch mutex"
            );
            assert_eq!(fetch.requests(), 0);
        });
    }

    struct FlagWaker(std::sync::Arc<std::sync::atomic::AtomicBool>);

    impl std::task::Wake for FlagWaker {
        fn wake(self: std::sync::Arc<Self>) {
            self.wake_by_ref();
        }

        fn wake_by_ref(self: &std::sync::Arc<Self>) {
            self.0.store(true, std::sync::atomic::Ordering::Release);
        }
    }

    #[test]
    fn abandon_if_stalled_evicts_wakes_siblings_and_survives_late_settlement() {
        crate::io::test_schedule::TestSchedule::once(|| {
            let in_flight = Arc::new(InFlight::default());
            let mut claim = in_flight.claim(key(0), Admit::Memory).unwrap();
            claim.fetched_by(NonZeroU8::new(2).unwrap());
            let fetch = in_flight.get(key(0)).unwrap();
            let racer = fetch.join(&in_flight, 1);
            assert_eq!(fetch.requests(), 3);

            let woken_a = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
            let woken_b = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
            let waker_a = Waker::from(std::sync::Arc::new(FlagWaker(std::sync::Arc::clone(
                &woken_a,
            ))));
            let waker_b = Waker::from(std::sync::Arc::new(FlagWaker(std::sync::Arc::clone(
                &woken_b,
            ))));
            let mut waiter_a = Box::pin(fetch.ended());
            let mut waiter_b = Box::pin(fetch.ended());
            assert!(
                waiter_a
                    .as_mut()
                    .poll(&mut Context::from_waker(&waker_a))
                    .is_pending()
            );
            assert!(
                waiter_b
                    .as_mut()
                    .poll(&mut Context::from_waker(&waker_b))
                    .is_pending()
            );

            assert_eq!(fetch.abandon_if_stalled(&in_flight), FetchEnd::Abandoned);
            assert!(woken_a.load(std::sync::atomic::Ordering::Acquire));
            assert!(woken_b.load(std::sync::atomic::Ordering::Acquire));
            assert_eq!(waiter_a.now_or_never(), Some(FetchEnd::Abandoned));
            assert_eq!(waiter_b.now_or_never(), Some(FetchEnd::Abandoned));
            assert!(in_flight.get(key(0)).is_none());

            // A replacement fetch claims the same key and stays protected from late settlement.
            let replacement = in_flight.claim(key(0), Admit::Memory).unwrap();
            assert!(Arc::ptr_eq(
                &in_flight.get(key(0)).unwrap(),
                replacement.fetch()
            ));

            claim.landed(Bytes::from_static(b"late landed"));
            assert_eq!(fetch.ended().now_or_never(), Some(FetchEnd::Abandoned));
            claim.ended(Some(memory(7)));
            assert_eq!(fetch.requests(), 1);
            drop(racer);
            assert_eq!(fetch.requests(), 0);
            assert!(Arc::ptr_eq(
                &in_flight.get(key(0)).unwrap(),
                replacement.fetch()
            ));
            replacement.ended(Some(memory(8)));
            assert!(in_flight.is_empty());

            // Also verify late `passed` and `drop` on a stalled discarded claim.
            let claim = in_flight.claim(key(1), Admit::Discard).unwrap();
            let fetch = in_flight.get(key(1)).unwrap();
            let racer = fetch.join(&in_flight, 1);
            assert_eq!(fetch.abandon_if_stalled(&in_flight), FetchEnd::Abandoned);
            let replacement = in_flight.claim(key(1), Admit::Discard).unwrap();
            claim.passed(vec![Bytes::from_static(b"late passed")]);
            drop(racer);
            assert_eq!(fetch.requests(), 0);
            assert!(Arc::ptr_eq(
                &in_flight.get(key(1)).unwrap(),
                replacement.fetch()
            ));
            drop(replacement);
            assert!(in_flight.is_empty());
        });
    }

    #[test]
    fn abandon_if_stalled_preserves_already_ended_or_landed_fetch() {
        crate::io::test_schedule::TestSchedule::once(|| {
            let in_flight = Arc::new(InFlight::default());

            let claim = in_flight.claim(key(0), Admit::Memory).unwrap();
            let fetch = in_flight.get(key(0)).unwrap();
            claim.ended(Some(memory(5)));
            assert_eq!(
                fetch.abandon_if_stalled(&in_flight),
                FetchEnd::Cached(memory(5))
            );

            let claim = in_flight.claim(key(1), Admit::Disk).unwrap();
            let fetch = in_flight.get(key(1)).unwrap();
            let landed = Bytes::from_static(b"queued for disk");
            claim.landed(landed.clone());
            assert_eq!(
                fetch.abandon_if_stalled(&in_flight),
                FetchEnd::Passed(landed)
            );
            assert!(
                in_flight.get(key(1)).is_some(),
                "a landed fetch must not be evicted"
            );
            claim.ended(Some(memory(6)));
            assert!(in_flight.is_empty());
        });
    }

    #[test]
    fn wait_all_fast_path_skips_sleep_and_single_timer_evicts_stalled_batch() {
        crate::io::test_schedule::TestSchedule::once(|| {
            let in_flight = Arc::new(InFlight::default());
            let clock = Clock::default();
            let timeout = Duration::from_millis(50);

            // Fast path: empty, ended, or landed returns immediately without invoking Sleep.
            let panic_sleep: Sleep = Arc::new(|_| panic!("fast path must not invoke sleep"));
            assert_eq!(
                in_flight
                    .wait_all(&[], timeout, WaitTimer::Sleep(&panic_sleep), &clock)
                    .now_or_never(),
                Some(Vec::new())
            );

            let claim0 = in_flight.claim(key(0), Admit::Memory).unwrap();
            let fetch0 = in_flight.get(key(0)).unwrap();
            claim0.ended(Some(memory(1)));
            let claim1 = in_flight.claim(key(1), Admit::Disk).unwrap();
            let fetch1 = in_flight.get(key(1)).unwrap();
            let landed = Bytes::from_static(b"already landed");
            claim1.landed(landed.clone());
            assert_eq!(
                in_flight
                    .wait_all(
                        &[fetch0, fetch1],
                        timeout,
                        WaitTimer::Sleep(&panic_sleep),
                        &clock
                    )
                    .now_or_never(),
                Some(vec![FetchEnd::Cached(memory(1)), FetchEnd::Passed(landed)])
            );
            claim1.ended(None);

            // Slow path with Sleep: creates ONE timer for a >30-block batch and evicts all stalled
            // claims when it fires, while preserving blocks that completed before the timeout.
            let claims: Vec<_> = (0..36u32)
                .map(|index| in_flight.claim(key(index + 10), Admit::Memory).unwrap())
                .collect();
            let fetches: Vec<_> = (0..36u32)
                .map(|index| in_flight.get(key(index + 10)).unwrap())
                .collect();
            let fired = Arc::new(crate::io::sync::atomic::AtomicBool::new(false));
            let sleep_calls = Arc::new(crate::io::sync::atomic::AtomicUsize::new(0));
            let seen_duration = Arc::new(Mutex::new(None));
            let sleep_fired = Arc::clone(&fired);
            let sleep_counter = Arc::clone(&sleep_calls);
            let sleep_duration = Arc::clone(&seen_duration);
            let sleep: Sleep = Arc::new(move |duration| {
                sleep_counter.fetch_add(1, crate::io::sync::atomic::Ordering::Relaxed);
                *sleep_duration.lock().unwrap() = Some(duration);
                let fired = Arc::clone(&sleep_fired);
                Box::pin(poll_fn(move |_| {
                    if fired.load(crate::io::sync::atomic::Ordering::Acquire) {
                        Poll::Ready(())
                    } else {
                        Poll::Pending
                    }
                }))
            });
            let mut wait = in_flight.wait_all(&fetches, timeout, WaitTimer::Sleep(&sleep), &clock);
            assert_eq!((&mut wait).now_or_never(), None);
            assert_eq!(
                sleep_calls.load(crate::io::sync::atomic::Ordering::Relaxed),
                1,
                "entire batch shares one sleep timer"
            );
            assert_eq!(*seen_duration.lock().unwrap(), Some(timeout));

            // Settle block 0 before timeout; remaining 35 stay stalled.
            let mut claims = claims.into_iter();
            claims.next().unwrap().ended(Some(memory(99)));
            assert_eq!((&mut wait).now_or_never(), None);
            assert_eq!(
                sleep_calls.load(crate::io::sync::atomic::Ordering::Relaxed),
                1
            );

            fired.store(true, crate::io::sync::atomic::Ordering::Release);
            let ends = wait.now_or_never().expect("batch resolved on timeout");
            assert_eq!(ends.len(), 36);
            assert_eq!(ends[0], FetchEnd::Cached(memory(99)));
            assert!(ends[1..].iter().all(|end| *end == FetchEnd::Abandoned));
            for index in 0..36u32 {
                assert!(in_flight.get(key(index + 10)).is_none());
            }
            drop(claims);
            assert!(in_flight.is_empty());
        });
    }

    #[cfg(unix)]
    #[test]
    fn wait_all_session_deadline_tracks_batch_and_clears_on_finish_or_drop() {
        crate::io::test_schedule::TestSchedule::once(|| {
            let in_flight = Arc::new(InFlight::default());
            let clock = Clock::default();
            let timeout = Duration::from_millis(50);
            let deadline_slot = WaitDeadline::default();

            // 36 stalled blocks share one deadline slot and clear it on timeout.
            let claims: Vec<_> = (0..36u32)
                .map(|index| in_flight.claim(key(index), Admit::Memory).unwrap())
                .collect();
            let fetches: Vec<_> = (0..36u32)
                .map(|index| in_flight.get(key(index)).unwrap())
                .collect();
            let mut wait = in_flight.wait_all(
                &fetches,
                timeout,
                WaitTimer::Session(&deadline_slot),
                &clock,
            );
            assert_eq!((&mut wait).now_or_never(), None);
            assert_eq!(deadline_slot.get(), Some(timeout));
            clock.advance(Duration::from_millis(49));
            assert_eq!((&mut wait).now_or_never(), None);
            assert_eq!(deadline_slot.get(), Some(timeout));
            clock.advance(Duration::from_millis(1));
            let ends = wait.now_or_never().expect("batch timed out");
            assert_eq!(ends, vec![FetchEnd::Abandoned; 36]);
            assert_eq!(deadline_slot.get(), None, "cleared on timeout");
            drop(claims);
            assert!(in_flight.is_empty());

            // Dropping a pending WaitBatch clears the deadline slot too.
            let claim = in_flight.claim(key(100), Admit::Memory).unwrap();
            let fetch = in_flight.get(key(100)).unwrap();
            let fetches = [fetch];
            let mut wait = in_flight.wait_all(
                &fetches,
                timeout,
                WaitTimer::Session(&deadline_slot),
                &clock,
            );
            assert_eq!((&mut wait).now_or_never(), None);
            assert!(deadline_slot.get().is_some());
            drop(wait);
            assert_eq!(deadline_slot.get(), None, "cleared on drop");

            // Resolving normally before timeout clears the deadline slot immediately.
            let mut wait = in_flight.wait_all(
                &fetches,
                timeout,
                WaitTimer::Session(&deadline_slot),
                &clock,
            );
            assert_eq!((&mut wait).now_or_never(), None);
            assert!(deadline_slot.get().is_some());
            claim.ended(Some(memory(7)));
            assert_eq!(wait.now_or_never(), Some(vec![FetchEnd::Cached(memory(7))]));
            assert_eq!(deadline_slot.get(), None, "cleared on normal completion");
            assert!(in_flight.is_empty());
        });
    }

    #[test]
    fn stalled_timeout_and_late_owner_completion_race_cleanly() {
        crate::io::test_schedule::TestSchedule::iterations(32, || {
            let in_flight = Arc::new(InFlight::default());
            let claim = in_flight.claim(key(0), Admit::Memory).unwrap();
            let fetch = in_flight.get(key(0)).unwrap();
            let racer = fetch.join(&in_flight, 1);

            let owner_handle = crate::io::sync::thread::spawn(move || {
                claim.ended(Some(memory(9)));
            });
            let racer_handle = crate::io::sync::thread::spawn(move || {
                drop(racer);
            });
            let timeout_fetch = Arc::clone(&fetch);
            let timeout_in_flight = Arc::clone(&in_flight);
            let timeout_handle = crate::io::sync::thread::spawn(move || {
                timeout_fetch.abandon_if_stalled(&timeout_in_flight)
            });
            let sibling_fetch = Arc::clone(&fetch);
            let sibling_handle = crate::io::sync::thread::spawn(move || {
                shuttle::future::block_on(sibling_fetch.ended())
            });

            owner_handle.join().unwrap();
            racer_handle.join().unwrap();
            let timeout_end = timeout_handle.join().unwrap();
            let sibling_end = sibling_handle.join().unwrap();
            assert_eq!(timeout_end, sibling_end);
            assert!(
                matches!(
                    timeout_end,
                    FetchEnd::Cached(loc) if loc == memory(9)
                ) || timeout_end == FetchEnd::Abandoned
            );
            assert_eq!(fetch.requests(), 0);
            assert!(in_flight.is_empty());
        });
    }
}
