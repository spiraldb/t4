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
use crate::io::sync::{Arc, Mutex, MutexGuard, catch_foreign_unwind};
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

    pub(in crate::cache) fn wait_all<'a, T>(
        &'a self,
        waits: Vec<(T, Arc<BlockFetch>)>,
        timeout: Duration,
        timer: WaitTimer<'a>,
        clock: &'a Clock,
    ) -> WaitBatch<'a, T> {
        let entries = waits
            .into_iter()
            .map(|(item, fetch)| (item, Err(fetch)))
            .collect();
        WaitBatch {
            in_flight: self,
            entries,
            timeout,
            timer,
            clock,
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
            catch_foreign_unwind(|| waiter.wake());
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
            catch_foreign_unwind(|| waiter.wake());
        }
    }

    fn state(&self) -> MutexGuard<'_, FetchState> {
        // Each change sets a count or a field whole: a panic leaves the state whole.
        self.state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }
}

/// Shared deadline and waker slot updated by [`WaitBatch`] while block waits are pending on a
/// session thread, waking the session task at that deadline and clearing on completion or drop.
#[cfg(unix)]
#[derive(Debug, Default)]
pub(in crate::cache) struct WaitDeadline(Mutex<Option<(Duration, Waker)>>);

#[cfg(unix)]
impl WaitDeadline {
    pub(in crate::cache) fn remaining(&self, now: Duration) -> Option<Duration> {
        self.lock().as_ref().map(|(at, _)| at.saturating_sub(now))
    }

    pub(in crate::cache) fn wake_if_due(&self, now: Duration) {
        let waker = {
            let mut slot = self.lock();
            slot.take_if(|(at, _)| now >= *at).map(|(_, waker)| waker)
        };
        if let Some(waker) = waker {
            catch_foreign_unwind(|| waker.wake());
        }
    }

    fn set(&self, armed: Option<(Duration, Waker)>) {
        let previous = std::mem::replace(&mut *self.lock(), armed);
        drop(previous);
    }

    fn lock(&self) -> MutexGuard<'_, Option<(Duration, Waker)>> {
        self.0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }
}

/// Active timer state for [`WaitBatch`], clearing any registered session deadline on completion
/// or drop.
pub(in crate::cache) struct WaitTimer<'a>(TimerState<'a>);

enum TimerState<'a> {
    Sleep(&'a Sleep, Option<BoxFuture<'static, ()>>),
    #[cfg(unix)]
    Session(&'a WaitDeadline, Option<Duration>),
}

impl<'a> WaitTimer<'a> {
    pub(in crate::cache) fn sleep(make: &'a Sleep) -> Self {
        Self(TimerState::Sleep(make, None))
    }

    #[cfg(unix)]
    pub(in crate::cache) fn session(slot: &'a WaitDeadline) -> Self {
        Self(TimerState::Session(slot, None))
    }

    fn sample_clock(&self, clock: &Clock) -> Option<Duration> {
        #[cfg(unix)]
        if matches!(self.0, TimerState::Session(..)) {
            return Some(clock.now());
        }
        let _ = clock;
        None
    }

    /// Resets any armed timer so `poll_expired` arms a fresh `timeout` window after progress.
    fn reset(&mut self) {
        match &mut self.0 {
            TimerState::Sleep(_, active) => *active = None,
            #[cfg(unix)]
            TimerState::Session(_, deadline) => *deadline = None,
        }
    }

    fn poll_expired(
        &mut self,
        timeout: Duration,
        clock: &Clock,
        sampled_now: Option<Duration>,
        cx: &mut Context<'_>,
    ) -> bool {
        #[cfg(not(unix))]
        let _ = (clock, sampled_now);
        match &mut self.0 {
            TimerState::Sleep(make, active) => active
                .get_or_insert_with(|| make(timeout))
                .as_mut()
                .poll(cx)
                .is_ready(),
            #[cfg(unix)]
            TimerState::Session(slot, deadline) => {
                let at = *deadline.get_or_insert_with(|| {
                    sampled_now
                        .expect("sampled before registering waiters on first poll")
                        .saturating_add(timeout)
                });
                if clock.now() >= at {
                    return true;
                }
                slot.set(Some((at, cx.waker().clone())));
                false
            }
        }
    }

    fn clear(&mut self) {
        match &mut self.0 {
            TimerState::Sleep(_, active) => *active = None,
            #[cfg(unix)]
            TimerState::Session(slot, deadline) => {
                if deadline.take().is_some() {
                    slot.set(None);
                }
            }
        }
    }
}

impl Drop for WaitTimer<'_> {
    fn drop(&mut self) {
        self.clear();
    }
}

/// Awaits a batch of in-flight block fetches directly under one waker and one shared timeout,
/// avoiding `join_all` / `FuturesOrdered` sub-waker stalls above 30 blocks.
pub(in crate::cache) struct WaitBatch<'a, T> {
    in_flight: &'a InFlight,
    entries: Vec<(T, Result<FetchEnd, Arc<BlockFetch>>)>,
    timeout: Duration,
    timer: WaitTimer<'a>,
    clock: &'a Clock,
}

impl<T: Unpin> Future for WaitBatch<'_, T> {
    type Output = Vec<(T, FetchEnd)>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        if this.entries.is_empty() {
            return Poll::Ready(Vec::new());
        }
        // Sample the clock before polling any waiter so a concurrent clock advance
        // cannot push an initial or re-armed deadline past the caller's configured wait timeout.
        let sampled_now = this.timer.sample_clock(this.clock);
        let mut any_pending = false;
        let mut made_progress = false;
        for (_, state) in &mut this.entries {
            if let Err(fetch) = state {
                match fetch.poll_ended(cx) {
                    Poll::Ready(end) => {
                        *state = Ok(end);
                        made_progress = true;
                    }
                    Poll::Pending => any_pending = true,
                }
            }
        }
        if any_pending {
            if made_progress {
                this.timer.reset();
            }
            if !this
                .timer
                .poll_expired(this.timeout, this.clock, sampled_now, cx)
            {
                return Poll::Pending;
            }
        }
        this.timer.clear();
        let results = this
            .entries
            .drain(..)
            .map(|(item, state)| {
                let end = state.unwrap_or_else(|fetch| fetch.abandon_if_stalled(this.in_flight));
                (item, end)
            })
            .collect();
        Poll::Ready(results)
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
        for waiter in waiters {
            catch_foreign_unwind(|| waiter.wake());
        }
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

    struct FlagWaker(std::sync::atomic::AtomicBool);

    impl FlagWaker {
        fn new() -> (std::sync::Arc<Self>, Waker) {
            let flag = std::sync::Arc::new(Self(std::sync::atomic::AtomicBool::new(false)));
            let waker = Waker::from(std::sync::Arc::clone(&flag));
            (flag, waker)
        }

        fn take(&self) -> bool {
            self.0.swap(false, std::sync::atomic::Ordering::AcqRel)
        }
    }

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

            let (woken_a, waker_a) = FlagWaker::new();
            let (woken_b, waker_b) = FlagWaker::new();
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
            assert!(woken_a.take());
            assert!(woken_b.take());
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
                    .wait_all::<()>(Vec::new(), timeout, WaitTimer::sleep(&panic_sleep), &clock)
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
                        vec![(0, fetch0), (1, fetch1)],
                        timeout,
                        WaitTimer::sleep(&panic_sleep),
                        &clock,
                    )
                    .now_or_never(),
                Some(vec![
                    (0, FetchEnd::Cached(memory(1))),
                    (1, FetchEnd::Passed(landed)),
                ])
            );
            claim1.ended(None);

            // Slow path with Sleep: creates ONE timer for a >30-block batch and evicts all stalled
            // claims when it fires, while preserving blocks that completed before the timeout.
            let claims: Vec<_> = (0..36u32)
                .map(|index| in_flight.claim(key(index + 10), Admit::Memory).unwrap())
                .collect();
            let waits: Vec<_> = (0..36u32)
                .map(|index| (index, in_flight.get(key(index + 10)).unwrap()))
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
            let mut wait = in_flight.wait_all(waits, timeout, WaitTimer::sleep(&sleep), &clock);
            assert_eq!((&mut wait).now_or_never(), None);
            assert_eq!(
                sleep_calls.load(crate::io::sync::atomic::Ordering::Relaxed),
                1,
                "entire batch shares one sleep timer"
            );
            assert_eq!(*seen_duration.lock().unwrap(), Some(timeout));

            // Settle block 0 before timeout; progress resets the shared timer for remaining blocks.
            let mut claims = claims.into_iter();
            claims.next().unwrap().ended(Some(memory(99)));
            assert_eq!((&mut wait).now_or_never(), None);
            assert_eq!(
                sleep_calls.load(crate::io::sync::atomic::Ordering::Relaxed),
                2,
                "completing a block resets the batch wait timer"
            );

            fired.store(true, crate::io::sync::atomic::Ordering::Release);
            let ends = wait.now_or_never().expect("batch resolved on timeout");
            assert_eq!(ends.len(), 36);
            assert_eq!(ends[0], (0, FetchEnd::Cached(memory(99))));
            assert!(
                ends[1..]
                    .iter()
                    .enumerate()
                    .all(|(i, (idx, end))| *idx == (i + 1) as u32 && *end == FetchEnd::Abandoned)
            );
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
            let (woken, waker) = FlagWaker::new();

            // 36 stalled blocks share one deadline+waker slot and clear it on timeout.
            let claims: Vec<_> = (0..36u32)
                .map(|index| in_flight.claim(key(index), Admit::Memory).unwrap())
                .collect();
            let waits: Vec<_> = (0..36u32)
                .map(|index| (index, in_flight.get(key(index)).unwrap()))
                .collect();
            let mut wait = std::pin::pin!(in_flight.wait_all(
                waits,
                timeout,
                WaitTimer::session(&deadline_slot),
                &clock,
            ));
            assert!(
                wait.as_mut()
                    .poll(&mut Context::from_waker(&waker))
                    .is_pending()
            );
            assert_eq!(deadline_slot.remaining(clock.now()), Some(timeout));
            clock.advance(Duration::from_millis(49));
            deadline_slot.wake_if_due(clock.now());
            assert!(!woken.take());
            assert!(
                wait.as_mut()
                    .poll(&mut Context::from_waker(&waker))
                    .is_pending()
            );
            assert_eq!(
                deadline_slot.remaining(clock.now()),
                Some(Duration::from_millis(1))
            );
            clock.advance(Duration::from_millis(1));
            deadline_slot.wake_if_due(clock.now());
            assert!(woken.take(), "due deadline wakes registered session waker");
            let Poll::Ready(ends) = wait.as_mut().poll(&mut Context::from_waker(&waker)) else {
                panic!("batch timed out");
            };
            let expected: Vec<_> = (0..36u32).map(|i| (i, FetchEnd::Abandoned)).collect();
            assert_eq!(ends, expected);
            assert_eq!(
                deadline_slot.remaining(clock.now()),
                None,
                "cleared on timeout"
            );
            drop(claims);
            assert!(in_flight.is_empty());

            // Dropping a pending WaitBatch clears the deadline+waker slot too.
            let claim = in_flight.claim(key(100), Admit::Memory).unwrap();
            let fetch = in_flight.get(key(100)).unwrap();
            let mut wait = in_flight.wait_all(
                vec![(100, Arc::clone(&fetch))],
                timeout,
                WaitTimer::session(&deadline_slot),
                &clock,
            );
            assert_eq!((&mut wait).now_or_never(), None);
            assert!(deadline_slot.remaining(clock.now()).is_some());
            drop(wait);
            assert_eq!(
                deadline_slot.remaining(clock.now()),
                None,
                "cleared on drop"
            );

            // Resolving normally before timeout clears the deadline+waker slot immediately.
            let mut wait = in_flight.wait_all(
                vec![(100, fetch)],
                timeout,
                WaitTimer::session(&deadline_slot),
                &clock,
            );
            assert_eq!((&mut wait).now_or_never(), None);
            assert!(deadline_slot.remaining(clock.now()).is_some());
            claim.ended(Some(memory(7)));
            assert_eq!(
                wait.now_or_never(),
                Some(vec![(100, FetchEnd::Cached(memory(7)))])
            );
            assert_eq!(
                deadline_slot.remaining(clock.now()),
                None,
                "cleared on normal completion"
            );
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

    #[test]
    fn wait_all_resets_timer_on_streaming_progress_without_false_abandonment() {
        crate::io::test_schedule::TestSchedule::once(|| {
            let in_flight = Arc::new(InFlight::default());
            let clock = Clock::default();
            let timeout = Duration::from_millis(25);

            // 1. Sleep timer: 64-block healthy stream completing one block per step resets its
            // timer on every completed block instead of abandoning remaining blocks mid-stream.
            let claims: Vec<_> = (0..64u32)
                .map(|i| in_flight.claim(key(i), Admit::Memory).unwrap())
                .collect();
            let waits: Vec<_> = (0..64u32)
                .map(|i| (i, in_flight.get(key(i)).unwrap()))
                .collect();
            let gates = Arc::new(Mutex::new(std::collections::VecDeque::<
                Arc<crate::io::sync::atomic::AtomicBool>,
            >::new()));
            let sleep_gates = Arc::clone(&gates);
            let sleep: Sleep = Arc::new(move |_| {
                let fired = Arc::new(crate::io::sync::atomic::AtomicBool::new(false));
                sleep_gates.lock().unwrap().push_back(Arc::clone(&fired));
                Box::pin(poll_fn(move |_| {
                    if fired.load(crate::io::sync::atomic::Ordering::Acquire) {
                        Poll::Ready(())
                    } else {
                        Poll::Pending
                    }
                }))
            });
            let mut wait = in_flight.wait_all(waits, timeout, WaitTimer::sleep(&sleep), &clock);
            assert_eq!((&mut wait).now_or_never(), None);
            assert_eq!(gates.lock().unwrap().len(), 1);

            let mut claims = claims.into_iter();
            for i in 0..63u32 {
                // Even if the previous timer had just become ready, completing block `i` counts
                // as forward progress and arms a fresh timer for the remaining blocks.
                gates
                    .lock()
                    .unwrap()
                    .pop_front()
                    .unwrap()
                    .store(true, crate::io::sync::atomic::Ordering::Release);
                claims.next().unwrap().ended(Some(memory(i)));
                assert_eq!((&mut wait).now_or_never(), None);
                assert_eq!(gates.lock().unwrap().len(), 1);
            }
            claims.next().unwrap().ended(Some(memory(63)));
            let ends = wait.now_or_never().expect("all 64 blocks completed");
            let expected: Vec<_> = (0..64u32)
                .map(|i| (i, FetchEnd::Cached(memory(i))))
                .collect();
            assert_eq!(ends, expected);
            assert!(in_flight.is_empty());

            // 2. Session deadline timer: 64-block stream at 1 ms/block (64 ms total > 25 ms
            // timeout) completes all 64 blocks with zero abandonment, whereas stalling after 10
            // blocks abandons blocks 10..20 at 10 + 25 = 35 ms.
            #[cfg(unix)]
            {
                let deadline_slot = WaitDeadline::default();
                let (woken, waker) = FlagWaker::new();

                let claims: Vec<_> = (0..64u32)
                    .map(|i| in_flight.claim(key(100 + i), Admit::Memory).unwrap())
                    .collect();
                let waits: Vec<_> = (0..64u32)
                    .map(|i| (i, in_flight.get(key(100 + i)).unwrap()))
                    .collect();
                let mut wait = std::pin::pin!(in_flight.wait_all(
                    waits,
                    timeout,
                    WaitTimer::session(&deadline_slot),
                    &clock,
                ));
                assert!(
                    wait.as_mut()
                        .poll(&mut Context::from_waker(&waker))
                        .is_pending()
                );

                let mut claims = claims.into_iter();
                for i in 0..63u32 {
                    clock.advance(Duration::from_millis(1));
                    claims.next().unwrap().ended(Some(memory(i)));
                    assert!(
                        wait.as_mut()
                            .poll(&mut Context::from_waker(&waker))
                            .is_pending()
                    );
                    assert_eq!(
                        deadline_slot.remaining(clock.now()),
                        Some(timeout),
                        "block {i} progress re-arms a full 25 ms session deadline"
                    );
                }
                clock.advance(Duration::from_millis(1));
                claims.next().unwrap().ended(Some(memory(63)));
                let Poll::Ready(ends) = wait.as_mut().poll(&mut Context::from_waker(&waker)) else {
                    panic!("64 ms streaming batch must complete without false abandonment");
                };
                assert_eq!(ends, expected);
                assert_eq!(deadline_slot.remaining(clock.now()), None);
                assert!(in_flight.is_empty());

                // Partial progress (10 blocks) followed by a genuine stall still times out at +25 ms.
                let claims: Vec<_> = (0..20u32)
                    .map(|i| in_flight.claim(key(200 + i), Admit::Memory).unwrap())
                    .collect();
                let waits: Vec<_> = (0..20u32)
                    .map(|i| (i, in_flight.get(key(200 + i)).unwrap()))
                    .collect();
                let mut wait = std::pin::pin!(in_flight.wait_all(
                    waits,
                    timeout,
                    WaitTimer::session(&deadline_slot),
                    &clock,
                ));
                assert!(
                    wait.as_mut()
                        .poll(&mut Context::from_waker(&waker))
                        .is_pending()
                );
                let mut claims = claims.into_iter();
                for i in 0..10u32 {
                    clock.advance(Duration::from_millis(1));
                    claims.next().unwrap().ended(Some(memory(i)));
                    assert!(woken.take());
                    assert!(
                        wait.as_mut()
                            .poll(&mut Context::from_waker(&waker))
                            .is_pending()
                    );
                }
                clock.advance(Duration::from_millis(24));
                deadline_slot.wake_if_due(clock.now());
                assert!(!woken.take());
                clock.advance(Duration::from_millis(1));
                deadline_slot.wake_if_due(clock.now());
                assert!(woken.take());
                let Poll::Ready(ends) = wait.as_mut().poll(&mut Context::from_waker(&waker)) else {
                    panic!("stalled tail must time out 25 ms after last progress");
                };
                for (i, (idx, end)) in ends.into_iter().enumerate() {
                    assert_eq!(idx, i as u32);
                    if i < 10 {
                        assert_eq!(end, FetchEnd::Cached(memory(i as u32)));
                    } else {
                        assert_eq!(end, FetchEnd::Abandoned);
                    }
                }
                drop(claims);
                assert!(in_flight.is_empty());
            }
        });
    }

    #[test]
    fn panicking_waker_is_isolated_across_in_flight_wake_paths() {
        struct PanicWaker;
        impl std::task::Wake for PanicWaker {
            fn wake(self: std::sync::Arc<Self>) {
                panic!("injected in_flight waker panic");
            }
        }

        crate::io::test_schedule::TestSchedule::once(|| {
            let in_flight = Arc::new(InFlight::default());
            let panic_waker = Waker::from(std::sync::Arc::new(PanicWaker));

            // 1. `FetchClaim::landed` isolates panicking waker and still wakes sibling.
            {
                let claim = in_flight.claim(key(1), Admit::Disk).unwrap();
                let fetch = in_flight.get(key(1)).unwrap();
                let (woken, sibling_waker) = FlagWaker::new();
                let mut w1 = std::pin::pin!(fetch.ended());
                let mut w2 = Box::pin(fetch.ended());
                assert!(
                    w1.as_mut()
                        .poll(&mut Context::from_waker(&panic_waker))
                        .is_pending()
                );
                assert!(
                    w2.as_mut()
                        .poll(&mut Context::from_waker(&sibling_waker))
                        .is_pending()
                );
                claim.landed(Bytes::from_static(b"landed"));
                assert!(woken.take(), "sibling woken despite panicking waker");
                assert_eq!(
                    w2.now_or_never(),
                    Some(FetchEnd::Passed(Bytes::from_static(b"landed")))
                );
                claim.ended(Some(memory(1)));
            }

            // 2. `BlockFetch::end_requests` isolates panicking waker and still wakes sibling.
            {
                let claim = in_flight.claim(key(2), Admit::Memory).unwrap();
                let fetch = in_flight.get(key(2)).unwrap();
                let (woken, sibling_waker) = FlagWaker::new();
                let mut w1 = std::pin::pin!(fetch.ended());
                let mut w2 = Box::pin(fetch.ended());
                assert!(
                    w1.as_mut()
                        .poll(&mut Context::from_waker(&panic_waker))
                        .is_pending()
                );
                assert!(
                    w2.as_mut()
                        .poll(&mut Context::from_waker(&sibling_waker))
                        .is_pending()
                );
                claim.ended(Some(memory(2)));
                assert!(woken.take(), "sibling woken despite panicking waker");
                assert_eq!(w2.now_or_never(), Some(FetchEnd::Cached(memory(2))));
            }

            // 3. `BlockFetch::abandon_if_stalled` isolates panicking waker and still wakes sibling.
            {
                let claim = in_flight.claim(key(3), Admit::Memory).unwrap();
                let fetch = in_flight.get(key(3)).unwrap();
                let (woken, sibling_waker) = FlagWaker::new();
                let mut w1 = std::pin::pin!(fetch.ended());
                let mut w2 = Box::pin(fetch.ended());
                assert!(
                    w1.as_mut()
                        .poll(&mut Context::from_waker(&panic_waker))
                        .is_pending()
                );
                assert!(
                    w2.as_mut()
                        .poll(&mut Context::from_waker(&sibling_waker))
                        .is_pending()
                );
                assert_eq!(fetch.abandon_if_stalled(&in_flight), FetchEnd::Abandoned);
                assert!(woken.take(), "sibling woken despite panicking waker");
                assert_eq!(w2.now_or_never(), Some(FetchEnd::Abandoned));
                drop(claim);
            }

            // 4. `WaitDeadline::wake_if_due` isolates a panicking waker without unwinding.
            #[cfg(unix)]
            {
                let deadline = WaitDeadline::default();
                deadline.set(Some((Duration::from_millis(10), panic_waker)));
                deadline.wake_if_due(Duration::from_millis(10));
                assert_eq!(deadline.remaining(Duration::from_millis(10)), None);
            }

            assert!(in_flight.is_empty());
        });
    }
}
