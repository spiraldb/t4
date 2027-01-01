use std::collections::HashMap;
use std::future::Future;
use std::num::NonZeroU8;
use std::pin::Pin;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::task::Context;
use std::task::Poll;
use std::task::Waker;
use std::time::Duration;

use bytes::Bytes;
use futures_util::future::BoxFuture;

use super::index::Location;
use crate::cache::BlockKey;
use crate::cache::Sleep;
use crate::cache::policy::Admit;
use crate::io::sync::Arc;
use crate::io::sync::Mutex;
use crate::io::sync::MutexGuard;
use crate::io::time::Clock;
use crate::io::waker_relay::WakerRelay;

#[derive(Debug, Default)]
pub(in crate::cache::storage) struct WakerSlots {
    next_id: u64,
    entries: Vec<(u64, Waker)>,
}

impl WakerSlots {
    /// Inserts or updates `slot`, returning any displaced `Waker` so callers drop it outside the
    /// enclosing mutex.
    fn register(&mut self, slot: &mut Option<u64>, waker: Waker) -> Option<Waker> {
        if let Some(id) = *slot
            && let Some((_, existing)) = self
                .entries
                .iter_mut()
                .find(|(entry_id, _)| *entry_id == id)
        {
            return Some(std::mem::replace(existing, waker));
        }
        self.next_id += 1;
        let id = self.next_id;
        *slot = Some(id);
        self.entries.push((id, waker));
        None
    }

    fn remove(&mut self, id: u64) -> Option<Waker> {
        self.entries
            .iter()
            .position(|(entry_id, _)| *entry_id == id)
            .map(|idx| self.entries.swap_remove(idx).1)
    }

    pub(in crate::cache::storage) fn take_all(&mut self) -> Vec<Waker> {
        std::mem::take(&mut self.entries)
            .into_iter()
            .map(|(_, waker)| waker)
            .collect()
    }

    fn clear_slot(&mut self, slot: &mut Option<u64>) -> Option<Waker> {
        slot.take().and_then(|id| self.remove(id))
    }

    fn is_current(&self, slot: Option<u64>, waker: &Waker) -> bool {
        slot.is_some_and(|id| self.will_wake(id, waker))
    }

    fn wake_all(wakers: Vec<Waker>) {
        WakerRelay::wake_inline(wakers);
    }

    /// Polls `access` under `lock` and registers `cx.waker()` into `slot` when pending, cloning
    /// new wakers and dropping displaced or unused wakers strictly outside `lock` so reentrant
    /// `RawWaker` clone/drop callbacks cannot re-enter the enclosing mutex.
    pub(in crate::cache::storage) fn poll_locked<'m, S: 'm, R>(
        slot: &mut Option<u64>,
        cx: &Context<'_>,
        mut lock: impl FnMut() -> MutexGuard<'m, S>,
        mut access: impl FnMut(&mut S) -> (Option<R>, &mut Self),
    ) -> Poll<R> {
        {
            let mut guard = lock();
            let (ready, slots) = access(&mut guard);
            if let Some(output) = ready {
                let old = slots.clear_slot(slot);
                drop(guard);
                drop(old);
                return Poll::Ready(output);
            }
            if slots.is_current(*slot, cx.waker()) {
                return Poll::Pending;
            }
        }
        let new_waker = cx.waker().clone();
        let (poll, drop_a, drop_b) = {
            let mut guard = lock();
            let (ready, slots) = access(&mut guard);
            match ready {
                Some(output) => (Poll::Ready(output), Some(new_waker), slots.clear_slot(slot)),
                None => (Poll::Pending, slots.register(slot, new_waker), None),
            }
        };
        drop((drop_a, drop_b));
        poll
    }

    /// Removes any waker registered in `slot` and drops it after releasing `lock`.
    pub(in crate::cache::storage) fn clear_locked<'m, S: 'm>(
        slot: &mut Option<u64>,
        lock: impl FnOnce() -> MutexGuard<'m, S>,
        access: impl FnOnce(&mut S) -> &mut Self,
    ) {
        if let Some(id) = slot.take() {
            let removed = {
                let mut guard = lock();
                access(&mut guard).remove(id)
            };
            drop(removed);
        }
    }

    fn will_wake(&self, id: u64, waker: &Waker) -> bool {
        self.entries
            .iter()
            .find(|(entry_id, _)| *entry_id == id)
            .is_some_and(|(_, existing)| existing.will_wake(waker))
    }

    #[cfg(test)]
    fn len(&self) -> usize {
        self.entries.len()
    }

    #[cfg(test)]
    pub(in crate::cache::storage) fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }
}

#[repr(align(64))]
#[derive(Debug, Default)]
struct FetchShard {
    fetches: Mutex<HashMap<u64, Arc<BlockFetch>>>,
    count: AtomicUsize,
}

impl FetchShard {
    fn lock(&self) -> MutexGuard<'_, HashMap<u64, Arc<BlockFetch>>> {
        // Each change is one insert or remove. A panic leaves the map whole.
        self.fetches
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }
}

#[derive(Debug)]
pub(in crate::cache) struct InFlight {
    shards: [FetchShard; Self::SHARDS],
}

impl Default for InFlight {
    fn default() -> Self {
        Self {
            shards: std::array::from_fn(|_| FetchShard::default()),
        }
    }
}

impl InFlight {
    const SHARDS: usize = 64;
    const SHARD_SHIFT: u32 = u64::BITS - Self::SHARDS.trailing_zeros();

    #[cfg(all(test, any(unix, not(feature = "shuttle"))))]
    pub(in crate::cache) fn waiting_reads(&self) -> usize {
        self.shards
            .iter()
            .map(|shard| {
                shard
                    .lock()
                    .values()
                    .map(|fetch| fetch.state().waiters.len())
                    .sum::<usize>()
            })
            .sum()
    }

    pub(in crate::cache::storage) fn count(&self) -> usize {
        self.shards
            .iter()
            .map(|shard| shard.count.load(Ordering::Relaxed))
            .sum()
    }

    pub(in crate::cache) fn get(&self, key: BlockKey) -> Option<Arc<BlockFetch>> {
        Self::live(&self.shard(key).lock(), key).cloned()
    }

    pub(in crate::cache) fn claim(
        self: &Arc<Self>,
        key: BlockKey,
        admit: Admit,
    ) -> Result<FetchClaim, Arc<BlockFetch>> {
        let shard = self.shard(key);
        let mut fetches = shard.lock();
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
                waiters: WakerSlots::default(),
            }),
        });
        fetches.insert(key.packed(), Arc::clone(&fetch));
        shard.count.store(fetches.len(), Ordering::Relaxed);
        Ok(FetchClaim {
            in_flight: Arc::clone(self),
            fetch,
            requests: 1,
        })
    }

    pub(in crate::cache) fn wait_batch<'a, T>(
        &'a self,
        waits: Vec<(T, Arc<BlockFetch>)>,
        timeout: Option<Duration>,
        timer: Option<WaitTimer<'a>>,
        clock: &'a Clock,
    ) -> WaitBatch<'a, T> {
        let entries = waits
            .into_iter()
            .map(|(item, fetch)| (item, WaitEntry::Pending { fetch, slot: None }))
            .collect();
        WaitBatch {
            in_flight: self,
            entries,
            timed: timeout.zip(timer),
            clock,
        }
    }

    #[cfg(any(test, feature = "__fuzz", feature = "simulation"))]
    pub(in crate::cache) fn is_empty(&self) -> bool {
        self.shards.iter().all(|shard| shard.lock().is_empty())
    }

    /// An ended fetch stays until its thread removes it; a read must not wait on it. A landed one
    /// stays live until its write is done, so that no read fetches its block again meanwhile.
    fn live(fetches: &HashMap<u64, Arc<BlockFetch>>, key: BlockKey) -> Option<&Arc<BlockFetch>> {
        fetches
            .get(&key.packed())
            .filter(|fetch| fetch.state().ended.is_none())
    }

    /// A retry can replace an ended or stalled fetch.
    fn remove(&self, fetches: &mut HashMap<u64, Arc<BlockFetch>>, fetch: &Arc<BlockFetch>) {
        if fetches
            .get(&fetch.key.packed())
            .is_some_and(|in_flight| Arc::ptr_eq(in_flight, fetch))
        {
            fetches.remove(&fetch.key.packed());
            self.shard(fetch.key)
                .count
                .store(fetches.len(), Ordering::Relaxed);
        }
    }

    fn shard(&self, key: BlockKey) -> &FetchShard {
        // The high six product bits depend on both the file version and the block index.
        let hash = key.packed().wrapping_mul(0x9e37_79b9_7f4a_7c15);
        &self.shards[(hash >> Self::SHARD_SHIFT) as usize]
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
    waiters: WakerSlots,
}

impl FetchState {
    fn ready_end(&self) -> Option<FetchEnd> {
        match (&self.landed, &self.ended) {
            (
                Some(bytes),
                None | Some(FetchEnd::Cached(Location::Disk(_)) | FetchEnd::Abandoned),
            ) => Some(FetchEnd::Passed(bytes.clone())),
            (_, ended) => ended.clone(),
        }
    }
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

    /// The policy saw a snapshot. Recheck the threshold and reserve the full race under one lock.
    pub(in crate::cache) fn try_join(
        self: &Arc<Self>,
        in_flight: &Arc<InFlight>,
        race: NonZeroU8,
    ) -> Option<FetchClaim> {
        let requests = u32::from(race.get());
        let mut state = self.state();
        if state.requests >= requests || state.ended.is_some() || state.landed.is_some() {
            return None;
        }
        state.requests += requests;
        Some(FetchClaim {
            in_flight: Arc::clone(in_flight),
            fetch: Arc::clone(self),
            requests,
        })
    }

    pub(in crate::cache) fn landed(&self) -> Option<Bytes> {
        self.state().landed.clone()
    }

    /// A landed block ends a wait at once: its bytes are in, though not yet on disk.
    #[cfg(test)]
    fn ended(&self) -> FetchWait<'_> {
        FetchWait {
            fetch: self,
            slot: None,
        }
    }

    /// Let retries claim the key. Only producers settle the fetch for other waiters.
    fn abandon_if_stalled(self: &Arc<Self>, in_flight: &InFlight) -> FetchEnd {
        // Match the shard-before-state lock order in InFlight::live. Settlement
        // cannot change the result between the check and removal.
        let mut fetches = in_flight.shard(self.key).lock();
        let state = self.state();
        if let Some(end) = state.ready_end() {
            return end;
        }
        in_flight.remove(&mut fetches, self);
        FetchEnd::Abandoned
    }

    fn poll_ended_slot(&self, slot: &mut Option<u64>, cx: &mut Context<'_>) -> Poll<FetchEnd> {
        WakerSlots::poll_locked(
            slot,
            cx,
            || self.state(),
            |state| (state.ready_end(), &mut state.waiters),
        )
    }

    fn remove_waiter(&self, slot: &mut Option<u64>) {
        WakerSlots::clear_locked(slot, || self.state(), |state| &mut state.waiters);
    }

    fn end_requests(
        self: &Arc<Self>,
        in_flight: Option<&InFlight>,
        requests: u32,
        had: Option<FetchEnd>,
    ) {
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
            state.waiters.take_all()
        };
        if let Some(in_flight) = in_flight {
            in_flight.remove(&mut in_flight.shard(self.key).lock(), self);
        }
        WakerSlots::wake_all(waiters);
    }

    fn state(&self) -> MutexGuard<'_, FetchState> {
        // Each change sets a count or a field whole: a panic leaves the state whole.
        self.state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }
}

#[cfg(test)]
struct FetchWait<'a> {
    fetch: &'a BlockFetch,
    slot: Option<u64>,
}

#[cfg(test)]
impl Future for FetchWait<'_> {
    type Output = FetchEnd;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        this.fetch.poll_ended_slot(&mut this.slot, cx)
    }
}

#[cfg(test)]
impl Drop for FetchWait<'_> {
    fn drop(&mut self) {
        self.fetch.remove_waiter(&mut self.slot);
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
        WakerRelay::wake_inline(waker);
    }

    fn set(&self, armed: Option<(Duration, Waker)>) {
        let previous = {
            let mut slot = self.lock();
            std::mem::replace(&mut *slot, armed)
        };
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

    #[cfg_attr(
        unix,
        expect(
            clippy::expect_used,
            reason = "The first poll samples the clock before it registers waiters."
        )
    )]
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

enum WaitEntry {
    Pending {
        fetch: Arc<BlockFetch>,
        slot: Option<u64>,
    },
    Ready(FetchEnd),
}

/// Awaits a batch of in-flight block fetches directly under one waker and an optional shared
/// timeout, avoiding `join_all` / `FuturesOrdered` sub-waker allocations and stalls above 30 blocks.
pub(in crate::cache) struct WaitBatch<'a, T> {
    in_flight: &'a InFlight,
    entries: Vec<(T, WaitEntry)>,
    timed: Option<(Duration, WaitTimer<'a>)>,
    clock: &'a Clock,
}

impl<T: Unpin> Future for WaitBatch<'_, T> {
    type Output = Vec<(T, FetchEnd)>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        if this.entries.is_empty() {
            return Poll::Ready(Vec::new());
        }
        let mut expired = false;
        loop {
            // Sample the clock before polling any waiter so a concurrent clock advance
            // cannot push an initial or re-armed deadline past the caller's configured wait timeout.
            let sampled_now = this
                .timed
                .as_ref()
                .and_then(|(_, timer)| timer.sample_clock(this.clock));
            let mut any_pending = false;
            let mut made_progress = false;
            for (_, entry) in &mut this.entries {
                if let WaitEntry::Pending { fetch, slot } = entry {
                    match fetch.poll_ended_slot(slot, cx) {
                        Poll::Ready(end) => {
                            *entry = WaitEntry::Ready(end);
                            made_progress = true;
                        }
                        Poll::Pending => any_pending = true,
                    }
                }
            }
            // A producer can finish inside the timer poll. Only a second pass
            // without progress permits abandonment of the rest of the batch.
            if !any_pending || (expired && !made_progress) {
                break;
            }
            let Some((timeout, timer)) = &mut this.timed else {
                return Poll::Pending;
            };
            if made_progress {
                timer.reset();
            }
            expired = timer.poll_expired(*timeout, this.clock, sampled_now, cx);
            if !expired {
                return Poll::Pending;
            }
        }
        if let Some((_, timer)) = &mut this.timed {
            timer.clear();
        }
        let results = this
            .entries
            .drain(..)
            .map(|(item, entry)| {
                let end = match entry {
                    WaitEntry::Ready(end) => end,
                    WaitEntry::Pending { fetch, mut slot } => {
                        fetch.remove_waiter(&mut slot);
                        fetch.abandon_if_stalled(this.in_flight)
                    }
                };
                (item, end)
            })
            .collect();
        Poll::Ready(results)
    }
}

impl<T> Drop for WaitBatch<'_, T> {
    fn drop(&mut self) {
        for (_, entry) in &mut self.entries {
            if let WaitEntry::Pending { fetch, slot } = entry {
                fetch.remove_waiter(slot);
            }
        }
    }
}

#[derive(Debug)]
pub(in crate::cache) struct FetchClaim {
    in_flight: Arc<InFlight>,
    fetch: Arc<BlockFetch>,
    requests: u32,
}

impl FetchClaim {
    #[cfg(test)]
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

    /// The shard lock excludes new waiters. Only the map and this claim can own the fetch.
    pub(in crate::cache::storage) fn finish_if_unshared(&mut self) -> bool {
        let key = self.fetch.key.packed();
        let shard = self.in_flight.shard(self.fetch.key);
        let mut fetches = shard.lock();
        if Arc::strong_count(&self.fetch) != 2
            || !fetches
                .get(&key)
                .is_some_and(|current| Arc::ptr_eq(current, &self.fetch))
        {
            return false;
        }
        let removed = fetches.remove(&key);
        shard.count.store(fetches.len(), Ordering::Relaxed);
        drop(fetches);
        drop(removed);

        // Acquire prior owners' releases before we skip the fetch state lock.
        let sole_owner = Arc::get_mut(&mut self.fetch).is_some();
        debug_assert!(sole_owner);
        if sole_owner {
            self.requests = 0;
        }
        sole_owner
    }

    pub(super) fn pass_if_shared(mut self, bytes: &[u8]) {
        // Detach before the count so no new reader can join. Even an unpolled
        // waiter owns an Arc, and a timeout can already have removed the map entry.
        self.in_flight.remove(
            &mut self.in_flight.shard(self.fetch.key).lock(),
            &self.fetch,
        );
        let passed = (Arc::strong_count(&self.fetch) > 1)
            .then(|| FetchEnd::Passed(Bytes::copy_from_slice(bytes)));
        self.fetch
            .end_requests(None, std::mem::take(&mut self.requests), passed);
    }

    #[expect(
        clippy::unwrap_used,
        reason = "The single-piece branch checks the length first."
    )]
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
            state.waiters.take_all()
        };
        WakerSlots::wake_all(waiters);
    }

    fn end(&mut self, had: Option<FetchEnd>) {
        let requests = std::mem::take(&mut self.requests);
        if requests > 0 {
            self.fetch
                .end_requests(Some(&self.in_flight), requests, had);
        }
    }
}

impl Drop for FetchClaim {
    fn drop(&mut self) {
        self.end(None);
    }
}

#[cfg(test)]
mod tests;
