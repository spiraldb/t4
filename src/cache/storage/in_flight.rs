use std::collections::HashMap;
use std::future::Future;
use std::num::NonZeroU8;
use std::pin::Pin;
use std::task::{Context, Poll, Waker};
use std::time::Duration;

use bytes::Bytes;
use futures_util::future::BoxFuture;

use super::index::Location;
use crate::cache::BlockKey;
use crate::cache::Sleep;
use crate::cache::policy::Admit;
use crate::io::sync::{Arc, Mutex, MutexGuard};
use crate::io::time::Clock;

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

    fn is_current(&self, slot: &Option<u64>, waker: &Waker) -> bool {
        slot.is_some_and(|id| self.will_wake(id, waker))
    }

    fn wake_all(wakers: Vec<Waker>) {
        crate::io::waker_relay::WakerRelay::wake_inline(wakers);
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
            if slots.is_current(slot, cx.waker()) {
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
struct FetchShard(Mutex<HashMap<u64, Arc<BlockFetch>>>);

impl FetchShard {
    fn lock(&self) -> MutexGuard<'_, HashMap<u64, Arc<BlockFetch>>> {
        // Each change is one insert or remove. A panic leaves the map whole.
        self.0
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

    pub(in crate::cache) fn get(&self, key: BlockKey) -> Option<Arc<BlockFetch>> {
        Self::live(&self.shard(key).lock(), key).cloned()
    }

    pub(in crate::cache) fn claim(
        self: &Arc<Self>,
        key: BlockKey,
        admit: Admit,
    ) -> Result<FetchClaim, Arc<BlockFetch>> {
        let mut fetches = self.shard(key).lock();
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
    fn remove(fetches: &mut HashMap<u64, Arc<BlockFetch>>, fetch: &Arc<BlockFetch>) {
        if fetches
            .get(&fetch.key.packed())
            .is_some_and(|in_flight| Arc::ptr_eq(in_flight, fetch))
        {
            fetches.remove(&fetch.key.packed());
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
    #[cfg(all(test, feature = "shuttle"))]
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
        InFlight::remove(&mut fetches, self);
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
            InFlight::remove(&mut in_flight.shard(self.key).lock(), self);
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

#[cfg(all(test, feature = "shuttle"))]
struct FetchWait<'a> {
    fetch: &'a BlockFetch,
    slot: Option<u64>,
}

#[cfg(all(test, feature = "shuttle"))]
impl Future for FetchWait<'_> {
    type Output = FetchEnd;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        this.fetch.poll_ended_slot(&mut this.slot, cx)
    }
}

#[cfg(all(test, feature = "shuttle"))]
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
        crate::io::waker_relay::WakerRelay::wake_inline(waker);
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

    pub(super) fn pass_if_shared(mut self, bytes: &[u8]) {
        // Detach before the count so no new reader can join. Even an unpolled
        // waiter owns an Arc, and a timeout can already have removed the map entry.
        InFlight::remove(
            &mut self.in_flight.shard(self.fetch.key).lock(),
            &self.fetch,
        );
        let passed = (Arc::strong_count(&self.fetch) > 1)
            .then(|| FetchEnd::Passed(Bytes::copy_from_slice(bytes)));
        self.fetch
            .end_requests(None, std::mem::take(&mut self.requests), passed);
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

#[cfg(all(test, feature = "shuttle"))]
mod tests {
    use std::future::poll_fn;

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
    fn joined_waiter_keeps_landed_bytes_after_disk_success_or_failure() {
        crate::io::test_schedule::TestSchedule::once(|| {
            let in_flight = Arc::new(InFlight::default());
            let bytes = Bytes::from_static(b"downloaded");
            for location in [Some(Location::Disk(ChunkId::new(3))), None] {
                let claim = in_flight.claim(key(0), Admit::Disk).unwrap();
                let fetch = in_flight.claim(key(0), Admit::Memory).unwrap_err();
                let mut waiter = fetch.ended();
                assert_eq!((&mut waiter).now_or_never(), None);
                claim.landed(bytes.clone());
                claim.ended(location);
                // Passed serves the waiter directly, without a disk read or a retry GET.
                assert_eq!(waiter.now_or_never(), Some(FetchEnd::Passed(bytes.clone())));
                assert!(in_flight.get(key(0)).is_none());
            }
        });
    }

    #[test]
    fn progress_during_expiry_rearms_the_batch_before_any_abandonment() {
        crate::io::test_schedule::TestSchedule::once(|| {
            let in_flight = Arc::new(InFlight::default());
            let clock = Clock::default();
            let sibling = in_flight.claim(key(0), Admit::Memory).unwrap();
            let last = in_flight.claim(key(1), Admit::Memory).unwrap();
            let waits = vec![
                (0, Arc::clone(sibling.fetch())),
                (1, Arc::clone(last.fetch())),
            ];
            let completion = Mutex::new(Some(last));
            let sleep: Sleep = Arc::new(move |_| {
                let last = completion.lock().unwrap().take();
                Box::pin(async move {
                    if let Some(last) = last {
                        last.ended(Some(memory(1)));
                    } else {
                        std::future::pending().await
                    }
                })
            });
            let mut batch = in_flight.wait_batch(
                waits,
                Some(Duration::from_secs(1)),
                Some(WaitTimer::sleep(&sleep)),
                &clock,
            );
            assert_eq!((&mut batch).now_or_never(), None);
            assert!(in_flight.get(key(0)).is_some());
            assert_eq!((&mut batch).now_or_never(), None);
            sibling.ended(Some(memory(0)));
            assert_eq!(
                batch.now_or_never(),
                Some(vec![
                    (0, FetchEnd::Cached(memory(0))),
                    (1, FetchEnd::Cached(memory(1))),
                ])
            );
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
    fn timeout_detaches_the_fetch_but_siblings_still_receive_landed_bytes() {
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
            assert!(!woken_a.take());
            assert!(!woken_b.take());
            assert!(in_flight.get(key(0)).is_none());

            // A replacement fetch claims the same key and stays protected from late settlement.
            let replacement = in_flight.claim(key(0), Admit::Memory).unwrap();
            assert!(Arc::ptr_eq(
                &in_flight.get(key(0)).unwrap(),
                replacement.fetch()
            ));

            let bytes = Bytes::from_static(b"late landed");
            claim.landed(bytes.clone());
            assert!(woken_a.take());
            assert!(woken_b.take());
            assert_eq!(
                waiter_a.now_or_never(),
                Some(FetchEnd::Passed(bytes.clone()))
            );
            assert_eq!(waiter_b.now_or_never(), Some(FetchEnd::Passed(bytes)));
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
    fn timeout_sees_bytes_that_land_before_shard_removal() {
        crate::io::test_schedule::TestSchedule::iterations(32, || {
            let in_flight = Arc::new(InFlight::default());
            let claim = in_flight.claim(key(0), Admit::Disk).unwrap();
            let fetch = in_flight.get(key(0)).unwrap();
            let shard = in_flight.shard(key(0)).lock();
            let registry = Arc::clone(&in_flight);
            let timeout =
                crate::io::sync::thread::spawn(move || fetch.abandon_if_stalled(&registry));
            // The timeout can start, but it cannot detach this fetch yet.
            let bytes = Bytes::from_static(b"landed");
            claim.landed(bytes.clone());
            drop(shard);
            assert_eq!(timeout.join().unwrap(), FetchEnd::Passed(bytes));
            assert!(in_flight.get(key(0)).is_some());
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
                    .wait_batch::<()>(
                        Vec::new(),
                        Some(timeout),
                        Some(WaitTimer::sleep(&panic_sleep)),
                        &clock,
                    )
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
                    .wait_batch(
                        vec![(0, fetch0), (1, fetch1)],
                        Some(timeout),
                        Some(WaitTimer::sleep(&panic_sleep)),
                        &clock,
                    )
                    .now_or_never(),
                Some(vec![
                    (0, FetchEnd::Cached(memory(1))),
                    (1, FetchEnd::Passed(landed)),
                ])
            );
            claim1.ended(None);

            // Untimed WaitBatch (`timeout == None`): awaits >30 blocks under one shared waker
            // without arming Sleep or abandoning blocks.
            let untimed_claims: Vec<_> = (0..40u32)
                .map(|index| in_flight.claim(key(index + 500), Admit::Memory).unwrap())
                .collect();
            let untimed_waits: Vec<_> = (0..40u32)
                .map(|index| (index, in_flight.get(key(index + 500)).unwrap()))
                .collect();
            let (untimed_woken, untimed_waker) = FlagWaker::new();
            let mut untimed_batch = std::pin::pin!(in_flight.wait_batch(
                untimed_waits,
                None,
                Some(WaitTimer::sleep(&panic_sleep)),
                &clock,
            ));
            assert!(
                untimed_batch
                    .as_mut()
                    .poll(&mut Context::from_waker(&untimed_waker))
                    .is_pending()
            );
            for (index, claim) in untimed_claims.into_iter().enumerate() {
                claim.ended(Some(memory(index as u32)));
            }
            assert!(untimed_woken.take());
            let untimed_ends = untimed_batch
                .now_or_never()
                .expect("untimed batch resolved once all blocks ended");
            let expected_untimed: Vec<_> = (0..40u32)
                .map(|index| (index, FetchEnd::Cached(memory(index))))
                .collect();
            assert_eq!(untimed_ends, expected_untimed);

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
            let mut wait =
                in_flight.wait_batch(waits, Some(timeout), Some(WaitTimer::sleep(&sleep)), &clock);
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
            let mut wait = std::pin::pin!(in_flight.wait_batch(
                waits,
                Some(timeout),
                Some(WaitTimer::session(&deadline_slot)),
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
            let mut wait = in_flight.wait_batch(
                vec![(100, Arc::clone(&fetch))],
                Some(timeout),
                Some(WaitTimer::session(&deadline_slot)),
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
            let mut wait = in_flight.wait_batch(
                vec![(100, fetch)],
                Some(timeout),
                Some(WaitTimer::session(&deadline_slot)),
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
            assert_eq!(sibling_end, FetchEnd::Cached(memory(9)));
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
            let mut wait =
                in_flight.wait_batch(waits, Some(timeout), Some(WaitTimer::sleep(&sleep)), &clock);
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
                let mut wait = std::pin::pin!(in_flight.wait_batch(
                    waits,
                    Some(timeout),
                    Some(WaitTimer::session(&deadline_slot)),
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
                let mut wait = std::pin::pin!(in_flight.wait_batch(
                    waits,
                    Some(timeout),
                    Some(WaitTimer::session(&deadline_slot)),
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

            // 3. The last producer wakes both waiters after a timeout, even if one waker panics.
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
                assert!(!woken.take());
                drop(claim);
                assert!(woken.take(), "sibling woken despite panicking waker");
                assert_eq!(w2.now_or_never(), Some(FetchEnd::Abandoned));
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

    #[test]
    fn reentrant_waker_clone_dropping_last_claim_does_not_deadlock_poll_ended() {
        use crate::cache::test_waker::ReentrantWaker;

        crate::io::test_schedule::TestSchedule::once(|| {
            let in_flight = Arc::new(InFlight::default());

            // 1. Reentrant `RawWaker::clone` dropping the last `FetchClaim` completes immediately
            //    as `FetchEnd::Abandoned` without re-entering `BlockFetch::state`.
            let claim = in_flight.claim(key(10), Admit::Memory).unwrap();
            let fetch = in_flight.get(key(10)).unwrap();
            let (state, waker) = ReentrantWaker::new(Some(Box::new(move || drop(claim))), None);
            let mut wait = std::pin::pin!(fetch.ended());
            let poll = wait.as_mut().poll(&mut Context::from_waker(&waker));
            assert!(state.was_cloned());
            assert_eq!(poll, Poll::Ready(FetchEnd::Abandoned));

            // 2. When `clone` settles the fetch, the unused clone drops outside `BlockFetch::state`
            //    so `RawWaker::drop` releasing a sibling `FetchClaim` cannot deadlock.
            let claim = in_flight.claim(key(11), Admit::Memory).unwrap();
            let fetch = in_flight.get(key(11)).unwrap();
            let sibling = fetch.join(&in_flight, 1);
            let (state, waker) = ReentrantWaker::new(
                Some(Box::new(move || claim.ended(Some(memory(1))))),
                Some(Box::new(move || drop(sibling))),
            );
            let mut wait = std::pin::pin!(fetch.ended());
            let poll = wait.as_mut().poll(&mut Context::from_waker(&waker));
            assert!(state.was_cloned());
            assert!(state.was_dropped());
            assert_eq!(poll, Poll::Ready(FetchEnd::Cached(memory(1))));
            assert_eq!(fetch.requests(), 0);

            assert!(in_flight.is_empty());
        });
    }

    #[test]
    fn dropped_fetch_wait_and_wait_batch_release_retained_wakers() {
        crate::io::test_schedule::TestSchedule::once(|| {
            let in_flight = Arc::new(InFlight::default());
            let claim = in_flight.claim(key(0), Admit::Memory).unwrap();
            let fetch = in_flight.get(key(0)).unwrap();

            for _ in 0..64 {
                let (_, waker) = FlagWaker::new();
                let mut wait = std::pin::pin!(fetch.ended());
                assert!(
                    wait.as_mut()
                        .poll(&mut Context::from_waker(&waker))
                        .is_pending()
                );
                assert_eq!(fetch.state().waiters.len(), 1);
            }
            assert!(fetch.state().waiters.is_empty());

            let clock = Clock::default();
            let sleep: Sleep = Arc::new(|_| Box::pin(std::future::pending()));
            for i in 0..64u32 {
                let (_, waker) = FlagWaker::new();
                let mut batch = in_flight.wait_batch(
                    vec![(i, Arc::clone(&fetch))],
                    Some(Duration::from_secs(1)),
                    Some(WaitTimer::sleep(&sleep)),
                    &clock,
                );
                assert!(
                    Pin::new(&mut batch)
                        .poll(&mut Context::from_waker(&waker))
                        .is_pending()
                );
                assert_eq!(fetch.state().waiters.len(), 1);
            }
            assert!(fetch.state().waiters.is_empty());

            claim.ended(Some(memory(1)));
            assert!(in_flight.is_empty());
        });
    }

    #[cfg(unix)]
    #[test]
    fn arbtest_wait_batch_deadlines_and_streaming_rearm() {
        if crate::io::test_schedule::TestSchedule::concurrent_only() {
            return;
        }
        struct Batch<'a> {
            wait: WaitBatch<'a, usize>,
            claims: Vec<Option<FetchClaim>>,
            fetches: Vec<Arc<BlockFetch>>,
            expected: Vec<Option<FetchEnd>>,
            last_progress_at: Duration,
            flag: std::sync::Arc<FlagWaker>,
            waker: Waker,
        }

        arbtest::arbtest(|u| {
            let count = u.int_in_range(1usize..=4)?;
            let timeout = Duration::from_millis(u.int_in_range(1..=10)?);
            let sizes = (0..count)
                .map(|_| u.int_in_range(1usize..=36))
                .collect::<Result<Vec<_>, _>>()?;
            let sessions = u.arbitrary::<u8>()?;
            let steps = u.bytes(u.len().min(96))?.to_vec();
            crate::io::test_schedule::TestSchedule::once(move || {
                let flights = Arc::new(InFlight::default());
                let clock = Clock::default();
                let ticks = clock.clone();
                let sleep: Sleep = Arc::new(move |delay| {
                    let ticks = ticks.clone();
                    let at = ticks.now() + delay;
                    Box::pin(poll_fn(move |_| {
                        if ticks.now() >= at {
                            Poll::Ready(())
                        } else {
                            Poll::Pending
                        }
                    }))
                });

                let deadlines = (0..count)
                    .map(|_| WaitDeadline::default())
                    .collect::<Vec<_>>();

                let cache = {
                    let chunks = std::num::NonZeroU32::MIN;
                    let policy = crate::cache::policy::ClockPolicy::new(chunks, None);
                    crate::cache::storage::ObjectCache::open(
                        chunks,
                        None,
                        Arc::new(policy),
                        None,
                        clock.clone(),
                        #[cfg(feature = "simulation")]
                        None,
                    )
                    .unwrap()
                    .with_in_flight_wait_timeout(Some(timeout))
                };
                let mut batches = Vec::new();
                for (i, &size) in sizes.iter().enumerate() {
                    let claims: Vec<_> = (0..size)
                        .map(|j| {
                            flights
                                .claim(key((i * 36 + j) as u32), Admit::Memory)
                                .unwrap()
                        })
                        .collect();
                    let fetches: Vec<_> = claims.iter().map(|claim| claim.fetch.clone()).collect();

                    let timer = if sessions & (1 << i) != 0 {
                        WaitTimer::session(&deadlines[i])
                    } else {
                        WaitTimer::sleep(&sleep)
                    };
                    let wait = flights.wait_batch(
                        fetches.iter().cloned().enumerate().collect(),
                        Some(timeout),
                        Some(timer),
                        &clock,
                    );
                    let (flag, waker) = FlagWaker::new();
                    batches.push(Some(Batch {
                        wait,
                        claims: claims.into_iter().map(Some).collect(),
                        fetches,
                        expected: vec![None; size],
                        last_progress_at: Duration::ZERO,
                        flag,
                        waker,
                    }));
                }
                let mut now = Duration::ZERO;
                // Poll once to arm each timer. A final quiet window must drain all survivors.
                for [op, index, advance] in std::iter::once([0; 3])
                    .chain(steps.as_chunks::<3>().0.iter().copied())
                    .chain([[0, 0, 255]])
                {
                    let delta = Duration::from_millis(
                        u64::from(advance) % (timeout.as_millis() as u64 + 3),
                    );
                    let delta = if advance == 255 { timeout } else { delta };
                    now += delta;
                    clock.advance(delta);
                    cache.wake_due_wait_deadlines(deadlines.iter());
                    for (i, slot) in batches.iter_mut().enumerate() {
                        let Some(batch) = slot else { continue };

                        assert_eq!(
                            batch.flag.take(),
                            sessions & (1 << i) != 0 && now >= batch.last_progress_at + timeout
                        );
                        let selected = usize::from(op >> 4) % count == i;
                        if selected && op & 7 == 7 {
                            let dropped = slot.take().unwrap();
                            drop(dropped.wait);
                            assert!(dropped.fetches.iter().all(|f| f.state().waiters.is_empty()));
                            continue;
                        }
                        let j = usize::from(index) % batch.claims.len();
                        if selected
                            && (1..=5).contains(&(op & 7))
                            && let Some(claim) = batch.claims[j].take()
                        {
                            let bytes = Bytes::from(vec![index]);
                            let end = match op & 7 {
                                1 => {
                                    claim.ended(Some(memory(1)));
                                    FetchEnd::Cached(memory(1))
                                }
                                2 => {
                                    claim.passed(vec![bytes.clone()]);
                                    FetchEnd::Passed(bytes)
                                }
                                3 | 4 => {
                                    claim.landed(bytes.clone());
                                    claim.ended(
                                        (op & 7 == 3).then_some(Location::Disk(ChunkId::new(1))),
                                    );
                                    FetchEnd::Passed(bytes)
                                }
                                _ => {
                                    drop(claim);
                                    FetchEnd::Abandoned
                                }
                            };
                            assert!(batch.flag.take());
                            batch.expected[j] = Some(end);
                            batch.last_progress_at = now;
                        }
                        if op & 8 != 0 {
                            (batch.flag, batch.waker) = FlagWaker::new();
                        }
                        let result =
                            Pin::new(&mut batch.wait).poll(&mut Context::from_waker(&batch.waker));
                        if now < batch.last_progress_at + timeout && batch.expected.contains(&None)
                        {
                            assert!(result.is_pending());
                            for (fetch, end) in batch.fetches.iter().zip(&batch.expected) {
                                let state = fetch.state();
                                assert_eq!(state.waiters.len(), usize::from(end.is_none()));
                                if end.is_none() {
                                    assert!(state.waiters.entries[0].1.will_wake(&batch.waker));
                                }
                            }
                        } else {
                            let expected = batch
                                .expected
                                .iter()
                                .cloned()
                                .map(|e| e.unwrap_or(FetchEnd::Abandoned))
                                .enumerate()
                                .collect();
                            assert_eq!(result, Poll::Ready(expected));
                            assert!(batch.fetches.iter().all(|f| f.state().waiters.is_empty()));
                            *slot = None;
                        }
                    }

                    let remaining = batches
                        .iter()
                        .enumerate()
                        .filter_map(|(i, b)| {
                            let left = b
                                .as_ref()
                                .filter(|_| sessions & (1 << i) != 0)
                                .map(|b| b.last_progress_at + timeout - now);
                            assert_eq!(deadlines[i].remaining(now), left);
                            left
                        })
                        .min();
                    assert_eq!(cache.next_wait_timeout(deadlines.iter()), remaining);
                }
                assert!(batches.iter().all(Option::is_none));
                assert!(flights.is_empty());
            });
            Ok(())
        })
        .size_min(32)
        .budget_ms(150)
        .run();
    }
}
