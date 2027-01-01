//! Late racers bypass the cap: waiting would make a slow GET slower.

use std::collections::HashMap;
use std::collections::VecDeque;
use std::collections::hash_map::Entry;
use std::future::poll_fn;
use std::num::NonZeroU8;
use std::num::NonZeroU64;
use std::ops::Range;
use std::sync::atomic::AtomicU64 as StdAtomicU64;
use std::sync::atomic::AtomicUsize as StdAtomicUsize;
use std::task::Context;
use std::task::Poll;
use std::task::Waker;
use std::time::Duration;

use bytes::Bytes;
use futures_util::future::BoxFuture;

use super::Sleep;
use crate::cache::cache_stores::FileVersionKey;
use crate::cache::stats::NetworkStats;
use crate::io::io_task::TaskCompletion;
use crate::io::sync::Arc;
use crate::io::sync::Mutex;
use crate::io::sync::MutexGuard;
use crate::io::sync::atomic::AtomicU64;
use crate::io::sync::atomic::AtomicUsize;
use crate::io::sync::atomic::Ordering;
use crate::io::waker_relay::WakerRelay;

pub(super) struct GetQueue {
    most: u64,
    merged_up_to: u64,
    track_stalls: bool,
    state: Mutex<QueueState>,
    active_bytes: StdAtomicU64,
    queued: StdAtomicUsize,
    remote_gets: StdAtomicU64,
    remote_bytes: StdAtomicU64,
    wakers: Arc<WakerRelay>,
}

impl std::fmt::Debug for GetQueue {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("GetQueue")
            .field("most", &self.most)
            .field("merged_up_to", &self.merged_up_to)
            .field("track_stalls", &self.track_stalls)
            .finish_non_exhaustive()
    }
}

pub(super) enum GetTurn {
    Send {
        place: GetPlace,
        joined: JoinedParts,
        late_race: Option<Duration>,
    },
    Joined(JoinedGet),
}

pub(super) enum JoinedOutcome {
    Bytes(Vec<Bytes>),
    Abandoned,
    TimedOut,
}

impl GetQueue {
    pub(super) fn new(
        most: NonZeroU64,
        merged_up_to: u64,
        track_stalls: bool,
        is_simulated: bool,
    ) -> Self {
        let wakers = match is_simulated || cfg!(loom) {
            #[cfg(any(test, feature = "shuttle", feature = "simulation"))]
            true => WakerRelay::inline(),
            _ => WakerRelay::new("t4-get-waker"),
        };
        Self {
            most: most.get(),
            merged_up_to,
            track_stalls,
            state: Mutex::default(),
            active_bytes: Default::default(),
            queued: Default::default(),
            remote_gets: Default::default(),
            remote_bytes: Default::default(),
            wakers: Arc::new(wakers),
        }
    }

    #[cfg(all(test, not(any(feature = "shuttle", loom))))]
    fn set_fail_waker_spawn(&self, fail: bool) {
        self.wakers.set_fail_spawn(fail);
    }

    #[cfg(test)]
    async fn turn(
        self: &Arc<Self>,
        file: FileVersionKey,
        bytes: Range<u64>,
        requests: NonZeroU8,
        allow_merge: bool,
        wait: Option<(Duration, &Sleep)>,
    ) -> GetTurn {
        self.try_turn(file, bytes, requests, None, allow_merge, wait)
            .await
            .expect("test GetQueue waker relay starts")
    }

    pub(super) async fn try_turn(
        self: &Arc<Self>,
        file: FileVersionKey,
        bytes: Range<u64>,
        requests: NonZeroU8,
        late_race: Option<Duration>,
        allow_merge: bool,
        wait: Option<(Duration, &Sleep)>,
    ) -> crate::Result<GetTurn> {
        self.reserve(
            bytes,
            requests,
            allow_merge.then_some(file),
            late_race,
            wait,
        )
        .await
    }

    /// A direct GET has no file version, so it cannot join another GET.
    pub(super) async fn take_direct(
        self: &Arc<Self>,
        bytes: Range<u64>,
        wait: Option<(Duration, &Sleep)>,
    ) -> crate::Result<GetPlace> {
        match self
            .reserve(bytes, NonZeroU8::MIN, None, None, wait)
            .await?
        {
            GetTurn::Send { place, .. } => Ok(place),
            GetTurn::Joined(_) => unreachable!("a direct GET has no merge key"),
        }
    }

    async fn reserve(
        self: &Arc<Self>,
        bytes: Range<u64>,
        requests: NonZeroU8,
        merge_file: Option<FileVersionKey>,
        late_race: Option<Duration>,
        wait: Option<(Duration, &Sleep)>,
    ) -> crate::Result<GetTurn> {
        debug_assert!(
            wait.is_none() || self.track_stalls,
            "wait timeout requires stall tracking on GetQueue"
        );
        let cost = bytes
            .end
            .saturating_sub(bytes.start)
            .saturating_mul(u64::from(requests.get()));
        {
            let mut state = self.state();
            if state.waiting.is_empty() && state.has_room(cost, self.most) {
                return Ok(GetTurn::Send {
                    place: self.start_place(&mut state, cost),
                    joined: JoinedParts::none(),
                    late_race,
                });
            }
        }
        // Ensure `t4-get-waker` is running before parking a waiter so permit release never falls
        // back to invoking a foreign waker inline on the permit-dropping thread (`CR-D-6`).
        if !self.wakers.try_start().map_err(crate::Error::Io)? {
            return Err(crate::Error::Io(std::io::Error::other(
                "GET waker relay closed",
            )));
        }
        let mut waiting = {
            let mut state = self.state();
            if state.waiting.is_empty() && state.has_room(cost, self.most) {
                return Ok(GetTurn::Send {
                    place: self.start_place(&mut state, cost),
                    joined: JoinedParts::none(),
                    late_race,
                });
            }
            let merges = merge_file
                .filter(|_| {
                    !bytes.is_empty() && requests == NonZeroU8::MIN && self.merged_up_to > 0
                })
                .map(|file| {
                    let key = MergeKey {
                        file,
                        has_late_race: late_race.is_some(),
                    };
                    (key, bytes)
                });
            let slot = Arc::new(TaskCompletion::new());
            let number = state.wait(WaitingGet {
                cost,
                merges,
                late_race,
                turn: Arc::clone(&slot),
            });
            self.queued.store(state.waiting.len(), Ordering::Relaxed);
            WaitingTurn {
                armed: true,
                queue: Arc::clone(self),
                number,
                slot,
            }
        };
        let turn = waiting.wait_for_turn(wait).await;
        waiting.armed = false;
        turn
    }

    fn start_place(self: &Arc<Self>, state: &mut QueueState, cost: u64) -> GetPlace {
        state.unfrozen += u128::from(cost);
        self.publish_active(state);
        let active = if self.track_stalls {
            ActivePermit::Tracked(state.start_active(cost))
        } else {
            ActivePermit::Untracked(cost)
        };
        GetPlace {
            queue: Arc::clone(self),
            active,
        }
    }

    fn give_back(self: &Arc<Self>, done: &ActivePermit) {
        let turns = {
            let mut state = self.state();
            match done {
                ActivePermit::Untracked(cost) => state.unfrozen -= u128::from(*cost),
                ActivePermit::Tracked(done) => state.remove_active(done),
            }
            self.admit(&mut state)
        };
        self.hand_all(turns);
    }

    /// First come, first served: a GET without room holds up those behind it.
    fn admit(
        self: &Arc<Self>,
        state: &mut QueueState,
    ) -> Vec<(Arc<TaskCompletion<GetTurn>>, GetTurn)> {
        let mut turns = Vec::new();
        while let Some(&number) = state.order.front() {
            let Some(next) = state.waiting.get(&number) else {
                state.order.pop_front();
                continue;
            };
            let group = self.group(state, number, next);
            let cost = group
                .iter()
                .map(|member| state.waiting[member].cost)
                .fold(0u64, u64::saturating_add);
            if !state.has_room(cost, self.most) {
                break;
            }
            state.order.pop_front();
            let place = self.start_place(state, cost);
            turns.extend(self.sent(state, group, place));
        }
        self.publish_active(state);
        self.queued.store(state.waiting.len(), Ordering::Relaxed);
        turns
    }

    fn publish_active(&self, state: &QueueState) {
        self.active_bytes.store(
            u64::try_from(state.unfrozen).unwrap_or(u64::MAX),
            Ordering::Relaxed,
        );
    }

    pub(super) fn start_get(&self) {
        self.remote_gets.fetch_add(1, Ordering::Relaxed);
    }

    pub(super) fn stats(&self) -> NetworkStats {
        NetworkStats {
            bytes_in_flight: self.active_bytes.load(Ordering::Relaxed),
            gets_waiting: self.queued.load(Ordering::Relaxed),
            remote_gets: self.remote_gets.load(Ordering::Relaxed),
            remote_bytes_read: self.remote_bytes.load(Ordering::Relaxed),
        }
    }

    fn recover_on_stall(self: &Arc<Self>, window: u64) {
        let turns = {
            let mut state = self.state();
            if state.stall_window != window {
                return;
            }
            let turns = if state.freeze_stalled() {
                self.admit(&mut state)
            } else {
                Vec::new()
            };
            if !state.waiting.is_empty() {
                state.start_stall_window();
            }
            turns
        };
        self.hand_all(turns);
    }

    #[expect(
        clippy::expect_used,
        reason = "The merge group contains at least one indexed GET."
    )]
    fn group(&self, state: &QueueState, number: u64, first: &WaitingGet) -> Vec<u64> {
        let Some((key, bytes)) = &first.merges else {
            return vec![number];
        };
        let most = self.merged_up_to.min(self.most);
        let mut span = bytes.clone();
        let mut group = VecDeque::from([number]);
        loop {
            let fits = |member: &u64| {
                state.waiting[member]
                    .cost
                    .saturating_add(span.end - span.start)
                    <= most
            };
            let bytes_of = |member: u64| state.waiting[&member].merged_bytes().expect("indexed");
            if let Some(below) = state
                .by_end
                .get(&(*key, span.start))
                .and_then(|ids| ids.first_fit(fits))
            {
                span.start = bytes_of(below).start;
                group.push_front(below);
            } else if let Some(above) = state
                .by_start
                .get(&(*key, span.end))
                .and_then(|ids| ids.first_fit(fits))
            {
                span.end = bytes_of(above).end;
                group.push_back(above);
            } else {
                break;
            }
        }
        group.into()
    }

    #[expect(
        clippy::expect_used,
        reason = "The merge group contains at least one indexed GET."
    )]
    fn sent(
        &self,
        state: &mut QueueState,
        group: Vec<u64>,
        place: GetPlace,
    ) -> Vec<(Arc<TaskCompletion<GetTurn>>, GetTurn)> {
        let mut members = group
            .into_iter()
            .map(|member| state.take(member).expect("waiting in the group"));
        let sender = members.next_back().expect("one GET at least");
        let mut late_race = sender.late_race;
        let mut turns = Vec::with_capacity(members.len() + 1);
        let mut parts = Vec::with_capacity(members.len());
        for member in members {
            // All members agree on whether to race. The policy can adjust the minimum for the span.
            late_race = late_race.min(member.late_race);
            let handoff = Arc::new(Handoff::new(
                place.active.tracked(),
                Arc::clone(&self.wakers),
            ));
            let bytes = member.merged_bytes().expect("merged").clone();
            parts.push(JoinedPart::new(bytes, Arc::clone(&handoff)));
            turns.push((
                member.turn,
                GetTurn::Joined(JoinedGet {
                    handoff,
                    armed: true,
                }),
            ));
        }
        let joined = JoinedParts { parts, filled: 0 };
        turns.push((
            sender.turn,
            GetTurn::Send {
                place,
                joined,
                late_race,
            },
        ));
        turns
    }

    fn leave(self: &Arc<Self>, number: u64) {
        let turns = {
            let mut state = self.state();
            if !state.cancel_waiter(number) {
                return;
            }
            // A GET too big for the room left held up those behind it.
            self.admit(&mut state)
        };
        self.hand_all(turns);
    }

    /// Keep all completions alive until every sibling has its turn. A canceled
    /// turn can release its permit and wake another waiter as soon as it drops.
    fn hand_all(&self, turns: Vec<(Arc<TaskCompletion<GetTurn>>, GetTurn)>) {
        let mut slots = Vec::with_capacity(turns.len());
        let mut wakers = Vec::with_capacity(turns.len());
        for (slot, turn) in turns {
            if let Some(waker) = slot.complete_taking_waker(Ok(turn)) {
                wakers.push(waker);
            }
            slots.push(slot);
        }
        drop(slots);
        self.wakers.wake_all(wakers);
    }

    #[cfg(test)]
    pub(super) fn in_flight(&self) -> u64 {
        u64::try_from(self.state().unfrozen).unwrap_or(u64::MAX)
    }

    #[cfg(test)]
    pub(super) fn stalled_in_flight(&self) -> u64 {
        self.state()
            .active
            .iter()
            .filter(|active| active.is_stalled())
            .map(|active| active.cost)
            .fold(0, u64::saturating_add)
    }

    #[cfg(test)]
    pub(super) fn waiting(&self) -> usize {
        self.state().waiting.len()
    }

    #[cfg(test)]
    fn order_len(&self) -> usize {
        self.state().order.len()
    }

    fn state(&self) -> MutexGuard<'_, QueueState> {
        // Poison is ignored: nothing between a count and its GET's entry panics but an allocation.
        self.state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }
}

#[derive(Debug)]
enum ActivePermit {
    Untracked(u64),
    Tracked(Arc<ActiveGet>),
}

impl ActivePermit {
    fn tracked(&self) -> Option<Arc<ActiveGet>> {
        match self {
            Self::Untracked(_) => None,
            Self::Tracked(active) => Some(Arc::clone(active)),
        }
    }
}

#[derive(Debug)]
struct ActiveGet {
    cost: u64,
    /// Only the queue lock permits access to this swap-remove index.
    index: AtomicUsize,
    /// Zero until the first full stall window.
    sampled_at: AtomicU64,
    progress_and_frozen: AtomicU64,
}

impl ActiveGet {
    const FROZEN: u64 = 1;

    fn new(cost: u64, index: usize) -> Self {
        Self {
            cost,
            index: AtomicUsize::new(index),
            sampled_at: AtomicU64::new(0),
            progress_and_frozen: AtomicU64::new(2),
        }
    }

    fn remove_from(&self, active: &mut Vec<Arc<Self>>) {
        let at = self.index.load(Ordering::Relaxed);
        active.swap_remove(at);
        if let Some(moved) = active.get(at) {
            moved.index.store(at, Ordering::Relaxed);
        }
    }

    /// Returns the frozen generation that needs a charge under the queue lock.
    fn note_progress(&self) -> Option<u64> {
        let previous = self.progress_and_frozen.fetch_add(2, Ordering::Relaxed);
        (previous & Self::FROZEN != 0).then_some(previous.wrapping_add(2))
    }

    fn thaw(&self, frozen: u64) -> bool {
        self.progress_and_frozen
            .compare_exchange(
                frozen,
                frozen & !Self::FROZEN,
                Ordering::Relaxed,
                Ordering::Relaxed,
            )
            .is_ok()
    }

    fn progress(&self) -> u64 {
        // Freeze and thaw do not count as progress for joined readers.
        self.progress_and_frozen.load(Ordering::Relaxed) & !Self::FROZEN
    }

    fn sample_window(&self) {
        self.sampled_at.store(self.progress(), Ordering::Relaxed);
    }

    fn is_stalled(&self) -> bool {
        self.progress_and_frozen.load(Ordering::Relaxed) & Self::FROZEN != 0
    }

    fn freeze_if_unchanged(&self) -> bool {
        let sampled = self.sampled_at.load(Ordering::Relaxed);
        sampled != 0
            && self
                .progress_and_frozen
                .compare_exchange(
                    sampled,
                    sampled | Self::FROZEN,
                    Ordering::Relaxed,
                    Ordering::Relaxed,
                )
                .is_ok()
    }
}

#[derive(Clone, Copy, PartialEq, Eq, Hash)]
struct MergeKey {
    file: FileVersionKey,
    has_late_race: bool,
}

/// Most endpoints have one waiter. Only collisions need a heap allocation.
enum EndpointWaiters {
    One(u64),
    Many(Vec<u64>),
}

impl EndpointWaiters {
    fn first_fit(&self, fits: impl Fn(&u64) -> bool) -> Option<u64> {
        match self {
            Self::One(id) => fits(id).then_some(*id),
            Self::Many(ids) => ids.iter().copied().find(fits),
        }
    }

    fn push(&mut self, id: u64) {
        match self {
            Self::One(first) => *self = Self::Many(vec![*first, id]),
            Self::Many(ids) => ids.push(id),
        }
    }

    /// Preserve arrival order so the first neighbor that fits wins the merge.
    fn remove(entry: Entry<'_, (MergeKey, u64), Self>, id: u64) {
        let Entry::Occupied(mut entry) = entry else {
            return;
        };
        match entry.get_mut() {
            Self::One(only) => {
                debug_assert_eq!(*only, id);
                if *only == id {
                    entry.remove();
                }
            }
            Self::Many(ids) => {
                ids.retain(|&other| other != id);
                if let [only] = ids.as_slice() {
                    *entry.get_mut() = Self::One(*only);
                }
            }
        }
    }
}

#[derive(Default)]
struct QueueState {
    // Several oversized GETs can resume together. Keep the exact sum until release.
    unfrozen: u128,
    active: Vec<Arc<ActiveGet>>,
    stall_window: u64,
    next: u64,
    /// A GET that left stays here until it reaches the front.
    order: VecDeque<u64>,
    waiting: HashMap<u64, WaitingGet>,
    by_start: HashMap<(MergeKey, u64), EndpointWaiters>,
    by_end: HashMap<(MergeKey, u64), EndpointWaiters>,
}

impl QueueState {
    fn start_active(&mut self, cost: u64) -> Arc<ActiveGet> {
        let active = Arc::new(ActiveGet::new(cost, self.active.len()));
        self.active.push(Arc::clone(&active));
        active
    }

    fn remove_active(&mut self, done: &Arc<ActiveGet>) {
        done.remove_from(&mut self.active);
        if !done.is_stalled() {
            self.unfrozen -= u128::from(done.cost);
        }
    }

    // Every waiter owns its timer. Only the first expiry for this window
    // can use its samples, so a late timer cannot freeze a new transfer.
    fn start_stall_window(&mut self) {
        self.stall_window += 1;
        for active in &self.active {
            active.sample_window();
        }
    }

    fn freeze_stalled(&mut self) -> bool {
        let mut froze_any = false;
        for active in &self.active {
            if active.freeze_if_unchanged() {
                self.unfrozen -= u128::from(active.cost);
                froze_any = true;
            }
        }
        froze_any
    }

    /// A GET bigger than the cap goes alone.
    fn has_room(&self, bytes: u64, most: u64) -> bool {
        self.unfrozen == 0 || self.unfrozen + u128::from(bytes) <= u128::from(most)
    }

    fn endpoints(
        &mut self,
        key: MergeKey,
        bytes: &Range<u64>,
    ) -> [Entry<'_, (MergeKey, u64), EndpointWaiters>; 2] {
        [
            self.by_start.entry((key, bytes.start)),
            self.by_end.entry((key, bytes.end)),
        ]
    }

    fn wait(&mut self, waiting: WaitingGet) -> u64 {
        if self.waiting.is_empty() {
            self.start_stall_window();
        }
        let number = self.next;
        self.next += 1;
        if let Some((key, bytes)) = &waiting.merges {
            for entry in self.endpoints(*key, bytes) {
                entry
                    .and_modify(|ids| ids.push(number))
                    .or_insert(EndpointWaiters::One(number));
            }
        }
        self.order.push_back(number);
        self.waiting.insert(number, waiting);
        number
    }

    fn take(&mut self, number: u64) -> Option<WaitingGet> {
        let waiting = self.waiting.remove(&number)?;
        if let Some((key, bytes)) = &waiting.merges {
            for entry in self.endpoints(*key, bytes) {
                EndpointWaiters::remove(entry, number);
            }
        }
        Some(waiting)
    }

    fn cancel_waiter(&mut self, number: u64) -> bool {
        if self.take(number).is_none() {
            return false;
        }
        if self.waiting.is_empty() {
            self.order.clear();
        } else if self.order.len() > self.waiting.len().saturating_mul(2).max(32) {
            self.order.retain(|id| self.waiting.contains_key(id));
        }
        true
    }
}

struct WaitingGet {
    cost: u64,
    late_race: Option<Duration>,
    merges: Option<(MergeKey, Range<u64>)>,
    turn: Arc<TaskCompletion<GetTurn>>,
}

impl WaitingGet {
    fn merged_bytes(&self) -> Option<&Range<u64>> {
        self.merges.as_ref().map(|(_, bytes)| bytes)
    }
}

struct ProgressTimer<'a> {
    wait: Option<(Duration, &'a Sleep)>,
    active: Option<(u64, BoxFuture<'static, ()>)>,
}

impl<'a> ProgressTimer<'a> {
    fn new(wait: Option<(Duration, &'a Sleep)>) -> Self {
        Self { wait, active: None }
    }

    /// Polls until a full timeout window elapses with no change in `progress()`.
    fn poll_stalled(
        &mut self,
        cx: &mut Context<'_>,
        mut progress: impl FnMut() -> u64,
    ) -> Poll<u64> {
        let Some((timeout, sleep)) = self.wait else {
            return Poll::Pending;
        };
        loop {
            let (observed, timer) = self
                .active
                .get_or_insert_with(|| (progress(), sleep(timeout)));
            let observed = *observed;
            if timer.as_mut().poll(cx).is_pending() {
                return Poll::Pending;
            }
            self.active = None;
            if progress() == observed {
                return Poll::Ready(observed);
            }
        }
    }
}

struct WaitingTurn {
    armed: bool,
    queue: Arc<GetQueue>,
    number: u64,
    slot: Arc<TaskCompletion<GetTurn>>,
}

impl WaitingTurn {
    async fn wait_for_turn(&self, wait: Option<(Duration, &Sleep)>) -> crate::Result<GetTurn> {
        let Some((timeout, sleep)) = wait else {
            return poll_fn(|cx| self.slot.poll_result(cx)).await;
        };
        let arm = || {
            let window = self.queue.state().stall_window;
            (window, sleep(timeout))
        };
        let mut timer = None;
        poll_fn(|cx| {
            if let Poll::Ready(turn) = self.slot.poll_result(cx) {
                return Poll::Ready(turn);
            }
            let (window, alarm) = timer.get_or_insert_with(arm);
            if alarm.as_mut().poll(cx).is_pending() {
                return Poll::Pending;
            }
            self.queue.recover_on_stall(*window);
            if let Poll::Ready(turn) = self.slot.poll_result(cx) {
                return Poll::Ready(turn);
            }
            // Do not spin in one poll if the timer completes immediately.
            let (window, mut alarm) = arm();
            if alarm.as_mut().poll(cx).is_pending() {
                timer = Some((window, alarm));
            } else {
                timer = None;
                cx.waker().wake_by_ref();
            }
            Poll::Pending
        })
        .await
    }
}

impl Drop for WaitingTurn {
    fn drop(&mut self) {
        if !self.armed {
            return;
        }
        self.queue.leave(self.number);
        // Admission can still hold the slot until hand_all stores the turn.
        self.slot.cancel();
    }
}

pub(super) struct GetPlace {
    queue: Arc<GetQueue>,
    active: ActivePermit,
}

// A nonempty body costs one counter update, even on error or cancellation.
pub(super) struct ReceivedBytes<'a> {
    queue: &'a GetQueue,
    bytes: u64,
}

impl ReceivedBytes<'_> {
    pub(super) fn record(&mut self, piece: &Bytes) {
        self.bytes += piece.len() as u64;
    }
}

impl Drop for ReceivedBytes<'_> {
    fn drop(&mut self) {
        if self.bytes > 0 {
            self.queue
                .remote_bytes
                .fetch_add(self.bytes, Ordering::Relaxed);
        }
    }
}

impl GetPlace {
    pub(super) fn received_bytes(&self) -> ReceivedBytes<'_> {
        ReceivedBytes {
            queue: &self.queue,
            bytes: 0,
        }
    }

    pub(super) fn note_progress(&self) {
        if let ActivePermit::Tracked(active) = &self.active
            && let Some(frozen) = active.note_progress()
        {
            // The queue lock keeps the bit and charge in sync. Only the latest
            // progress update can thaw the GET, and this borrow excludes release.
            let mut state = self.queue.state();
            if active.thaw(frozen) {
                state.unfrozen += u128::from(active.cost);
                self.queue.publish_active(&state);
            }
        }
    }
}

impl Drop for GetPlace {
    fn drop(&mut self) {
        self.queue.give_back(&self.active);
    }
}

pub(super) struct JoinedParts {
    // A complete prefix stays armed until the sender validates the entire response.
    parts: Vec<JoinedPart>,
    filled: usize,
}

impl JoinedParts {
    fn none() -> Self {
        Self {
            parts: Vec::new(),
            filled: 0,
        }
    }

    pub(super) fn start(&self) -> Option<u64> {
        self.parts.first().map(|part| part.bytes.start)
    }

    pub(super) fn take_front(&mut self, piece: &mut Bytes) {
        while let Some(part) = self.parts.get_mut(self.filled) {
            if !part.take_front(piece) {
                return;
            }
            self.filled += 1;
        }
    }

    pub(super) fn hand_all(self) {
        debug_assert_eq!(self.filled, self.parts.len());
        for part in self.parts {
            part.hand();
        }
    }
}

struct JoinedPart {
    armed: bool,
    bytes: Range<u64>,
    received: u64,
    pieces: Vec<Bytes>,
    coalesced: Option<Vec<u8>>,
    handoff: Arc<Handoff>,
}

impl JoinedPart {
    fn new(bytes: Range<u64>, handoff: Arc<Handoff>) -> Self {
        Self {
            bytes,
            received: 0,
            armed: true,
            pieces: Vec::new(),
            coalesced: None,
            handoff,
        }
    }

    fn take_front(&mut self, piece: &mut Bytes) -> bool {
        let lacks = self.bytes.end - self.bytes.start - self.received;
        let len = piece
            .len()
            .min(usize::try_from(lacks).unwrap_or(usize::MAX));
        let taken = piece.split_to(len);
        self.received += taken.len() as u64;
        if let Some(buffer) = &mut self.coalesced {
            buffer.extend_from_slice(&taken);
        } else if !taken.is_empty() {
            self.pieces.push(taken);
            // Switch once so each subsequent fragment costs one append.
            if self.pieces.len() >= 256 {
                self.coalesced = Some(self.pieces.concat());
                self.pieces = Vec::new();
            }
        }
        self.received == self.bytes.end - self.bytes.start
    }

    fn hand(mut self) {
        if let Some(buffer) = self.coalesced.take() {
            self.pieces.push(buffer.into());
        }
        self.handoff.end(Some(std::mem::take(&mut self.pieces)));
        self.armed = false;
    }
}

impl Drop for JoinedPart {
    fn drop(&mut self) {
        if self.armed {
            self.handoff.end(None);
        }
    }
}

pub(super) struct JoinedGet {
    armed: bool,
    handoff: Arc<Handoff>,
}

impl JoinedGet {
    #[cfg(test)]
    pub(super) async fn bytes(self) -> Option<Vec<Bytes>> {
        match self.wait_bytes(None).await {
            JoinedOutcome::Bytes(pieces) => Some(pieces),
            JoinedOutcome::Abandoned | JoinedOutcome::TimedOut => None,
        }
    }

    pub(super) async fn wait_bytes(mut self, wait: Option<(Duration, &Sleep)>) -> JoinedOutcome {
        let mut timer = ProgressTimer::new(wait);
        let outcome = poll_fn(|cx| {
            if let Some(done) = self.handoff.poll_ready(Some(cx.waker())) {
                return Poll::Ready(done);
            }
            if timer
                .poll_stalled(cx, || self.handoff.progress())
                .is_pending()
            {
                return Poll::Pending;
            }
            Poll::Ready(
                self.handoff
                    .poll_ready(None)
                    .unwrap_or(JoinedOutcome::TimedOut),
            )
        })
        .await;
        // The final poll also removes the waker on timeout.
        self.armed = false;
        outcome
    }
}

impl Drop for JoinedGet {
    fn drop(&mut self) {
        if !self.armed {
            return;
        }
        // A canceled wait must release its task before the sender finishes.
        let waker = match &mut *self.handoff.state() {
            Handed::Not(slot) => slot.take(),
            _ => None,
        };
        drop(waker);
    }
}

struct Handoff {
    wakers: Arc<WakerRelay>,
    state: Mutex<Handed>,
    sender: Option<Arc<ActiveGet>>,
}

#[derive(Debug)]
enum Handed {
    Not(Option<Waker>),
    Bytes(Vec<Bytes>),
    Never,
}

impl Handoff {
    fn new(sender: Option<Arc<ActiveGet>>, wakers: Arc<WakerRelay>) -> Self {
        Self {
            wakers,
            state: Mutex::new(Handed::Not(None)),
            sender,
        }
    }

    fn progress(&self) -> u64 {
        self.sender.as_ref().map_or(0, |sender| sender.progress())
    }

    fn poll_ready(&self, waker: Option<&Waker>) -> Option<JoinedOutcome> {
        // Clone before locking `self.state` and drop any unused/replaced waker outside the lock
        // so custom `RawWaker` clone/drop callbacks cancelling the sender cannot re-enter `Handoff`.
        let new_waker = waker.cloned();
        let (outcome, dropped_waker) = {
            let mut handed = self.state();
            match &mut *handed {
                Handed::Bytes(pieces) => (
                    Some(JoinedOutcome::Bytes(std::mem::take(pieces))),
                    new_waker,
                ),
                Handed::Never => (Some(JoinedOutcome::Abandoned), new_waker),
                Handed::Not(slot) => (None, std::mem::replace(slot, new_waker)),
            }
        };
        drop(dropped_waker);
        outcome
    }

    fn end(&self, pieces: Option<Vec<Bytes>>) {
        let waker = {
            let mut handed = self.state();
            let Handed::Not(waker) = &mut *handed else {
                return;
            };
            let waker = waker.take();
            *handed = pieces.map_or(Handed::Never, Handed::Bytes);
            waker
        };
        if let Some(waker) = waker {
            self.wakers.wake(waker);
        }
    }

    fn state(&self) -> MutexGuard<'_, Handed> {
        // Every change is the state set whole: a panic leaves it whole.
        self.state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }
}

#[cfg(test)]
mod property_tests;
#[cfg(test)]
mod tests;

#[cfg(test)]
#[cfg(feature = "shuttle")]
mod shuttle_tests;

#[cfg(test)]
#[cfg(not(loom))]
mod charge_tests {
    use super::*;
    #[cfg(feature = "shuttle")]
    use crate::io::sync::thread;
    #[cfg(feature = "shuttle")]
    use crate::io::test_schedule::TestSchedule;

    #[cfg(not(any(feature = "shuttle", loom)))]
    #[test]
    fn arbtest_stall_charges_match_active_permits() {
        arbtest::arbtest(|u| {
            let queue = Arc::new(GetQueue::new(NonZeroU64::MAX, 0, true, true));
            let mut places = Vec::<GetPlace>::new();
            for &op in u.bytes(u.len().min(128))? {
                let index = usize::from(op / 5) % places.len().max(1);
                match op % 5 {
                    0 => queue.state().start_stall_window(),
                    1 => {
                        queue.state().freeze_stalled();
                    }
                    2 if !places.is_empty() => drop(places.swap_remove(index)),
                    3 if !places.is_empty() => places[index].note_progress(),
                    _ => {
                        let cost = if op & 128 == 0 {
                            u64::from(op)
                        } else {
                            u64::MAX
                        };
                        let mut state = queue.state();
                        if state.has_room(cost, queue.most) {
                            places.push(queue.start_place(&mut state, cost));
                        }
                    }
                }
                let state = queue.state();
                let expected: u128 = places
                    .iter()
                    .filter_map(|place| place.active.tracked())
                    .filter(|get| !get.is_stalled())
                    .map(|get| u128::from(get.cost))
                    .sum();
                assert_eq!(state.unfrozen, expected);
                assert_eq!(state.active.len(), places.len());
            }
            drop(places);
            assert_eq!(queue.in_flight(), 0);
            Ok(())
        });
    }

    #[cfg(feature = "shuttle")]
    #[test]
    fn progress_races_freeze_and_restores_oversized_charges_once() {
        TestSchedule::check(|| {
            let queue = Arc::new(GetQueue::new(NonZeroU64::MIN, 0, true, true));
            let first = Arc::new(queue.start_place(&mut queue.state(), u64::MAX));
            queue.state().start_stall_window();
            assert!(queue.state().freeze_stalled());
            let second = queue.start_place(&mut queue.state(), u64::MAX);
            queue.state().start_stall_window();
            let resumed = Arc::clone(&first);
            let worker = thread::spawn(move || {
                resumed.note_progress();
                second.note_progress();
                second
            });
            first.note_progress();
            queue.state().freeze_stalled();
            let second = worker.join().unwrap();
            assert_eq!(queue.state().unfrozen, 2 * u128::from(u64::MAX));
            drop(first);
            assert_eq!(queue.in_flight(), u64::MAX);
            assert!(!queue.state().has_room(1, queue.most));
            drop(second);
            assert_eq!(queue.in_flight(), 0);
        });
    }
}
