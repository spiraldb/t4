//! Late racers bypass the cap: waiting would make a slow GET slower.

use std::collections::{HashMap, VecDeque};
use std::future::poll_fn;
use std::num::{NonZeroU8, NonZeroU64};
use std::ops::Range;
use std::task::{Context, Poll, Waker};
use std::time::Duration;

use bytes::Bytes;
use futures_util::future::BoxFuture;

use super::Sleep;
use crate::cache::cache_stores::FileVersionKey;
use crate::io::sync::atomic::{AtomicU64, Ordering};
use crate::io::sync::{Arc, Mutex, MutexGuard};
use crate::io::waker_relay::WakerRelay;

pub(super) struct GetQueue {
    most: u64,
    merged_up_to: u64,
    track_stalls: bool,
    state: Mutex<QueueState>,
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
            wakers: Arc::new(wakers),
        }
    }

    fn snapshot_unfrozen(&self) -> ProgressSnapshot {
        self.state().snapshot_unfrozen()
    }

    #[cfg(all(test, not(any(feature = "shuttle", loom))))]
    fn set_fail_waker_spawn(&self, fail: bool) {
        self.wakers.set_fail_spawn(fail);
    }

    #[cfg(test)]
    pub(super) async fn turn(
        self: &Arc<Self>,
        file: FileVersionKey,
        bytes: Range<u64>,
        requests: NonZeroU8,
        allow_merge: bool,
        wait: Option<(Duration, &Sleep)>,
    ) -> GetTurn {
        self.try_turn(file, bytes, requests, allow_merge, wait)
            .await
            .expect("test GetQueue waker relay starts")
    }

    pub(super) async fn try_turn(
        self: &Arc<Self>,
        file: FileVersionKey,
        bytes: Range<u64>,
        requests: NonZeroU8,
        allow_merge: bool,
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
        let waiting = {
            let mut state = self.state();
            if state.waiting.is_empty() && state.has_room(cost, self.most) {
                return Ok(GetTurn::Send {
                    place: self.start_place(&mut state, cost),
                    joined: JoinedParts::none(),
                });
            }
            let merges = (allow_merge
                && !bytes.is_empty()
                && requests == NonZeroU8::MIN
                && self.merged_up_to > 0)
                .then_some((file, bytes));
            let slot = Arc::new(TurnSlot::default());
            let number = state.wait(cost, merges, Arc::clone(&slot));
            WaitingTurn {
                queue: Arc::clone(self),
                number,
                slot,
            }
        };
        Ok(waiting.wait_for_turn(wait).await)
    }

    fn start_place(self: &Arc<Self>, state: &mut QueueState, cost: u64) -> GetPlace {
        let active = if self.track_stalls {
            ActivePermit::Tracked(state.start_active(cost))
        } else {
            state.in_flight += cost;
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
                ActivePermit::Untracked(cost) => {
                    state.in_flight -= *cost;
                    self.admit(&mut state)
                }
                ActivePermit::Tracked(done) => {
                    state.remove_active(done);
                    self.admit(&mut state)
                }
            }
        };
        self.hand_all(turns);
    }

    /// First come, first served: a GET without room holds up those behind it.
    fn admit(self: &Arc<Self>, state: &mut QueueState) -> Vec<(Arc<TurnSlot>, GetTurn)> {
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
        turns
    }

    fn recover_on_stall(self: &Arc<Self>, snapshot: &[(Arc<ActiveGet>, u64)]) {
        let turns = {
            let mut state = self.state();
            if !state.freeze_stalled(snapshot) {
                return;
            }
            self.admit(&mut state)
        };
        self.hand_all(turns);
    }

    fn group(&self, state: &QueueState, number: u64, first: &WaitingGet) -> Vec<u64> {
        let Some((file, bytes)) = &first.merges else {
            return vec![number];
        };
        let most = self.merged_up_to.min(self.most);
        let mut span = bytes.clone();
        let mut group = VecDeque::from([number]);
        loop {
            let fits = |member: u64| {
                state.waiting[&member]
                    .cost
                    .saturating_add(span.end - span.start)
                    <= most
            };
            let bytes_of = |member: u64| state.waiting[&member].merged_bytes().expect("indexed");
            if let Some(below) = state
                .by_end
                .get(&(*file, span.start))
                .copied()
                .filter(|&member| fits(member))
            {
                span.start = bytes_of(below).start;
                group.push_front(below);
            } else if let Some(above) = state
                .by_start
                .get(&(*file, span.end))
                .copied()
                .filter(|&member| fits(member))
            {
                span.end = bytes_of(above).end;
                group.push_back(above);
            } else {
                break;
            }
        }
        group.into()
    }

    fn sent(
        &self,
        state: &mut QueueState,
        group: Vec<u64>,
        place: GetPlace,
    ) -> Vec<(Arc<TurnSlot>, GetTurn)> {
        let mut members: Vec<WaitingGet> = group
            .into_iter()
            .map(|member| state.take(member).expect("waiting in the group"))
            .collect();
        let sender = members.pop().expect("one GET at least");
        let mut turns = Vec::with_capacity(members.len() + 1);
        let mut parts = VecDeque::with_capacity(members.len());
        for member in members {
            let handoff = Arc::new(Handoff::new(
                place.active.tracked(),
                Arc::clone(&self.wakers),
            ));
            let bytes = member.merged_bytes().expect("merged").clone();
            parts.push_back(JoinedPart::new(bytes, Arc::clone(&handoff)));
            turns.push((member.turn, GetTurn::Joined(JoinedGet { handoff })));
        }
        let joined = JoinedParts { parts };
        turns.push((sender.turn, GetTurn::Send { place, joined }));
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

    /// Stores every admitted turn before dropping any `Arc<TurnSlot>` or waking any waiter, so a
    /// cancelled earlier waiter's `GetPlace::drop -> give_back` cannot admit and wake a later
    /// waiter before sibling turns are stored, and a slow earlier waker never delays sibling
    /// visibility.
    fn hand_all(&self, turns: Vec<(Arc<TurnSlot>, GetTurn)>) {
        let wakers = TurnSlot::store_all(turns);
        self.wakers.wake_all(wakers);
    }

    #[cfg(test)]
    pub(super) fn in_flight(&self) -> u64 {
        self.state().unfrozen_in_flight()
    }

    #[cfg(test)]
    pub(super) fn stalled_in_flight(&self) -> u64 {
        self.state()
            .active
            .iter()
            .filter(|active| active.is_stalled())
            .map(|active| active.cost)
            .sum()
    }

    #[cfg(test)]
    pub(super) fn waiting(&self) -> usize {
        self.state().waiting.len()
    }

    #[cfg(test)]
    pub(super) fn order_len(&self) -> usize {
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
    stalled_at: AtomicU64,
    progress: AtomicU64,
}

impl ActiveGet {
    fn new(cost: u64) -> Self {
        Self {
            cost,
            stalled_at: AtomicU64::new(0),
            progress: AtomicU64::new(1),
        }
    }

    fn progress(&self) -> u64 {
        self.progress.load(Ordering::Acquire)
    }

    fn is_stalled(&self) -> bool {
        let stalled_at = self.stalled_at.load(Ordering::Acquire);
        stalled_at != 0 && self.progress() <= stalled_at
    }

    /// Freezes this GET if it is not already stalled and its progress has not advanced since
    /// `observed`. Freezing an already-finished `ActiveGet` is a harmless no-op.
    fn freeze_if_unchanged(&self, observed: u64) -> bool {
        if !self.is_stalled() && self.progress() == observed {
            self.stalled_at.store(observed, Ordering::Release);
            true
        } else {
            false
        }
    }
}

#[derive(Debug, Default)]
struct QueueState {
    in_flight: u64,
    active: Vec<Arc<ActiveGet>>,
    next: u64,
    /// A GET that left stays here until it reaches the front.
    order: VecDeque<u64>,
    waiting: HashMap<u64, WaitingGet>,
    by_start: HashMap<(FileVersionKey, u64), u64>,
    by_end: HashMap<(FileVersionKey, u64), u64>,
}

impl QueueState {
    fn start_active(&mut self, cost: u64) -> Arc<ActiveGet> {
        let active = Arc::new(ActiveGet::new(cost));
        self.active.push(Arc::clone(&active));
        active
    }

    fn remove_active(&mut self, done: &Arc<ActiveGet>) {
        if let Some(at) = self.active.iter().position(|a| Arc::ptr_eq(a, done)) {
            self.active.swap_remove(at);
        }
    }

    fn snapshot_unfrozen(&self) -> ProgressSnapshot {
        self.active
            .iter()
            .filter(|active| !active.is_stalled())
            .map(|active| (Arc::clone(active), active.progress()))
            .collect()
    }

    /// Freezes every snapshotted GET whose progress has not advanced since `snapshot`.
    fn freeze_stalled(&mut self, snapshot: &[(Arc<ActiveGet>, u64)]) -> bool {
        let mut froze_any = false;
        for (active, observed) in snapshot {
            if active.freeze_if_unchanged(*observed) {
                froze_any = true;
            }
        }
        froze_any
    }

    fn unfrozen_in_flight(&self) -> u64 {
        if self.active.is_empty() {
            return self.in_flight;
        }
        self.active
            .iter()
            .filter(|active| !active.is_stalled())
            .fold(self.in_flight, |sum, active| {
                sum.saturating_add(active.cost)
            })
    }

    /// A GET bigger than the cap goes alone, or it would never go.
    fn has_room(&self, bytes: u64, most: u64) -> bool {
        let unfrozen = self.unfrozen_in_flight();
        unfrozen == 0 || most.checked_sub(unfrozen).is_some_and(|room| bytes <= room)
    }

    fn wait(
        &mut self,
        cost: u64,
        merges: Option<(FileVersionKey, Range<u64>)>,
        turn: Arc<TurnSlot>,
    ) -> u64 {
        let number = self.next;
        self.next += 1;
        if let Some((file, bytes)) = &merges {
            self.by_start.insert((*file, bytes.start), number);
            self.by_end.insert((*file, bytes.end), number);
        }
        self.order.push_back(number);
        self.waiting
            .insert(number, WaitingGet { cost, merges, turn });
        number
    }

    fn take(&mut self, number: u64) -> Option<WaitingGet> {
        let waiting = self.waiting.remove(&number)?;
        if let Some((file, bytes)) = &waiting.merges {
            for (index, at) in [
                (&mut self.by_start, bytes.start),
                (&mut self.by_end, bytes.end),
            ] {
                if index.get(&(*file, at)) == Some(&number) {
                    index.remove(&(*file, at));
                }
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

#[derive(Debug)]
struct WaitingGet {
    cost: u64,
    merges: Option<(FileVersionKey, Range<u64>)>,
    turn: Arc<TurnSlot>,
}

impl WaitingGet {
    fn merged_bytes(&self) -> Option<&Range<u64>> {
        self.merges.as_ref().map(|(_, bytes)| bytes)
    }
}

type ProgressSnapshot = Vec<(Arc<ActiveGet>, u64)>;

struct TurnStallTimer<'a> {
    wait: Option<(Duration, &'a Sleep)>,
    active: Option<(ProgressSnapshot, BoxFuture<'static, ()>)>,
}

impl<'a> TurnStallTimer<'a> {
    fn new(wait: Option<(Duration, &'a Sleep)>) -> Self {
        Self { wait, active: None }
    }

    fn poll_expired(
        &mut self,
        cx: &mut Context<'_>,
        snapshot: impl FnOnce() -> ProgressSnapshot,
    ) -> Poll<ProgressSnapshot> {
        let Some((timeout, sleep)) = self.wait else {
            return Poll::Pending;
        };
        let (_, timer) = self
            .active
            .get_or_insert_with(|| (snapshot(), sleep(timeout)));
        if timer.as_mut().poll(cx).is_pending() {
            return Poll::Pending;
        }
        let (observed, _) = self.active.take().expect("armed above");
        Poll::Ready(observed)
    }

    /// Arms one fresh window without spinning synchronously on an instant timer.
    fn rearm(&mut self, snapshot: ProgressSnapshot, cx: &mut Context<'_>) {
        if let Some((timeout, sleep)) = self.wait {
            let mut next = sleep(timeout);
            if next.as_mut().poll(cx).is_pending() {
                self.active = Some((snapshot, next));
            } else {
                cx.waker().wake_by_ref();
            }
        }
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
    queue: Arc<GetQueue>,
    number: u64,
    slot: Arc<TurnSlot>,
}

impl WaitingTurn {
    async fn wait_for_turn(self, wait: Option<(Duration, &Sleep)>) -> GetTurn {
        let mut timer = TurnStallTimer::new(wait);
        let turn = poll_fn(|cx| {
            if let Poll::Ready(turn) = self.poll_taken(cx) {
                return Poll::Ready(turn);
            }
            let Poll::Ready(observed) = timer.poll_expired(cx, || self.queue.snapshot_unfrozen())
            else {
                return Poll::Pending;
            };
            self.queue.recover_on_stall(&observed);
            if let Poll::Ready(turn) = self.poll_taken(cx) {
                return Poll::Ready(turn);
            }
            timer.rearm(self.queue.snapshot_unfrozen(), cx);
            Poll::Pending
        })
        .await;
        drop(self);
        turn
    }

    fn poll_taken(&self, cx: &mut Context<'_>) -> Poll<GetTurn> {
        // Clone before locking `self.slot` and drop any unused/replaced waker outside the lock
        // so custom `RawWaker` clone/drop callbacks cannot re-enter `TurnSlot::state`.
        let new_waker = cx.waker().clone();
        let (poll, dropped_waker) = {
            let mut slot = self.slot.state();
            match slot.turn.take() {
                Some(turn) => (Poll::Ready(turn), Some(new_waker)),
                None => (Poll::Pending, slot.waker.replace(new_waker)),
            }
        };
        drop(dropped_waker);
        poll
    }
}

impl Drop for WaitingTurn {
    fn drop(&mut self) {
        // A turn handed meanwhile drops with the slot, giving its place back.
        self.queue.leave(self.number);
    }
}

#[derive(Debug, Default)]
struct TurnSlot {
    state: Mutex<SlotState>,
}

#[derive(Default)]
struct SlotState {
    turn: Option<GetTurn>,
    waker: Option<Waker>,
}

impl std::fmt::Debug for SlotState {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SlotState")
            .field("handed", &self.turn.is_some())
            .finish_non_exhaustive()
    }
}

impl TurnSlot {
    fn store_turn(&self, turn: GetTurn) -> Option<Waker> {
        let (waker, replaced) = {
            let mut slot = self.state();
            (slot.waker.take(), slot.turn.replace(turn))
        };
        debug_assert!(replaced.is_none(), "a TurnSlot receives at most one turn");
        drop(replaced);
        waker
    }

    fn store_all(turns: Vec<(Arc<Self>, GetTurn)>) -> Vec<Waker> {
        let mut slots = Vec::with_capacity(turns.len());
        let mut wakers = Vec::with_capacity(turns.len());
        for (slot, turn) in turns {
            if let Some(waker) = slot.store_turn(turn) {
                wakers.push(waker);
            }
            slots.push(slot);
        }
        drop(slots);
        wakers
    }

    fn state(&self) -> MutexGuard<'_, SlotState> {
        // Every change is a field set whole: a panic leaves the slot whole.
        self.state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }
}

pub(super) struct GetPlace {
    queue: Arc<GetQueue>,
    active: ActivePermit,
}

impl GetPlace {
    pub(super) fn note_progress(&self) {
        if let ActivePermit::Tracked(active) = &self.active {
            active.progress.fetch_add(1, Ordering::AcqRel);
        }
    }
}

impl Drop for GetPlace {
    fn drop(&mut self) {
        self.queue.give_back(&self.active);
    }
}

pub(super) struct JoinedParts {
    parts: VecDeque<JoinedPart>,
}

impl JoinedParts {
    fn none() -> Self {
        Self {
            parts: VecDeque::new(),
        }
    }

    pub(super) fn start(&self) -> Option<u64> {
        self.parts.front().map(|part| part.bytes.start)
    }

    pub(super) fn take_front(&mut self, piece: &mut Bytes) {
        while let Some(part) = self.parts.front_mut() {
            if !part.take_front(piece) {
                return;
            }
            self.parts.pop_front().expect("found at the front").hand();
        }
    }
}

struct JoinedPart {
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
    }
}

impl Drop for JoinedPart {
    fn drop(&mut self) {
        // A no-op once handed; else the merged GET failed and the joined GET waits again.
        self.handoff.end(None);
    }
}

pub(super) struct JoinedGet {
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

    pub(super) async fn wait_bytes(self, wait: Option<(Duration, &Sleep)>) -> JoinedOutcome {
        let mut timer = ProgressTimer::new(wait);
        poll_fn(|cx| {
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
        .await
    }
}

impl Drop for JoinedGet {
    fn drop(&mut self) {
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
mod tests;

#[cfg(all(test, feature = "shuttle"))]
mod shuttle_tests;
