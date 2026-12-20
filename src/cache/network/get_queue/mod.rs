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
use crate::io::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use crate::io::sync::{Arc, Mutex, MutexGuard};

#[derive(Debug)]
pub(super) struct GetQueue {
    most: u64,
    merged_up_to: u64,
    track_stalls: bool,
    progress_epoch: AtomicU64,
    state: Mutex<QueueState>,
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
    pub(super) fn new(most: NonZeroU64, merged_up_to: u64, track_stalls: bool) -> Self {
        Self {
            most: most.get(),
            merged_up_to,
            track_stalls,
            progress_epoch: AtomicU64::new(1),
            state: Mutex::default(),
        }
    }

    fn progress_epoch(&self) -> u64 {
        self.progress_epoch.load(Ordering::Acquire)
    }

    pub(super) async fn turn(
        self: &Arc<Self>,
        file: FileVersionKey,
        bytes: Range<u64>,
        requests: NonZeroU8,
        allow_merge: bool,
        wait: Option<(Duration, &Sleep)>,
    ) -> GetTurn {
        debug_assert!(
            wait.is_none() || self.track_stalls,
            "wait timeout requires stall tracking on GetQueue"
        );
        let cost = (bytes.end - bytes.start) * u64::from(requests.get());
        let waiting = {
            let mut state = self.state();
            if state.waiting.is_empty() && state.has_room(cost, self.most, self.track_stalls) {
                let place = self.start_place(&mut state, cost);
                return GetTurn::Send {
                    place,
                    joined: JoinedParts::none(),
                };
            }
            let merges = (allow_merge && requests == NonZeroU8::MIN && self.merged_up_to > 0)
                .then_some((file, bytes));
            let slot = Arc::new(TurnSlot::default());
            let number = state.wait(cost, merges, Arc::clone(&slot));
            WaitingTurn {
                queue: Arc::clone(self),
                number,
                slot,
            }
        };
        waiting.wait_for_turn(wait).await
    }

    fn start_place(self: &Arc<Self>, state: &mut QueueState, cost: u64) -> GetPlace {
        let tracked = if self.track_stalls {
            Some(state.start_active(cost))
        } else {
            state.in_flight += cost;
            None
        };
        GetPlace {
            queue: Arc::clone(self),
            cost,
            tracked,
        }
    }

    fn give_back(self: &Arc<Self>, cost: u64, place_id: Option<u64>) {
        let turns = {
            let mut state = self.state();
            match place_id {
                None => {
                    state.in_flight -= cost;
                    self.admit(&mut state)
                }
                Some(place_id) => {
                    let active = state.active.remove(&place_id).is_some_and(|removed| {
                        removed.stalled_at.is_none_or(|stalled_epoch| {
                            removed.last_progress.load(Ordering::Acquire) > stalled_epoch
                        })
                    });
                    let turns = self.admit(&mut state);
                    if active || !turns.is_empty() {
                        self.progress_epoch.fetch_add(1, Ordering::AcqRel);
                    }
                    turns
                }
            }
        };
        for (slot, turn) in turns {
            slot.hand(turn);
        }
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
            let cost = group.iter().map(|member| state.waiting[member].cost).sum();
            if !state.has_room(cost, self.most, self.track_stalls) {
                break;
            }
            state.order.pop_front();
            let place = self.start_place(state, cost);
            turns.extend(self.sent(state, group, place));
        }
        turns
    }

    fn recover_on_stall(self: &Arc<Self>, observed: u64) {
        let turns = {
            let mut state = self.state();
            if self.progress_epoch() != observed {
                return;
            }
            // Advance the epoch once so sibling waiters expiring on `observed` arm a fresh
            // timeout window rather than stampeding.
            let stalled_epoch = self.progress_epoch.fetch_add(1, Ordering::AcqRel) + 1;
            for active in state.active.values_mut() {
                if active.last_progress.load(Ordering::Acquire) > observed {
                    active.stalled_at = None;
                } else {
                    active.stalled_at = Some(stalled_epoch);
                }
            }
            self.admit(&mut state)
        };
        for (slot, turn) in turns {
            slot.hand(turn);
        }
    }

    fn group(&self, state: &QueueState, number: u64, first: &WaitingGet) -> Vec<u64> {
        let Some((file, bytes)) = &first.merges else {
            return vec![number];
        };
        let most = self.merged_up_to.min(self.most);
        let mut span = bytes.clone();
        let mut group = VecDeque::from([number]);
        loop {
            let fits = |member: u64| state.waiting[&member].cost + span.end - span.start <= most;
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
        let progress =
            (self.track_stalls && !members.is_empty()).then(|| Arc::new(MergedProgress::default()));
        for member in members {
            let handoff = Arc::new(Handoff::new(progress.clone()));
            let bytes = member.merged_bytes().expect("merged").clone();
            parts.push_back(JoinedPart::new(bytes, Arc::clone(&handoff)));
            turns.push((member.turn, GetTurn::Joined(JoinedGet { handoff })));
        }
        let joined = JoinedParts { parts, progress };
        turns.push((sender.turn, GetTurn::Send { place, joined }));
        turns
    }

    fn leave(self: &Arc<Self>, number: u64) {
        let turns = {
            let mut state = self.state();
            if state.take(number).is_none() {
                return;
            }
            // A GET too big for the room left held up those behind it.
            let turns = self.admit(&mut state);
            if self.track_stalls && !turns.is_empty() {
                self.progress_epoch.fetch_add(1, Ordering::AcqRel);
            }
            turns
        };
        for (slot, turn) in turns {
            slot.hand(turn);
        }
    }

    #[cfg(test)]
    pub(super) fn in_flight(&self) -> u64 {
        if self.track_stalls {
            self.state().unfrozen_in_flight()
        } else {
            self.state().in_flight
        }
    }

    #[cfg(test)]
    pub(super) fn stalled_in_flight(&self) -> u64 {
        if !self.track_stalls {
            return 0;
        }
        let mut state = self.state();
        let _ = state.unfrozen_in_flight();
        state
            .active
            .values()
            .filter(|active| active.stalled_at.is_some())
            .map(|active| active.cost)
            .sum()
    }

    #[cfg(all(test, feature = "shuttle"))]
    pub(super) fn waiting(&self) -> usize {
        self.state().waiting.len()
    }

    fn state(&self) -> MutexGuard<'_, QueueState> {
        // Poison is ignored: nothing between a count and its GET's entry panics but an allocation.
        self.state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }
}

#[derive(Debug)]
struct ActiveGet {
    cost: u64,
    stalled_at: Option<u64>,
    last_progress: Arc<AtomicU64>,
}

#[derive(Debug, Default)]
struct QueueState {
    in_flight: u64,
    next_place: u64,
    active: HashMap<u64, ActiveGet>,
    next: u64,
    /// A GET that left stays here until it reaches the front.
    order: VecDeque<u64>,
    waiting: HashMap<u64, WaitingGet>,
    by_start: HashMap<(FileVersionKey, u64), u64>,
    by_end: HashMap<(FileVersionKey, u64), u64>,
}

impl QueueState {
    fn start_active(&mut self, cost: u64) -> (u64, Arc<AtomicU64>) {
        let id = self.next_place;
        self.next_place += 1;
        let last_progress = Arc::new(AtomicU64::new(0));
        self.active.insert(
            id,
            ActiveGet {
                cost,
                stalled_at: None,
                last_progress: Arc::clone(&last_progress),
            },
        );
        (id, last_progress)
    }

    fn unfrozen_in_flight(&mut self) -> u64 {
        let mut total = 0;
        for active in self.active.values_mut() {
            if let Some(stalled_epoch) = active.stalled_at
                && active.last_progress.load(Ordering::Acquire) > stalled_epoch
            {
                active.stalled_at = None;
            }
            if active.stalled_at.is_none() {
                total += active.cost;
            }
        }
        total
    }

    /// A GET bigger than the cap goes alone, or it would never go.
    fn has_room(&mut self, bytes: u64, most: u64, track_stalls: bool) -> bool {
        let unfrozen = if track_stalls {
            self.unfrozen_in_flight()
        } else {
            self.in_flight
        };
        unfrozen == 0 || unfrozen + bytes <= most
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

struct WaitingTurn {
    queue: Arc<GetQueue>,
    number: u64,
    slot: Arc<TurnSlot>,
}

impl WaitingTurn {
    async fn wait_for_turn(self, wait: Option<(Duration, &Sleep)>) -> GetTurn {
        let mut timer: Option<(u64, BoxFuture<'static, ()>)> = None;
        let turn = poll_fn(|cx| {
            if let Poll::Ready(turn) = self.poll_taken(cx) {
                return Poll::Ready(turn);
            }
            if let Some((timeout, sleep)) = wait {
                loop {
                    let (observed, active) =
                        timer.get_or_insert_with(|| (self.queue.progress_epoch(), sleep(timeout)));
                    let observed = *observed;
                    if active.as_mut().poll(cx).is_pending() {
                        return Poll::Pending;
                    }
                    timer = None;
                    if self.queue.progress_epoch() != observed {
                        continue;
                    }
                    self.queue.recover_on_stall(observed);
                    if let Poll::Ready(turn) = self.poll_taken(cx) {
                        return Poll::Ready(turn);
                    }
                    // Still behind earlier waiters in `order`: arm one fresh window without
                    // spinning synchronously on an instant timer.
                    let next_observed = self.queue.progress_epoch();
                    let mut next_timer = sleep(timeout);
                    if next_timer.as_mut().poll(cx).is_pending() {
                        timer = Some((next_observed, next_timer));
                    } else {
                        cx.waker().wake_by_ref();
                    }
                    return Poll::Pending;
                }
            }
            Poll::Pending
        })
        .await;
        drop(self);
        turn
    }

    fn poll_taken(&self, cx: &mut Context<'_>) -> Poll<GetTurn> {
        let mut slot = self.slot.state();
        match slot.turn.take() {
            Some(turn) => Poll::Ready(turn),
            None => {
                slot.waker = Some(cx.waker().clone());
                Poll::Pending
            }
        }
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
    fn hand(&self, turn: GetTurn) {
        let waker = {
            let mut slot = self.state();
            slot.turn = Some(turn);
            slot.waker.take()
        };
        if let Some(waker) = waker {
            waker.wake();
        }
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
    cost: u64,
    tracked: Option<(u64, Arc<AtomicU64>)>,
}

impl GetPlace {
    pub(super) fn note_progress(&self) {
        if let Some((_, last_progress)) = &self.tracked {
            last_progress.store(u64::MAX, Ordering::Release);
            let epoch = self.queue.progress_epoch.fetch_add(1, Ordering::AcqRel) + 1;
            last_progress.store(epoch, Ordering::Release);
        }
    }
}

impl Drop for GetPlace {
    fn drop(&mut self) {
        let place_id = self.tracked.as_ref().map(|(id, _)| *id);
        self.queue.give_back(self.cost, place_id);
    }
}

#[derive(Debug, Default)]
struct MergedProgress {
    tracked: AtomicBool,
    epoch: AtomicU64,
}

pub(super) struct JoinedParts {
    parts: VecDeque<JoinedPart>,
    progress: Option<Arc<MergedProgress>>,
}

impl JoinedParts {
    fn none() -> Self {
        Self {
            parts: VecDeque::new(),
            progress: None,
        }
    }

    pub(super) fn start(&self) -> Option<u64> {
        self.parts.front().map(|part| part.bytes.start)
    }

    pub(super) fn take_front(&mut self, piece: &mut Bytes) {
        if !piece.is_empty()
            && !self.parts.is_empty()
            && let Some(progress) = &self.progress
            && progress.tracked.load(Ordering::Relaxed)
        {
            progress.epoch.fetch_add(1, Ordering::Release);
        }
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
    handoff: Arc<Handoff>,
}

impl JoinedPart {
    fn new(bytes: Range<u64>, handoff: Arc<Handoff>) -> Self {
        Self {
            bytes,
            received: 0,
            pieces: Vec::new(),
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
        if !taken.is_empty() {
            self.pieces.push(taken);
        }
        self.received == self.bytes.end - self.bytes.start
    }

    fn hand(mut self) {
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
    #[cfg(all(test, feature = "shuttle"))]
    pub(super) async fn bytes(self) -> Option<Vec<Bytes>> {
        match self.wait_bytes(None).await {
            JoinedOutcome::Bytes(pieces) => Some(pieces),
            JoinedOutcome::Abandoned | JoinedOutcome::TimedOut => None,
        }
    }

    pub(super) async fn wait_bytes(self, wait: Option<(Duration, &Sleep)>) -> JoinedOutcome {
        if wait.is_some() {
            self.handoff.enable_progress_tracking();
        }
        let mut timer: Option<(u64, BoxFuture<'static, ()>)> = None;
        poll_fn(|cx| {
            if let Poll::Ready(outcome) = self.poll_bytes(cx) {
                return Poll::Ready(outcome);
            }
            if let Some((timeout, sleep)) = wait {
                loop {
                    let (observed, active) =
                        timer.get_or_insert_with(|| (self.handoff.progress(), sleep(timeout)));
                    let observed = *observed;
                    if active.as_mut().poll(cx).is_pending() {
                        return Poll::Pending;
                    }
                    timer = None;
                    if self.handoff.progress() != observed {
                        continue;
                    }
                    return Poll::Ready(match &mut *self.handoff.state() {
                        Handed::Bytes(pieces) => JoinedOutcome::Bytes(std::mem::take(pieces)),
                        Handed::Never => JoinedOutcome::Abandoned,
                        Handed::Not(waker) => {
                            *waker = None;
                            JoinedOutcome::TimedOut
                        }
                    });
                }
            }
            Poll::Pending
        })
        .await
    }

    fn poll_bytes(&self, cx: &mut Context<'_>) -> Poll<JoinedOutcome> {
        let mut handoff = self.handoff.state();
        match &mut *handoff {
            Handed::Not(waker) => {
                *waker = Some(cx.waker().clone());
                Poll::Pending
            }
            Handed::Bytes(pieces) => Poll::Ready(JoinedOutcome::Bytes(std::mem::take(pieces))),
            Handed::Never => Poll::Ready(JoinedOutcome::Abandoned),
        }
    }
}

#[derive(Debug)]
struct Handoff {
    state: Mutex<Handed>,
    progress: Option<Arc<MergedProgress>>,
}

#[derive(Debug)]
enum Handed {
    Not(Option<Waker>),
    Bytes(Vec<Bytes>),
    Never,
}

impl Handoff {
    fn new(progress: Option<Arc<MergedProgress>>) -> Self {
        Self {
            state: Mutex::new(Handed::Not(None)),
            progress,
        }
    }

    fn enable_progress_tracking(&self) {
        let progress = self
            .progress
            .as_ref()
            .expect("wait timeout requires stall tracking on GetQueue");
        if !progress.tracked.load(Ordering::Relaxed) {
            progress.tracked.store(true, Ordering::Release);
        }
    }

    fn progress(&self) -> u64 {
        self.progress
            .as_ref()
            .map_or(0, |progress| progress.epoch.load(Ordering::Acquire))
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
            waker.wake();
        }
    }

    fn state(&self) -> MutexGuard<'_, Handed> {
        // Every change is the state set whole: a panic leaves it whole.
        self.state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }
}

#[cfg(all(test, feature = "shuttle"))]
mod tests;

#[cfg(all(test, feature = "shuttle"))]
mod shuttle_tests;
