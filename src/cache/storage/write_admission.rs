use std::collections::HashMap;
use std::sync::PoisonError;

use crate::io::sync::Mutex;
use crate::io::sync::MutexGuard;
use crate::io::sync::atomic::AtomicUsize;
use crate::io::sync::atomic::Ordering;
#[cfg(all(test, any(loom, feature = "shuttle")))]
use crate::io::time::Clock;

/// Evidence for the latest ticket must survive eviction of the metadata slot.
#[cfg(feature = "object-store")]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(in crate::cache) enum ConcurrentObservation {
    Duplicate,
    Fenced,
    /// A later answer can contradict the decision even if HEAD already read the store.
    Checking,
}

#[cfg(feature = "object-store")]
impl ConcurrentObservation {
    pub(in crate::cache) fn is_duplicate(self) -> bool {
        self == Self::Duplicate
    }
}

#[derive(Default)]
struct AdmissionTrack {
    active: usize,
    latest_ticket: u64,
    #[cfg(feature = "object-store")]
    observation: Option<ConcurrentObservation>,
}

impl AdmissionTrack {
    fn is_current(&self, ticket: u64, last_clear_all: u64) -> bool {
        last_clear_all < ticket && self.latest_ticket == ticket
    }

    fn complete(&mut self, ticket: u64, last_clear_all: u64, next_ticket: &mut u64) -> bool {
        let current = self.is_current(ticket, last_clear_all);
        self.active -= 1;
        if self.active != 0 && !current {
            *next_ticket += 1;
            self.latest_ticket = *next_ticket;
        }
        current
    }

    #[cfg(feature = "object-store")]
    fn note_mutation(&mut self, next_ticket: &mut u64) {
        *next_ticket += 1;
        self.latest_ticket = *next_ticket;
    }
}

/// Monotonic write-admission ticket tracker fencing in-flight write-through admissions against
/// concurrent or subsequent path mutations and full-table clears.
#[derive(Default)]
pub(in crate::cache) struct AdmissionTickets {
    next_ticket: u64,
    last_clear_all: u64,
    // Use the map only after distinct paths overlap, until all of them drain.
    inline_path: Vec<u8>,
    inline_track: Option<AdmissionTrack>,
    tracks: HashMap<Box<[u8]>, AdmissionTrack>,
}

impl AdmissionTickets {
    #[cfg(all(test, feature = "object-store"))]
    pub(in crate::cache) fn track_count(&self) -> usize {
        usize::from(self.inline_track.is_some()) + self.tracks.len()
    }

    const MAX_RETAINED_PATH: usize = 128;

    pub(in crate::cache) fn begin(&mut self, path: &[u8]) -> u64 {
        debug_assert!(self.inline_track.is_none() || self.tracks.is_empty());
        self.next_ticket += 1;
        if let Some(previous) = self.inline_track.take_if(|_| self.inline_path != path) {
            let key = if self.inline_path.capacity() > Self::MAX_RETAINED_PATH {
                std::mem::take(&mut self.inline_path).into_boxed_slice()
            } else {
                self.inline_path.as_slice().into()
            };
            self.tracks.insert(key, previous);
        }
        let track = if self.tracks.is_empty() {
            self.inline_track.get_or_insert_with(|| {
                self.inline_path.clear();
                self.inline_path.extend_from_slice(path);
                AdmissionTrack::default()
            })
        } else if let Some(track) = self.tracks.get_mut(path) {
            track
        } else {
            self.tracks.entry(path.into()).or_default()
        };
        track.active += 1;
        track.latest_ticket = self.next_ticket;
        #[cfg(feature = "object-store")]
        {
            track.observation = None;
        }
        self.next_ticket
    }

    fn update<R>(
        &mut self,
        path: &[u8],
        change: impl FnOnce(&mut AdmissionTrack, &mut u64) -> R,
    ) -> Option<R> {
        debug_assert!(self.inline_track.is_none() || self.tracks.is_empty());
        if let Some(track) = self.inline_track.as_mut() {
            if self.inline_path != path {
                return None;
            }
            let result = change(track, &mut self.next_ticket);
            if track.active == 0 {
                self.inline_track = None;
                if self.inline_path.capacity() > Self::MAX_RETAINED_PATH {
                    self.inline_path = Vec::new();
                }
            }
            return Some(result);
        }
        if self.tracks.is_empty() {
            return None;
        }
        let track = self.tracks.get_mut(path)?;
        let result = change(track, &mut self.next_ticket);
        if track.active == 0 {
            self.tracks.remove(path);
        }
        Some(result)
    }

    #[cfg(feature = "object-store")]
    pub(in crate::cache) fn cancel(&mut self, path: &[u8]) {
        self.update(path, |track, _| track.active -= 1);
    }

    pub(in crate::cache) fn complete(&mut self, path: &[u8], ticket: u64) -> bool {
        let last_clear_all = self.last_clear_all;
        self.update(path, |track, next_ticket| {
            track.complete(ticket, last_clear_all, next_ticket)
        })
        .unwrap_or(false)
    }
}

#[cfg(feature = "object-store")]
impl AdmissionTickets {
    pub(in crate::cache) fn note_duplicate_observation(&mut self, path: &[u8]) {
        self.note_observation(path, ConcurrentObservation::Duplicate);
    }

    pub(in crate::cache) fn note_fenced_observation(&mut self, path: &[u8]) {
        self.note_observation(path, ConcurrentObservation::Fenced);
    }

    fn note_observation(&mut self, path: &[u8], observation: ConcurrentObservation) {
        self.update(path, |track, next| match track.observation {
            Some(ConcurrentObservation::Checking) => track.note_mutation(next),
            Some(ConcurrentObservation::Fenced) => {}
            _ => track.observation = Some(observation),
        });
    }

    /// Take the evidence once. A later answer must prevent admission until the ticket closes.
    pub(in crate::cache) fn begin_recheck(
        &mut self,
        path: &[u8],
        ticket: u64,
    ) -> Option<ConcurrentObservation> {
        let last_clear_all = self.last_clear_all;
        self.update(path, |track, _| {
            if !track.is_current(ticket, last_clear_all) {
                return None;
            }
            track.observation.replace(ConcurrentObservation::Checking)
        })?
    }

    pub(in crate::cache) fn note_mutation(&mut self, path: &[u8]) {
        self.update(path, AdmissionTrack::note_mutation);
    }

    pub(in crate::cache) fn note_clear_all(&mut self) {
        debug_assert!(self.inline_track.is_none() || self.tracks.is_empty());
        self.next_ticket += 1;
        self.last_clear_all = self.next_ticket;
    }
}

/// The ticket lock serializes count changes. A zero count lets duplicate
/// metadata answers bypass the lock after the writer retires the old slot.
#[derive(Default)]
pub(in crate::cache) struct AdmissionGate {
    tickets: Mutex<AdmissionTickets>,
    active_admissions: AtomicUsize,
}

impl AdmissionGate {
    pub(in crate::cache) fn lock(&self) -> MutexGuard<'_, AdmissionTickets> {
        self.tickets.lock().unwrap_or_else(PoisonError::into_inner)
    }

    pub(in crate::cache) fn started(&self, _tickets: &MutexGuard<'_, AdmissionTickets>) {
        self.active_admissions.fetch_add(1, Ordering::SeqCst);
    }

    pub(in crate::cache) fn finished(&self, _tickets: &MutexGuard<'_, AdmissionTickets>) {
        self.active_admissions.fetch_sub(1, Ordering::SeqCst);
    }

    pub(in crate::cache) fn no_active_admissions(&self) -> bool {
        self.active_admissions.load(Ordering::SeqCst) == 0
    }
}

#[cfg(test)]
#[cfg(feature = "object-store")]
mod tests {
    use super::*;
    use crate::io::test_schedule::TestSchedule;

    #[test]
    fn inline_tickets_reuse_short_paths_and_release_long_buffers() {
        let mut tickets = AdmissionTickets::default();
        let short = &[1; 128];
        let long = &[2; 129];
        let first = tickets.begin(short);
        let buffer = tickets.inline_path.as_ptr();
        tickets.cancel(b"other");
        tickets.note_mutation(b"other");
        assert!(!tickets.complete(b"other", first));
        assert!(tickets.complete(short, first));

        let next = tickets.begin(b"next");
        assert_eq!(tickets.inline_path.as_ptr(), buffer);
        tickets.note_mutation(b"next");
        assert!(!tickets.complete(b"next", next));
        assert_eq!(tickets.tracks.capacity(), 0);

        let last = tickets.begin(long);
        tickets.note_clear_all();
        assert!(!tickets.complete(long, last));
        assert_eq!(tickets.inline_path.capacity(), 0);
        tickets.begin(long);
        tickets.cancel(long);
        assert_eq!(tickets.inline_path.capacity(), 0);
        assert_eq!(tickets.track_count(), 0);
    }

    #[test]
    fn overlapping_paths_use_the_map_until_the_last_ticket_retires() {
        let mut tickets = AdmissionTickets::default();
        let long = &[0; 129];
        tickets.begin(long);
        let latest = tickets.begin(long);
        let other = tickets.begin(b"b");
        assert!(tickets.inline_track.is_none());
        assert_eq!(tickets.inline_path.capacity(), 0);
        assert_eq!(tickets.tracks.len(), 2);
        tickets.cancel(long);
        assert!(tickets.complete(long, latest));
        assert_eq!(tickets.tracks.len(), 1);
        tickets.begin(b"b");
        tickets.cancel(b"b");
        assert!(!tickets.complete(b"b", other));
        assert_eq!(tickets.track_count(), 0);

        tickets.note_mutation(b"idle");
        tickets.cancel(b"idle");
        let next = tickets.begin(b"next");
        assert!(tickets.inline_track.is_some());
        assert!(tickets.tracks.is_empty());
        assert!(tickets.complete(b"next", next));
    }

    #[test]
    fn observations_follow_only_the_latest_live_ticket_for_each_path() {
        let mut tickets = AdmissionTickets::default();
        let first = tickets.begin(b"a");
        tickets.note_fenced_observation(b"a");
        let latest = tickets.begin(b"a");
        tickets.note_duplicate_observation(b"a");
        let other = tickets.begin(b"b");
        tickets.note_fenced_observation(b"b");
        tickets.note_duplicate_observation(b"b");

        assert_eq!(tickets.begin_recheck(b"a", first), None);
        assert_eq!(
            tickets.begin_recheck(b"a", latest),
            Some(ConcurrentObservation::Duplicate)
        );
        assert_eq!(
            tickets.begin_recheck(b"b", other),
            Some(ConcurrentObservation::Fenced)
        );
        assert!(tickets.complete(b"a", latest));
        assert!(!tickets.complete(b"a", first));
        assert!(tickets.complete(b"b", other));

        let cleared = tickets.begin(b"a");
        tickets.note_duplicate_observation(b"a");
        tickets.note_clear_all();
        assert_eq!(tickets.begin_recheck(b"a", cleared), None);
        assert!(!tickets.complete(b"a", cleared));
    }

    #[test]
    fn a_fence_overrides_an_earlier_duplicate() {
        let mut tickets = AdmissionTickets::default();
        let ticket = tickets.begin(b"a");
        tickets.note_duplicate_observation(b"a");
        tickets.note_fenced_observation(b"a");
        assert_eq!(
            tickets.begin_recheck(b"a", ticket),
            Some(ConcurrentObservation::Fenced)
        );
    }

    #[test]
    fn admission_tickets_fence_overlapping_writes_mutations_and_clear_all() {
        TestSchedule::once(|| {
            let mut tickets = AdmissionTickets::default();

            // Overlapping writes on one path: older ticket completion first fails and fences any
            // other pre-existing ticket, while sole current ticket succeeds.
            let t1 = tickets.begin(b"a");
            let t2 = tickets.begin(b"a");
            assert!(!tickets.complete(b"a", t1));
            assert!(!tickets.complete(b"a", t2));
            assert_eq!(tickets.track_count(), 0);

            // Newer ticket completing first succeeds; older ticket then fails cleanly.
            let t3 = tickets.begin(b"a");
            let t4 = tickets.begin(b"a");
            assert!(tickets.complete(b"a", t4));
            assert!(!tickets.complete(b"a", t3));
            assert_eq!(tickets.track_count(), 0);

            // Path mutation and clear_all fence only affected tickets; cancel cleans up map entry.
            let ta = tickets.begin(b"a");
            let tb = tickets.begin(b"b");
            tickets.note_mutation(b"a");
            assert!(!tickets.complete(b"a", ta));
            assert!(tickets.complete(b"b", tb));

            let tc = tickets.begin(b"c");
            tickets.note_clear_all();
            let td = tickets.begin(b"d");
            assert!(!tickets.complete(b"c", tc));
            assert!(tickets.complete(b"d", td));

            let _ = tickets.begin(b"e");
            tickets.cancel(b"e");
            assert_eq!(tickets.track_count(), 0);
        });
    }
}

#[cfg(all(test, any(loom, feature = "shuttle")))]
#[expect(
    clippy::unwrap_used,
    reason = "A failed claim or thread join fails the schedule."
)]
fn last_waiter_drops_during_write_admission() {
    use futures_util::FutureExt;
    #[cfg(all(loom, not(feature = "shuttle")))]
    use loom::thread;
    #[cfg(feature = "shuttle")]
    use shuttle::thread;

    use super::in_flight::InFlight;
    use crate::cache::BlockKey;
    use crate::cache::FileVersionId;
    use crate::cache::policy::Admit;
    use crate::io::sync::Arc;

    let in_flight = Arc::new(InFlight::default());
    let key = BlockKey::new(FileVersionId::new(1), 0);
    let mut claim = in_flight.claim(key, Admit::Memory).unwrap();
    let waiter = in_flight.get(key).unwrap();
    assert!(!claim.finish_if_unshared());
    let other = Arc::clone(&in_flight);
    let cancel = thread::spawn(move || {
        let clock = Clock::default();
        let mut wait = other.wait_batch(vec![((), waiter)], None, None, &clock);
        if let Some(result) = (&mut wait).now_or_never() {
            let passed = super::in_flight::FetchEnd::Passed(bytes::Bytes::from_static(b"data"));
            assert_eq!(result, vec![((), passed)]);
        }
    });
    if !claim.finish_if_unshared() {
        assert!(in_flight.get(key).is_some());
        claim.pass_if_shared(b"data");
    }
    cancel.join().unwrap();
    assert!(in_flight.is_empty());
    let mut replacement = in_flight.claim(key, Admit::Memory).unwrap();
    assert!(replacement.finish_if_unshared());
    assert!(in_flight.is_empty());
}

#[cfg(feature = "shuttle")]
#[cfg(test)]
mod shuttle_tests {
    use super::*;
    use crate::io::test_schedule::TestSchedule;

    #[test]
    fn write_admission_races_with_waiter_drop() {
        TestSchedule::check(last_waiter_drops_during_write_admission);
    }
}

#[cfg(test)]
#[cfg(all(loom, not(feature = "shuttle")))]
mod loom_tests {
    use super::*;
    use crate::io::sync::Arc;
    use crate::io::sync::atomic::AtomicBool;

    #[test]
    fn loom_write_admission_releases_claims_and_publishes_slot_retirement() {
        loom::model(|| {
            // The 64 fetch shards exceed the default Loom stack in debug builds.
            loom::thread::Builder::new()
                .stack_size(512 * 1024)
                .spawn(last_waiter_drops_during_write_admission)
                .unwrap()
                .join()
                .unwrap();
        });
        loom::model(|| {
            let gate = Arc::new(AdmissionGate::default());
            let live_v1 = Arc::new(AtomicBool::new(true));
            // Start with an active ticket so `no_active_admissions()` can only observe zero
            // after `finished()` decrements the count, pinning the release-acquire publication
            // edge from slot retirement before `finished()` to lock-free readers.
            let ticket = {
                let mut tickets = gate.lock();
                let ticket = tickets.begin(b"a");
                gate.started(&tickets);
                ticket
            };
            let writer_gate = Arc::clone(&gate);
            let writer_slot = Arc::clone(&live_v1);
            let writer = loom::thread::spawn(move || {
                let mut tickets = writer_gate.lock();
                assert!(tickets.complete(b"a", ticket));
                writer_slot.store(false, Ordering::Release);
                writer_gate.finished(&tickets);
            });
            if gate.no_active_admissions() {
                assert!(!live_v1.load(Ordering::Acquire));
            }
            writer.join().unwrap();
        });
    }
}
