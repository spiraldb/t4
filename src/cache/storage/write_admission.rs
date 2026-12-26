use crate::io::sync::atomic::Ordering;
use crate::io::sync::{Mutex, MutexGuard};
use std::collections::HashMap;
use std::sync::PoisonError;

struct AdmissionTrack {
    active: usize,
    latest_ticket: u64,
}

impl AdmissionTrack {
    #[cfg(feature = "object-store")]
    fn cancel(&mut self) -> bool {
        self.active -= 1;
        self.active == 0
    }

    fn complete(
        &mut self,
        ticket: u64,
        last_clear_all: u64,
        next_ticket: &mut u64,
    ) -> (bool, bool) {
        let current = last_clear_all < ticket && self.latest_ticket == ticket;
        self.active -= 1;
        let empty = self.active == 0;
        if !empty && !current {
            *next_ticket += 1;
            self.latest_ticket = *next_ticket;
        }
        (current, empty)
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
    tracks: HashMap<Box<[u8]>, AdmissionTrack>,
}

impl AdmissionTickets {
    #[cfg(all(test, feature = "object-store"))]
    pub(in crate::cache) fn track_count(&self) -> usize {
        self.tracks.len()
    }

    pub(in crate::cache) fn begin(&mut self, path: &[u8]) -> u64 {
        self.next_ticket += 1;
        let ticket = self.next_ticket;
        if let Some(track) = self.tracks.get_mut(path) {
            track.active += 1;
            track.latest_ticket = ticket;
        } else {
            self.tracks.insert(
                path.into(),
                AdmissionTrack {
                    active: 1,
                    latest_ticket: ticket,
                },
            );
        }
        ticket
    }

    #[cfg(feature = "object-store")]
    pub(in crate::cache) fn cancel(&mut self, path: &[u8]) {
        if let Some(track) = self.tracks.get_mut(path)
            && track.cancel()
        {
            self.tracks.remove(path);
        }
    }

    pub(in crate::cache) fn complete(&mut self, path: &[u8], ticket: u64) -> bool {
        let Some(track) = self.tracks.get_mut(path) else {
            return false;
        };
        let (current, empty) = track.complete(ticket, self.last_clear_all, &mut self.next_ticket);
        if empty {
            self.tracks.remove(path);
        }
        current
    }

    #[cfg(feature = "object-store")]
    pub(in crate::cache) fn note_mutation(&mut self, path: &[u8]) {
        if let Some(track) = self.tracks.get_mut(path) {
            track.note_mutation(&mut self.next_ticket);
        }
    }

    #[cfg(feature = "object-store")]
    pub(in crate::cache) fn note_clear_all(&mut self) {
        self.next_ticket += 1;
        self.last_clear_all = self.next_ticket;
    }
}

/// The ticket lock serializes count changes. A zero count lets duplicate
/// metadata answers bypass the lock after the writer retires the old slot.
#[derive(Default)]
pub(in crate::cache) struct AdmissionGate {
    tickets: Mutex<AdmissionTickets>,
    active_admissions: crate::io::sync::atomic::AtomicUsize,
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

#[cfg(all(test, feature = "object-store"))]
mod tests {
    use super::*;

    #[test]
    fn admission_tickets_fence_overlapping_writes_mutations_and_clear_all() {
        crate::io::test_schedule::TestSchedule::once(|| {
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

#[cfg(all(loom, test, not(feature = "shuttle")))]
mod loom_tests {
    use super::*;
    use crate::io::sync::{Arc, atomic::AtomicBool};

    #[test]
    fn loom_admission_zero_publishes_slot_retirement() {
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
