use crate::io::sync::atomic::{AtomicU8, Ordering, fence};

#[derive(Default)]
pub(super) struct SubmissionBell {
    state: AtomicU8,
}

impl SubmissionBell {
    const PENDING: u8 = 1;
    const WAITING: u8 = 2;

    pub(super) fn notify(&self, wake: impl FnOnce()) {
        // Dekker pair with prepare_wait. Even a coalesced notification must
        // order the enqueue before this load, regardless of the channel implementation.
        fence(Ordering::SeqCst);
        if self.state.load(Ordering::SeqCst) == Self::PENDING {
            return;
        }
        if self.state.swap(Self::PENDING, Ordering::SeqCst) == Self::WAITING {
            wake();
        }
    }

    pub(super) fn prepare_wait(&self, queue_empty: impl FnOnce() -> bool) -> bool {
        // Consume any old notification, then check the queue. Either this
        // check sees the item or a producer sees WAITING and wakes the worker.
        self.state.store(Self::WAITING, Ordering::Relaxed);
        fence(Ordering::SeqCst);
        if queue_empty() {
            true
        } else {
            self.cancel_wait();
            false
        }
    }

    pub(super) fn cancel_wait(&self) {
        // Clear WAITING, but preserve a concurrent PENDING.
        self.state.fetch_and(!Self::WAITING, Ordering::SeqCst);
    }

    #[cfg(test)]
    pub(super) fn is_pending(&self) -> bool {
        self.state.load(Ordering::SeqCst) == Self::PENDING
    }

    #[cfg(test)]
    pub(super) fn is_waiting(&self) -> bool {
        self.state.load(Ordering::SeqCst) == Self::WAITING
    }
}

#[cfg(all(loom, test, not(feature = "shuttle")))]
mod tests {
    use super::*;
    use loom::sync::atomic::AtomicBool;
    use loom::thread;
    use std::sync::Arc;

    #[test]
    fn loom_submission_bell_coalesced_send_cannot_miss_a_park() {
        loom::model(|| {
            let bell = Arc::new(SubmissionBell::default());
            // The worker took the first item. Its notification can still
            // coalesce a second producer's send before the worker parks.
            bell.notify(|| panic!("idle worker"));
            let queued = Arc::new([AtomicBool::new(false), AtomicBool::new(false)]);
            let producers = [0, 1].map(|index| {
                let bell = bell.clone();
                let queued = queued.clone();
                thread::spawn(move || {
                    queued[index].store(true, Ordering::Release);
                    let mut woke = false;
                    bell.notify(|| woke = true);
                    woke
                })
            });
            let parked =
                bell.prepare_wait(|| queued.iter().all(|item| !item.load(Ordering::Acquire)));
            let wakes = producers.map(|producer| producer.join().unwrap());
            assert!(!parked || wakes.contains(&true));
            assert_ne!(wakes, [true, true]);
            bell.cancel_wait();
            if parked {
                assert!(bell.is_pending());
            }
            assert!(!bell.is_waiting());
        });
    }
}
