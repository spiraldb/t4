use crate::io::sync::atomic::AtomicU8;
use crate::io::sync::atomic::Ordering;
use crate::io::sync::atomic::fence;

#[derive(Default)]
pub(super) struct SubmissionBell {
    state: AtomicU8,
}

impl SubmissionBell {
    const PENDING: u8 = 1;
    const WAITING: u8 = 2;
    const CLOSED: u8 = 4;

    pub(super) fn notify(&self, wake: impl FnOnce()) {
        // Dekker pair with prepare_wait. Even a coalesced notification must
        // order the enqueue before this load, regardless of the channel implementation.
        fence(Ordering::SeqCst);
        let previous = self
            .state
            .try_update(Ordering::SeqCst, Ordering::SeqCst, |state| {
                (state & Self::PENDING == 0).then_some(Self::PENDING)
            });
        if previous == Ok(Self::WAITING) {
            wake();
        }
    }

    pub(super) fn close(&self, wake: impl FnOnce()) {
        fence(Ordering::SeqCst);
        let previous = self
            .state
            .fetch_or(Self::CLOSED | Self::PENDING, Ordering::SeqCst);
        if previous & Self::WAITING != 0 {
            wake();
        }
    }

    pub(super) fn prepare_wait(&self, queue_empty: impl FnOnce() -> bool) -> bool {
        // An empty queue cannot distinguish a disconnect from an idle sender.
        // Consume ordinary notifications only. A concurrent close sees WAITING.
        if self
            .state
            .try_update(Ordering::SeqCst, Ordering::SeqCst, |state| {
                (state & Self::CLOSED == 0).then_some(Self::WAITING)
            })
            .is_err()
        {
            return false;
        }
        fence(Ordering::SeqCst);
        if queue_empty() {
            true
        } else {
            self.cancel_wait();
            false
        }
    }

    pub(super) fn cancel_wait(&self) {
        // Preserve both PENDING and CLOSED.
        self.state.fetch_and(!Self::WAITING, Ordering::SeqCst);
    }

    #[cfg(test)]
    pub(super) fn is_pending(&self) -> bool {
        self.state.load(Ordering::SeqCst) & Self::PENDING != 0
    }

    #[cfg(test)]
    pub(super) fn is_waiting(&self) -> bool {
        self.state.load(Ordering::SeqCst) & Self::WAITING != 0
    }
}

#[cfg(not(loom))]
#[cfg(test)]
mod disconnect_tests {
    use super::*;
    use crate::io::sync::mpsc;

    #[test]
    fn disconnected_empty_channel_cannot_arm_a_wait() {
        let bell = SubmissionBell::default();
        let (tx, rx) = mpsc::channel::<()>();
        assert!(matches!(rx.try_recv(), Err(mpsc::TryRecvError::Empty)));
        drop(tx);
        bell.close(|| panic!("idle worker"));
        assert!(!bell.prepare_wait(|| rx.is_empty()));
        bell.notify(|| panic!("closed worker"));
        bell.cancel_wait();
        assert!(bell.is_pending());
        assert!(!bell.is_waiting());
        assert!(!bell.prepare_wait(|| rx.is_empty()));
    }
}

#[cfg(test)]
#[cfg(all(loom, not(feature = "shuttle")))]
mod tests {
    use std::sync::Arc;

    use loom::sync::atomic::AtomicBool;
    use loom::thread;

    use super::*;

    #[test]
    fn loom_submission_bell_close_cannot_miss_or_be_overwritten_by_prepare_wait() {
        loom::model(|| {
            let bell = Arc::new(SubmissionBell::default());
            bell.notify(|| panic!("idle worker"));
            let closer = Arc::clone(&bell);
            let close = thread::spawn(move || {
                let mut woke = false;
                closer.close(|| woke = true);
                woke
            });
            let parked = bell.prepare_wait(|| true);
            assert_eq!(parked, close.join().unwrap());
            bell.cancel_wait();
            assert!(bell.is_pending());
            assert!(!bell.prepare_wait(|| true));
        });
    }

    #[test]
    fn loom_submission_bell_coalesced_send_cannot_miss_a_park() {
        loom::model(|| {
            let bell = Arc::new(SubmissionBell::default());
            // The worker took the first item. Its notification can still
            // coalesce a second producer's send before the worker parks.
            bell.notify(|| panic!("idle worker"));
            let queued = Arc::new([AtomicBool::new(false), AtomicBool::new(false)]);
            let producers = [0, 1].map(|index| {
                let bell = Arc::clone(&bell);
                let queued = Arc::clone(&queued);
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
