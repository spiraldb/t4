use std::task::Context;
use std::task::Poll;
use std::task::Waker;

use super::sync::MutexGuard;
use super::waker_relay::WakerRelay;

/// Each waiter owns one registration. A drain leaves old IDs with their waiters,
/// so new registrations always get fresh IDs.
#[derive(Debug, Default)]
pub(crate) struct WakerSlots {
    next_id: u64,
    entries: Vec<(u64, Waker)>,
}

impl WakerSlots {
    /// The caller clones the new waker before the lock and drops the old one after unlock.
    #[must_use = "release the lock before the waker callbacks run"]
    pub(crate) fn register(&mut self, slot: &mut Option<u64>, waker: Waker) -> Option<Waker> {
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

    #[must_use = "release the lock before the waker callbacks run"]
    pub(crate) fn take_all(&mut self) -> Vec<Waker> {
        std::mem::take(&mut self.entries)
            .into_iter()
            .map(|(_, waker)| waker)
            .collect()
    }

    #[must_use = "release the lock before the waker callbacks run"]
    pub(crate) fn clear_slot(&mut self, slot: &mut Option<u64>) -> Option<Waker> {
        slot.take().and_then(|id| self.remove(id))
    }

    pub(crate) fn is_current(&self, slot: Option<u64>, waker: &Waker) -> bool {
        let Some(id) = slot else {
            return false;
        };
        self.entries
            .iter()
            .find(|(entry_id, _)| *entry_id == id)
            .is_some_and(|(_, existing)| existing.will_wake(waker))
    }

    pub(crate) fn wake_all(wakers: Vec<Waker>) {
        WakerRelay::wake_inline(wakers);
    }

    /// Waker callbacks can reenter the state. The clone and drop callbacks run outside the lock.
    /// The second access checks for completion during the clone.
    pub(crate) fn poll_locked<'m, S: 'm, R>(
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
        let (poll, displaced, unused) = {
            let mut guard = lock();
            let (ready, slots) = access(&mut guard);
            match ready {
                Some(output) => (Poll::Ready(output), slots.clear_slot(slot), Some(new_waker)),
                None => (Poll::Pending, slots.register(slot, new_waker), None),
            }
        };
        drop((displaced, unused));
        poll
    }

    /// Removes the registration and drops the waker after unlock.
    pub(crate) fn clear_locked<'m, S: 'm>(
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

    #[cfg(all(test, unix, feature = "shuttle"))]
    pub(crate) fn first_waker(&self) -> Option<&Waker> {
        self.entries.first().map(|(_, waker)| waker)
    }

    #[cfg(test)]
    pub(crate) fn len(&self) -> usize {
        self.entries.len()
    }

    #[cfg(test)]
    pub(crate) fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::AtomicUsize;
    use std::sync::atomic::Ordering;
    use std::task::RawWaker;
    use std::task::RawWakerVTable;

    use super::*;
    use crate::io::sync::Mutex;
    use crate::io::test_schedule::TestSchedule;

    #[derive(Default)]
    struct Counter {
        clones: AtomicUsize,
        wakes: AtomicUsize,
    }

    impl Counter {
        // `will_wake` compares vtable addresses. Keep one address for the waker and its clones.
        #[inline(never)]
        fn vtable() -> &'static RawWakerVTable {
            const VTABLE: RawWakerVTable = RawWakerVTable::new(
                Counter::clone_raw,
                Counter::wake_raw,
                Counter::wake_by_ref_raw,
                Counter::drop_raw,
            );
            &VTABLE
        }

        fn waker(this: &Arc<Self>) -> Waker {
            let raw = RawWaker::new(Arc::into_raw(Arc::clone(this)).cast(), Self::vtable());
            // SAFETY: `raw` owns one `Arc<Self>` reference balanced by `wake_raw` or `drop_raw`.
            unsafe { Waker::from_raw(raw) }
        }

        unsafe fn clone_raw(data: *const ()) -> RawWaker {
            let ptr = data.cast::<Self>();
            // SAFETY: `data` came from `Arc::into_raw` with a live strong count.
            unsafe {
                (*ptr).clones.fetch_add(1, Ordering::Relaxed);
                Arc::increment_strong_count(ptr);
            }
            RawWaker::new(data, Self::vtable())
        }

        unsafe fn wake_raw(data: *const ()) {
            // SAFETY: `wake_raw` consumes one owned `Arc<Self>` reference.
            let this = unsafe { Arc::from_raw(data.cast::<Self>()) };
            this.wakes.fetch_add(1, Ordering::Relaxed);
        }

        unsafe fn wake_by_ref_raw(data: *const ()) {
            // SAFETY: `data` came from `Arc::into_raw` with a live strong count.
            let this = unsafe { &*data.cast::<Self>() };
            this.wakes.fetch_add(1, Ordering::Relaxed);
        }

        unsafe fn drop_raw(data: *const ()) {
            // SAFETY: `drop_raw` consumes one owned `Arc<Self>` reference.
            drop(unsafe { Arc::from_raw(data.cast::<Self>()) });
        }
    }

    #[test]
    fn waker_slots_replace_and_register_again_after_a_wake() {
        TestSchedule::once(|| {
            let slots = Mutex::new(WakerSlots::default());
            let lock = || slots.lock().unwrap();
            let mut slot = None;
            let first = Arc::<Counter>::default();
            let second = Arc::<Counter>::default();
            let old = Counter::waker(&first);
            let new = Counter::waker(&second);
            let mut poll_pending = |waker: &Waker| {
                let cx = Context::from_waker(waker);
                let poll = WakerSlots::poll_locked(&mut slot, &cx, lock, |s| (None::<()>, s));
                assert!(poll.is_pending());
                let slots = lock();
                assert_eq!(slots.len(), 1);
                assert!(slots.entries[0].1.will_wake(waker));
            };
            poll_pending(&old);
            assert_eq!(first.clones.load(Ordering::Relaxed), 1);
            poll_pending(&old);
            assert_eq!(first.clones.load(Ordering::Relaxed), 1);
            poll_pending(&new);
            assert_eq!(second.clones.load(Ordering::Relaxed), 1);
            let batch = lock().take_all();
            WakerSlots::wake_all(batch);
            assert_eq!(first.wakes.load(Ordering::Relaxed), 0);
            assert_eq!(second.wakes.load(Ordering::Relaxed), 1);

            // A wake drains the registry, but the waiter still holds its old slot ID.
            poll_pending(&new);
            let batch = lock().take_all();
            WakerSlots::wake_all(batch);
            assert_eq!(second.wakes.load(Ordering::Relaxed), 2);

            poll_pending(&new);
            WakerSlots::clear_locked(&mut slot, lock, |s| s);
            assert!(lock().is_empty());
            assert!(old.clone().will_wake(&old));
            drop((old, new));
            assert_eq!(Arc::strong_count(&first), 1);
            assert_eq!(Arc::strong_count(&second), 1);
        });
    }
}
