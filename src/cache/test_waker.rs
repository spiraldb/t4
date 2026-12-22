use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{RawWaker, RawWakerVTable, Waker};

pub(in crate::cache) struct ReentrantWaker {
    on_clone: Mutex<Option<Box<dyn FnOnce() + Send>>>,
    on_drop: Mutex<Option<Box<dyn FnOnce() + Send>>>,
    cloned: AtomicBool,
    dropped: AtomicBool,
}

impl ReentrantWaker {
    const VTABLE: RawWakerVTable = RawWakerVTable::new(
        Self::clone_raw,
        Self::wake_raw,
        Self::wake_by_ref_raw,
        Self::drop_raw,
    );

    pub(in crate::cache) fn new(
        on_clone: Option<Box<dyn FnOnce() + Send>>,
        on_drop: Option<Box<dyn FnOnce() + Send>>,
    ) -> (Arc<Self>, Waker) {
        let state = Arc::new(Self {
            on_clone: Mutex::new(on_clone),
            on_drop: Mutex::new(on_drop),
            cloned: AtomicBool::new(false),
            dropped: AtomicBool::new(false),
        });
        let raw = RawWaker::new(Arc::into_raw(Arc::clone(&state)).cast(), &Self::VTABLE);
        // SAFETY: `raw` owns one `Arc<Self>` refcount balanced by `wake_raw`/`drop_raw`.
        let waker = unsafe { Waker::from_raw(raw) };
        (state, waker)
    }

    pub(in crate::cache) fn arm_drop(&self, callback: impl FnOnce() + Send + 'static) {
        *self.on_drop.lock().unwrap() = Some(Box::new(callback));
    }

    pub(in crate::cache) fn was_cloned(&self) -> bool {
        self.cloned.load(Ordering::Acquire)
    }

    pub(in crate::cache) fn was_dropped(&self) -> bool {
        self.dropped.load(Ordering::Acquire)
    }

    unsafe fn clone_raw(data: *const ()) -> RawWaker {
        let ptr = data.cast::<Self>();
        // SAFETY: `data` came from `Arc::into_raw` with a live refcount.
        unsafe { Arc::increment_strong_count(ptr) };
        let state = unsafe { Arc::from_raw(ptr) };
        state.cloned.store(true, Ordering::Release);
        if let Some(callback) = state.on_clone.lock().unwrap().take() {
            callback();
        }
        RawWaker::new(Arc::into_raw(state).cast(), &Self::VTABLE)
    }

    unsafe fn wake_raw(data: *const ()) {
        // SAFETY: `wake` consumes one owned `Arc<Self>` refcount.
        drop(unsafe { Arc::from_raw(data.cast::<Self>()) });
    }

    unsafe fn wake_by_ref_raw(_data: *const ()) {}

    unsafe fn drop_raw(data: *const ()) {
        // SAFETY: `drop` consumes one owned `Arc<Self>` refcount.
        let state = unsafe { Arc::from_raw(data.cast::<Self>()) };
        if let Some(callback) = state.on_drop.lock().unwrap().take() {
            state.dropped.store(true, Ordering::Release);
            callback();
        }
    }
}
