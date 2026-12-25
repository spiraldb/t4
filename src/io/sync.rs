cfg_if::cfg_if! {
    if #[cfg(all(feature = "shuttle", any(test, t4_simulated)))] {
        #[allow(unused_imports)]
        pub(crate) use shuttle::sync::*;
        #[allow(unused_imports)]
        pub(crate) use shuttle::thread;
        #[allow(unused_imports)]
        pub(crate) use shuttle::thread::spawn;

        #[inline]
        pub(crate) fn cooperative_yield() {
            shuttle::thread::yield_now();
        }

        #[inline]
        pub(crate) fn cooperative_yield_ticks(ticks: usize) {
            for _ in 0..ticks {
                cooperative_yield();
            }
        }
    } else {
        // `loom::sync::Arc` cannot coerce to `Arc<dyn Trait>` or act as `self: &Arc<Self>` on
        // stable Rust; like `shuttle::sync::Arc`, keep `std::sync::Arc` here while routing
        // locks, condvars, and atomics through `loom`.
        #[cfg(all(loom, test))]
        #[allow(unused_imports)]
        pub(crate) use loom::sync::{Condvar, Mutex, MutexGuard, RwLock, atomic};

        #[cfg(not(all(loom, test)))]
        #[allow(unused_imports)]
        pub(crate) use std::sync::{Condvar, Mutex, MutexGuard, RwLock, atomic};

        #[allow(unused_imports)]
        pub(crate) use std::sync::Arc;

        #[allow(unused_imports)]
        pub(crate) use std::thread;

        #[allow(unused)]
        #[cfg(test)]
        pub(crate) use std::thread::JoinHandle;

        #[inline]
        pub(crate) fn cooperative_yield() {}

        #[inline]
        pub(crate) fn cooperative_yield_ticks(ticks: usize) {
            let _ = ticks;
        }

        pub(crate) mod mpsc {
            #[allow(unused_imports)]
            pub use crossbeam_channel::{
                Receiver, SendError, Sender, TryRecvError, unbounded as channel,
            };
        }
    }
}

/// Runs a foreign callback (`Waker::wake`, `PlacementPolicy::on_admit`), isolating both a panic in
/// `f` and a second panic when dropping `f`'s panic payload; leaks any second payload so a broken
/// `Drop` cannot trigger a third unwind.
pub(crate) fn catch_foreign_unwind<R>(f: impl FnOnce() -> R) -> Option<R> {
    std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        std::panic::catch_unwind(std::panic::AssertUnwindSafe(f)).ok()
    }))
    .map_err(std::mem::forget)
    .ok()
    .flatten()
}
