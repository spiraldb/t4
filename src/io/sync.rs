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

        pub(crate) mod mpsc {
            #[allow(unused_imports)]
            pub use crossbeam_channel::{
                Receiver, SendError, Sender, TryRecvError, unbounded as channel,
            };
        }
    }
}
