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
    } else if #[cfg(all(loom, test, not(feature = "shuttle")))] {
        // `loom::sync::Arc` cannot coerce to `Arc<dyn Trait>` or act as `self: &Arc<Self>` on
        // stable Rust; like `shuttle::sync::Arc`, keep `std::sync::Arc` here while routing all
        // locks, condvars, atomics, and threads through `loom`.
        #[allow(unused_imports)]
        pub(crate) use loom::sync::{Condvar, Mutex, MutexGuard, RwLock, atomic};
        #[allow(unused_imports)]
        pub(crate) use std::sync::Arc;
        #[allow(unused)]
        pub(crate) use self::thread::JoinHandle;

        pub(crate) mod thread {
            use std::io;
            use std::sync::Arc as StdArc;
            use std::sync::atomic::{AtomicBool as StdAtomicBool, Ordering as StdOrdering};

            #[allow(unused_imports)]
            pub(crate) use loom::thread::{Thread, current, park, yield_now};

            pub(crate) struct JoinHandle<T> {
                inner: loom::thread::JoinHandle<T>,
                finished: StdArc<StdAtomicBool>,
            }

            impl<T> JoinHandle<T> {
                pub(crate) fn join(self) -> std::thread::Result<T> {
                    self.inner.join()
                }

                #[allow(dead_code)]
                pub(crate) fn is_finished(&self) -> bool {
                    self.finished.load(StdOrdering::Acquire)
                }
            }

            pub(crate) struct Builder(loom::thread::Builder);

            impl Builder {
                #[allow(dead_code)]
                pub(crate) fn new() -> Self {
                    Self(loom::thread::Builder::new())
                }

                #[allow(dead_code)]
                pub(crate) fn name(self, name: String) -> Self {
                    Self(self.0.name(name))
                }

                #[allow(dead_code)]
                pub(crate) fn spawn<F, T>(self, f: F) -> io::Result<JoinHandle<T>>
                where
                    F: FnOnce() -> T + Send + 'static,
                    T: Send + 'static,
                {
                    let finished = StdArc::new(StdAtomicBool::new(false));
                    let done = StdArc::clone(&finished);
                    let inner = self.0.spawn(move || {
                        let result = f();
                        done.store(true, StdOrdering::Release);
                        result
                    })?;
                    Ok(JoinHandle { inner, finished })
                }
            }

            pub(crate) fn spawn<F, T>(f: F) -> JoinHandle<T>
            where
                F: FnOnce() -> T + Send + 'static,
                T: Send + 'static,
            {
                let finished = StdArc::new(StdAtomicBool::new(false));
                let done = StdArc::clone(&finished);
                let inner = loom::thread::spawn(move || {
                    let result = f();
                    done.store(true, StdOrdering::Release);
                    result
                });
                JoinHandle { inner, finished }
            }
        }

        #[inline]
        pub(crate) fn cooperative_yield() {
            loom::thread::yield_now();
        }
    } else {
        #[allow(unused)]
        #[cfg(test)]
        pub(crate) use std::thread::JoinHandle;

        #[inline]
        pub(crate) fn cooperative_yield() {}

        #[allow(unused_imports)]
        pub(crate) use std::sync::{Arc, Condvar, Mutex, MutexGuard, RwLock, atomic};

        #[allow(unused_imports)]
        pub(crate) use std::thread;
    }
}

#[cfg(not(all(feature = "shuttle", any(test, t4_simulated))))]
pub(crate) mod mpsc {
    #[allow(unused_imports)]
    pub use crossbeam_channel::{Receiver, SendError, Sender, TryRecvError, unbounded as channel};
}
