cfg_if::cfg_if! {
    if #[cfg(all(feature = "shuttle", any(test, t4_simulated)))] {
        // Shuttle replaces the channel in every simulated target. Cargo still sees the dependency.
        #[cfg(t4_simulated)]
        use crossbeam_channel as _;

        #[allow(unused_imports)]
        pub(crate) use shuttle::sync::{
            Arc, Barrier, LockResult, MutexGuard, PoisonError, RwLock, RwLockReadGuard,
            RwLockWriteGuard, TryLockError, TryLockResult, atomic, mpsc,
        };
        #[allow(unused_imports)]
        pub(crate) use shuttle::thread;
        #[allow(unused_imports)]
        pub(crate) use shuttle::thread::spawn;

        /// Wraps [`shuttle::sync::Mutex`] to clear false cross-coroutine poisoning: Shuttle runs
        /// all tasks as coroutines on one OS thread without saving/restoring OS-thread
        /// `std::thread::panicking()`, so a task yielding inside `MutexGuard::drop` while another
        /// task unwinds inside `catch_unwind` falsely poisons the inner `std::sync::Mutex`.
        #[derive(Debug, Default)]
        #[repr(transparent)]
        pub(crate) struct Mutex<T: ?Sized>(shuttle::sync::Mutex<T>);

        #[allow(dead_code)]
        impl<T> Mutex<T> {
            #[track_caller]
            pub(crate) const fn new(value: T) -> Self {
                Self(shuttle::sync::Mutex::new(value))
            }

            pub(crate) fn into_inner(self) -> LockResult<T> {
                Ok(self.0.into_inner().unwrap_or_else(PoisonError::into_inner))
            }
        }

        #[allow(dead_code)]
        impl<T: ?Sized> Mutex<T> {
            pub(crate) fn lock(&self) -> LockResult<MutexGuard<'_, T>> {
                match self.0.lock() {
                    Ok(guard) => Ok(guard),
                    Err(poisoned) => {
                        self.0.clear_poison();
                        Ok(poisoned.into_inner())
                    }
                }
            }

            pub(crate) fn try_lock(&self) -> TryLockResult<MutexGuard<'_, T>> {
                match self.0.try_lock() {
                    Ok(guard) => Ok(guard),
                    Err(TryLockError::Poisoned(poisoned)) => {
                        self.0.clear_poison();
                        Ok(poisoned.into_inner())
                    }
                    Err(TryLockError::WouldBlock) => Err(TryLockError::WouldBlock),
                }
            }

            pub(crate) fn get_mut(&mut self) -> LockResult<&mut T> {
                self.0.clear_poison();
                Ok(self.0.get_mut().unwrap_or_else(PoisonError::into_inner))
            }
        }

        #[derive(Debug, Default)]
        #[repr(transparent)]
        pub(crate) struct Condvar(shuttle::sync::Condvar);

        #[allow(dead_code)]
        impl Condvar {
            #[track_caller]
            pub(crate) const fn new() -> Self {
                Self(shuttle::sync::Condvar::new())
            }

            pub(crate) fn wait<'a, T>(
                &self,
                guard: MutexGuard<'a, T>,
            ) -> LockResult<MutexGuard<'a, T>> {
                Ok(self.0.wait(guard).unwrap_or_else(PoisonError::into_inner))
            }

            pub(crate) fn wait_while<'a, T, F>(
                &self,
                guard: MutexGuard<'a, T>,
                condition: F,
            ) -> LockResult<MutexGuard<'a, T>>
            where
                F: FnMut(&mut T) -> bool,
            {
                Ok(self
                    .0
                    .wait_while(guard, condition)
                    .unwrap_or_else(PoisonError::into_inner))
            }

            pub(crate) fn notify_one(&self) {
                self.0.notify_one();
            }

            pub(crate) fn notify_all(&self) {
                self.0.notify_all();
            }
        }

        #[inline]
        pub(crate) fn cooperative_yield() {
            thread::yield_now();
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
