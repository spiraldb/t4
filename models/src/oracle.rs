#![expect(
    clippy::panic,
    clippy::unwrap_used,
    reason = "An unexpected result fails the scenario."
)]
//! Shared checks for store adapters and asynchronous test gates.

use std::sync::Mutex;
use std::task::Poll;
use std::task::Waker;

use crate::ByteRange;
use crate::ReadOutcome;

/// A closed gate holds its callers until the test opens it.
#[derive(Default)]
pub struct TestGate {
    state: Mutex<(bool, Vec<Waker>)>,
}

impl TestGate {
    pub fn close(&self) {
        self.state.lock().unwrap().0 = false;
    }

    pub fn open(&self) {
        let wakers = {
            let mut state = self.state.lock().unwrap();
            state.0 = true;
            std::mem::take(&mut state.1)
        };
        for waker in wakers {
            waker.wake();
        }
    }

    pub async fn wait(&self) {
        std::future::poll_fn(|cx| {
            let mut state = self.state.lock().unwrap();
            if state.0 {
                Poll::Ready(())
            } else {
                state.1.push(cx.waker().clone());
                Poll::Pending
            }
        })
        .await
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum StoreErrorKind {
    NotFound,
    Precondition,
    NotModified,
    AlreadyExists,
    InvalidRange,
    Other,
}

impl StoreErrorKind {
    /// The store wraps its private range error in a generic error.
    #[doc(hidden)]
    pub fn has_cause<T: std::error::Error + 'static>(
        _: &T,
        mut current: Option<&(dyn std::error::Error + 'static)>,
    ) -> bool {
        while let Some(source) = current {
            if source.is::<T>() {
                return true;
            }
            current = source.source();
        }
        false
    }

    /// Compare even the variants outside the named subset.
    pub fn assert_same<E: std::error::Error>(expected: &E, answered: &E) {
        assert_eq!(
            std::mem::discriminant(answered),
            std::mem::discriminant(expected),
            "the cache fails with {answered:?}, the store with {expected:?}"
        );
    }
}

/// Resolve the store types in the caller so the models need no store dependency.
#[macro_export]
macro_rules! store_error_kind {
    ($error:expr) => {{
        use ::object_store::Error;
        use ::object_store::GetRange;
        use $crate::StoreErrorKind as Kind;
        match $error {
            Error::NotFound { .. } => Kind::NotFound,
            Error::Precondition { .. } => Kind::Precondition,
            Error::NotModified { .. } => Kind::NotModified,
            Error::AlreadyExists { .. } => Kind::AlreadyExists,
            Error::Generic { source, .. }
                if Kind::has_cause(
                    &GetRange::Bounded(::std::ops::Range { start: 1, end: 0 })
                        .is_valid()
                        .unwrap_err(),
                    Some(&**source),
                ) =>
            {
                Kind::InvalidRange
            }
            _ => Kind::Other,
        }
    }};
}

impl<B> From<StoreErrorKind> for ReadOutcome<B> {
    fn from(kind: StoreErrorKind) -> Self {
        match kind {
            StoreErrorKind::NotFound => Self::NotFound,
            StoreErrorKind::Precondition => Self::Precondition,
            StoreErrorKind::InvalidRange => Self::InvalidRange,
            _ => Self::Other,
        }
    }
}

impl<B> ReadOutcome<B> {
    /// A valid pinned read can fail only if the store no longer serves that version.
    pub fn allows_pinned_error(&self, range: &ByteRange, size: u64, current: bool) -> bool {
        if range.resolve(size).is_none() {
            return matches!(self, Self::InvalidRange);
        }
        !current && matches!(self, Self::Precondition | Self::NotFound)
    }
}

/// Report the first mismatch without a dump of the entire object.
pub fn assert_same_bytes(answered: &[u8], expected: &[u8]) {
    assert_eq!(answered.len(), expected.len(), "bytes answered");
    if answered != expected {
        let differs = answered.iter().zip(expected).position(|(a, b)| a != b);
        panic!("the bytes differ from {differs:?} on");
    }
}
