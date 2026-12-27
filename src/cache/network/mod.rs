//! Each process fetches for itself, with its own credentials, whoever owns the cache.

use std::future::Future;
use std::num::NonZeroU64;
use std::ops::Range;
use std::time::Duration;

use bytes::Bytes;
use futures_util::Stream;

use super::Sleep;
use super::policy::ReadPolicy;

use crate::io::sync::Arc;

mod get;
mod get_queue;

use get_queue::GetQueue;

#[derive(Clone)]
pub(super) struct Network {
    clock: crate::io::time::Clock,
    reads: Arc<dyn ReadPolicy>,
    gets: Arc<GetQueue>,
    sleep: Option<Sleep>,
    wait_timeout: Option<Duration>,
}

impl Network {
    pub(super) fn new(
        reads: Arc<dyn ReadPolicy>,
        bytes_in_flight: NonZeroU64,
        merged_up_to: u64,
        sleep: Option<Sleep>,
        wait_timeout: Option<Duration>,
        clock: crate::io::time::Clock,
    ) -> Self {
        Self {
            reads,
            gets: Arc::new(GetQueue::new(
                bytes_in_flight,
                merged_up_to,
                wait_timeout.is_some(),
                clock.is_simulated(),
            )),
            clock,
            sleep,
            wait_timeout,
        }
    }

    #[cfg(all(test, not(feature = "shuttle")))]
    pub(super) fn bytes_in_flight(&self) -> u64 {
        self.gets.in_flight()
    }

    #[cfg(all(test, not(feature = "shuttle")))]
    pub(super) fn stalled_bytes_in_flight(&self) -> u64 {
        self.gets.stalled_in_flight()
    }

    #[cfg(all(unix, test, feature = "shuttle", feature = "object-store"))]
    pub(super) fn gets_waiting(&self) -> usize {
        self.gets.waiting()
    }
}

pub type RemoteError = Box<dyn std::error::Error + Send + Sync>;
pub type RemoteResult<T> = Result<T, RemoteError>;
pub type RemoteByteStream = futures_util::stream::BoxStream<'static, RemoteResult<Bytes>>;

/// A single open file, with any per-request options bound by the adapter.
pub(super) trait RangeReader: Sync {
    type Error: Send + 'static;
    type Body<'a>: Stream<Item = Result<Bytes, Self::Error>> + Unpin + Send + 'a
    where
        Self: 'a;

    fn path(&self) -> &str;
    fn get(
        &self,
        range: Range<u64>,
    ) -> impl Future<Output = Result<Self::Body<'_>, Self::Error>> + Send;
    fn cache_error(error: crate::io::error::Error) -> Self::Error;
    fn wrong_length(message: String) -> Self::Error;
}
