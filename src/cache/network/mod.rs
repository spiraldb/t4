//! Each process fetches for itself, with its own credentials, whoever owns the cache.

use std::future::Future;
use std::num::NonZeroU64;
use std::ops::Range;
use std::time::Duration;

use bytes::Bytes;
use futures_util::future::BoxFuture;
use futures_util::{Stream, TryStreamExt};

use super::policy::ReadPolicy;
use super::read_output::ReadOutput;
use crate::io::sync::Arc;

mod get;
mod get_queue;

use get_queue::GetQueue;

/// The caller's runtime's timer: t4 has no runtime of its own.
pub(in crate::cache) type Sleep = Arc<dyn Fn(Duration) -> BoxFuture<'static, ()> + Send + Sync>;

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
            clock,
            reads,
            gets: Arc::new(GetQueue::new(
                bytes_in_flight,
                merged_up_to,
                wait_timeout.is_some(),
            )),
            sleep,
            wait_timeout,
        }
    }

    pub(super) fn read_policy(&self) -> &dyn ReadPolicy {
        &*self.reads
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
    type Body: Stream<Item = Result<Bytes, Self::Error>> + Unpin + Send + 'static;

    fn path(&self) -> &str;
    fn get(
        &self,
        range: Range<u64>,
    ) -> impl Future<Output = Result<Self::Body, Self::Error>> + Send;
    fn cache_error(error: crate::io::error::Error) -> Self::Error;
    fn wrong_length(message: String) -> Self::Error;
    fn failed(&self, _error: &Self::Error) {}
    fn stream_failed(&self, _error: &Self::Error) {}
}

impl ReadOutput {
    pub(super) async fn collect_range<R: RangeReader>(
        reader: &R,
        mut body: R::Body,
        range: Range<u64>,
    ) -> Result<Bytes, R::Error> {
        let mut output = ReadOutput::new(range.clone()).map_err(R::cache_error)?;
        let mut at = range.start;
        let wrong_length = || {
            R::wrong_length(format!(
                "the inner store's body for {range:?} held other bytes"
            ))
        };
        while let Some(piece) = body
            .try_next()
            .await
            .inspect_err(|error| reader.stream_failed(error))?
        {
            if piece.len() as u64 > range.end - at {
                return Err(wrong_length());
            }
            output.copy_in(at, &piece);
            at += piece.len() as u64;
        }
        if at != range.end {
            return Err(wrong_length());
        }
        Ok(output
            .into_bytes()
            .expect("an output that lent no buffer is its caller's once filled"))
    }
}
