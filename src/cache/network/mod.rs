//! Each process fetches for itself, with its own credentials, whoever owns the cache.

use std::num::NonZeroU64;
use std::ops::Range;
use std::time::Duration;

use bytes::Bytes;
use futures_util::TryStreamExt;
use futures_util::future::BoxFuture;

use super::policy::ReadPolicy;
use super::read_output::ReadOutput;
use crate::io::sync::Arc;

mod get;
mod get_queue;

use get_queue::GetQueue;

/// The caller's runtime's timer: t4 has no runtime of its own.
pub(super) type Sleep = Arc<dyn Fn(Duration) -> BoxFuture<'static, ()> + Send + Sync>;

#[derive(Clone)]
pub(super) struct Network {
    clock: crate::io::time::Clock,
    reads: Arc<dyn ReadPolicy>,
    gets: Arc<GetQueue>,
    sleep: Option<Sleep>,
}

impl Network {
    pub(super) fn new(
        reads: Arc<dyn ReadPolicy>,
        bytes_in_flight: NonZeroU64,
        merged_up_to: u64,
        sleep: Option<Sleep>,
        clock: crate::io::time::Clock,
    ) -> Self {
        Self {
            clock,
            reads,
            gets: Arc::new(GetQueue::new(bytes_in_flight, merged_up_to)),
            sleep,
        }
    }

    pub(super) fn read_policy(&self) -> &dyn ReadPolicy {
        &*self.reads
    }

    #[cfg(all(test, feature = "shuttle", feature = "object-store"))]
    pub(super) fn gets_waiting(&self) -> usize {
        self.gets.waiting()
    }
}

pub type RemoteError = Box<dyn std::error::Error + Send + Sync>;
pub type RemoteResult<T> = Result<T, RemoteError>;
pub type RemoteByteStream = futures_util::stream::BoxStream<'static, RemoteResult<Bytes>>;

/// A single open file, with any per-request options bound by the adapter.
#[async_trait::async_trait]
pub(super) trait RangeReader: Sync {
    fn path(&self) -> &str;
    async fn get(&self, range: Range<u64>) -> RemoteResult<RemoteByteStream>;
    fn failed(&self, _error: &RemoteError) {}
}

impl ReadOutput {
    pub(super) async fn collect_range(
        mut body: RemoteByteStream,
        range: Range<u64>,
    ) -> RemoteResult<Bytes> {
        let mut output = ReadOutput::new(range.clone())?;
        let mut at = range.start;
        let wrong_length = || -> RemoteError {
            format!("the inner store's body for {range:?} held other bytes").into()
        };
        while let Some(piece) = body.try_next().await? {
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
