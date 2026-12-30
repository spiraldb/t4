//! Each process fetches for itself, with its own credentials, whoever owns the cache.

use std::future::Future;
use std::num::NonZeroU64;
use std::ops::Range;
use std::time::Duration;

use bytes::Bytes;
use futures_util::Stream;
use futures_util::TryStreamExt;

use super::Sleep;
use super::policy::ReadPolicy;
use super::read_output::ReadOutput;
use crate::io::error as io_error;
use crate::io::sync::Arc;
use crate::io::time::Clock;

mod get;
mod get_queue;

use get_queue::GetQueue;

#[derive(Clone)]
pub(super) struct Network {
    clock: Clock,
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
        clock: Clock,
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

    fn cache_error(error: io_error::Error) -> Self::Error;
    fn wrong_length(message: String) -> Self::Error;
}

/// A ready stream of empty pieces must return control to the executor.
#[derive(Default)]
pub(super) struct BodyProgress {
    empty: u8,
}

impl BodyProgress {
    const MAX_CONSECUTIVE_EMPTY_PIECES: u8 = 64;

    pub(super) fn check(&mut self, piece: &Bytes) -> Result<(), &'static str> {
        if !piece.is_empty() {
            self.empty = 0;
        } else if self.empty == Self::MAX_CONSECUTIVE_EMPTY_PIECES {
            return Err("the inner store returned too many consecutive empty pieces");
        } else {
            self.empty += 1;
        }
        Ok(())
    }
}

struct RangeCollector;

impl RangeCollector {
    #[expect(
        clippy::expect_used,
        reason = "The caller owns the full output because it lent no buffer."
    )]
    async fn collect<R: RangeReader>(
        mut body: R::Body<'_>,
        range: Range<u64>,
        place: &get_queue::GetPlace,
        mut copy: impl FnMut(&mut ReadOutput, u64, &[u8]) + Send,
    ) -> Result<Bytes, R::Error> {
        let mut output = ReadOutput::new(range.clone()).map_err(R::cache_error)?;
        let mut at = range.start;
        let wrong_length = || {
            R::wrong_length(format!(
                "the inner store's body for {range:?} held other bytes"
            ))
        };
        let mut progress = BodyProgress::default();
        while let Some(piece) = body.try_next().await? {
            progress
                .check(&piece)
                .map_err(|reason| R::wrong_length(reason.into()))?;
            if piece.len() as u64 > range.end - at {
                return Err(wrong_length());
            }
            if !piece.is_empty() {
                place.note_progress();
                copy(&mut output, at, &piece);
                at += piece.len() as u64;
            }
        }
        if at != range.end {
            return Err(wrong_length());
        }
        Ok(output
            .into_bytes()
            .expect("an output that lent no buffer is its caller's once filled"))
    }
}
