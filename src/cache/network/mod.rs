//! Each process fetches for itself, with its own credentials, whoever owns the cache.

use std::future::Future;
use std::num::NonZeroU64;
use std::ops::Range;
use std::time::Duration;

use bytes::Bytes;
use futures_util::Stream;
use futures_util::TryStreamExt;

use super::Sleep;
use super::page_align::PageAlign;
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

    pub(super) fn stats(&self) -> super::stats::NetworkStats {
        self.gets.stats()
    }

    #[cfg(all(
        test,
        any(not(feature = "shuttle"), all(unix, feature = "object-store"))
    ))]
    pub(super) fn bytes_in_flight(&self) -> u64 {
        self.gets.in_flight()
    }

    #[cfg(all(test, not(feature = "shuttle")))]
    pub(super) fn stalled_bytes_in_flight(&self) -> u64 {
        self.gets.stalled_in_flight()
    }

    #[cfg(all(
        test,
        any(not(feature = "shuttle"), all(unix, feature = "object-store"))
    ))]
    pub(super) fn gets_waiting(&self) -> usize {
        self.gets.waiting()
    }
}

/// Wraps a boxed error returned by [`RemoteStorage`](crate::RemoteStorage) or
/// [`RemoteFile`](crate::RemoteFile).
pub type RemoteError = Box<dyn std::error::Error + Send + Sync>;
/// Represents a result with a [`RemoteError`] error type.
pub type RemoteResult<T> = Result<T, RemoteError>;
/// Wraps a boxed byte stream returned by [`RemoteStorage::get`](crate::RemoteStorage::get).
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

pub(super) struct BodyBounds {
    remaining: u64,
    empty: u8,
}

#[derive(Debug)]
pub(super) enum BodyError {
    Stalled,
    Oversized { len: usize, remaining: u64 },
    Short(u64),
}

impl std::fmt::Display for BodyError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Stalled => {
                f.write_str("the inner store returned too many consecutive empty pieces")
            }
            Self::Oversized { len, remaining } => {
                write!(
                    f,
                    "the response supplied {len} bytes with only {remaining} left"
                )
            }
            Self::Short(remaining) => write!(f, "the response ended {remaining} bytes short"),
        }
    }
}

impl BodyBounds {
    // A ready stream of empty pieces must return control to the executor.
    const MAX_CONSECUTIVE_EMPTY_PIECES: u8 = 64;

    pub(super) fn new(range: &Range<u64>) -> Self {
        Self {
            remaining: range.end - range.start,
            empty: 0,
        }
    }

    pub(super) fn step(&mut self, len: usize) -> Result<(), BodyError> {
        if len != 0 {
            self.remaining =
                self.remaining
                    .checked_sub(len as u64)
                    .ok_or(BodyError::Oversized {
                        len,
                        remaining: self.remaining,
                    })?;
            self.empty = 0;
        } else if self.empty == Self::MAX_CONSECUTIVE_EMPTY_PIECES {
            return Err(BodyError::Stalled);
        } else {
            self.empty += 1;
        }
        Ok(())
    }

    pub(super) fn finish(&self) -> Result<(), BodyError> {
        if self.remaining == 0 {
            Ok(())
        } else {
            Err(BodyError::Short(self.remaining))
        }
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
        clock: &Clock,
        mut copy: impl FnMut(&mut ReadOutput, u64, &[u8]) + Send,
    ) -> Result<(Bytes, Duration), R::Error> {
        // Preserve the file offset within the page. Only the local end needs page padding.
        let base = PageAlign::down(range.start);
        let mut at = range.start - base;
        let mut output = ReadOutput::new(at..range.end - base).map_err(R::cache_error)?;
        let mut bounds = BodyBounds::new(&range);
        let mismatch = |error: BodyError| R::wrong_length(error.to_string());
        let mut received = place.received_bytes();
        while let Some(piece) = body.try_next().await? {
            received.record(&piece);
            bounds.step(piece.len()).map_err(mismatch)?;
            if !piece.is_empty() {
                place.note_progress();
                copy(&mut output, at, &piece);
                at += piece.len() as u64;
            }
        }
        bounds.finish().map_err(mismatch)?;
        let received_at = clock.now();
        let bytes = output
            .into_bytes()
            .expect("an output that lent no buffer is its caller's once filled");
        Ok((bytes, received_at))
    }
}
