use std::io;
use std::num::NonZeroU8;
use std::ops::Range;
use std::time::Duration;

use bytes::Bytes;
use futures_util::future::BoxFuture;

use super::connection::OwnerConnection;
use super::read::ReadNumber;
use crate::cache::BLOCK_SIZE;
use crate::cache::cache_stores::shared::protocol::{
    ClientFrame, FetchSpec, OwnerFrame, RegionSpan, SpanName,
};
use crate::cache::cache_stores::{CacheStoreFetch, FileVersionKey};
use crate::io::error::{Error, Result};

pub(super) struct ClientFetch {
    read: std::sync::Arc<ReadNumber>,
    fetch: u32,
    spec: FetchSpec,
    file: FileVersionKey,
    staged: Option<RegionSpan>,
    landed: u64,
    settled: bool,
}

impl ClientFetch {
    pub(super) fn new(
        read: std::sync::Arc<ReadNumber>,
        fetch: u32,
        spec: FetchSpec,
        file: FileVersionKey,
    ) -> Self {
        let bytes = spec.bytes();
        let staged = read.owner().span(bytes.end - bytes.start);
        Self {
            read,
            fetch,
            spec,
            file,
            staged,
            landed: 0,
            settled: false,
        }
    }

    fn wrong_length(&self) -> Error {
        Error::Io(io::Error::new(
            io::ErrorKind::InvalidData,
            format!(
                "the fetch of {:?} brought other bytes than it holds",
                self.spec.bytes()
            ),
        ))
    }
}

impl<'c> CacheStoreFetch<'c> for ClientFetch {
    fn range(&self) -> Range<u64> {
        self.spec.bytes()
    }

    fn file(&self) -> FileVersionKey {
        self.file
    }

    fn race(&self) -> NonZeroU8 {
        self.spec.race()
    }

    fn late_race(&self) -> Option<Duration> {
        self.spec.late_race()
    }

    fn land(&mut self, mut piece: Bytes) -> BoxFuture<'_, Result<()>> {
        Box::pin(async move {
            let (read, fetch) = (self.read.number(), self.fetch);
            let owner = self.read.owner();
            if let Some(span) = &mut self.staged {
                let range = self.spec.bytes();
                let expected = range.end - range.start;
                let at = self.landed;
                if piece.len() as u64 > expected - at {
                    return Err(self.wrong_length());
                }
                if piece.is_empty() {
                    return Ok(());
                }
                span.copy_in(at as usize, &piece);
                self.landed += piece.len() as u64;
                // A stalled owner can drain the socket into its inbox. Bound the
                // frame count by complete blocks plus one tail per fetch.
                let block = BLOCK_SIZE as u64;
                let start = at / block * block;
                let end = if self.landed == expected {
                    expected
                } else {
                    self.landed / block * block
                };
                if end > start {
                    let staged = SpanName::new(span.name().offset() + start, end - start);
                    owner
                        .tell_backpressured(ClientFrame::LandStaged {
                            read,
                            fetch,
                            staged,
                        })
                        .await;
                }
                return Ok(());
            }
            while !piece.is_empty() {
                let step = piece.len().min(BLOCK_SIZE);
                let chunk = piece.split_to(step);
                owner
                    .tell_backpressured(ClientFrame::Land {
                        read,
                        fetch,
                        bytes: chunk,
                    })
                    .await;
            }
            Ok(())
        })
    }

    /// An owner gone is no error here: the read finds it, and goes to the remote.
    fn finish(mut self: Box<Self>) -> BoxFuture<'c, Result<()>> {
        Box::pin(async move {
            self.settled = true;
            let (read, fetch) = (self.read.number(), self.fetch);
            let answer = (self.read.owner())
                .call(|call| ClientFrame::Commit { call, read, fetch })
                .await;
            match answer {
                Ok(OwnerFrame::Committed { .. }) | Err(_) => Ok(()),
                Ok(OwnerFrame::Failed { .. }) => Err(self.wrong_length()),
                Ok(answer) => Err(OwnerConnection::unexpected(&answer)),
            }
        })
    }
}

impl Drop for ClientFetch {
    fn drop(&mut self) {
        if !self.settled {
            self.read.owner().tell(&[ClientFrame::Abandon {
                read: self.read.number(),
                fetch: self.fetch,
            }]);
        }
        // The owner may read the span until it ends the read.
        self.read.finish_fetch(self.staged.take());
    }
}
