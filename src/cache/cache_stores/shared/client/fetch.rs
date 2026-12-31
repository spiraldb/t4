use std::io;
use std::num::NonZeroU8;
use std::ops::Range;
use std::time::Duration;

use bytes::Bytes;

use super::connection::OwnerConnection;
use super::read_number::ReadNumber;
use crate::cache::BLOCK_SIZE;
use crate::cache::cache_stores::FileVersionKey;
use crate::cache::cache_stores::shared::protocol::FetchSpec;
use crate::cache::cache_stores::shared::protocol::OwnerFrame;
use crate::cache::cache_stores::shared::protocol::RegionSpan;
use crate::cache::cache_stores::shared::protocol::SpanName;
use crate::io::error::Error;
use crate::io::error::Result;

pub(in crate::cache) struct ClientFetch {
    read: std::sync::Arc<ReadNumber>,
    fetch: u32,
    spec: FetchSpec,
    file: FileVersionKey,
    path: Bytes,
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
        path: Bytes,
    ) -> Self {
        let bytes = spec.bytes();
        let staged = read.stage(bytes.end - bytes.start);
        Self {
            read,
            fetch,
            spec,
            file,
            path,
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

    pub(in crate::cache::cache_stores) fn range(&self) -> Range<u64> {
        self.spec.bytes()
    }

    pub(in crate::cache::cache_stores) fn file(&self) -> FileVersionKey {
        self.file
    }

    pub(in crate::cache::cache_stores) fn race(&self) -> NonZeroU8 {
        self.spec.race()
    }

    pub(in crate::cache::cache_stores) fn late_race(&self) -> Option<Duration> {
        self.spec.late_race()
    }

    #[expect(
        clippy::cast_possible_truncation,
        reason = "The response offset lies within the allocated span."
    )]
    pub(in crate::cache::cache_stores) async fn land(&mut self, mut piece: Bytes) -> Result<()> {
        let range = self.spec.bytes();
        let expected = range.end - range.start;
        let at = self.landed;
        if piece.len() as u64 > expected - at {
            self.abort_oversized(false).await;
            return Err(self.wrong_length());
        }
        if piece.is_empty() {
            return Ok(());
        }
        self.landed += piece.len() as u64;
        if let Some(span) = &mut self.staged {
            span.copy_in(at as usize, &piece);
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
                self.read.land_staged(self.fetch, staged).await;
            }
            return Ok(());
        }
        while !piece.is_empty() {
            let step = piece.len().min(BLOCK_SIZE);
            let chunk = piece.split_to(step);
            self.read.land(self.fetch, chunk).await;
        }
        Ok(())
    }

    pub(in crate::cache::cache_stores) async fn abort_oversized(&mut self, merged: bool) {
        let range = self.spec.bytes();
        let block = BLOCK_SIZE as u64;
        // The owner settled the first block if the fetch goes past it and its part is in.
        // Lengths within the range, unlike the block's end, cannot overflow.
        let first_len = block - range.start % block;
        if merged || (first_len < range.end - range.start && self.landed >= first_len) {
            self.settled = true;
            self.read.abort_oversized(&self.path).await;
        }
    }

    /// An owner gone is no error for a fetch that landed whole: the read finds it, and goes
    /// to the remote. A short fetch fails with or without an owner to say so.
    pub(in crate::cache::cache_stores) async fn finish(mut self) -> Result<()> {
        let range = self.spec.bytes();
        if self.landed != range.end - range.start {
            return Err(self.wrong_length());
        }
        self.settled = true;
        let answer = self.read.commit(self.fetch).await;
        match answer {
            Ok(OwnerFrame::Committed { .. }) | Err(_) => Ok(()),
            Ok(OwnerFrame::Failed { .. }) => Err(self.wrong_length()),
            Ok(answer) => Err(OwnerConnection::unexpected(&answer)),
        }
    }
}

impl Drop for ClientFetch {
    fn drop(&mut self) {
        if !self.settled {
            self.read.abandon(self.fetch);
        }
        // The owner may read the span until it ends the read.
        self.read.finish_fetch(self.staged.take());
    }
}
