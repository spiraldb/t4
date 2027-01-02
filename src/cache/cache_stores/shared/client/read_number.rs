use std::sync::PoisonError;

use bytes::Bytes;

use super::OwnerConnection;
use super::connection::WaitingCall;
use crate::cache::FileVersionId;
use crate::cache::cache_stores::FileVersionKey;
use crate::cache::cache_stores::shared::protocol::ClientFrame;
use crate::cache::cache_stores::shared::protocol::OwnerFrame;
use crate::cache::cache_stores::shared::protocol::RegionSpan;
use crate::cache::cache_stores::shared::protocol::SpanName;
use crate::cache::policy::ReadPlan;
use crate::cache::policy::ReadPolicy;
use crate::io::error::Result;
use crate::io::sync::Mutex;

/// Shared by the read and its fetches, the last to drop ends the read: no frame of the read's
/// may go after its end.
pub(super) struct ReadNumber {
    /// Outlives the store's handle, which is replaced once its owner goes.
    owner: std::sync::Arc<OwnerConnection>,
    number: u64,
    output: Option<std::sync::Arc<RegionSpan>>,
    staged: Mutex<Vec<std::sync::Arc<RegionSpan>>>,
}

impl ReadNumber {
    pub(super) fn send_start_read(
        owner: std::sync::Arc<OwnerConnection>,
        output_len: Option<u64>,
        start: impl FnOnce(u64, u64, Option<SpanName>) -> Vec<u8>,
    ) -> Result<Option<(Self, [WaitingCall; 2])>> {
        let Some((number, calls)) = owner.admit_read()? else {
            return Ok(None);
        };
        let output = output_len.and_then(|len| owner.span(len));
        let span = output.as_ref().map(RegionSpan::name);
        let read = Self {
            number,
            owner,
            output: output.map(std::sync::Arc::new),
            staged: Mutex::default(),
        };
        read.owner
            .send_read_pair(number, &calls, |call| start(call, number, span));
        Ok(Some((read, calls)))
    }

    pub(super) fn zero_copy_min_bytes(&self) -> usize {
        self.owner.zero_copy_min_bytes()
    }

    pub(super) fn clone_output(&self) -> Option<std::sync::Arc<RegionSpan>> {
        self.output.clone()
    }

    pub(super) fn number(&self) -> u64 {
        self.number
    }

    pub(super) fn file_key(&self, version: FileVersionId) -> FileVersionKey {
        FileVersionKey::new(self.owner.version_ids(), version)
    }

    pub(super) async fn take_gets(
        &self,
        plan: ReadPlan,
        reads: &dyn ReadPolicy,
    ) -> Result<OwnerFrame> {
        let read = self.number;
        self.owner
            .send_read_call(read, true, |call| ClientFrame::TakeGets {
                call,
                read,
                plan,
            })?
            .for_read(read, reads)
            .await
    }

    pub(super) fn retry_finish(&self) -> Result<WaitingCall> {
        self.owner
            .send_read_call(self.number, false, |call| ClientFrame::Finish {
                call,
                read: self.number,
            })
    }

    pub(super) fn stage(&self, len: u64) -> Option<RegionSpan> {
        self.owner.span(len)
    }

    pub(super) async fn land(&self, fetch: u32, bytes: Bytes) {
        self.owner
            .tell_backpressured(ClientFrame::Land {
                read: self.number,
                fetch,
                bytes,
            })
            .await;
    }

    pub(super) async fn land_staged(&self, fetch: u32, staged: SpanName) {
        self.owner
            .tell_backpressured(ClientFrame::LandStaged {
                read: self.number,
                fetch,
                staged,
            })
            .await;
    }

    pub(super) async fn commit(&self, fetch: u32) -> Result<OwnerFrame> {
        self.owner
            .call(|call| ClientFrame::Commit {
                call,
                read: self.number,
                fetch,
            })
            .await
    }

    /// The owner acknowledges retirement before the caller can retry this read. An owner
    /// that leaves first can keep the blocks it settled, so its successor retires `path`.
    pub(super) async fn abort_oversized(&self, path: &[u8]) {
        struct PendingAbort<'a> {
            owner: &'a OwnerConnection,
            path: Option<&'a [u8]>,
        }

        impl Drop for PendingAbort<'_> {
            fn drop(&mut self) {
                if let Some(path) = self.path {
                    self.owner.retire_unacknowledged(path);
                }
            }
        }

        let mut pending = PendingAbort {
            owner: &self.owner,
            path: Some(path),
        };
        let reply = self
            .owner
            .call(|call| ClientFrame::Oversized {
                call,
                read: self.number,
            })
            .await;
        if matches!(reply, Ok(OwnerFrame::Failed { .. })) {
            pending.path = None;
        }
    }

    pub(super) fn abandon(&self, fetch: u32) {
        self.owner.tell(ClientFrame::Abandon {
            read: self.number,
            fetch,
        });
    }

    pub(super) fn finish_fetch(&self, staged: Option<RegionSpan>) {
        if let Some(span) = staged {
            self.staged
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .push(std::sync::Arc::new(span));
        }
    }
}

impl Drop for ReadNumber {
    fn drop(&mut self) {
        // Kept before the read ends: the owner's end comes after.
        let mut spans = std::mem::take(
            self.staged
                .get_mut()
                .unwrap_or_else(PoisonError::into_inner),
        );
        spans.extend(self.output.take());
        self.owner.keep_until_ended(self.number, spans);
        self.owner.tell(ClientFrame::EndRead { read: self.number });
        // Release the client-side read slot only after `EndRead` is queued on the ordered socket
        // ahead of any subsequent `StartRead`.
        self.owner.release_read(self.number);
    }
}
