use std::sync::PoisonError;

use bytes::Bytes;

use super::OwnerConnection;
use super::connection::WaitingCall;
use crate::cache::FileVersionId;
use crate::cache::cache_stores::FileVersionKey;
use crate::cache::cache_stores::shared::protocol::{ClientFrame, OwnerFrame, RegionSpan, SpanName};
use crate::cache::policy::{ReadPlan, ReadPolicy};
use crate::io::error::Result;
use crate::io::sync::Mutex;

/// Shared by the read and its fetches, the last to drop ends the read: no frame of the read's
/// may go after its end.
pub(super) struct ReadNumber {
    /// Outlives the store's handle, which is replaced once its owner goes.
    owner: std::sync::Arc<OwnerConnection>,
    number: u64,
    output: Mutex<Option<std::sync::Arc<RegionSpan>>>,
    staged: Mutex<Vec<std::sync::Arc<RegionSpan>>>,
}

impl ReadNumber {
    pub(super) fn try_take(owner: std::sync::Arc<OwnerConnection>) -> Option<Self> {
        let number = owner.try_take_read_number()?;
        Some(Self {
            number,
            owner,
            output: Mutex::default(),
            staged: Mutex::default(),
        })
    }

    pub(super) fn lend_output(&self, output: Option<RegionSpan>) -> Option<SpanName> {
        let name = output.as_ref().map(RegionSpan::name);
        *self.output.lock().unwrap_or_else(PoisonError::into_inner) =
            output.map(std::sync::Arc::new);
        name
    }

    pub(super) fn clone_output(&self) -> Option<std::sync::Arc<RegionSpan>> {
        self.output
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .as_ref()
            .map(std::sync::Arc::clone)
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
            .send_call(|call| ClientFrame::TakeGets { call, read, plan })?
            .for_read(read, reads)
            .await
    }

    pub(super) fn retry_finish(&self) -> Result<WaitingCall> {
        self.owner.send_deferred_call(|call| ClientFrame::Finish {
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

    pub(super) fn abandon(&self, fetch: u32) {
        self.owner.tell(&[ClientFrame::Abandon {
            read: self.number,
            fetch,
        }]);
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
        let output = self
            .output
            .get_mut()
            .unwrap_or_else(PoisonError::into_inner)
            .take();
        let mut spans = std::mem::take(
            self.staged
                .get_mut()
                .unwrap_or_else(PoisonError::into_inner),
        );
        spans.extend(output);
        self.owner.keep_until_ended(self.number, spans);
        self.owner
            .tell(&[ClientFrame::EndRead { read: self.number }]);
        // Release the client-side read slot only after `EndRead` is queued on the ordered socket
        // ahead of any subsequent `StartRead`.
        self.owner.release_read(self.number);
    }
}
