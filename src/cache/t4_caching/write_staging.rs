use std::sync::PoisonError;
#[cfg(any(test, feature = "__fuzz", feature = "simulation"))]
use std::time::Duration;
#[cfg(any(test, feature = "__fuzz", feature = "simulation"))]
use std::time::Instant;

use bytes::Bytes;
use object_store::PutPayload;

use super::remote::PayloadPieces;
use crate::cache::storage::PathTable;
use crate::io::sync::Arc;
use crate::io::sync::Mutex;
use crate::io::sync::MutexGuard;
#[cfg(any(test, feature = "__fuzz", feature = "simulation"))]
use crate::io::sync::thread;
#[cfg(test)]
use crate::io::test_schedule::TestSchedule;

/// Shared aggregate staging budget for in-flight `T4Caching` writes (`put_opts` and
/// `put_multipart_opts`) across a [`T4Caching`](super::T4Caching) instance and all its clones.
///
/// Enforces both an exact payload byte cap and an aggregate piece-count cap so pathological
/// callers submitting huge numbers of empty parts cannot grow staged `Vec<Bytes>` buffers
/// unboundedly.
#[derive(Clone, Debug)]
pub(super) struct WriteStagingBudget {
    inner: Option<Arc<BudgetInner>>,
}

impl WriteStagingBudget {
    /// Aggregate limit on live staged pieces across all in-flight writes on one `T4Caching`
    /// instance and its clones.
    pub(super) const MAX_STAGED_PIECES: usize = 16_384;

    pub(super) fn new(max_bytes: u64) -> Self {
        let inner = (max_bytes > 0).then(|| {
            Arc::new(BudgetInner {
                max_bytes,
                used: Mutex::new(BudgetUsage::default()),
            })
        });
        Self { inner }
    }

    /// Reserves exact payload bytes and piece count for a single-shot `put_opts` payload,
    /// cloning only the cheap `Bytes` handles.
    pub(super) fn stage_payload(&self, path: &[u8], payload: &PutPayload) -> Option<StagedWrite> {
        let inner = self.inner.as_ref()?;
        PathTable::cacheable(path, Some(""), 0).ok()?;
        let mut staged = StagedWrite::empty(Arc::clone(inner));
        staged.stage_part(payload).then_some(staged)
    }

    /// Starts an empty incremental staging buffer for a multipart upload if write-through is
    /// enabled.
    pub(super) fn start_multipart(&self) -> Option<Arc<MultipartStaging>> {
        let inner = self.inner.as_ref()?;
        Some(Arc::new(MultipartStaging::new(StagedWrite::empty(
            Arc::clone(inner),
        ))))
    }

    #[cfg(any(test, feature = "__fuzz", feature = "simulation"))]
    pub(super) fn usage(&self) -> (u64, usize) {
        self.inner.as_ref().map_or((0, 0), |inner| {
            let used = inner.used();
            (used.bytes, used.pieces)
        })
    }

    #[cfg(any(test, feature = "__fuzz", feature = "simulation"))]
    pub(super) fn wait_until_at_rest(&self, timeout: Duration) -> Result<(), String> {
        let start = Instant::now();
        loop {
            let (bytes, pieces) = self.usage();
            if (bytes, pieces) == (0, 0) {
                return Ok(());
            }
            if start.elapsed() >= timeout {
                return Err(format!(
                    "The write budget still reserves {bytes} bytes and {pieces} pieces."
                ));
            }
            thread::yield_now();
        }
    }

    /// Counts at least one piece per staged call/payload so empty `put_part(PutPayload::new())`
    /// floods consume the piece cap even though empty `Bytes` are not pushed into `pieces`.
    fn piece_count(payload: &PutPayload) -> usize {
        payload.as_ref().len().max(1)
    }
}

#[derive(Debug)]
struct BudgetInner {
    max_bytes: u64,
    used: Mutex<BudgetUsage>,
}

#[derive(Debug, Default)]
struct BudgetUsage {
    bytes: u64,
    pieces: usize,
}

impl BudgetInner {
    fn release(&self, bytes: u64, pieces: usize) {
        let mut used = self.used();
        debug_assert!(used.bytes >= bytes, "staged byte release underflow");
        debug_assert!(used.pieces >= pieces, "staged piece release underflow");
        used.bytes -= bytes;
        used.pieces -= pieces;
    }

    fn used(&self) -> MutexGuard<'_, BudgetUsage> {
        self.used.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// RAII reservation guard returning reserved payload bytes and piece counts on drop.
#[derive(Debug)]
struct BudgetReservation {
    budget: Arc<BudgetInner>,
    bytes: u64,
    pieces: usize,
}

impl BudgetReservation {
    fn empty(budget: Arc<BudgetInner>) -> Self {
        Self {
            budget,
            bytes: 0,
            pieces: 0,
        }
    }

    fn bytes(&self) -> u64 {
        self.bytes
    }

    fn try_extend(&mut self, bytes: usize, pieces: usize) -> bool {
        let bytes = bytes as u64;
        let mut used = self.budget.used();
        let (Some(next_bytes), Some(next_pieces)) = (
            used.bytes.checked_add(bytes),
            used.pieces.checked_add(pieces),
        ) else {
            return false;
        };
        if next_bytes > self.budget.max_bytes || next_pieces > WriteStagingBudget::MAX_STAGED_PIECES
        {
            return false;
        }
        used.bytes = next_bytes;
        used.pieces = next_pieces;
        self.bytes += bytes;
        self.pieces += pieces;
        true
    }
}

impl Drop for BudgetReservation {
    fn drop(&mut self) {
        if self.bytes > 0 || self.pieces > 0 {
            self.budget.release(self.bytes, self.pieces);
        }
    }
}

/// Staged payload handles held in `put_part` / `PutPayload` order alongside their RAII budget
/// reservation. Dropping `StagedWrite` immediately returns its bytes and piece count to the
/// shared [`WriteStagingBudget`].
#[derive(Debug)]
pub(super) struct StagedWrite {
    pieces: PayloadPieces,
    reservation: BudgetReservation,
}

impl StagedWrite {
    fn empty(budget: Arc<BudgetInner>) -> Self {
        Self {
            pieces: PayloadPieces::Empty,
            reservation: BudgetReservation::empty(budget),
        }
    }

    pub(super) fn total_bytes(&self) -> u64 {
        self.reservation.bytes()
    }

    pub(super) fn pieces(&self) -> &[Bytes] {
        self.pieces.as_slice()
    }

    fn stage_part(&mut self, payload: &PutPayload) -> bool {
        let bytes = payload.content_length();
        let Some(next_total) = self.reservation.bytes().checked_add(bytes as u64) else {
            return false;
        };
        if PathTable::cacheable(b"", Some(""), next_total).is_err() {
            return false;
        }
        if !self
            .reservation
            .try_extend(bytes, WriteStagingBudget::piece_count(payload))
        {
            return false;
        }
        let mut chunks = payload.iter().filter(|chunk| !chunk.is_empty());
        while let Some(chunk) = chunks.next() {
            self.pieces
                .push(chunk.clone(), chunks.size_hint().1.unwrap_or(0));
        }
        true
    }
}

/// Shared staging state for one in-flight multipart upload and all of its [`PartTracker`] guards.
///
/// `staged: None` encodes that admission is no longer possible for this upload; every poison path
/// takes `staged` and drops it outside the lock.
#[derive(Debug)]
pub(super) struct MultipartStaging {
    state: Mutex<MultipartStagingState>,
}

#[derive(Debug)]
struct MultipartStagingState {
    staged: Option<StagedWrite>,
    pending_parts: usize,
}

impl MultipartStaging {
    fn new(staged: StagedWrite) -> Self {
        Self {
            state: Mutex::new(MultipartStagingState {
                staged: Some(staged),
                pending_parts: 0,
            }),
        }
    }

    /// Synchronously appends `payload` in `put_part` call order and returns a [`PartTracker`]
    /// drop guard for the corresponding `UploadPart` future. If staging was already poisoned or
    /// the budget/piece cap is exceeded, clears `staged` and immediately releases any previously
    /// staged bytes outside the lock.
    pub(super) fn stage_part(self: &Arc<Self>, payload: &PutPayload) -> Option<PartTracker> {
        let mut state = self.state();
        let staged = state.staged.as_mut()?;
        if !staged.stage_part(payload) {
            let dropped = state.staged.take();
            drop(state);
            drop(dropped);
            return None;
        }
        state.pending_parts += 1;
        Some(PartTracker {
            staging: Arc::clone(self),
            succeeded: false,
        })
    }

    /// Poisons staging for this upload and immediately drops any staged bytes outside the lock.
    pub(super) fn poison(&self) {
        let dropped = {
            let mut state = self.state();
            state.staged.take()
        };
        drop(dropped);
    }

    /// Takes the staged bytes for admission in `complete()` iff no part is still pending and
    /// staging was never poisoned. Otherwise drops any remaining staged bytes outside the lock.
    pub(super) fn take_for_complete(&self) -> Option<StagedWrite> {
        let (pending_parts, staged) = {
            let mut state = self.state();
            (state.pending_parts, state.staged.take())
        };
        if pending_parts == 0 {
            staged
        } else {
            drop(staged);
            None
        }
    }

    fn record_part_succeeded(&self) {
        let mut state = self.state();
        debug_assert!(state.pending_parts > 0, "pending_parts underflow");
        state.pending_parts -= 1;
    }

    fn state(&self) -> MutexGuard<'_, MultipartStagingState> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// Drop guard attached to a single `UploadPart` future. Unless [`Self::mark_succeeded`] is called
/// when the inner future resolves to `Ok(())`, dropping this guard immediately poisons multipart
/// staging and releases all staged bytes back to the shared budget.
pub(super) struct PartTracker {
    staging: Arc<MultipartStaging>,
    succeeded: bool,
}

impl PartTracker {
    pub(super) fn mark_succeeded(mut self) {
        self.succeeded = true;
        self.staging.record_part_succeeded();
    }
}

impl Drop for PartTracker {
    fn drop(&mut self) {
        if !self.succeeded {
            self.staging.poison();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn an_empty_part_holds_a_piece_until_cancellation() {
        TestSchedule::once(|| {
            let budget = WriteStagingBudget::new(1);
            let upload = budget.start_multipart().unwrap();
            let part = upload.stage_part(&PutPayload::new()).unwrap();
            assert_eq!(budget.usage(), (0, 1));
            assert!(budget.wait_until_at_rest(Duration::ZERO).is_err());
            drop(part);
            budget.wait_until_at_rest(Duration::ZERO).unwrap();
        });
    }
}
