use std::sync::PoisonError;

use bytes::Bytes;
use object_store::PutPayload;

use crate::cache::storage::PathTable;
use crate::io::sync::{Arc, Mutex, MutexGuard};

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
                max_pieces: Self::MAX_STAGED_PIECES,
                used: Mutex::new(BudgetUsage::default()),
            })
        });
        Self { inner }
    }

    /// Reserves exact payload bytes and piece count for a single-shot `put_opts` payload,
    /// cloning only the cheap `Bytes` handles.
    pub(super) fn stage_payload(&self, path: &[u8], payload: &PutPayload) -> Option<StagedWrite> {
        let inner = self.inner.as_ref()?;
        if path.len() > PathTable::MAX_PATH_LEN {
            return None;
        }
        let bytes = payload.content_length() as u64;
        PathTable::cacheable(path, Some(""), bytes).ok()?;
        let piece_count = Self::piece_count(payload);
        let reservation = inner.try_reserve(bytes, piece_count)?;
        let pieces = payload
            .iter()
            .filter(|chunk| !chunk.is_empty())
            .cloned()
            .collect();
        Some(StagedWrite {
            pieces,
            total_bytes: bytes,
            reservation,
        })
    }

    /// Starts an empty incremental staging buffer for a multipart upload if write-through is
    /// enabled.
    pub(super) fn start_multipart(&self) -> Option<Arc<MultipartStaging>> {
        let inner = self.inner.as_ref()?;
        let staged = StagedWrite {
            pieces: Vec::new(),
            total_bytes: 0,
            reservation: BudgetReservation::empty(Arc::clone(inner)),
        };
        Some(Arc::new(MultipartStaging::new(staged)))
    }

    #[cfg(all(unix, test))]
    pub(super) fn used_bytes(&self) -> u64 {
        self.inner.as_ref().map_or(0, |inner| inner.used().bytes)
    }

    #[cfg(all(unix, test))]
    pub(super) fn used_pieces(&self) -> usize {
        self.inner.as_ref().map_or(0, |inner| inner.used().pieces)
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
    max_pieces: usize,
    used: Mutex<BudgetUsage>,
}

#[derive(Debug, Default)]
struct BudgetUsage {
    bytes: u64,
    pieces: usize,
}

impl BudgetInner {
    fn try_reserve(self: &Arc<Self>, bytes: u64, pieces: usize) -> Option<BudgetReservation> {
        let mut used = self.used();
        let next_bytes = used.bytes.checked_add(bytes)?;
        let next_pieces = used.pieces.checked_add(pieces)?;
        if next_bytes > self.max_bytes || next_pieces > self.max_pieces {
            return None;
        }
        used.bytes = next_bytes;
        used.pieces = next_pieces;
        Some(BudgetReservation {
            budget: Arc::clone(self),
            bytes,
            pieces,
        })
    }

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

    fn absorb(&mut self, mut other: Self) {
        debug_assert!(Arc::ptr_eq(&self.budget, &other.budget));
        self.bytes += other.bytes;
        self.pieces += other.pieces;
        other.bytes = 0;
        other.pieces = 0;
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
    pieces: Vec<Bytes>,
    total_bytes: u64,
    reservation: BudgetReservation,
}

impl StagedWrite {
    pub(super) fn total_bytes(&self) -> u64 {
        self.total_bytes
    }

    pub(super) fn pieces(&self) -> &[Bytes] {
        &self.pieces
    }

    fn stage_part(&mut self, payload: &PutPayload) -> bool {
        let bytes = payload.content_length() as u64;
        let Some(next_total) = self.total_bytes.checked_add(bytes) else {
            return false;
        };
        if PathTable::cacheable(b"", Some(""), next_total).is_err() {
            return false;
        }
        let piece_count = WriteStagingBudget::piece_count(payload);
        let Some(added) = self.reservation.budget.try_reserve(bytes, piece_count) else {
            return false;
        };
        self.reservation.absorb(added);
        self.pieces
            .extend(payload.iter().filter(|chunk| !chunk.is_empty()).cloned());
        self.total_bytes = next_total;
        true
    }
}

/// Shared staging state for one in-flight multipart upload and all of its [`PartTracker`] guards.
#[derive(Debug)]
pub(super) struct MultipartStaging {
    state: Mutex<MultipartStagingState>,
}

#[derive(Debug)]
struct MultipartStagingState {
    staged: Option<StagedWrite>,
    poisoned: bool,
    parts_issued: usize,
    parts_succeeded: usize,
}

impl MultipartStagingState {
    fn poison_and_take(&mut self) -> Option<StagedWrite> {
        self.poisoned = true;
        self.staged.take()
    }
}

impl MultipartStaging {
    fn new(staged: StagedWrite) -> Self {
        Self {
            state: Mutex::new(MultipartStagingState {
                staged: Some(staged),
                poisoned: false,
                parts_issued: 0,
                parts_succeeded: 0,
            }),
        }
    }

    /// Synchronously appends `payload` in `put_part` call order and returns a [`PartTracker`]
    /// drop guard for the corresponding `UploadPart` future. If staging is already poisoned or
    /// the budget/piece cap is exceeded, poisons this upload and immediately releases any
    /// previously staged bytes.
    pub(super) fn stage_part(self: &Arc<Self>, payload: &PutPayload) -> Option<PartTracker> {
        let mut state = self.state();
        if state.poisoned {
            return None;
        }
        let Some(next_issued) = state.parts_issued.checked_add(1) else {
            let dropped = state.poison_and_take();
            drop(state);
            drop(dropped);
            return None;
        };
        let staged = state
            .staged
            .as_mut()
            .expect("unpoisoned multipart staging holds staged bytes");
        if !staged.stage_part(payload) {
            let dropped = state.poison_and_take();
            drop(state);
            drop(dropped);
            return None;
        }
        state.parts_issued = next_issued;
        Some(PartTracker {
            staging: Arc::clone(self),
            succeeded: false,
        })
    }

    /// Poisons staging for this upload and immediately drops any staged bytes outside the lock.
    pub(super) fn poison(&self) {
        let dropped = {
            let mut state = self.state();
            state.poison_and_take()
        };
        drop(dropped);
    }

    /// Takes the staged bytes for admission in `complete()` only if staging was never poisoned
    /// and every issued `UploadPart` resolved to `Ok(())`. Otherwise poisons and releases any
    /// remaining staged bytes immediately.
    pub(super) fn take_for_complete(&self) -> Option<StagedWrite> {
        let mut state = self.state();
        if !state.poisoned && state.parts_succeeded == state.parts_issued {
            state.poisoned = true;
            state.staged.take()
        } else {
            let dropped = state.poison_and_take();
            drop(state);
            drop(dropped);
            None
        }
    }

    fn record_part_succeeded(&self) {
        let mut state = self.state();
        if !state.poisoned {
            state.parts_succeeded += 1;
        }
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
    pub(super) fn mark_succeeded(&mut self) {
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
