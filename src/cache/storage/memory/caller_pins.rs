#[cfg(verus_only)]
use vstd::prelude::*;

use crate::cache::{BlockKey, ChunkId};
use crate::io::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering};

#[cfg_attr(verus_only, verus_verify)]
const STRIPE_ENABLED: u32 = 1 << 31;
#[cfg_attr(verus_only, verus_verify)]
const STRIPE_DRAINING: u32 = 1 << 30;
#[cfg_attr(verus_only, verus_verify)]
const STRIPE_COUNT_MASK: u32 = 0x3fff_ffff;

#[cfg_attr(verus_only, verus_verify)]
struct StripeWord;

#[cfg_attr(verus_only, verus_verify)]
impl StripeWord {
    #[cfg(verus_only)]
    verus_impl! {
        spec fn count(w: u32) -> u32 { w & STRIPE_COUNT_MASK }
        spec fn enabled(w: u32) -> bool { w & STRIPE_ENABLED != 0 }

        // Each active stripe owes one token to pending_drains.
        spec fn owes_drain(w: u32) -> bool { w & STRIPE_DRAINING != 0 }

        spec fn valid(w: u32) -> bool {
            Self::owes_drain(w) ==> !Self::enabled(w) && Self::count(w) > 0
        }

        // Promotion preserves speculative holds from the previous generation.
        proof fn enable(w: u32, adopted: bool)
            by (bit_vector)
            requires
                !Self::enabled(w), !Self::owes_drain(w),
                adopted ==> Self::count(w) < STRIPE_COUNT_MASK,
            ensures ({
                let n = add(w, if adopted { STRIPE_ENABLED | 1 } else { STRIPE_ENABLED });
                Self::valid(n) && Self::enabled(n)
                    && Self::count(n) == add(Self::count(w), if adopted { 1u32 } else { 0u32 })
            }),
        {}

        // The relaxed probe can be stale. Model the fetch_add even on a disabled word.
        proof fn acquire_fast(w: u32)
            by (bit_vector)
            requires Self::valid(w), Self::count(w) < STRIPE_COUNT_MASK,
            ensures ({
                let n = add(w, 1u32);
                Self::valid(n) && Self::count(n) == add(Self::count(w), 1u32)
                    && Self::enabled(n) == Self::enabled(w)
                    && Self::owes_drain(n) == Self::owes_drain(w)
            }),
        {}

        // Inductive step for any interleaving of speculative increments and releases.
        // Only the winner consumes the token. Neither operation can recreate it.
        proof fn release_step(w: u32)
            by (bit_vector)
            requires Self::valid(w), Self::count(w) > 0,
            ensures ({
                let won = w == (STRIPE_DRAINING | 1);
                let n = if won { 0u32 } else { sub(w, 1u32) };
                &&& w > 0
                &&& Self::valid(n)
                &&& Self::count(n) == sub(Self::count(w), 1u32)
                &&& Self::enabled(n) == Self::enabled(w)
                &&& Self::owes_drain(n) == (Self::owes_drain(w) && !won)
                &&& won ==> Self::owes_drain(w) && n == 0
            }),
        {}
    }

    #[inline]
    #[cfg_attr(verus_only, verus_spec(n =>
        requires Self::valid(w), Self::count(w) > 0,
        ensures
            Self::valid(n), Self::count(n) == sub(Self::count(w), 1u32),
            Self::enabled(n) == Self::enabled(w),
            Self::owes_drain(n) == (Self::owes_drain(w) && w != (STRIPE_DRAINING | 1)),
            w == (STRIPE_DRAINING | 1) ==> Self::owes_drain(w) && n == 0,
    ))]
    fn release(w: u32) -> u32 {
        #[cfg(verus_only)]
        proof! { Self::release_step(w); }
        if w == (STRIPE_DRAINING | 1) { 0 } else { w - 1 }
    }

    #[cfg_attr(verus_only, verus_spec(n =>
        requires Self::valid(w), Self::enabled(w),
        ensures
            Self::valid(n), !Self::enabled(n), Self::count(n) == Self::count(w),
            Self::owes_drain(n) == (Self::count(w) > 0),
    ))]
    fn begin_drain_stripe(w: u32) -> u32 {
        let count = w & STRIPE_COUNT_MASK;
        let next = if count == 0 {
            0
        } else {
            STRIPE_DRAINING | count
        };
        #[cfg(verus_only)]
        proof! {
            assert(!Self::enabled(next) && Self::count(next) == count
                && Self::owes_drain(next) == (count > 0)) by (bit_vector)
                requires count == (w & STRIPE_COUNT_MASK),
                    next == (if count == 0 { 0u32 } else { STRIPE_DRAINING | count });
        }
        next
    }
}

#[cfg_attr(verus_only, verus_verify)]
const UNSTRIPED_OWNER: u32 = 1 << 0;
#[cfg_attr(verus_only, verus_verify)]
const STRIPED_OWNER: u32 = 1 << 1;

#[cfg_attr(verus_only, verus_verify)]
struct TokenOwners;

#[cfg_attr(verus_only, verus_verify)]
impl TokenOwners {
    #[cfg(verus_only)]
    verus_impl! {
        spec fn valid(w: u32) -> bool {
            (w & !(UNSTRIPED_OWNER | STRIPED_OWNER)) == 0
        }

        spec fn holds_token(w: u32) -> bool {
            w != 0
        }
    }

    #[inline]
    #[cfg_attr(verus_only, verus_spec(freed =>
        requires Self::valid(prev), (prev & owner) != 0,
            owner == UNSTRIPED_OWNER || owner == STRIPED_OWNER,
        ensures
            Self::valid(prev & !owner),
            ((prev & !owner) & owner) == 0,
            freed == (prev == owner),
            freed <==> !Self::holds_token(prev & !owner),
    ))]
    fn releases_last(prev: u32, owner: u32) -> bool {
        let freed = prev == owner;
        #[cfg(verus_only)]
        proof! {
            assert(Self::valid(prev & !owner) && ((prev & !owner) & owner) == 0
                && (freed <==> (prev & !owner) == 0)) by (bit_vector)
                requires
                    (prev & !(UNSTRIPED_OWNER | STRIPED_OWNER)) == 0,
                    (prev & owner) != 0,
                    owner == UNSTRIPED_OWNER || owner == STRIPED_OWNER,
                    freed == (prev == owner);
        }
        freed
    }
}

/// One 128-byte cache line of 32 per-chunk atomic hold words within a reader stripe.
#[repr(align(128))]
struct StripeWordBlock([AtomicU32; Self::WORDS]);

impl StripeWordBlock {
    #[cfg(all(loom, test))]
    const WORDS: usize = 2;
    #[cfg(not(all(loom, test)))]
    const WORDS: usize = 32;

    fn new() -> Self {
        Self(std::array::from_fn(|_| AtomicU32::new(0)))
    }
}

/// Cache-line-isolated reader stripe (`128 B` covers both 64-byte lines with x86-64
/// spatial-prefetcher pairs and 128-byte Apple Silicon / ARM coherence granules).
///
/// Each word in `chunks` tracks one chunk's holds on this stripe alone:
/// - `STRIPE_ENABLED` (`1 << 31`): fast striped reads may acquire on this stripe with a single
///   stripe-local `fetch_add(1, Acquire)`.
/// - `STRIPE_DRAINING` (`1 << 30`): a drainer cleared `STRIPE_ENABLED` while readers were active
///   on this stripe; the last reader (`STRIPE_DRAINING | 1 -> 0`) decrements `pending_drains`.
/// - Low 30 bits (`STRIPE_COUNT_MASK`): active holds on this stripe.
#[repr(align(128))]
struct ReaderStripe {
    chunks: Box<[StripeWordBlock]>,
}

impl ReaderStripe {
    fn new(chunk_count: u32) -> Self {
        let blocks = (chunk_count as usize).div_ceil(StripeWordBlock::WORDS);
        Self {
            chunks: (0..blocks).map(|_| StripeWordBlock::new()).collect(),
        }
    }

    #[inline]
    fn word(&self, chunk: ChunkId) -> &AtomicU32 {
        let idx = chunk.index() as usize;
        &self.chunks[idx / StripeWordBlock::WORDS].0[idx % StripeWordBlock::WORDS]
    }
}

/// Lifecycle state for a chunk's shared `ChunkTable` hold and `CallerPins` budget slot.
#[repr(align(128))]
struct ChunkCtrl {
    phase: AtomicU32,
    pending_drains: AtomicU32,
    enabled_mask: AtomicU32,
    token_owners: AtomicU32,
    warmed: AtomicBool,
    cached_block: AtomicU64,
}

impl ChunkCtrl {
    const UNSTRIPED: u32 = 0;
    const ENABLING: u32 = 1;
    const STRIPED: u32 = 2;
    const DRAINING: u32 = 3;

    fn new() -> Self {
        Self {
            phase: AtomicU32::new(Self::UNSTRIPED),
            pending_drains: AtomicU32::new(0),
            enabled_mask: AtomicU32::new(0),
            token_owners: AtomicU32::new(0),
            warmed: AtomicBool::new(false),
            cached_block: AtomicU64::new(0),
        }
    }
}

pub(super) enum PromoteOutcome {
    /// Caller's `ChunkPin` and one `Arc<PoolInner>` share were adopted for a single unstriped
    /// zero-copy slice (`CallerPins::UNSTRIPED_SLICE`); `ChunkCtrl` stays `UNSTRIPED` so one-shot
    /// reads pay no stripe enable or eviction drain.
    AdoptedUnstriped,
    /// Caller's `ChunkPin` was adopted as the shared `ChunkTable` hold (`std::mem::forget(pin)`),
    /// and `(stripe, chunk)` now holds 1 striped reader reference.
    AdoptedAndStriped { stripe: u8 },
    /// Chunk was already striped; `(stripe, chunk)` holds 1 striped reader reference and caller
    /// should drop its temporary `ChunkPin` normally.
    JoinedExisting { stripe: u8 },
    /// Distinct caller-pin budget is exhausted or chunk is concurrently draining for eviction.
    Exhausted,
}

/// Bounds how many distinct memory chunks callers may keep pinned via zero-copy `Bytes` at once
/// (reserving at least one chunk and an eighth of larger pools for eviction), while serving
/// steady-state reads through per-thread cache-line-isolated stripes with zero shared writes.
pub(super) struct CallerPins {
    stripes: Box<[ReaderStripe]>,
    ctrls: Box<[ChunkCtrl]>,
    free_tokens: AtomicU32,
    reclaim_cursor: AtomicU32,
    reclaim_stride: u32,
    limit: u32,
}

impl CallerPins {
    #[cfg(all(loom, test))]
    pub(super) const STRIPE_COUNT: usize = 2;
    #[cfg(not(all(loom, test)))]
    pub(super) const STRIPE_COUNT: usize = 32;
    pub(super) const UNSTRIPED_SLICE: u8 = u8::MAX;

    pub(super) fn new(chunk_count: u32) -> Self {
        let reserved = (chunk_count / 8).max(1);
        let limit = chunk_count.saturating_sub(reserved);
        Self {
            stripes: (0..Self::STRIPE_COUNT)
                .map(|_| ReaderStripe::new(chunk_count))
                .collect(),
            ctrls: (0..chunk_count).map(|_| ChunkCtrl::new()).collect(),
            free_tokens: AtomicU32::new(limit),
            reclaim_cursor: AtomicU32::new(0),
            reclaim_stride: Self::reclaim_stride(chunk_count),
            limit,
        }
    }

    // Start near the golden ratio conjugate to spread each window across the pool.
    // A coprime step visits every chunk before it repeats.
    fn reclaim_stride(count: u32) -> u32 {
        let mut stride = ((u64::from(count) * 0x9e37_79b9) >> 32).max(1) as u32;
        loop {
            let (mut a, mut b) = (count, stride);
            while b != 0 {
                (a, b) = (b, a % b);
            }
            if a == 1 {
                return stride;
            }
            stride += 1;
        }
    }

    #[cfg(all(loom, test))]
    pub(super) fn current_stripe() -> usize {
        0
    }

    #[cfg(not(all(loom, test)))]
    #[inline]
    pub(super) fn current_stripe() -> usize {
        let anchor = 0u8;
        let sp = (&raw const anchor) as usize;
        let mixed = (sp >> 21)
            .wrapping_add((sp >> 14) << 1)
            .wrapping_add((sp >> 12) << 1);
        mixed & (Self::STRIPE_COUNT - 1)
    }

    /// Resets per-generation warming hints when `ChunkTable::allocate` hands out a fresh lease.
    #[inline]
    pub(super) fn on_allocate(&self, chunk: ChunkId) {
        self.ctrls[chunk.index() as usize]
            .warmed
            .store(false, Ordering::Relaxed);
    }

    /// Releases the budget-token ownership bit of an `AdoptedUnstriped` slice after its
    /// `ChunkTable` hold has been released.
    ///
    /// # Safety
    ///
    /// `this` must point to a live `CallerPins` whose `chunk` currently has `UNSTRIPED_OWNER` set
    /// on `token_owners`.
    #[inline]
    pub(super) unsafe fn release_unstriped_raw(this: *const Self, chunk: ChunkId) {
        let ctrl: *const ChunkCtrl = unsafe { &raw const (*this).ctrls[chunk.index() as usize] };
        let prev = unsafe { &(*ctrl).token_owners }.fetch_and(!UNSTRIPED_OWNER, Ordering::AcqRel);
        debug_assert_ne!(prev & UNSTRIPED_OWNER, 0);
        if TokenOwners::releases_last(prev, UNSTRIPED_OWNER) {
            unsafe { &(*this).free_tokens }.fetch_add(1, Ordering::Release);
        }
    }

    /// Clears `STRIPED_OWNER` and resets `phase` back to `UNSTRIPED` once a chunk's enabled
    /// stripes have finished draining, returning `true` when no concurrent `UNSTRIPED_OWNER` slice
    /// still shares the chunk's budget token.
    ///
    /// # Safety
    ///
    /// `ctrl` must point to a live `ChunkCtrl` currently in `DRAINING` with `STRIPED_OWNER` set.
    #[inline]
    unsafe fn finish_striped_drain_raw(ctrl: *const ChunkCtrl) -> bool {
        let prev_owners =
            unsafe { &(*ctrl).token_owners }.fetch_and(!STRIPED_OWNER, Ordering::AcqRel);
        debug_assert_ne!(prev_owners & STRIPED_OWNER, 0);
        unsafe { &(*ctrl).phase }.store(ChunkCtrl::UNSTRIPED, Ordering::Release);
        TokenOwners::releases_last(prev_owners, STRIPED_OWNER)
    }

    /// Fast path for `MemoryPool::read`: acquires a stripe-local hold on `chunk` for `block` with
    /// zero shared cache-line writes when `chunk` is already in `STRIPED` mode.
    #[cfg(test)]
    #[inline]
    pub(super) fn try_acquire_striped(
        &self,
        chunk: ChunkId,
        block: BlockKey,
        is_published: impl FnOnce(ChunkId) -> bool,
        on_unpin: impl FnOnce(ChunkId),
    ) -> Option<u8> {
        self.try_acquire_striped_on(Self::current_stripe(), chunk, block, is_published, on_unpin)
    }

    #[inline]
    pub(super) fn try_acquire_striped_on(
        &self,
        stripe_idx: usize,
        chunk: ChunkId,
        block: BlockKey,
        is_published: impl FnOnce(ChunkId) -> bool,
        on_unpin: impl FnOnce(ChunkId),
    ) -> Option<u8> {
        let idx = chunk.index() as usize;
        if idx >= self.ctrls.len() {
            return None;
        }
        let word = self.stripes[stripe_idx].word(chunk);
        let observed = word.load(Ordering::Relaxed);
        if observed & STRIPE_ENABLED == 0 || (observed & STRIPE_COUNT_MASK) == STRIPE_COUNT_MASK {
            return None;
        }
        self.acquire_after_probe(stripe_idx, chunk, block, is_published, on_unpin)
    }

    // The probe is only a hint. Eviction can disable the stripe before the increment.
    #[inline]
    pub(super) fn acquire_after_probe(
        &self,
        stripe_idx: usize,
        chunk: ChunkId,
        block: BlockKey,
        is_published: impl FnOnce(ChunkId) -> bool,
        on_unpin: impl FnOnce(ChunkId),
    ) -> Option<u8> {
        const STRIPE_FAST_ADD_LIMIT: u32 = STRIPE_COUNT_MASK - 65_536;
        let idx = chunk.index() as usize;
        let word = self.stripes[stripe_idx].word(chunk);
        // Acquire pairs with `Release` when enabling `STRIPE_ENABLED`, ordering `cached_block`,
        // the shared `ChunkTable` hold, and the chunk's published bytes before this reader.
        // Near `STRIPE_COUNT_MASK`, switch from single-instruction `fetch_add` to `fetch_update`
        // so saturation returns `None` (copy fallback) without overflowing into `STRIPE_DRAINING`.
        let prev = if (word.load(Ordering::Relaxed) & STRIPE_COUNT_MASK) < STRIPE_FAST_ADD_LIMIT {
            word.fetch_add(1, Ordering::Acquire)
        } else {
            let mut observed = word.load(Ordering::Relaxed);
            loop {
                if (observed & STRIPE_ENABLED == 0)
                    || (observed & STRIPE_COUNT_MASK) == STRIPE_COUNT_MASK
                {
                    return None;
                }
                match word.compare_exchange_weak(
                    observed,
                    observed + 1,
                    Ordering::Acquire,
                    Ordering::Relaxed,
                ) {
                    Ok(prev) => break prev,
                    Err(actual) => observed = actual,
                }
            }
        };
        debug_assert_ne!(prev, STRIPE_DRAINING, "a drain token requires a live hold");
        assert_ne!(
            prev & STRIPE_COUNT_MASK,
            STRIPE_COUNT_MASK,
            "{chunk:?} has too many striped caller pins"
        );
        if prev & STRIPE_ENABLED == 0 {
            self.release_striped(stripe_idx as u8, chunk, on_unpin);
            return None;
        }
        if self.ctrls[idx].cached_block.load(Ordering::Relaxed) != block.packed()
            || !is_published(chunk)
        {
            self.release_striped(stripe_idx as u8, chunk, on_unpin);
            return None;
        }
        Some(stripe_idx as u8)
    }

    /// Releases one stripe hold acquired via [`Self::try_acquire_striped`] or
    /// [`Self::try_promote_or_join`].
    #[inline]
    pub(super) fn release_striped(
        &self,
        stripe: u8,
        chunk: ChunkId,
        on_unpin: impl FnOnce(ChunkId),
    ) {
        // SAFETY: `self` remains valid for the full call while the caller borrows `CallerPins`.
        unsafe { Self::release_striped_raw(self, stripe, chunk, on_unpin) };
    }

    /// `PinnedMemorySlice::drop` uses raw pointers because another thread can free the
    /// pool after a nonfinal decrement. No reference to the pool can span that step.
    ///
    /// # Safety
    ///
    /// `this` must point to a live `CallerPins` with one hold on `(stripe, chunk)`.
    /// On the final drain, the caller or the return value of `on_unpin` must
    /// keep the pool alive through the phase and token updates.
    #[inline]
    pub(super) unsafe fn release_striped_raw<Keepalive>(
        this: *const Self,
        stripe: u8,
        chunk: ChunkId,
        on_unpin: impl FnOnce(ChunkId) -> Keepalive,
    ) {
        // SAFETY: Our active stripe hold keeps `PoolInner` and `CallerPins` alive until the
        // `word.update` CAS below releases that hold.
        let word: *const AtomicU32 = unsafe { (*this).stripes[stripe as usize].word(chunk) };
        // Clear the drain bit in the same CAS as the last decrement. A speculative
        // reader must never see a zero count with a drain token still available.
        let prev =
            unsafe { &*word }.update(Ordering::AcqRel, Ordering::Relaxed, StripeWord::release);
        debug_assert_ne!(prev & STRIPE_COUNT_MASK, 0);
        if prev == (STRIPE_DRAINING | 1) {
            // SAFETY: Winning `STRIPE_DRAINING | 1 -> 0` transfers one `pending_drains` token to
            // this caller, keeping `PoolInner` alive until `pending_drains.fetch_sub` below.
            unsafe { Self::complete_stripe_drain_raw(this, chunk, on_unpin) };
        }
    }

    #[cold]
    unsafe fn complete_stripe_drain_raw<Keepalive>(
        this: *const Self,
        chunk: ChunkId,
        on_unpin: impl FnOnce(ChunkId) -> Keepalive,
    ) {
        // SAFETY: Our drain token in `pending_drains` keeps `CallerPins` and `ctrls` alive until
        // the `fetch_sub` below; form only raw pointers so no reference protector outlives a
        // non-last `fetch_sub`.
        let ctrl: *const ChunkCtrl = unsafe { &raw const (*this).ctrls[chunk.index() as usize] };
        let pending_drains: *const AtomicU32 = unsafe { &raw const (*ctrl).pending_drains };
        if unsafe { &*pending_drains }.fetch_sub(1, Ordering::AcqRel) == 1 {
            // SAFETY: The final drain token owns the pool share through the token updates.
            let _keepalive = on_unpin(chunk);
            if unsafe { Self::finish_striped_drain_raw(ctrl) } {
                unsafe { &(*this).free_tokens }.fetch_add(1, Ordering::Release);
            }
        }
    }

    /// Promotes `chunk` (currently pinned by caller's `ChunkPin` for `block`) into `STRIPED` mode
    /// or joins it if another thread promoted it concurrently. `on_adopted` runs before stripes go
    /// live when this call wins `UNSTRIPED -> STRIPED`.
    pub(super) fn try_promote_or_join(
        &self,
        chunk: ChunkId,
        block: BlockKey,
        stripe_idx: usize,
        is_published: impl Fn(ChunkId) -> bool,
        on_adopted: impl FnOnce(ChunkId),
        on_unpin: impl Fn(ChunkId),
    ) -> PromoteOutcome {
        if self.limit == 0 {
            return PromoteOutcome::Exhausted;
        }
        let bit = 1u32 << stripe_idx;
        let ctrl = &self.ctrls[chunk.index() as usize];
        loop {
            match ctrl.phase.load(Ordering::Acquire) {
                ChunkCtrl::STRIPED => {
                    if ctrl.enabled_mask.load(Ordering::Acquire) & bit != 0 {
                        if let Some(stripe) = self.try_acquire_striped_on(
                            stripe_idx,
                            chunk,
                            block,
                            |_| true,
                            &on_unpin,
                        ) {
                            return PromoteOutcome::JoinedExisting { stripe };
                        }
                        if ctrl.phase.load(Ordering::Acquire) == ChunkCtrl::DRAINING
                            || ctrl.cached_block.load(Ordering::Acquire) != block.packed()
                            || self.stripes[stripe_idx].word(chunk).load(Ordering::Acquire)
                                & STRIPE_ENABLED
                                != 0
                        {
                            return PromoteOutcome::Exhausted;
                        }
                        continue;
                    }
                    if ctrl
                        .phase
                        .compare_exchange(
                            ChunkCtrl::STRIPED,
                            ChunkCtrl::ENABLING,
                            Ordering::AcqRel,
                            Ordering::Relaxed,
                        )
                        .is_err()
                    {
                        continue;
                    }
                    if ctrl.cached_block.load(Ordering::Relaxed) != block.packed()
                        || !is_published(chunk)
                    {
                        ctrl.phase.store(ChunkCtrl::STRIPED, Ordering::Release);
                        return PromoteOutcome::Exhausted;
                    }
                    let mask = ctrl.enabled_mask.load(Ordering::Relaxed);
                    if mask & bit == 0 {
                        let prev = self.stripes[stripe_idx]
                            .word(chunk)
                            .fetch_add(STRIPE_ENABLED | 1, Ordering::Release);
                        debug_assert_eq!(prev & (STRIPE_ENABLED | STRIPE_DRAINING), 0);
                        ctrl.enabled_mask.store(mask | bit, Ordering::Release);
                        ctrl.phase.store(ChunkCtrl::STRIPED, Ordering::Release);
                        return PromoteOutcome::JoinedExisting {
                            stripe: stripe_idx as u8,
                        };
                    }
                    ctrl.phase.store(ChunkCtrl::STRIPED, Ordering::Release);
                }
                ChunkCtrl::ENABLING => {
                    Self::yield_while_enabling();
                }
                ChunkCtrl::DRAINING => {
                    return PromoteOutcome::Exhausted;
                }
                ChunkCtrl::UNSTRIPED => {
                    // Only the winner of ENABLING probes for a donor; a sibling retries and joins.
                    if ctrl
                        .phase
                        .compare_exchange(
                            ChunkCtrl::UNSTRIPED,
                            ChunkCtrl::ENABLING,
                            Ordering::Acquire,
                            Ordering::Acquire,
                        )
                        .is_err()
                    {
                        continue;
                    }
                    if !ctrl.warmed.load(Ordering::Relaxed)
                        && ctrl.token_owners.load(Ordering::Acquire) == 0
                    {
                        if !self.try_reserve_token(&on_unpin) {
                            ctrl.phase.store(ChunkCtrl::UNSTRIPED, Ordering::Release);
                            return PromoteOutcome::Exhausted;
                        }
                        on_adopted(chunk);
                        ctrl.warmed.store(true, Ordering::Relaxed);
                        ctrl.token_owners.store(UNSTRIPED_OWNER, Ordering::Release);
                        ctrl.phase.store(ChunkCtrl::UNSTRIPED, Ordering::Release);
                        return PromoteOutcome::AdoptedUnstriped;
                    }
                    let shared_token = ctrl
                        .token_owners
                        .compare_exchange(
                            UNSTRIPED_OWNER,
                            UNSTRIPED_OWNER | STRIPED_OWNER,
                            Ordering::AcqRel,
                            Ordering::Acquire,
                        )
                        .is_ok();
                    if !shared_token {
                        if !self.try_reserve_token(&on_unpin) {
                            ctrl.phase.store(ChunkCtrl::UNSTRIPED, Ordering::Release);
                            return PromoteOutcome::Exhausted;
                        }
                        let prev_owners =
                            ctrl.token_owners.fetch_or(STRIPED_OWNER, Ordering::AcqRel);
                        debug_assert_eq!(prev_owners, 0);
                    }
                    on_adopted(chunk);
                    ctrl.cached_block.store(block.packed(), Ordering::Relaxed);
                    ctrl.pending_drains.store(0, Ordering::Relaxed);
                    let prev = self.stripes[stripe_idx]
                        .word(chunk)
                        .fetch_add(STRIPE_ENABLED | 1, Ordering::Release);
                    debug_assert_eq!(prev & (STRIPE_ENABLED | STRIPE_DRAINING), 0);
                    ctrl.enabled_mask.store(bit, Ordering::Release);
                    ctrl.phase.store(ChunkCtrl::STRIPED, Ordering::Release);
                    crate::io::sync::atomic::fence(Ordering::SeqCst);
                    // Paired with the fence in drain_chunk. Either eviction sees
                    // STRIPED or the promoter sees that eviction cleared PUBLISHED.
                    if !is_published(chunk) {
                        self.drain_chunk(chunk, &on_unpin);
                    }
                    return PromoteOutcome::AdoptedAndStriped {
                        stripe: stripe_idx as u8,
                    };
                }
                _ => unreachable!("invalid ChunkCtrl phase"),
            }
        }
    }

    /// Disables striped fast-path entry for `chunk` (on eviction/unpublish) and releases its
    /// shared `ChunkTable` hold and budget token as soon as all active striped holds drain.
    pub(super) fn drain_chunk(&self, chunk: ChunkId, on_unpin: impl FnOnce(ChunkId)) {
        // Order the PUBLISHED clear before the phase load, even if it reads UNSTRIPED.
        crate::io::sync::atomic::fence(Ordering::SeqCst);
        let ctrl = &self.ctrls[chunk.index() as usize];
        loop {
            match ctrl.phase.load(Ordering::Acquire) {
                ChunkCtrl::UNSTRIPED | ChunkCtrl::DRAINING => return,
                ChunkCtrl::ENABLING => Self::yield_while_enabling(),
                ChunkCtrl::STRIPED => {
                    if ctrl
                        .phase
                        .compare_exchange(
                            ChunkCtrl::STRIPED,
                            ChunkCtrl::DRAINING,
                            Ordering::AcqRel,
                            Ordering::Relaxed,
                        )
                        .is_ok()
                    {
                        if self.disable_all_stripes(chunk, ctrl) {
                            on_unpin(chunk);
                            // SAFETY: `ctrl` was just transitioned to `DRAINING` with zero active
                            // stripe readers, so `STRIPED_OWNER` is exclusively ours to clear.
                            if unsafe { Self::finish_striped_drain_raw(ctrl) } {
                                self.free_tokens.fetch_add(1, Ordering::Release);
                            }
                        }
                        return;
                    }
                }
                _ => unreachable!("invalid ChunkCtrl phase"),
            }
        }
    }

    /// Transitions every enabled stripe of `chunk` out of `STRIPE_ENABLED`. Returns `true` if all
    /// enabled stripes already had zero active holds so the caller is responsible for unpinning and
    /// freeing the token immediately.
    fn disable_all_stripes(&self, chunk: ChunkId, ctrl: &ChunkCtrl) -> bool {
        // Keep one token until every enabled stripe is disabled. Each successful transition
        // to a nonzero word transfers one additional token to its last holder.
        let mut mask = ctrl.enabled_mask.swap(0, Ordering::Acquire);
        ctrl.pending_drains.store(1, Ordering::Relaxed);
        while mask != 0 {
            let stripe_idx = mask.trailing_zeros() as usize;
            mask &= mask - 1;
            let word = self.stripes[stripe_idx].word(chunk);
            let mut cur = word.load(Ordering::Relaxed);
            loop {
                debug_assert_ne!(cur & STRIPE_ENABLED, 0);
                let next = StripeWord::begin_drain_stripe(cur);
                if next != 0 {
                    ctrl.pending_drains.fetch_add(1, Ordering::Relaxed);
                }
                match word.compare_exchange(cur, next, Ordering::AcqRel, Ordering::Relaxed) {
                    Ok(_) => break,
                    Err(observed) => {
                        if next != 0 {
                            ctrl.pending_drains.fetch_sub(1, Ordering::Relaxed);
                        }
                        cur = observed;
                    }
                }
            }
        }
        ctrl.pending_drains.fetch_sub(1, Ordering::AcqRel) == 1
    }

    fn try_reserve_token(&self, on_unpin: &impl Fn(ChunkId)) -> bool {
        self.try_take_free_token() || self.try_reclaim_idle_chunk(on_unpin)
    }

    fn try_take_free_token(&self) -> bool {
        let mut avail = self.free_tokens.load(Ordering::Acquire);
        while avail > 0 {
            match self.free_tokens.compare_exchange(
                avail,
                avail - 1,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => return true,
                Err(observed) => avail = observed,
            }
        }
        false
    }

    // The cursor counts probes. Map each window into the same permutation.
    fn reclaim_window(&self) -> impl Iterator<Item = ChunkId> {
        let len = self.ctrls.len() as u64;
        let window = len.min(16) as u32;
        let start = self.reclaim_cursor.fetch_add(window, Ordering::Relaxed);
        let stride = u64::from(self.reclaim_stride);
        let mut index = u64::from(start) * stride % len;
        (0..window).map(move |_| {
            let chunk = ChunkId::new(index as u32);
            index += stride;
            if index >= len {
                index -= len;
            }
            chunk
        })
    }

    /// The target stays in `ENABLING` and cannot donate its own token.
    fn try_reclaim_idle_chunk(&self, on_unpin: &impl Fn(ChunkId)) -> bool {
        for candidate in self.reclaim_window() {
            let ctrl = &self.ctrls[candidate.index() as usize];
            if ctrl.phase.load(Ordering::Acquire) != ChunkCtrl::STRIPED {
                continue;
            }
            if !self.appears_idle(candidate, ctrl) {
                continue;
            }
            if ctrl
                .phase
                .compare_exchange(
                    ChunkCtrl::STRIPED,
                    ChunkCtrl::DRAINING,
                    Ordering::AcqRel,
                    Ordering::Relaxed,
                )
                .is_err()
            {
                continue;
            }
            if self.disable_all_stripes(candidate, ctrl) {
                // Donor had 0 striped readers: release its physical ChunkTable hold first, then
                // reuse its token directly unless a live unstriped slice still shares it.
                on_unpin(candidate);
                // SAFETY: `candidate` was just transitioned to `DRAINING` with zero active stripe
                // readers, so `STRIPED_OWNER` is exclusively ours to clear.
                if unsafe { Self::finish_striped_drain_raw(ctrl) } {
                    return true;
                }
            }
            // A reader entered `candidate` mid-drain; `complete_stripe_drain` will release its
            // token when that reader drops. Keep scanning for a genuinely idle chunk.
        }
        self.try_take_free_token()
    }

    fn appears_idle(&self, chunk: ChunkId, ctrl: &ChunkCtrl) -> bool {
        if ctrl.token_owners.load(Ordering::Relaxed) & UNSTRIPED_OWNER != 0 {
            return false;
        }
        let mut mask = ctrl.enabled_mask.load(Ordering::Relaxed);
        while mask != 0 {
            let stripe_idx = mask.trailing_zeros() as usize;
            mask &= mask - 1;
            if (self.stripes[stripe_idx].word(chunk).load(Ordering::Relaxed) & STRIPE_COUNT_MASK)
                != 0
            {
                return false;
            }
        }
        true
    }

    #[inline]
    fn yield_while_enabling() {
        #[cfg(all(loom, test))]
        loom::thread::yield_now();
        #[cfg(not(all(loom, test)))]
        {
            crate::io::sync::cooperative_yield();
            std::hint::spin_loop();
        }
    }

    /// Number of distinct chunks currently held by at least one live caller slice.
    #[cfg(test)]
    pub(super) fn pinned_chunks(&self) -> u32 {
        (0..self.ctrls.len() as u32)
            .map(ChunkId::new)
            .filter(|&chunk| {
                let unstriped = self.ctrls[chunk.index() as usize]
                    .token_owners
                    .load(Ordering::Acquire)
                    & UNSTRIPED_OWNER
                    != 0;
                unstriped
                    || self.stripes.iter().any(|stripe| {
                        let word = stripe.word(chunk).load(Ordering::Acquire);
                        (word & (STRIPE_ENABLED | STRIPE_DRAINING)) != 0
                            && (word & STRIPE_COUNT_MASK) > 0
                    })
            })
            .count() as u32
    }

    #[cfg(all(loom, test, not(feature = "shuttle")))]
    fn warm_for_test(&self, chunk: ChunkId) {
        self.ctrls[chunk.index() as usize]
            .warmed
            .store(true, Ordering::Relaxed);
    }

    #[cfg(test)]
    pub(super) fn limit(&self) -> u32 {
        self.limit
    }
}

const _: () = assert!(CallerPins::STRIPE_COUNT <= u32::BITS as usize);
const _: () = assert!(CallerPins::STRIPE_COUNT < CallerPins::UNSTRIPED_SLICE as usize);

#[cfg(all(test, not(loom)))]
mod tests {
    use super::*;
    use crate::cache::FileVersionId;
    #[cfg(feature = "shuttle")]
    use crate::{
        cache::storage::chunks::ChunkTable,
        io::sync::{Arc, Barrier, thread},
    };

    fn block(id: u64) -> BlockKey {
        BlockKey::new(FileVersionId::new(id), 0)
    }

    fn acquire_for_test(
        pins: &CallerPins,
        chunk: ChunkId,
        table_holds: &[AtomicU32],
    ) -> Option<u8> {
        let key = block(u64::from(chunk.index()) + 1);
        if let Some(stripe) = pins.try_acquire_striped(
            chunk,
            key,
            |_| true,
            |c| {
                table_holds[c.index() as usize].fetch_sub(1, Ordering::AcqRel);
            },
        ) {
            return Some(stripe);
        }
        // Simulate caller acquiring a temporary ChunkPin (+1) before `try_promote_or_join`.
        table_holds[chunk.index() as usize].fetch_add(1, Ordering::AcqRel);
        match pins.try_promote_or_join(
            chunk,
            key,
            CallerPins::current_stripe(),
            |_| true,
            |_| {},
            |c| {
                table_holds[c.index() as usize].fetch_sub(1, Ordering::AcqRel);
            },
        ) {
            PromoteOutcome::AdoptedUnstriped => Some(CallerPins::UNSTRIPED_SLICE),
            PromoteOutcome::AdoptedAndStriped { stripe } => Some(stripe),
            PromoteOutcome::JoinedExisting { stripe } => {
                table_holds[chunk.index() as usize].fetch_sub(1, Ordering::AcqRel);
                Some(stripe)
            }
            PromoteOutcome::Exhausted => {
                table_holds[chunk.index() as usize].fetch_sub(1, Ordering::AcqRel);
                None
            }
        }
    }

    fn release_for_test(pins: &CallerPins, stripe: u8, chunk: ChunkId, table_holds: &[AtomicU32]) {
        if stripe == CallerPins::UNSTRIPED_SLICE {
            table_holds[chunk.index() as usize].fetch_sub(1, Ordering::AcqRel);
            // SAFETY: `stripe == UNSTRIPED_SLICE` owns `UNSTRIPED_OWNER` on `pins`.
            unsafe { CallerPins::release_unstriped_raw(pins, chunk) };
            return;
        }
        pins.release_striped(stripe, chunk, |c| {
            table_holds[c.index() as usize].fetch_sub(1, Ordering::AcqRel);
        });
    }

    #[test]
    fn reserves_at_least_one_chunk_and_counts_distinct_chunks() {
        crate::io::test_schedule::TestSchedule::once(|| {
            let zero = CallerPins::new(0);
            assert_eq!(zero.limit(), 0);

            let one = CallerPins::new(1);
            let holds_one = [AtomicU32::new(0)];
            assert_eq!(one.limit(), 0);
            assert!(acquire_for_test(&one, ChunkId::new(0), &holds_one).is_none());
            assert_eq!(holds_one[0].load(Ordering::Acquire), 0);

            let two = CallerPins::new(2);
            let holds_two = [AtomicU32::new(0), AtomicU32::new(0)];
            assert_eq!(two.limit(), 1);
            let s0_a = acquire_for_test(&two, ChunkId::new(0), &holds_two).unwrap();
            let s0_b = acquire_for_test(&two, ChunkId::new(0), &holds_two).unwrap();
            assert_eq!(two.pinned_chunks(), 1);
            assert_eq!(
                holds_two[0].load(Ordering::Acquire),
                2,
                "first unstriped hold plus promoted shared striped hold"
            );
            assert!(
                acquire_for_test(&two, ChunkId::new(1), &holds_two).is_none(),
                "second chunk leaves none evictable"
            );
            release_for_test(&two, s0_a, ChunkId::new(0), &holds_two);
            assert_eq!(
                holds_two[0].load(Ordering::Acquire),
                1,
                "one shared striped table hold remains"
            );
            assert_eq!(two.pinned_chunks(), 1, "one hold remains on chunk 0");
            assert!(acquire_for_test(&two, ChunkId::new(1), &holds_two).is_none());
            release_for_test(&two, s0_b, ChunkId::new(0), &holds_two);
            assert_eq!(two.pinned_chunks(), 0);

            // Chunk 1 now reclaims idle chunk 0's parked token and unpins chunk 0 first.
            let s1_a = acquire_for_test(&two, ChunkId::new(1), &holds_two).unwrap();
            let s1_b = acquire_for_test(&two, ChunkId::new(1), &holds_two).unwrap();
            release_for_test(&two, s1_a, ChunkId::new(1), &holds_two);
            assert_eq!(holds_two[0].load(Ordering::Acquire), 0);
            assert_eq!(holds_two[1].load(Ordering::Acquire), 1);
            release_for_test(&two, s1_b, ChunkId::new(1), &holds_two);
            assert_eq!(two.pinned_chunks(), 0);
            two.drain_chunk(ChunkId::new(1), |c| {
                holds_two[c.index() as usize].fetch_sub(1, Ordering::AcqRel);
            });
            assert_eq!(holds_two[1].load(Ordering::Acquire), 0);
        });
    }

    #[test]
    fn reclaim_windows_visit_each_chunk_before_the_first_repeat() {
        crate::io::test_schedule::TestSchedule::once(|| {
            for count in [2, 7, 16, 17, 20, 255, 256, 257] {
                let pins = CallerPins::new(count);
                let mut seen = vec![false; count as usize];
                let mut probes = std::iter::repeat_with(|| pins.reclaim_window()).flatten();
                for chunk in probes.by_ref().take(count as usize) {
                    let slot = &mut seen[chunk.index() as usize];
                    assert!(!*slot, "repeated {chunk:?} in pool of {count}");
                    *slot = true;
                }
                assert_eq!(probes.next(), Some(ChunkId::new(0)));
            }
        });
    }

    #[test]
    fn reclaim_probes_one_window_per_attempt() {
        crate::io::test_schedule::TestSchedule::once(|| {
            let pins = CallerPins::new(256);
            let holds: Vec<_> = (0..256).map(|_| AtomicU32::new(0)).collect();
            let mut active = Vec::new();
            for id in 0..pins.limit() {
                let chunk = ChunkId::new(id);
                let first = acquire_for_test(&pins, chunk, &holds).unwrap();
                let second = acquire_for_test(&pins, chunk, &holds).unwrap();
                release_for_test(&pins, first, chunk, &holds);
                active.push((chunk, second));
            }
            let target = ChunkId::new(255);
            assert_eq!(pins.pinned_chunks(), 224);
            assert_eq!(pins.free_tokens.load(Ordering::Acquire), 0);
            assert!(acquire_for_test(&pins, target, &holds).is_none());
            assert_eq!(pins.reclaim_cursor.load(Ordering::Relaxed), 16);

            // Chunk zero comes just after the last window of the permutation.
            pins.reclaim_cursor.store(256 - 16, Ordering::Relaxed);
            let (donor, stripe) = active.swap_remove(0);
            release_for_test(&pins, stripe, donor, &holds);
            assert!(acquire_for_test(&pins, target, &holds).is_none());
            assert_eq!(holds[0].load(Ordering::Acquire), 1);
            let stripe = acquire_for_test(&pins, target, &holds).unwrap();
            assert_eq!(holds[0].load(Ordering::Acquire), 0);
            release_for_test(&pins, stripe, target, &holds);
            for (chunk, stripe) in active {
                release_for_test(&pins, stripe, chunk, &holds);
            }
        });
    }

    #[cfg(not(loom))]
    #[test]
    fn parked_pins_cover_sequential_zero_copy_reads_across_the_reserve() {
        crate::io::test_schedule::TestSchedule::once(|| {
            let pins = CallerPins::new(256);
            let holds: Vec<_> = (0..256).map(|_| AtomicU32::new(0)).collect();
            let limit = pins.limit();
            assert_eq!(limit, 224);
            for id in 0..limit {
                let chunk = ChunkId::new(id);
                let first = acquire_for_test(&pins, chunk, &holds).unwrap();
                let second = acquire_for_test(&pins, chunk, &holds).unwrap();
                release_for_test(&pins, first, chunk, &holds);
                release_for_test(&pins, second, chunk, &holds);
            }
            assert_eq!(pins.pinned_chunks(), 0);

            // Keep every new hold live so each reserve chunk must reclaim another parked donor.
            let tail: Vec<_> = (limit..256)
                .map(|id| {
                    let chunk = ChunkId::new(id);
                    let stripe = acquire_for_test(&pins, chunk, &holds)
                        .unwrap_or_else(|| panic!("no zero-copy pin for chunk {id}"));
                    (chunk, stripe)
                })
                .collect();
            assert_eq!(tail.len(), 32);
            for (chunk, stripe) in tail {
                release_for_test(&pins, stripe, chunk, &holds);
            }
        });
    }

    #[cfg(feature = "shuttle")]
    #[test]
    fn concurrent_acquire_and_release_never_leak_or_exceed_limit() {
        crate::io::test_schedule::TestSchedule::iterations(500, || {
            let pins = Arc::new(CallerPins::new(4));
            let table_holds: Arc<Vec<AtomicU32>> =
                Arc::new((0..4).map(|_| AtomicU32::new(0)).collect());
            assert_eq!(pins.limit(), 3);
            let handles: Vec<_> = (0..4u32)
                .map(|worker| {
                    let pins = Arc::clone(&pins);
                    let table_holds = Arc::clone(&table_holds);
                    thread::spawn(move || {
                        let chunks = [ChunkId::new(worker % 4), ChunkId::new((worker + 1) % 4)];
                        let mut held = Vec::new();
                        for chunk in chunks {
                            if let Some(stripe) = acquire_for_test(&pins, chunk, &table_holds) {
                                assert!(pins.pinned_chunks() <= pins.limit());
                                held.push((stripe, chunk));
                            }
                        }
                        for (stripe, chunk) in held {
                            release_for_test(&pins, stripe, chunk, &table_holds);
                        }
                    })
                })
                .collect();
            for handle in handles {
                handle.join().unwrap();
            }
            assert_eq!(pins.pinned_chunks(), 0);
            for id in 0..4 {
                pins.drain_chunk(ChunkId::new(id), |c| {
                    table_holds[c.index() as usize].fetch_sub(1, Ordering::AcqRel);
                });
                assert_eq!(table_holds[id as usize].load(Ordering::Acquire), 0);
            }
        });
    }

    /// `ChunkTable` and `CallerPins` used together as `MemoryPool` does, without its 1 MiB chunks.
    #[cfg(feature = "shuttle")]
    struct PinnedTable {
        table: ChunkTable,
        pins: CallerPins,
    }

    #[cfg(feature = "shuttle")]
    impl PinnedTable {
        fn published(chunk_count: u32) -> Self {
            let table = Self {
                table: ChunkTable::new(chunk_count),
                pins: CallerPins::new(chunk_count),
            };
            for _ in 0..chunk_count {
                table.refill(0);
            }
            table
        }

        fn key(chunk: ChunkId, generation: u32) -> BlockKey {
            BlockKey::new(FileVersionId::new(u64::from(chunk.index())), generation)
        }

        fn refill(&self, generation: u32) {
            if let Some(lease) = self.table.allocate() {
                self.pins.on_allocate(lease.chunk());
                let key = Self::key(lease.chunk(), generation);
                lease.publish(key);
            }
        }

        fn evict(&self, chunk: ChunkId) {
            let victim = self.table.pin(chunk).unwrap();
            assert!(victim.unpublish());
            self.pins
                .drain_chunk(chunk, |c| self.table.release_shared_hold(c));
        }

        fn acquire(&self, stripe: usize, chunk: ChunkId, generation: u32) -> Option<u8> {
            let key = Self::key(chunk, generation);
            let is_published = |c| self.table.has_published_flag(c);
            let on_unpin = |c| self.table.release_shared_hold(c);
            let striped =
                self.pins
                    .try_acquire_striped_on(stripe, chunk, key, is_published, on_unpin);
            if striped.is_some() {
                return striped;
            }
            let pin = self.table.pin_block(chunk, key)?;
            let promoted =
                self.pins
                    .try_promote_or_join(chunk, key, stripe, is_published, |_| {}, on_unpin);
            match promoted {
                PromoteOutcome::AdoptedUnstriped => {
                    std::mem::forget(pin);
                    Some(CallerPins::UNSTRIPED_SLICE)
                }
                PromoteOutcome::AdoptedAndStriped { stripe } => {
                    std::mem::forget(pin);
                    Some(stripe)
                }
                PromoteOutcome::JoinedExisting { stripe } => Some(stripe),
                PromoteOutcome::Exhausted => None,
            }
        }

        fn release(&self, chunk: ChunkId, stripe: u8) {
            if stripe == CallerPins::UNSTRIPED_SLICE {
                self.table.release_shared_hold(chunk);
                // SAFETY: an unstriped slice owns `UNSTRIPED_OWNER` until this release.
                unsafe { CallerPins::release_unstriped_raw(&self.pins, chunk) };
                return;
            }
            self.pins
                .release_striped(stripe, chunk, |c| self.table.release_shared_hold(c));
        }
    }

    #[cfg(feature = "shuttle")]
    #[test]
    fn promotions_joins_and_drains_race_for_reclaimed_tokens_across_cursor_wraparound() {
        const CHUNKS: u32 = 68;
        const BUSY: u32 = 57;
        const PARKED: u32 = 60;
        crate::io::test_schedule::TestSchedule::iterations(500, || {
            let table = Arc::new(PinnedTable::published(CHUNKS));
            assert_eq!(table.pins.limit(), PARKED);
            // Busy and parked chunks own every token. A cold chunk must reclaim a parked one.
            let mut held = Vec::new();
            for chunk in (0..PARKED).map(ChunkId::new) {
                let unstriped = table.acquire(0, chunk, 0).unwrap();
                assert_eq!(unstriped, CallerPins::UNSTRIPED_SLICE);
                if chunk.index() < BUSY {
                    held.push((chunk, unstriped));
                } else {
                    let striped = table.acquire(0, chunk, 0).unwrap();
                    table.release(chunk, unstriped);
                    table.release(chunk, striped);
                }
            }
            assert_eq!(table.pins.free_tokens.load(Ordering::Acquire), 0);
            // With stride 43 the first window misses 57..60. A truncated product visits 59.
            // The cursor wraps to 8 and the next window reaches 58.
            table
                .pins
                .reclaim_cursor
                .store(u32::MAX - 7, Ordering::Relaxed);
            let cold = ChunkId::new(PARKED);
            assert_eq!(table.acquire(0, cold, 0), None);
            assert_eq!(table.pins.reclaim_cursor.load(Ordering::Relaxed), 8);
            held.push((
                cold,
                table
                    .acquire(0, cold, 0)
                    .expect("idle donor in second window"),
            ));

            let start = Arc::new(Barrier::new(4));
            let workers: Vec<_> = (0..4u32)
                .map(|worker| {
                    let (table, start) = (Arc::clone(&table), Arc::clone(&start));
                    thread::spawn(move || {
                        let parked = ChunkId::new(BUSY);
                        let stripe = worker as usize % 2;
                        start.wait();
                        if worker == 3 {
                            table.evict(parked);
                            table.refill(1);
                        }
                        let mut held = Vec::new();
                        let own_cold = ChunkId::new(CHUNKS - 1 - worker);
                        for chunk in [own_cold, parked, cold] {
                            for generation in 0..2 {
                                if let Some(hold) = table.acquire(stripe, chunk, generation) {
                                    held.push((chunk, hold));
                                }
                            }
                        }
                        // Release half here, so that releases race the other promotions.
                        for (chunk, hold) in held.split_off(held.len() / 2) {
                            table.release(chunk, hold);
                        }
                        held
                    })
                })
                .collect();
            for worker in workers {
                held.extend(worker.join().unwrap());
            }
            // Only here do no holds change while the chunks are counted.
            assert!(table.pins.pinned_chunks() >= BUSY);
            assert!(table.pins.pinned_chunks() <= table.pins.limit());
            assert!(table.pins.reclaim_cursor.load(Ordering::Relaxed) < u32::MAX - 7);

            let releaser = {
                let table = Arc::clone(&table);
                let later = held.split_off(held.len() / 2);
                thread::spawn(move || {
                    for (chunk, hold) in later {
                        table.release(chunk, hold);
                    }
                })
            };
            for (chunk, hold) in held {
                table.release(chunk, hold);
            }
            for chunk in (0..CHUNKS).map(ChunkId::new) {
                if table.table.has_published_flag(chunk) {
                    table.evict(chunk);
                }
            }
            releaser.join().unwrap();
            assert_eq!(table.pins.pinned_chunks(), 0);
            assert_eq!(
                table.pins.free_tokens.load(Ordering::Acquire),
                table.pins.limit()
            );
            assert_eq!(table.table.free_count(), CHUNKS);
        });
    }

    #[test]
    fn stripe_counter_saturation_falls_back_cleanly_without_wrapping_control_bits() {
        crate::io::test_schedule::TestSchedule::once(|| {
            let pins = CallerPins::new(2);
            let chunk = ChunkId::new(0);
            let key = block(1);
            let holds = [AtomicU32::new(0), AtomicU32::new(0)];

            // First acquire takes the one-shot unstriped path; second promotes onto a stripe.
            let first = acquire_for_test(&pins, chunk, &holds).unwrap();
            assert_eq!(first, CallerPins::UNSTRIPED_SLICE);
            let stripe = acquire_for_test(&pins, chunk, &holds).unwrap();
            assert!((stripe as usize) < CallerPins::STRIPE_COUNT);
            release_for_test(&pins, first, chunk, &holds);

            // Fast-forward the active stripe counter to `STRIPE_COUNT_MASK - 1`.
            let bump = STRIPE_COUNT_MASK - 2;
            pins.stripes[stripe as usize]
                .word(chunk)
                .fetch_add(bump, Ordering::AcqRel);

            // Acquiring the final slot up to `STRIPE_COUNT_MASK` succeeds.
            assert_eq!(
                pins.try_acquire_striped_on(stripe as usize, chunk, key, |_| true, |_| {}),
                Some(stripe)
            );
            assert_eq!(
                pins.stripes[stripe as usize]
                    .word(chunk)
                    .load(Ordering::Acquire),
                STRIPE_ENABLED | STRIPE_COUNT_MASK
            );

            // At saturation, both `try_acquire_striped_on` and `try_promote_or_join` return
            // `None` / `Exhausted` (copy fallback) without mutating `STRIPE_DRAINING`.
            assert_eq!(
                pins.try_acquire_striped_on(stripe as usize, chunk, key, |_| true, |_| {}),
                None
            );
            assert!(matches!(
                pins.try_promote_or_join(chunk, key, stripe as usize, |_| true, |_| {}, |_| {}),
                PromoteOutcome::Exhausted
            ));
            assert_eq!(
                pins.stripes[stripe as usize]
                    .word(chunk)
                    .load(Ordering::Acquire),
                STRIPE_ENABLED | STRIPE_COUNT_MASK
            );

            // Undo the synthetic `bump` and release the 2 real holds cleanly.
            pins.stripes[stripe as usize]
                .word(chunk)
                .fetch_sub(bump, Ordering::AcqRel);
            release_for_test(&pins, stripe, chunk, &holds);
            release_for_test(&pins, stripe, chunk, &holds);
            pins.drain_chunk(chunk, |c| {
                holds[c.index() as usize].fetch_sub(1, Ordering::AcqRel);
            });
            assert_eq!(holds[0].load(Ordering::Acquire), 0);
        });
    }
}

#[cfg(all(loom, test, not(feature = "shuttle")))]
mod loom_tests {
    use loom::cell::UnsafeCell;
    use loom::sync::Arc;
    use loom::sync::atomic::{AtomicBool, AtomicU32 as LoomAtomicU32, Ordering as LoomOrdering};
    use loom::thread;

    use super::*;
    use crate::cache::FileVersionId;

    fn block(id: u64) -> BlockKey {
        BlockKey::new(FileVersionId::new(id), 0)
    }

    #[test]
    fn loom_caller_pins_first_promotion_races_unpublish() {
        loom::model(|| {
            let chunk = ChunkId::new(0);
            let pins = Arc::new(CallerPins::new(2));
            pins.warm_for_test(chunk);
            let published = Arc::new(AtomicBool::new(true));
            let holds = Arc::new(LoomAtomicU32::new(1));

            let evict_pins = Arc::clone(&pins);
            let evict_published = Arc::clone(&published);
            let evict_holds = Arc::clone(&holds);
            let evict = thread::spawn(move || {
                evict_published.store(false, LoomOrdering::Release);
                evict_pins.drain_chunk(chunk, |_| {
                    assert_eq!(evict_holds.fetch_sub(1, LoomOrdering::AcqRel), 1);
                });
            });

            // A table pin predates eviction. Promotion can adopt it even after unpublish.
            let PromoteOutcome::AdoptedAndStriped { stripe } = pins.try_promote_or_join(
                chunk,
                block(1),
                0,
                |_| published.load(LoomOrdering::Acquire),
                |_| {},
                |_| panic!("the first stripe still owns the hold"),
            ) else {
                panic!("the only promoter must adopt the pin");
            };
            pins.release_striped(stripe, chunk, |_| {
                assert_eq!(holds.fetch_sub(1, LoomOrdering::AcqRel), 1);
            });
            evict.join().unwrap();
            assert_eq!(holds.load(LoomOrdering::Acquire), 0);
            assert_eq!(
                pins.ctrls[0].phase.load(Ordering::Acquire),
                ChunkCtrl::UNSTRIPED
            );
            assert_eq!(pins.free_tokens.load(Ordering::Acquire), pins.limit());
        });
    }

    #[test]
    fn loom_caller_pins_striped_read_and_eviction_drain_preserve_exclusivity() {
        loom::model(|| {
            let pins = Arc::new(CallerPins::new(2));
            pins.warm_for_test(ChunkId::new(0));
            let published = Arc::new(AtomicBool::new(true));
            let table_holds = Arc::new(LoomAtomicU32::new(1));
            let payload = Arc::new(UnsafeCell::new(77u64));

            // Pre-promote chunk 0 into STRIPED mode on stripe 0 and join stripe 1, then release
            // both initial readers so chunk 0 sits parked with both stripes enabled.
            for expected_stripe in [0usize, 1] {
                match pins.try_promote_or_join(
                    ChunkId::new(0),
                    block(1),
                    expected_stripe,
                    |_| published.load(LoomOrdering::Acquire),
                    |_| {},
                    |_| {
                        table_holds.fetch_sub(1, LoomOrdering::AcqRel);
                    },
                ) {
                    PromoteOutcome::AdoptedAndStriped { stripe }
                    | PromoteOutcome::JoinedExisting { stripe } => {
                        assert_eq!(usize::from(stripe), expected_stripe);
                        pins.release_striped(stripe, ChunkId::new(0), |_| {
                            table_holds.fetch_sub(1, LoomOrdering::AcqRel);
                        });
                    }
                    PromoteOutcome::AdoptedUnstriped => unreachable!("chunk pre-warmed"),
                    PromoteOutcome::Exhausted => panic!("setup promotion/join must succeed"),
                }
            }
            assert_eq!(table_holds.load(LoomOrdering::Acquire), 1);

            // Reader on stripe 1 races fast-path `try_acquire_striped` against Evictor unpublishing
            // and draining chunk 0 before overwriting `payload` once `table_holds == 0`.
            let r_pins = Arc::clone(&pins);
            let r_pub = Arc::clone(&published);
            let r_holds = Arc::clone(&table_holds);
            let r_payload = Arc::clone(&payload);
            let reader = thread::spawn(move || {
                // Explicitly use stripe 1 to exercise cross-stripe fast acquire vs eviction drain.
                if let Some(stripe) = r_pins.try_acquire_striped_on(
                    1,
                    ChunkId::new(0),
                    block(1),
                    |_| r_pub.load(LoomOrdering::Acquire),
                    |_| {
                        r_holds.fetch_sub(1, LoomOrdering::AcqRel);
                    },
                ) {
                    let val = r_payload.with(|ptr| unsafe { *ptr });
                    assert_eq!(val, 77);
                    r_pins.release_striped(stripe, ChunkId::new(0), |_| {
                        r_holds.fetch_sub(1, LoomOrdering::AcqRel);
                    });
                }
            });

            let e_pins = Arc::clone(&pins);
            let e_pub = Arc::clone(&published);
            let e_holds = Arc::clone(&table_holds);
            let e_payload = Arc::clone(&payload);
            let evictor = thread::spawn(move || {
                e_pub.store(false, LoomOrdering::Release);
                e_pins.drain_chunk(ChunkId::new(0), |_| {
                    e_holds.fetch_sub(1, LoomOrdering::AcqRel);
                });
                if e_holds.load(LoomOrdering::Acquire) == 0 {
                    e_payload.with_mut(|ptr| unsafe { *ptr = 99 });
                }
            });

            reader.join().unwrap();
            evictor.join().unwrap();
            assert_eq!(table_holds.load(LoomOrdering::Acquire), 0);
            assert_eq!(pins.pinned_chunks(), 0);
        });
    }

    #[test]
    fn loom_caller_pins_reclaim_idle_chunk_never_exceeds_physical_hold_limit() {
        loom::model(|| {
            // `chunk_count = 2` => `limit = 1`. Promote chunk 0 and park it idle (`table_holds = 1`).
            let pins = Arc::new(CallerPins::new(2));
            pins.warm_for_test(ChunkId::new(0));
            pins.warm_for_test(ChunkId::new(1));
            assert_eq!(pins.limit(), 1);
            let physical_pinned = Arc::new(LoomAtomicU32::new(1));

            let PromoteOutcome::AdoptedAndStriped { stripe } = pins.try_promote_or_join(
                ChunkId::new(0),
                block(1),
                0,
                |_| true,
                |_| {},
                |_| {
                    physical_pinned.fetch_sub(1, LoomOrdering::AcqRel);
                },
            ) else {
                panic!("initial promote must succeed");
            };
            pins.release_striped(stripe, ChunkId::new(0), |_| {
                physical_pinned.fetch_sub(1, LoomOrdering::AcqRel);
            });
            assert_eq!(physical_pinned.load(LoomOrdering::Acquire), 1);

            // Thread A does fast-path striped acquire/release on chunk 0 while Thread B tries to
            // promote chunk 1 (which must unpin chunk 0 BEFORE adopting chunk 1's shared hold!).
            let p_a = Arc::clone(&pins);
            let phys_a = Arc::clone(&physical_pinned);
            let t_a = thread::spawn(move || {
                if let Some(s) = p_a.try_acquire_striped(
                    ChunkId::new(0),
                    block(1),
                    |_| true,
                    |_| {
                        phys_a.fetch_sub(1, LoomOrdering::AcqRel);
                    },
                ) {
                    assert!(phys_a.load(LoomOrdering::Acquire) <= 1);
                    p_a.release_striped(s, ChunkId::new(0), |_| {
                        phys_a.fetch_sub(1, LoomOrdering::AcqRel);
                    });
                }
            });

            let p_b = Arc::clone(&pins);
            let phys_b = Arc::clone(&physical_pinned);
            let t_b = thread::spawn(move || {
                // Only add chunk 1's shared caller-pin hold if promotion actually adopted it!
                match p_b.try_promote_or_join(
                    ChunkId::new(1),
                    block(2),
                    1,
                    |_| true,
                    |_| {},
                    |_| {
                        phys_b.fetch_sub(1, LoomOrdering::AcqRel);
                    },
                ) {
                    PromoteOutcome::AdoptedAndStriped { stripe } => {
                        let prev = phys_b.fetch_add(1, LoomOrdering::AcqRel);
                        assert_eq!(
                            prev, 0,
                            "donor chunk 0 must unpin before chunk 1 adopts shared hold"
                        );
                        p_b.release_striped(stripe, ChunkId::new(1), |_| {
                            phys_b.fetch_sub(1, LoomOrdering::AcqRel);
                        });
                    }
                    PromoteOutcome::AdoptedUnstriped | PromoteOutcome::JoinedExisting { .. } => {
                        unreachable!()
                    }
                    PromoteOutcome::Exhausted => {}
                }
            });

            t_a.join().unwrap();
            t_b.join().unwrap();
            assert_eq!(pins.pinned_chunks(), 0);
            assert!(physical_pinned.load(LoomOrdering::Acquire) <= 1);
            for id in 0..2 {
                pins.drain_chunk(ChunkId::new(id), |_| {
                    physical_pinned.fetch_sub(1, LoomOrdering::AcqRel);
                });
            }
            assert_eq!(physical_pinned.load(LoomOrdering::Acquire), 0);
        });
    }

    #[test]
    fn loom_caller_pins_concurrent_promotions_donate_single_shared_hold() {
        loom::model(|| {
            let pins = Arc::new(CallerPins::new(2));
            pins.warm_for_test(ChunkId::new(0));
            let table_holds = Arc::new(LoomAtomicU32::new(2)); // 1 ChunkPin per racing caller

            let p1 = Arc::clone(&pins);
            let h1 = Arc::clone(&table_holds);
            let t1 = thread::spawn(move || {
                match p1.try_promote_or_join(
                    ChunkId::new(0),
                    block(1),
                    0,
                    |_| true,
                    |_| {},
                    |_| {
                        h1.fetch_sub(1, LoomOrdering::AcqRel);
                    },
                ) {
                    PromoteOutcome::AdoptedAndStriped { stripe } => stripe,
                    PromoteOutcome::JoinedExisting { stripe } => {
                        h1.fetch_sub(1, LoomOrdering::AcqRel);
                        stripe
                    }
                    PromoteOutcome::AdoptedUnstriped => unreachable!("chunk pre-warmed"),
                    PromoteOutcome::Exhausted => panic!("same chunk with limit == 1 must promote"),
                }
            });

            let p2 = Arc::clone(&pins);
            let h2 = Arc::clone(&table_holds);
            let t2 = thread::spawn(move || {
                match p2.try_promote_or_join(
                    ChunkId::new(0),
                    block(1),
                    1,
                    |_| true,
                    |_| {},
                    |_| {
                        h2.fetch_sub(1, LoomOrdering::AcqRel);
                    },
                ) {
                    PromoteOutcome::AdoptedAndStriped { stripe } => stripe,
                    PromoteOutcome::JoinedExisting { stripe } => {
                        h2.fetch_sub(1, LoomOrdering::AcqRel);
                        stripe
                    }
                    PromoteOutcome::AdoptedUnstriped => unreachable!("chunk pre-warmed"),
                    PromoteOutcome::Exhausted => panic!("same chunk with limit == 1 must promote"),
                }
            });

            let s1 = t1.join().unwrap();
            let s2 = t2.join().unwrap();
            assert_eq!(table_holds.load(LoomOrdering::Acquire), 1);
            assert_eq!(pins.pinned_chunks(), 1);

            pins.release_striped(s1, ChunkId::new(0), |_| {
                table_holds.fetch_sub(1, LoomOrdering::AcqRel);
            });
            pins.release_striped(s2, ChunkId::new(0), |_| {
                table_holds.fetch_sub(1, LoomOrdering::AcqRel);
            });
            assert_eq!(pins.pinned_chunks(), 0);
            pins.drain_chunk(ChunkId::new(0), |_| {
                table_holds.fetch_sub(1, LoomOrdering::AcqRel);
            });
            assert_eq!(table_holds.load(LoomOrdering::Acquire), 0);
        });
    }

    #[test]
    fn loom_caller_pins_second_stripe_join_races_eviction_drain() {
        loom::model(|| {
            let pins = Arc::new(CallerPins::new(2));
            pins.warm_for_test(ChunkId::new(0));
            let published = Arc::new(AtomicBool::new(true));
            let table_holds = Arc::new(LoomAtomicU32::new(2)); // 1 shared + 1 joiner ChunkPin
            let payload = Arc::new(UnsafeCell::new(77u64));

            let PromoteOutcome::AdoptedAndStriped { stripe } = pins.try_promote_or_join(
                ChunkId::new(0),
                block(1),
                0,
                |_| published.load(LoomOrdering::Acquire),
                |_| {},
                |_| {
                    table_holds.fetch_sub(1, LoomOrdering::AcqRel);
                },
            ) else {
                panic!("initial promotion on stripe 0 must adopt");
            };
            pins.release_striped(stripe, ChunkId::new(0), |_| {
                table_holds.fetch_sub(1, LoomOrdering::AcqRel);
            });

            let e_pins = Arc::clone(&pins);
            let e_pub = Arc::clone(&published);
            let e_holds = Arc::clone(&table_holds);
            let e_payload = Arc::clone(&payload);
            let evictor = thread::spawn(move || {
                e_pub.store(false, LoomOrdering::Release);
                e_pins.drain_chunk(ChunkId::new(0), |_| {
                    e_holds.fetch_sub(1, LoomOrdering::AcqRel);
                });
                if e_holds.load(LoomOrdering::Acquire) == 0 {
                    e_payload.with_mut(|ptr| unsafe { *ptr = 99 });
                }
            });

            match pins.try_promote_or_join(
                ChunkId::new(0),
                block(1),
                1,
                |_| published.load(LoomOrdering::Acquire),
                |_| {},
                |_| {
                    table_holds.fetch_sub(1, LoomOrdering::AcqRel);
                },
            ) {
                PromoteOutcome::AdoptedAndStriped { stripe } => {
                    let val = payload.with(|ptr| unsafe { *ptr });
                    assert_eq!(val, 77);
                    pins.release_striped(stripe, ChunkId::new(0), |_| {
                        table_holds.fetch_sub(1, LoomOrdering::AcqRel);
                    });
                }
                PromoteOutcome::JoinedExisting { stripe } => {
                    table_holds.fetch_sub(1, LoomOrdering::AcqRel);
                    let val = payload.with(|ptr| unsafe { *ptr });
                    assert_eq!(val, 77);
                    pins.release_striped(stripe, ChunkId::new(0), |_| {
                        table_holds.fetch_sub(1, LoomOrdering::AcqRel);
                    });
                }
                PromoteOutcome::AdoptedUnstriped => unreachable!("chunk pre-warmed"),
                PromoteOutcome::Exhausted => {
                    let val = payload.with(|ptr| unsafe { *ptr });
                    assert_eq!(val, 77);
                    table_holds.fetch_sub(1, LoomOrdering::AcqRel);
                }
            }

            evictor.join().unwrap();
            assert_eq!(table_holds.load(LoomOrdering::Acquire), 0);
            assert_eq!(pins.pinned_chunks(), 0);
        });
    }

    #[test]
    fn loom_caller_pins_unstriped_handoff_to_striped_conserves_single_token() {
        loom::model(|| {
            let pins = Arc::new(CallerPins::new(2));
            assert_eq!(pins.limit(), 1);
            let table_holds = Arc::new(LoomAtomicU32::new(2)); // 1 ChunkPin per racing reader

            // Phase 1: two readers race on cold chunk 0 while keeping their slices alive; one must
            // adopt unstriped and the second must share its single token to promote to striped.
            let p1 = Arc::clone(&pins);
            let h1 = Arc::clone(&table_holds);
            let t1 = thread::spawn(move || {
                match p1.try_promote_or_join(
                    ChunkId::new(0),
                    block(1),
                    0,
                    |_| true,
                    |_| {},
                    |_| {
                        h1.fetch_sub(1, LoomOrdering::AcqRel);
                    },
                ) {
                    PromoteOutcome::AdoptedUnstriped => CallerPins::UNSTRIPED_SLICE,
                    PromoteOutcome::AdoptedAndStriped { stripe } => stripe,
                    PromoteOutcome::JoinedExisting { .. } | PromoteOutcome::Exhausted => {
                        panic!("two live readers on the same cold chunk must share the token");
                    }
                }
            });

            let s2 = match pins.try_promote_or_join(
                ChunkId::new(0),
                block(1),
                1,
                |_| true,
                |_| {},
                |_| {
                    table_holds.fetch_sub(1, LoomOrdering::AcqRel);
                },
            ) {
                PromoteOutcome::AdoptedUnstriped => CallerPins::UNSTRIPED_SLICE,
                PromoteOutcome::AdoptedAndStriped { stripe } => stripe,
                PromoteOutcome::JoinedExisting { .. } | PromoteOutcome::Exhausted => {
                    panic!("two live readers on the same cold chunk must share the token");
                }
            };

            let s1 = t1.join().unwrap();
            assert_ne!(
                s1 == CallerPins::UNSTRIPED_SLICE,
                s2 == CallerPins::UNSTRIPED_SLICE
            );
            assert_eq!(pins.pinned_chunks(), 1);
            assert_eq!(pins.free_tokens.load(Ordering::Acquire), 0);

            // Phase 2: race releasing the unstriped slice against releasing/draining the striped
            // slice so every token handoff order (`3 -> 1 -> 0` and `3 -> 2 -> 0`) is explored.
            let p_rel = Arc::clone(&pins);
            let h_rel = Arc::clone(&table_holds);
            let rel = thread::spawn(move || {
                if s1 == CallerPins::UNSTRIPED_SLICE {
                    h_rel.fetch_sub(1, LoomOrdering::AcqRel);
                    unsafe { CallerPins::release_unstriped_raw(&*p_rel, ChunkId::new(0)) };
                } else {
                    p_rel.release_striped(s1, ChunkId::new(0), |_| {
                        h_rel.fetch_sub(1, LoomOrdering::AcqRel);
                    });
                }
            });

            if s2 == CallerPins::UNSTRIPED_SLICE {
                table_holds.fetch_sub(1, LoomOrdering::AcqRel);
                unsafe { CallerPins::release_unstriped_raw(&*pins, ChunkId::new(0)) };
            } else {
                pins.release_striped(s2, ChunkId::new(0), |_| {
                    table_holds.fetch_sub(1, LoomOrdering::AcqRel);
                });
            }
            pins.drain_chunk(ChunkId::new(0), |_| {
                table_holds.fetch_sub(1, LoomOrdering::AcqRel);
            });

            rel.join().unwrap();
            assert_eq!(pins.pinned_chunks(), 0);
            assert_eq!(table_holds.load(LoomOrdering::Acquire), 0);
            assert_eq!(pins.free_tokens.load(Ordering::Acquire), pins.limit());
            assert_eq!(pins.ctrls[0].token_owners.load(Ordering::Acquire), 0);
        });
    }

    #[test]
    fn loom_caller_pins_unstriped_release_races_promotion_without_leaking_token() {
        loom::model(|| {
            let pins = Arc::new(CallerPins::new(2));
            let table_holds = Arc::new(LoomAtomicU32::new(2));

            let PromoteOutcome::AdoptedUnstriped = pins.try_promote_or_join(
                ChunkId::new(0),
                block(1),
                0,
                |_| true,
                |_| {},
                |_| {
                    table_holds.fetch_sub(1, LoomOrdering::AcqRel);
                },
            ) else {
                panic!("first acquire on cold chunk must adopt unstriped");
            };

            let p1 = Arc::clone(&pins);
            let h1 = Arc::clone(&table_holds);
            let rel = thread::spawn(move || {
                h1.fetch_sub(1, LoomOrdering::AcqRel);
                unsafe { CallerPins::release_unstriped_raw(&*p1, ChunkId::new(0)) };
            });

            match pins.try_promote_or_join(
                ChunkId::new(0),
                block(1),
                1,
                |_| true,
                |_| {},
                |_| {
                    table_holds.fetch_sub(1, LoomOrdering::AcqRel);
                },
            ) {
                PromoteOutcome::AdoptedAndStriped { stripe } => {
                    pins.release_striped(stripe, ChunkId::new(0), |_| {
                        table_holds.fetch_sub(1, LoomOrdering::AcqRel);
                    });
                }
                PromoteOutcome::Exhausted => {
                    // Valid only when `release_unstriped_raw` cleared `UNSTRIPED_OWNER` and has not
                    // yet executed `free_tokens.fetch_add(1)`.
                    table_holds.fetch_sub(1, LoomOrdering::AcqRel);
                }
                PromoteOutcome::AdoptedUnstriped | PromoteOutcome::JoinedExisting { .. } => {
                    panic!(
                        "warmed chunk must either promote to striped or observe token in flight"
                    );
                }
            }

            rel.join().unwrap();
            pins.drain_chunk(ChunkId::new(0), |_| {
                table_holds.fetch_sub(1, LoomOrdering::AcqRel);
            });
            assert_eq!(pins.pinned_chunks(), 0);
            assert_eq!(table_holds.load(LoomOrdering::Acquire), 0);
            assert_eq!(pins.free_tokens.load(Ordering::Acquire), pins.limit());
            assert_eq!(pins.ctrls[0].token_owners.load(Ordering::Acquire), 0);
        });
    }

    #[test]
    fn loom_caller_pins_second_stripe_join_races_idle_reclaim() {
        loom::model(|| {
            // `chunk_count = 2` => `limit = 1`. Park chunk 0 idle on stripe 0 (`table_holds = 1`),
            // then race a stripe-1 joiner on chunk 0 (`STRIPED -> ENABLING`) against chunk 1
            // attempting `try_reclaim_idle_chunk`.
            let pins = Arc::new(CallerPins::new(2));
            pins.warm_for_test(ChunkId::new(0));
            pins.warm_for_test(ChunkId::new(1));
            let table_holds = Arc::new(LoomAtomicU32::new(1));

            let PromoteOutcome::AdoptedAndStriped { stripe: s0 } = pins.try_promote_or_join(
                ChunkId::new(0),
                block(1),
                0,
                |_| true,
                |_| {},
                |_| {
                    table_holds.fetch_sub(1, LoomOrdering::AcqRel);
                },
            ) else {
                panic!("initial promotion must adopt");
            };
            pins.release_striped(s0, ChunkId::new(0), |_| {
                table_holds.fetch_sub(1, LoomOrdering::AcqRel);
            });

            // Thread A holds a fresh `ChunkPin` on chunk 0 (`+1`) and joins stripe 1.
            table_holds.fetch_add(1, LoomOrdering::AcqRel);
            let p_join = Arc::clone(&pins);
            let h_join = Arc::clone(&table_holds);
            let joiner = thread::spawn(move || {
                match p_join.try_promote_or_join(
                    ChunkId::new(0),
                    block(1),
                    1,
                    |_| true,
                    |_| {},
                    |_| {
                        h_join.fetch_sub(1, LoomOrdering::AcqRel);
                    },
                ) {
                    PromoteOutcome::AdoptedAndStriped { stripe } => {
                        p_join.release_striped(stripe, ChunkId::new(0), |_| {
                            h_join.fetch_sub(1, LoomOrdering::AcqRel);
                        });
                    }
                    PromoteOutcome::JoinedExisting { stripe } => {
                        h_join.fetch_sub(1, LoomOrdering::AcqRel);
                        p_join.release_striped(stripe, ChunkId::new(0), |_| {
                            h_join.fetch_sub(1, LoomOrdering::AcqRel);
                        });
                    }
                    PromoteOutcome::Exhausted => {
                        h_join.fetch_sub(1, LoomOrdering::AcqRel);
                    }
                    PromoteOutcome::AdoptedUnstriped => unreachable!("chunk pre-warmed"),
                }
            });

            // Thread B holds a `ChunkPin` on chunk 1 (`+1`) and tries to reclaim idle chunk 0.
            table_holds.fetch_add(1, LoomOrdering::AcqRel);
            match pins.try_promote_or_join(
                ChunkId::new(1),
                block(2),
                0,
                |_| true,
                |_| {},
                |_| {
                    table_holds.fetch_sub(1, LoomOrdering::AcqRel);
                },
            ) {
                PromoteOutcome::AdoptedAndStriped { stripe } => {
                    pins.release_striped(stripe, ChunkId::new(1), |_| {
                        table_holds.fetch_sub(1, LoomOrdering::AcqRel);
                    });
                }
                PromoteOutcome::Exhausted => {
                    table_holds.fetch_sub(1, LoomOrdering::AcqRel);
                }
                PromoteOutcome::AdoptedUnstriped | PromoteOutcome::JoinedExisting { .. } => {
                    unreachable!()
                }
            }

            joiner.join().unwrap();
            for id in [0u32, 1] {
                pins.drain_chunk(ChunkId::new(id), |_| {
                    table_holds.fetch_sub(1, LoomOrdering::AcqRel);
                });
            }
            assert_eq!(pins.pinned_chunks(), 0);
            assert_eq!(table_holds.load(LoomOrdering::Acquire), 0);
            assert_eq!(pins.free_tokens.load(Ordering::Acquire), pins.limit());
        });
    }
}
