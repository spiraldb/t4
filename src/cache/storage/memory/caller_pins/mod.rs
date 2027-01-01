#[cfg(all(loom, test))]
use loom::sync::atomic::AtomicBool;
#[cfg(verus_only)]
use vstd::prelude::*;

use crate::cache::BlockKey;
use crate::cache::ChunkId;
use crate::io::sync::atomic::AtomicU32;
use crate::io::sync::atomic::AtomicU64;
use crate::io::sync::atomic::Ordering;
use crate::io::sync::atomic::fence;
#[cfg(not(all(loom, test)))]
use crate::io::sync::cooperative_yield;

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

        // The caller enables the stripe and takes one hold in the same update.
        proof fn enable(w: u32)
            by (bit_vector)
            requires
                !Self::enabled(w), !Self::owes_drain(w),
                Self::count(w) < STRIPE_COUNT_MASK,
            ensures ({
                let n = add(w, STRIPE_ENABLED | 1);
                Self::valid(n) && Self::enabled(n)
                    && Self::count(n) == add(Self::count(w), 1u32)
            }),
        {}

        // A successful acquire increments the count without a carry into the flags.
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

        // Once the drain starts, only the last release consumes the stripe's token.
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
        assert!(w & STRIPE_COUNT_MASK != 0);
        assert!(w & STRIPE_DRAINING == 0 || w & STRIPE_ENABLED == 0);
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
        assert!(w & STRIPE_ENABLED != 0 && w & STRIPE_DRAINING == 0);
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

/// Each stripe starts on a 128-byte boundary. Each word tracks one chunk.
/// The low 30 bits count holds. Bit 31 enables fast acquisition.
/// Bit 30 transfers a drain token to the last reader after eviction.
#[repr(align(128))]
struct StripeWordBlock([AtomicU32; Self::WORDS]);

#[cfg(not(any(all(loom, test), all(feature = "shuttle", any(test, t4_simulated)))))]
const _: () = assert!(size_of::<StripeWordBlock>() == 128 && align_of::<StripeWordBlock>() == 128);

impl StripeWordBlock {
    #[cfg(all(loom, test))]
    const WORDS: usize = 2;
    #[cfg(not(all(loom, test)))]
    const WORDS: usize = 32;

    fn new() -> Self {
        Self(std::array::from_fn(|_| AtomicU32::new(0)))
    }
}

/// Lifecycle state for a chunk's shared `ChunkTable` hold and `CallerPins` budget slot.
#[repr(align(128))]
struct ChunkCtrl {
    phase: AtomicU32,
    pending_drains: AtomicU32,
    enabled_mask: AtomicU64,
    token_owners: AtomicU32,
    // Zero marks a cold lease. One permits promotion. Larger values delay readmission.
    promotion_delay: AtomicU32,
}

#[cfg(not(any(all(loom, test), all(feature = "shuttle", any(test, t4_simulated)))))]
const _: () = assert!(size_of::<ChunkCtrl>() == 128 && align_of::<ChunkCtrl>() == 128);

impl ChunkCtrl {
    const UNSTRIPED: u32 = 0;
    const ENABLING: u32 = 1;
    const STRIPED: u32 = 2;
    const DRAINING: u32 = 3;

    fn new() -> Self {
        Self {
            phase: AtomicU32::new(Self::UNSTRIPED),
            pending_drains: AtomicU32::new(0),
            enabled_mask: AtomicU64::new(0),
            token_owners: AtomicU32::new(0),
            promotion_delay: AtomicU32::new(0),
        }
    }

    fn enable_stripe(&self, mask: u64, word: &AtomicU32) {
        // A fast reader can enter as soon as the word opens. Publish its bit first.
        // The drain waits for ENABLING to end before it takes the mask.
        self.enabled_mask.store(mask, Ordering::Release);
        let prev = word.fetch_add(STRIPE_ENABLED | 1, Ordering::Release);
        debug_assert_eq!(prev & (STRIPE_ENABLED | STRIPE_DRAINING), 0);
        self.phase.store(Self::STRIPED, Ordering::Release);
    }

    fn is_pinned(&self, stripe_pinned: impl Fn(usize) -> bool) -> bool {
        let owners = self.token_owners.load(Ordering::Acquire);
        if owners & UNSTRIPED_OWNER != 0 {
            return true;
        }
        // The striped owner holds its token from before the first stripe opens
        // until the last stripe drains.
        if owners & STRIPED_OWNER == 0 {
            return false;
        }

        let mask = self.enabled_mask.load(Ordering::Acquire);
        if mask != 0 {
            let mut bits = mask;
            while bits != 0 {
                let stripe = bits.trailing_zeros() as usize;
                bits &= bits - 1;
                if stripe_pinned(stripe) {
                    return true;
                }
            }
            // A reader can open another stripe and then release the last hold on an old stripe.
            // Check the mask after the scan before we report an idle chunk.
            if self.enabled_mask.load(Ordering::Acquire) == mask {
                return false;
            }
        }
        // A drain clears the mask before the last reader releases its hold.
        (0..CallerPins::STRIPE_COUNT).any(stripe_pinned)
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
    #[cfg(all(loom, test))]
    creator: loom::thread::ThreadId,
    #[cfg(all(loom, test))]
    pool_live: std::sync::Arc<AtomicBool>,
    stripes: Box<[StripeWordBlock]>,
    blocks_per_stripe: usize,
    ctrls: Box<[ChunkCtrl]>,
    free_tokens: AtomicU32,
    reclaim_cursor: AtomicU32,
    reclaim_stride: u32,
    limit: u32,
}

#[cfg(all(loom, test))]
impl Drop for CallerPins {
    fn drop(&mut self) {
        self.pool_live.store(false, Ordering::Release);
    }
}

impl CallerPins {
    #[cfg(all(loom, test))]
    pub(super) const STRIPE_COUNT: usize = 2;
    // Largest prime <= 64 so 2^k stack strides >= 1 MiB are coprime and an 8 MiB main stack
    // plus fifteen 2 MiB worker stacks (~39 MiB span) never wraps onto the main thread's stripe.
    #[cfg(not(all(loom, test)))]
    pub(super) const STRIPE_COUNT: usize = 61;
    pub(super) const UNSTRIPED_SLICE: u8 = u8::MAX;

    pub(super) fn new(chunk_count: u32) -> Self {
        let reserved = (chunk_count / 8).max(1);
        let limit = chunk_count.saturating_sub(reserved);
        let blocks_per_stripe = (chunk_count as usize).div_ceil(StripeWordBlock::WORDS);
        Self {
            #[cfg(all(loom, test))]
            creator: loom::thread::current().id(),
            #[cfg(all(loom, test))]
            pool_live: std::sync::Arc::new(AtomicBool::new(true)),
            stripes: (0..Self::STRIPE_COUNT * blocks_per_stripe)
                .map(|_| StripeWordBlock::new())
                .collect(),
            blocks_per_stripe,
            ctrls: (0..chunk_count).map(|_| ChunkCtrl::new()).collect(),
            free_tokens: AtomicU32::new(limit),
            reclaim_cursor: AtomicU32::new(0),
            reclaim_stride: Self::reclaim_stride(chunk_count),
            limit,
        }
    }

    #[inline]
    fn stripe_word(&self, stripe_idx: usize, chunk: ChunkId) -> &AtomicU32 {
        let index = chunk.index() as usize;
        debug_assert!(index < self.ctrls.len());
        let block = stripe_idx * self.blocks_per_stripe + index / StripeWordBlock::WORDS;
        &self.stripes[block].0[index % StripeWordBlock::WORDS]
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
    pub(super) fn current_stripe(&self) -> usize {
        // The creator and its workers use distinct stripes without extra model state transitions.
        usize::from(loom::thread::current().id() != self.creator)
    }

    #[cfg(not(all(loom, test)))]
    #[inline]
    pub(super) fn current_stripe(&self) -> usize {
        let anchor = 0u8;
        Self::stripe_for_stack((&raw const anchor) as usize)
    }

    #[cfg(not(all(loom, test)))]
    #[inline]
    fn stripe_for_stack(sp: usize) -> usize {
        // 1 MiB regions keep deep frames on one stripe; mod 61 avoids 2^k and main+15x2MiB wraps.
        (sp >> 20) % Self::STRIPE_COUNT
    }

    #[cfg(test)]
    pub(super) fn acquire_enabled_for_test(
        &self,
        stripe_idx: usize,
        chunk: ChunkId,
        block: BlockKey,
        is_published: impl FnOnce(ChunkId, BlockKey) -> bool,
        on_unpin: impl FnOnce(ChunkId),
    ) -> Option<u8> {
        self.acquire_after_probe(
            stripe_idx,
            chunk,
            block,
            STRIPE_ENABLED,
            is_published,
            on_unpin,
        )
    }

    /// Resets per-generation warming hints when `ChunkTable::allocate` hands out a fresh lease.
    #[inline]
    pub(super) fn on_allocate(&self, chunk: ChunkId) {
        self.ctrls[chunk.index() as usize]
            .promotion_delay
            .store(0, Ordering::Relaxed);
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
        #[cfg(all(loom, test))]
        assert!(unsafe { &(*this).pool_live }.load(Ordering::Acquire));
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

    /// Acquire a stripe hold without writes to shared metadata.
    #[inline]
    pub(super) fn try_acquire_striped_on(
        &self,
        stripe_idx: usize,
        chunk: ChunkId,
        block: BlockKey,
        is_published_for: impl FnOnce(ChunkId, BlockKey) -> bool,
        on_unpin: impl FnOnce(ChunkId),
    ) -> Option<u8> {
        let idx = chunk.index() as usize;
        if idx >= self.ctrls.len() {
            return None;
        }
        let word = self.stripe_word(stripe_idx, chunk);
        let observed = word.load(Ordering::Relaxed);
        self.acquire_after_probe(
            stripe_idx,
            chunk,
            block,
            observed,
            is_published_for,
            on_unpin,
        )
    }

    // The probe is only a hint. Eviction can disable the stripe before the increment.
    #[inline]
    #[expect(
        clippy::cast_possible_truncation,
        reason = "The fixed stripe count fits u8."
    )]
    fn acquire_after_probe(
        &self,
        stripe_idx: usize,
        chunk: ChunkId,
        block: BlockKey,
        mut observed: u32,
        is_published_for: impl FnOnce(ChunkId, BlockKey) -> bool,
        on_unpin: impl FnOnce(ChunkId),
    ) -> Option<u8> {
        let word = self.stripe_word(stripe_idx, chunk);
        // A stale probe can miss saturation. Check the count and both flags
        // in the same CAS so no reader can carry into the drain bit.
        loop {
            if observed & (STRIPE_ENABLED | STRIPE_DRAINING) != STRIPE_ENABLED
                || observed & STRIPE_COUNT_MASK == STRIPE_COUNT_MASK
            {
                return None;
            }
            match word.compare_exchange_weak(
                observed,
                observed + 1,
                Ordering::Acquire,
                Ordering::Relaxed,
            ) {
                Ok(_) => break,
                Err(actual) => observed = actual,
            }
        }
        if !is_published_for(chunk, block) {
            self.release_striped(stripe_idx as u8, chunk, on_unpin);
            return None;
        }
        Some(stripe_idx as u8)
    }

    /// Releases one stripe hold acquired via [`Self::try_acquire_striped_on`] or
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
        #[cfg(all(loom, test))]
        assert!(unsafe { &(*this).pool_live }.load(Ordering::Acquire));

        // SAFETY: The hold keeps the word live until the successful CAS.
        // A different reader can free the pool immediately after that step.
        let word: *const AtomicU32 = unsafe { (*this).stripe_word(stripe as usize, chunk) };
        let prev =
            unsafe { &*word }.update(Ordering::AcqRel, Ordering::Relaxed, StripeWord::release);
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
            // The sentinel survives even if the callback drops the last pool share.
            #[cfg(all(loom, test))]
            let live = unsafe { std::sync::Arc::clone(&(*this).pool_live) };
            let _keepalive = on_unpin(chunk);
            #[cfg(all(loom, test))]
            assert!(
                live.load(Ordering::Acquire),
                "pool dropped before final drain"
            );
            if unsafe { Self::finish_striped_drain_raw(ctrl) } {
                unsafe { &(*this).free_tokens }.fetch_add(1, Ordering::Release);
            }
        }
    }

    /// Promotes `chunk` (currently pinned by caller's `ChunkPin` for `block`) into `STRIPED` mode
    /// or joins it if another thread promoted it concurrently. `on_adopted` runs before stripes go
    /// live when this call wins `UNSTRIPED -> STRIPED`.
    #[expect(
        clippy::cast_possible_truncation,
        reason = "The fixed stripe count fits u8."
    )]
    pub(super) fn try_promote_or_join(
        &self,
        chunk: ChunkId,
        block: BlockKey,
        stripe_idx: usize,
        is_published_for: impl Fn(ChunkId, BlockKey) -> bool,
        on_adopted: impl FnOnce(ChunkId),
        on_unpin: impl Fn(ChunkId),
    ) -> PromoteOutcome {
        if self.limit == 0 {
            return PromoteOutcome::Exhausted;
        }
        let bit = 1u64 << stripe_idx;
        let ctrl = &self.ctrls[chunk.index() as usize];
        loop {
            match ctrl.phase.load(Ordering::Acquire) {
                ChunkCtrl::STRIPED => {
                    if ctrl.enabled_mask.load(Ordering::Acquire) & bit != 0 {
                        // Another joiner can publish the bit before it opens the word.
                        // Retry only if this probe saw a closed word. A drain also closes
                        // the word, and the Acquire load then makes the new phase visible.
                        let observed = self.stripe_word(stripe_idx, chunk).load(Ordering::Acquire);
                        if observed == 0 {
                            continue;
                        }
                        return match self.acquire_after_probe(
                            stripe_idx,
                            chunk,
                            block,
                            observed,
                            is_published_for,
                            on_unpin,
                        ) {
                            Some(stripe) => PromoteOutcome::JoinedExisting { stripe },
                            None => PromoteOutcome::Exhausted,
                        };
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
                    if !is_published_for(chunk, block) {
                        ctrl.phase.store(ChunkCtrl::STRIPED, Ordering::Release);
                        return PromoteOutcome::Exhausted;
                    }
                    let mask = ctrl.enabled_mask.load(Ordering::Relaxed);
                    if mask & bit == 0 {
                        ctrl.enable_stripe(mask | bit, self.stripe_word(stripe_idx, chunk));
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
                    if ctrl.promotion_delay.load(Ordering::Relaxed) == 0
                        && ctrl.token_owners.load(Ordering::Acquire) == 0
                    {
                        if !self.try_reserve_token(&on_unpin) {
                            ctrl.phase.store(ChunkCtrl::UNSTRIPED, Ordering::Release);
                            return PromoteOutcome::Exhausted;
                        }
                        on_adopted(chunk);
                        ctrl.promotion_delay.store(1, Ordering::Relaxed);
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
                    ctrl.pending_drains.store(0, Ordering::Relaxed);
                    ctrl.enable_stripe(bit, self.stripe_word(stripe_idx, chunk));
                    fence(Ordering::SeqCst);
                    // Paired with the fence in drain_chunk. Either eviction sees
                    // STRIPED or the promoter sees that eviction cleared PUBLISHED.
                    if !is_published_for(chunk, block) {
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
        fence(Ordering::SeqCst);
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

    /// The caller releases the shared pin if no stripe still owes a drain.
    fn disable_all_stripes(&self, chunk: ChunkId, ctrl: &ChunkCtrl) -> bool {
        let mut mask = ctrl.enabled_mask.swap(0, Ordering::Acquire);
        // Reserve one token per stripe and one for this loop. Each busy
        // stripe transfers its token to the last reader.
        ctrl.pending_drains
            .store(mask.count_ones() + 1, Ordering::Relaxed);
        let mut unused = 1;
        while mask != 0 {
            let stripe_idx = mask.trailing_zeros() as usize;
            mask &= mask - 1;
            let word = self.stripe_word(stripe_idx, chunk);
            let prev = word.update(
                Ordering::AcqRel,
                Ordering::Relaxed,
                StripeWord::begin_drain_stripe,
            );
            if prev & STRIPE_COUNT_MASK == 0 {
                unused += 1;
            }
        }
        ctrl.pending_drains.fetch_sub(unused, Ordering::AcqRel) == unused
    }

    // A multi-stripe drain writes to each donor stripe. Under pressure,
    // defer one small read per extra stripe before the next promotion.
    pub(super) fn defer_small_read(&self, chunk: ChunkId) -> bool {
        let ctrl = &self.ctrls[chunk.index() as usize];
        ctrl.promotion_delay.load(Ordering::Relaxed) > 1
            && ctrl.token_owners.load(Ordering::Acquire) == 0
            && self.free_tokens.load(Ordering::Relaxed) == 0
            && ctrl
                .promotion_delay
                .try_update(Ordering::Relaxed, Ordering::Relaxed, |n| {
                    (n > 1).then(|| n - 1)
                })
                .is_ok()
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
    #[expect(
        clippy::cast_possible_truncation,
        reason = "The tier limits chunk indices and counts to u32."
    )]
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
            let stripes = ctrl.enabled_mask.load(Ordering::Relaxed).count_ones();
            ctrl.promotion_delay.store(stripes, Ordering::Relaxed);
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
            if (self.stripe_word(stripe_idx, chunk).load(Ordering::Relaxed) & STRIPE_COUNT_MASK)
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
            cooperative_yield();
            std::hint::spin_loop();
        }
    }

    /// Counts distinct chunks with live caller slices. A slice that stays live throughout
    /// the call always counts toward its chunk. The scan samples each stripe at a different
    /// instant, so it can miss a handoff between stripes.
    #[expect(
        clippy::cast_possible_truncation,
        reason = "The tier limits chunk indices and counts to u32."
    )]
    pub(super) fn pinned_chunks(&self) -> u32 {
        (0..self.ctrls.len() as u32)
            .map(ChunkId::new)
            .filter(|&chunk| {
                self.ctrls[chunk.index() as usize].is_pinned(|stripe| {
                    let word = self.stripe_word(stripe, chunk).load(Ordering::Acquire);
                    (word & (STRIPE_ENABLED | STRIPE_DRAINING)) != 0
                        && (word & STRIPE_COUNT_MASK) > 0
                })
            })
            .count() as u32
    }

    #[cfg(all(loom, test, not(feature = "shuttle")))]
    fn warm_for_test(&self, chunk: ChunkId) {
        self.ctrls[chunk.index() as usize]
            .promotion_delay
            .store(1, Ordering::Relaxed);
    }

    #[cfg(test)]
    pub(super) fn limit(&self) -> u32 {
        self.limit
    }
}

const _: () = assert!(CallerPins::STRIPE_COUNT <= u64::BITS as usize);
const _: () = assert!(CallerPins::STRIPE_COUNT < CallerPins::UNSTRIPED_SLICE as usize);

#[cfg(test)]
mod stripe_word_tests {
    use std::sync::atomic::AtomicU32;
    use std::sync::atomic::Ordering;

    use super::*;

    #[test]
    fn invalid_updates_leave_the_word_unchanged() {
        let check = |initial, update: fn(u32) -> u32| {
            let word = AtomicU32::new(initial);
            let result = std::panic::catch_unwind(|| {
                word.update(Ordering::AcqRel, Ordering::Relaxed, update)
            });
            assert!(result.is_err(), "accepted stripe word {initial:#x}");
            assert_eq!(word.load(Ordering::Relaxed), initial);
        };
        for flags in [
            0,
            STRIPE_ENABLED,
            STRIPE_DRAINING,
            STRIPE_ENABLED | STRIPE_DRAINING,
        ] {
            check(flags, StripeWord::release);
            if flags != STRIPE_ENABLED {
                check(flags, StripeWord::begin_drain_stripe);
                check(flags | 1, StripeWord::begin_drain_stripe);
            }
        }
        check(STRIPE_ENABLED | STRIPE_DRAINING | 1, StripeWord::release);
    }
}

#[cfg(test)]
#[cfg(all(loom, not(feature = "shuttle")))]
mod loom_tests;
#[cfg(test)]
#[cfg(not(loom))]
mod tests;
