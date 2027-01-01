use std::num::NonZeroU32;
use std::sync::PoisonError;
use std::sync::atomic::AtomicU32 as StdAtomicU32;

use super::free_chunks::FreeChunks;
use crate::cache::BLOCK_SIZE;
use crate::cache::BlockKey;
use crate::cache::ChunkId;
use crate::io::sync::Arc;
use crate::io::sync::Mutex;
use crate::io::sync::MutexGuard;
use crate::io::sync::atomic::AtomicU32;
use crate::io::sync::atomic::AtomicU64;
use crate::io::sync::atomic::Ordering;
use crate::io::sync::atomic::fence;

#[cfg(any(
    all(test, feature = "shuttle"),
    feature = "__fuzz",
    feature = "simulation"
))]
#[derive(Debug)]
pub(in crate::cache::storage) enum ChunkAtRestError {
    Held(ChunkId),
    Releasing(ChunkId),
    Invariant(String),
}

pub(in crate::cache::storage) struct ChunkTable {
    free: Mutex<FreeChunks>,
    free_count: StdAtomicU32,
    slots: Box<[ChunkSlot]>,
}

impl ChunkTable {
    const PUBLISHED: u32 = 1 << 31;
    const ACTIVE: u32 = 1 << 30;
    const READERS: u32 = Self::ACTIVE - 1;
    #[expect(
        clippy::cast_possible_truncation,
        reason = "The fixed page and block sizes fit the destination type."
    )]
    const FULL_CHUNK_LEN: NonZeroU32 =
        NonZeroU32::new(BLOCK_SIZE as u32).expect("a chunk has bytes");

    pub(in crate::cache::storage) fn new(chunk_count: u32) -> Self {
        Self {
            free: Mutex::new(FreeChunks::new(chunk_count)),
            free_count: StdAtomicU32::new(chunk_count),
            slots: (0..chunk_count).map(|_| ChunkSlot::new()).collect(),
        }
    }

    #[expect(
        clippy::cast_possible_truncation,
        reason = "The tier limits chunk indices and counts to u32."
    )]
    pub(in crate::cache::storage) fn chunk_count(&self) -> u32 {
        // `new` made one slot per chunk of a `u32` count.
        self.slots.len() as u32
    }

    pub(in crate::cache::storage) fn free_count(&self) -> u32 {
        self.free_count.load(Ordering::Relaxed)
    }

    #[cfg(any(
        all(test, feature = "shuttle"),
        feature = "__fuzz",
        feature = "simulation"
    ))]
    pub(in crate::cache::storage) fn blocks_at_rest(
        &self,
    ) -> Result<Vec<Option<BlockKey>>, ChunkAtRestError> {
        let free = self.free_chunks();
        (0..self.chunk_count())
            .map(ChunkId::new)
            .map(|chunk| {
                let slot = self.slot(chunk);
                // Acquire: sees the owner its writer published.
                let state = slot.state.load(Ordering::Acquire);
                if state & Self::READERS != 0 {
                    return Err(ChunkAtRestError::Held(chunk));
                }
                match (state & Self::PUBLISHED != 0, free.is_free(chunk)) {
                    (true, false) if state & Self::ACTIVE != 0 => Ok(Some(slot.owner())),
                    (false, true) if state & Self::ACTIVE == 0 => Ok(None),
                    // `unpin_slot` dropped the last reader of an unpublished chunk and is waiting
                    // on `self.free` to clear `ACTIVE` and return the chunk to `FreeChunks`.
                    (false, false) if state == Self::ACTIVE => {
                        Err(ChunkAtRestError::Releasing(chunk))
                    }
                    (true, true) => Err(ChunkAtRestError::Invariant(format!(
                        "{chunk:?} holds a block, yet is free"
                    ))),
                    _ => Err(ChunkAtRestError::Invariant(format!(
                        "{chunk:?} is taken, though it holds no block and nothing holds it"
                    ))),
                }
            })
            .collect()
    }

    #[cfg(all(unix, feature = "__fuzz"))]
    pub(in crate::cache::storage) fn restore(&self, chunk: ChunkId, block: BlockKey) {
        self.restore_many([(chunk, block)]);
    }

    /// Only as the cache opens, before anything else holds a chunk.
    pub(in crate::cache::storage) fn restore_many(
        &self,
        blocks: impl IntoIterator<Item = (ChunkId, BlockKey)>,
    ) {
        let mut free = self.free_chunks();
        for (chunk, block) in blocks {
            free.take(chunk);
            let slot = self.slot(chunk);
            slot.set_owner(block);
            slot.set_initialized_len(Self::FULL_CHUNK_LEN);
            // Release: owner and length come before any pin that sees `PUBLISHED`.
            slot.state
                .store(Self::PUBLISHED | Self::ACTIVE, Ordering::Release);
        }
        self.free_count.store(free.free_count(), Ordering::Relaxed);
    }

    pub(in crate::cache::storage) fn close(&self) {
        self.free_chunks().close();
    }

    pub(in crate::cache::storage) fn is_closed(&self) -> bool {
        self.free_chunks().is_closed()
    }

    pub(in crate::cache::storage) fn allocate(&self) -> Option<ChunkLease<'_>> {
        let mut free = self.free_chunks();
        let chunk = free.allocate()?;
        Some(self.activate_lease(free, chunk))
    }

    /// A pin cannot return a chunk between the two scans or before the count on a miss.
    pub(in crate::cache::storage) fn allocate_masked(
        &self,
        skip_if_free_at_most: Option<u32>,
        preferred: (usize, impl Fn(usize) -> u64),
        fallback: (usize, impl Fn(usize) -> u64),
        accept: impl FnMut(ChunkId) -> bool,
    ) -> Result<ChunkLease<'_>, u32> {
        let mut free = self.free_chunks();
        let chunk = free.allocate_masked(skip_if_free_at_most, preferred, fallback, accept)?;
        Ok(self.activate_lease(free, chunk))
    }

    fn activate_lease(&self, free: MutexGuard<'_, FreeChunks>, chunk: ChunkId) -> ChunkLease<'_> {
        // Set `ACTIVE` while holding `free` so `blocks_at_rest` never observes `!is_free` with
        // `state == 0`, while preserving any transient speculative `pin` count unwinding on slot.
        let prev = self
            .slot(chunk)
            .state
            .fetch_add(Self::ACTIVE | 1, Ordering::Relaxed);
        self.free_count.store(free.free_count(), Ordering::Relaxed);
        drop(free);
        assert_eq!(prev & !Self::READERS, 0, "{chunk:?} allocated while active");
        assert!(
            prev & Self::READERS < Self::READERS / 2,
            "{chunk:?} has too many holders"
        );
        ChunkLease { table: self, chunk }
    }

    #[inline]
    pub(in crate::cache::storage) fn pin_block(
        &self,
        chunk: ChunkId,
        block: BlockKey,
    ) -> Option<ChunkPin<'_>> {
        self.pin(chunk).filter(|pin| pin.block() == block)
    }

    #[inline]
    pub(in crate::cache::storage) fn pin(&self, chunk: ChunkId) -> Option<ChunkPin<'_>> {
        let slot = self.slot_checked(chunk)?;
        if slot.state.load(Ordering::Relaxed) & Self::PUBLISHED == 0 {
            return None;
        }
        // Acquire synchronizes with `publish` to observe the owner, initialized length, and bytes.
        let prev = slot.state.fetch_add(1, Ordering::Acquire);
        assert!(
            prev & Self::READERS < Self::READERS / 2,
            "{chunk:?} has too many readers"
        );
        if prev & Self::PUBLISHED == 0 {
            self.unpin_slot(chunk, slot);
            return None;
        }
        Some(ChunkPin {
            table: self,
            chunk,
            block: slot.owner(),
        })
    }

    /// Fast check whether `chunk` currently has `PUBLISHED` set without a `SeqCst` index fence.
    #[inline]
    pub(in crate::cache::storage) fn has_published_flag(&self, chunk: ChunkId) -> bool {
        self.slots
            .get(chunk.index() as usize)
            .is_some_and(|slot| slot.state.load(Ordering::Acquire) & Self::PUBLISHED != 0)
    }

    /// The caller holds a direct or shared pin, so the owner cannot change.
    #[inline]
    pub(in crate::cache::storage) fn has_published_block(
        &self,
        chunk: ChunkId,
        block: BlockKey,
    ) -> bool {
        let slot = self.slot(chunk);
        slot.state.load(Ordering::Acquire) & Self::PUBLISHED != 0 && slot.owner() == block
    }

    /// Initialized byte length of a currently pinned chunk.
    #[inline]
    pub(in crate::cache::storage) fn initialized_len(&self, chunk: ChunkId) -> NonZeroU32 {
        self.slot(chunk).initialized_len()
    }

    /// Closes `chunk` while caller holds an active shared or direct pin (`READERS >= 1`).
    pub(in crate::cache::storage) fn unpublish_pinned(&self, chunk: ChunkId) -> bool {
        self.unpublish(chunk)
    }

    /// Releases a shared hold previously donated from a [`ChunkPin`] via `std::mem::forget`.
    #[inline]
    pub(in crate::cache::storage) fn release_shared_hold(&self, chunk: ChunkId) {
        self.unpin(chunk);
    }

    /// Creates an [`OwnedChunkHold`] for a chunk already held via a striped caller pin.
    pub(in crate::cache::storage) fn hold_owned_pinned<T: ChunkTier>(
        &self,
        chunk: ChunkId,
        tier: &Arc<T>,
    ) -> OwnedChunkHold<T> {
        OwnedChunkHold::new(self, chunk, tier)
    }

    /// Whether `chunk` currently has `PUBLISHED` set. Callers relying on `true` to guard against
    /// concurrent eviction must still hold a [`ChunkPin`] (`READERS >= 1`) so `chunk` cannot be
    /// freed and republished meanwhile.
    pub(in crate::cache::storage) fn is_published(&self, chunk: ChunkId) -> bool {
        // SeqCst fence + Acquire: pairs with `unpublish`'s SeqCst fence so `BlockTable::install`
        // followed by `is_published` cannot miss `!PUBLISHED` when a concurrent `unpublish`
        // followed by `BlockTable::remove_if` saw no entry (including an empty-root Acquire load).
        fence(Ordering::SeqCst);
        self.has_published_flag(chunk)
    }

    fn publish(&self, chunk: ChunkId, block: BlockKey, initialized_len: NonZeroU32) {
        debug_assert!(
            initialized_len.get() as usize <= BLOCK_SIZE,
            "published length {initialized_len} exceeds chunk size"
        );
        let slot = self.slot(chunk);
        slot.set_owner(block);
        slot.set_initialized_len(initialized_len);
        // AcqRel: publishes owner/length/bytes before any pin sees `PUBLISHED` and orders transitions.
        let state = slot.state.fetch_or(Self::PUBLISHED, Ordering::AcqRel);
        assert_eq!(
            state & Self::PUBLISHED,
            0,
            "{chunk:?} published while it holds a block"
        );
    }

    fn add_holder(&self, chunk: ChunkId) {
        // Relaxed: the caller's hold already orders the chunk for it.
        let state = self.slot(chunk).state.fetch_add(1, Ordering::Relaxed);
        assert_ne!(
            state & Self::READERS,
            Self::READERS,
            "{chunk:?} has too many holders"
        );
    }

    /// Capacity replacement can reuse a slot only if the eviction pin stands alone.
    fn unpublish_if_sole_holder(&self, chunk: ChunkId) -> bool {
        let closed = self
            .slot(chunk)
            .state
            .compare_exchange(
                Self::ACTIVE | Self::PUBLISHED | 1,
                Self::ACTIVE | 1,
                Ordering::AcqRel,
                Ordering::Relaxed,
            )
            .is_ok();
        if closed {
            // Pair with the index publication fence, as in unpublish.
            fence(Ordering::SeqCst);
        }
        closed
    }

    fn unpublish(&self, chunk: ChunkId) -> bool {
        // AcqRel + SeqCst fence: pairs with `is_published` so `unpublish` -> `remove_if` and
        // `BlockTable::install` -> `is_published` establish Dekker ordering across `BlockTable`.
        let state = self
            .slot(chunk)
            .state
            .fetch_and(!Self::PUBLISHED, Ordering::AcqRel);
        let closed = state & Self::PUBLISHED != 0;
        if closed {
            fence(Ordering::SeqCst);
        }
        closed
    }

    #[inline]
    fn unpin(&self, chunk: ChunkId) {
        self.unpin_slot(chunk, self.slot(chunk));
    }

    #[inline]
    fn unpin_slot(&self, chunk: ChunkId, slot: &ChunkSlot) {
        // Release: this holder is done with the chunk before it is freed.
        // Acquire: if this call frees it, so is every other holder.
        let state = slot.state.fetch_sub(1, Ordering::AcqRel);
        debug_assert_ne!(
            state & Self::READERS,
            0,
            "{chunk:?} released more than held"
        );
        if state == (Self::ACTIVE | 1) {
            let mut free = self.free_chunks();
            if slot
                .state
                .compare_exchange(Self::ACTIVE, 0, Ordering::AcqRel, Ordering::Relaxed)
                .is_ok()
            {
                free.free(chunk);
                self.free_count.store(free.free_count(), Ordering::Relaxed);
            }
        }
    }

    #[inline]
    fn slot_checked(&self, chunk: ChunkId) -> Option<&ChunkSlot> {
        self.slots.get(chunk.index() as usize)
    }

    #[inline]
    fn slot(&self, chunk: ChunkId) -> &ChunkSlot {
        &self.slots[chunk.index() as usize]
    }

    fn free_chunks(&self) -> MutexGuard<'_, FreeChunks> {
        // `FreeChunks` checks each change before making it: a panic leaves it whole.
        self.free.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

struct ChunkSlot {
    state: AtomicU32,
    /// Whole-page byte length written before publish (`PAGE_SIZE..=BLOCK_SIZE`), occupying the
    /// 4-byte alignment gap before `owner`.
    initialized_bytes: AtomicU32,
    /// Set while unpublished, read while pinned: atomic only to share it without `unsafe`.
    owner: AtomicU64,
}

#[cfg(not(any(all(loom, test), all(feature = "shuttle", any(test, t4_simulated)))))]
const _: () = assert!(size_of::<ChunkSlot>() == 16);

impl ChunkSlot {
    fn new() -> Self {
        Self {
            state: AtomicU32::new(0),
            initialized_bytes: AtomicU32::new(ChunkTable::FULL_CHUNK_LEN.get()),
            owner: AtomicU64::new(0),
        }
    }

    fn owner(&self) -> BlockKey {
        BlockKey::from_packed(self.owner.load(Ordering::Relaxed))
    }

    fn set_owner(&self, block: BlockKey) {
        self.owner.store(block.packed(), Ordering::Relaxed);
    }

    #[expect(clippy::expect_used, reason = "Each published chunk contains data.")]
    fn initialized_len(&self) -> NonZeroU32 {
        NonZeroU32::new(self.initialized_bytes.load(Ordering::Relaxed))
            .expect("published chunk length is non-zero")
    }

    fn set_initialized_len(&self, len: NonZeroU32) {
        self.initialized_bytes.store(len.get(), Ordering::Relaxed);
    }
}

pub(in crate::cache::storage) struct ChunkLease<'table> {
    table: &'table ChunkTable,
    chunk: ChunkId,
}

impl<'table> ChunkLease<'table> {
    pub(in crate::cache::storage) fn chunk(&self) -> ChunkId {
        self.chunk
    }

    pub(in crate::cache::storage) fn hold_owned<T: ChunkTier>(
        &self,
        tier: &Arc<T>,
    ) -> OwnedChunkHold<T> {
        OwnedChunkHold::new(self.table, self.chunk, tier)
    }

    pub(in crate::cache::storage) fn publish(self, block: BlockKey) -> ChunkPin<'table> {
        self.publish_with_len(block, ChunkTable::FULL_CHUNK_LEN)
    }

    #[expect(
        clippy::mem_forget,
        reason = "The new pin takes ownership of the lease."
    )]
    pub(in crate::cache::storage) fn publish_with_len(
        self,
        block: BlockKey,
        initialized_len: NonZeroU32,
    ) -> ChunkPin<'table> {
        let (table, chunk) = (self.table, self.chunk);
        // The lease's count goes on as the pin's.
        std::mem::forget(self);
        table.publish(chunk, block, initialized_len);
        ChunkPin {
            table,
            chunk,
            block,
        }
    }
}

impl Drop for ChunkLease<'_> {
    fn drop(&mut self) {
        self.table.unpin(self.chunk);
    }
}

pub(in crate::cache::storage) struct ChunkPin<'table> {
    table: &'table ChunkTable,
    chunk: ChunkId,
    block: BlockKey,
}

impl ChunkPin<'_> {
    #[inline]
    pub(in crate::cache::storage) fn chunk(&self) -> ChunkId {
        self.chunk
    }

    #[inline]
    pub(in crate::cache::storage) fn block(&self) -> BlockKey {
        self.block
    }

    #[inline]
    pub(in crate::cache::storage) fn initialized_len(&self) -> NonZeroU32 {
        self.table.slot(self.chunk).initialized_len()
    }

    pub(in crate::cache::storage) fn hold_owned<T: ChunkTier>(
        &self,
        tier: &Arc<T>,
    ) -> OwnedChunkHold<T> {
        OwnedChunkHold::new(self.table, self.chunk, tier)
    }

    pub(in crate::cache::storage) fn is_published(&self) -> bool {
        self.table.is_published(self.chunk)
    }

    pub(in crate::cache::storage) fn unpublish_if_sole_holder(&self) -> bool {
        self.table.unpublish_if_sole_holder(self.chunk)
    }

    pub(in crate::cache::storage) fn unpublish(&self) -> bool {
        self.table.unpublish(self.chunk)
    }
}

impl Drop for ChunkPin<'_> {
    #[inline]
    fn drop(&mut self) {
        self.table.unpin(self.chunk);
    }
}

pub(in crate::cache::storage) trait ChunkTier:
    Send + Sync + 'static
{
    fn chunk_table(&self) -> &ChunkTable;
}

/// Keeps its tier alive: a direct I/O can outlive the future that started it.
pub(in crate::cache::storage) struct OwnedChunkHold<T: ChunkTier> {
    tier: Arc<T>,
    chunk: ChunkId,
}

impl<T: ChunkTier> OwnedChunkHold<T> {
    fn new(table: &ChunkTable, chunk: ChunkId, tier: &Arc<T>) -> Self {
        assert!(
            std::ptr::eq(table, tier.chunk_table()),
            "a hold names the tier its chunk is in"
        );
        table.add_holder(chunk);
        Self {
            tier: Arc::clone(tier),
            chunk,
        }
    }
}

impl<T: ChunkTier> Drop for OwnedChunkHold<T> {
    fn drop(&mut self) {
        self.tier.chunk_table().unpin(self.chunk);
    }
}

#[cfg(test)]
#[cfg(not(feature = "shuttle"))]
mod tests {
    use super::*;
    use crate::cache::FileVersionId;

    impl ChunkTier for ChunkTable {
        fn chunk_table(&self) -> &ChunkTable {
            self
        }
    }

    fn block(file: u64) -> BlockKey {
        BlockKey::new(FileVersionId::new(file), 0)
    }

    #[cfg(not(loom))]
    #[test]
    fn concurrent_pins_and_owned_holds_delay_reuse() {
        let table = Arc::new(ChunkTable::new(1));
        let chunk = ChunkId::new(0);
        for generation in 1..=3 {
            let key = block(generation);
            let writer = table.allocate().unwrap().publish(key);
            assert_eq!(writer.chunk(), chunk);
            assert!(table.pin_block(chunk, block(generation - 1)).is_none());

            let pinned = std::sync::Barrier::new(3);
            std::thread::scope(|scope| {
                for by_key in [false, true] {
                    let table = &table;
                    let pinned = &pinned;
                    scope.spawn(move || {
                        let reader = if by_key {
                            table.pin_block(chunk, key)
                        } else {
                            table.pin(chunk)
                        };
                        pinned.wait();
                        let reader = reader.unwrap();
                        let hold = reader.hold_owned(table);
                        assert_eq!(reader.block(), key);
                        drop(reader);
                        assert!(table.allocate().is_none());
                        drop(hold);
                    });
                }
                pinned.wait();
                assert!(table.unpublish_pinned(chunk));
                drop(writer);
                assert!(table.pin(chunk).is_none());
            });
            assert_eq!(table.free_count(), 1);
        }
    }

    #[test]
    fn allocates_until_exhausted_and_a_dropped_lease_frees() {
        for count in [3, 16, 20, 64, 70] {
            let table = ChunkTable::new(count);
            let leases: Vec<_> = std::iter::from_fn(|| table.allocate()).collect();
            assert_eq!(leases.len(), count as usize);
            assert!(table.allocate().is_none());
            assert_eq!(table.free_count(), 0);
            drop(leases);
            assert_eq!(table.free_count(), count);
        }
    }

    #[test]
    fn a_published_chunk_pins_for_its_block_only() {
        let table = ChunkTable::new(2);
        let len = NonZeroU32::new(4096).unwrap();
        let chunk = table
            .allocate()
            .unwrap()
            .publish_with_len(block(1), len)
            .chunk();
        assert_eq!(table.free_count(), 1, "published, with no reader, it stays");
        let pin = table.pin_block(chunk, block(1)).unwrap();
        assert_eq!(pin.block(), block(1));
        assert_eq!(pin.initialized_len(), len);
        assert!(table.pin_block(chunk, block(2)).is_none(), "a stale entry");
        assert!(table.pin(ChunkId::new(1)).is_none(), "a free chunk");
    }

    #[test]
    fn a_held_pin_keeps_an_unpublished_chunk_from_being_freed() {
        let table = ChunkTable::new(1);
        let chunk = table.allocate().unwrap().publish(block(1)).chunk();
        let reader = table.pin_block(chunk, block(1)).unwrap();

        let evictor = table.pin(chunk).unwrap();
        assert!(reader.is_published());
        assert!(evictor.is_published());
        assert!(evictor.unpublish());
        assert!(!reader.is_published());
        assert!(!evictor.is_published());
        assert!(!evictor.unpublish(), "one eviction goes on");
        drop(evictor);
        assert!(table.pin(chunk).is_none(), "no new pin once unpublished");
        assert_eq!(table.free_count(), 0, "the reader still holds it");
        assert!(table.allocate().is_none());

        drop(reader);
        assert_eq!(table.free_count(), 1);
        let reused = table.allocate().unwrap().publish(block(2));
        assert_eq!(reused.chunk(), chunk);
        assert!(table.pin_block(chunk, block(1)).is_none());
    }

    #[test]
    fn a_hold_for_io_outlives_its_lease() {
        let table = Arc::new(ChunkTable::new(1));
        let lease = table.allocate().unwrap();
        let hold = lease.hold_owned(&table);
        drop(lease);
        assert_eq!(table.free_count(), 0, "the write is still in flight");
        assert!(table.pin(ChunkId::new(0)).is_none(), "never published");
        drop(hold);
        assert_eq!(table.free_count(), 1);
    }

    #[test]
    fn a_hold_for_io_outlives_the_close_and_the_pin() {
        let table = Arc::new(ChunkTable::new(1));
        let chunk = table.allocate().unwrap().publish(block(1)).chunk();
        let pin = table.pin(chunk).unwrap();
        let hold = pin.hold_owned(&table);
        assert!(!pin.unpublish_if_sole_holder());
        assert!(pin.is_published());
        assert!(pin.unpublish());
        drop(pin);
        assert_eq!(table.free_count(), 0, "the read is still in flight");
        drop(hold);
        assert_eq!(table.free_count(), 1);
    }

    #[test]
    fn a_lease_published_keeps_its_holds() {
        let table = Arc::new(ChunkTable::new(1));
        let lease = table.allocate().unwrap();
        let hold = lease.hold_owned(&table);
        let pin = lease.publish(block(1));
        assert!(pin.unpublish());
        drop(pin);
        assert_eq!(table.free_count(), 0);
        drop(hold);
        assert_eq!(table.free_count(), 1);
    }

    #[test]
    fn pin_and_pin_block_return_none_for_out_of_bounds_chunk_ids() {
        let table = ChunkTable::new(2);
        let _published = table.allocate().unwrap().publish(block(1));
        for out_of_bounds in [ChunkId::new(2), ChunkId::new(100), ChunkId::new(u32::MAX)] {
            assert!(table.pin(out_of_bounds).is_none());
            assert!(table.pin_block(out_of_bounds, block(1)).is_none());
        }

        let empty = ChunkTable::new(0);
        for out_of_bounds in [ChunkId::new(0), ChunkId::new(u32::MAX)] {
            assert!(empty.pin(out_of_bounds).is_none());
            assert!(empty.pin_block(out_of_bounds, block(1)).is_none());
        }
    }

    #[test]
    #[should_panic(expected = "names the tier")]
    fn a_hold_on_another_tiers_chunk_panics() {
        let (table, other) = (ChunkTable::new(1), Arc::new(ChunkTable::new(1)));
        let lease = table.allocate().unwrap();
        let _hold = lease.hold_owned(&other);
    }
}

#[cfg(test)]
#[cfg(all(loom, not(feature = "shuttle")))]
mod loom_tests {
    use loom::cell::UnsafeCell;
    use loom::sync::Arc;
    use loom::thread;

    use super::*;
    use crate::cache::FileVersionId;
    use crate::cache::storage::index::Location;

    fn block(file: u64) -> BlockKey {
        BlockKey::new(FileVersionId::new(file), 0)
    }

    // Single-key model of `BlockTable` + memory/disk `ChunkTable` mirroring the step order in
    // `Tiers::retire_versions_locked`, `Tiers::evict_memory_reader`, `Tiers::cache_landed`, and
    // `Tiers::write_disk_batch`.
    //
    // Model boundaries: `index` uses a `loom::sync::Mutex` (stronger than `BlockTable`'s
    // latch-free reads; weak-memory fence ordering is checked separately by
    // `loom_publish_unpublish_and_is_published_never_leaves_stale_index`), and `CallerPins`
    // stripes plus the persistence-log lock (which only removes interleavings) are omitted.
    struct TierIndexModel {
        index: Mutex<Option<Location>>,
        memory: ChunkTable,
        disk: ChunkTable,
    }

    impl TierIndexModel {
        fn source() -> Location {
            Location::Memory(ChunkId::new(0))
        }

        fn with_published_memory_block() -> Arc<Self> {
            let memory = ChunkTable::new(1);
            drop(memory.allocate().unwrap().publish(block(1)));
            Arc::new(Self {
                index: Mutex::new(Some(Self::source())),
                memory,
                disk: ChunkTable::new(1),
            })
        }

        fn insert_if_absent(&self, location: Location) -> bool {
            let mut index = self.index.lock().unwrap();
            if index.is_some() {
                return false;
            }
            *index = Some(location);
            true
        }

        fn replace_if(&self, from: Location, to: Location) -> bool {
            let mut index = self.index.lock().unwrap();
            if *index != Some(from) {
                return false;
            }
            *index = Some(to);
            true
        }

        fn remove_if(&self, location: Location) {
            let mut index = self.index.lock().unwrap();
            if *index == Some(location) {
                *index = None;
            }
        }

        fn remove_version_with(&self, evict: impl FnOnce(Location)) {
            let removed = self.index.lock().unwrap().take();
            if let Some(location) = removed {
                evict(location);
            }
        }

        fn evict(&self, location: Location) {
            let (table, chunk) = match location {
                Location::Memory(chunk) => (&self.memory, chunk),
                Location::Disk(chunk) => (&self.disk, chunk),
            };
            if let Some(pin) = table.pin_block(chunk, block(1))
                && pin.unpublish()
            {
                self.remove_if(location);
            }
        }

        fn retire(cache: Arc<Self>) -> thread::JoinHandle<()> {
            thread::spawn(move || cache.remove_version_with(|location| cache.evict(location)))
        }
    }

    #[test]
    fn loom_retire_unindex_then_pinned_evict_races_stale_refill() {
        loom::model(|| {
            let cache = TierIndexModel::with_published_memory_block();
            let retirement = TierIndexModel::retire(cache.clone());
            cache.evict(TierIndexModel::source());
            if let Some(lease) = cache.memory.allocate() {
                let pin = lease.publish(block(1));
                assert!(cache.insert_if_absent(TierIndexModel::source()));
                if !pin.is_published() {
                    cache.remove_if(TierIndexModel::source());
                }
            }
            retirement.join().unwrap();
            let pin = cache.memory.pin(ChunkId::new(0));
            assert_eq!(
                *cache.index.lock().unwrap(),
                pin.as_ref().map(|p| Location::Memory(p.chunk()))
            );
            if let Some(pin) = pin {
                assert_eq!(pin.block(), block(1));
            } else {
                assert_eq!(cache.memory.free_count(), 1);
            }
        });
    }

    #[test]
    fn loom_retire_unindex_prevents_concurrent_tier_move_survival() {
        loom::model(|| {
            let cache = TierIndexModel::with_published_memory_block();
            let retirement = TierIndexModel::retire(cache.clone());
            if let Some(source) = cache.memory.pin_block(ChunkId::new(0), block(1)) {
                let destination = cache.disk.allocate().unwrap().publish(block(1));
                let to = Location::Disk(destination.chunk());
                if cache.replace_if(TierIndexModel::source(), to) {
                    source.unpublish();
                    if !destination.is_published() {
                        cache.remove_if(to);
                    }
                } else {
                    destination.unpublish();
                }
            }
            retirement.join().unwrap();
            assert_eq!(*cache.index.lock().unwrap(), None);
            assert_eq!(cache.memory.free_count(), 1);
            assert_eq!(cache.disk.free_count(), 1);
        });
    }

    #[test]
    fn loom_has_published_block_rejects_recycled_chunk_aba() {
        loom::model(|| {
            let table = Arc::new(ChunkTable::new(1));
            let (a, b) = (block(1), block(2));
            let old = table.allocate().unwrap().publish(a);
            let chunk = old.chunk();
            assert!(table.has_published_block(chunk, a));

            // The payload identifies the generation independently of the atomic owner field.
            let payload = Arc::new(loom::cell::Cell::new(a));
            let reader_payload = payload.clone();
            let reader_table = table.clone();
            let reader = thread::spawn(move || {
                // The index lookup for A can precede reuse. Only a pin protects the owner check.
                if let Some(pin) = reader_table.pin(chunk) {
                    let owner = reader_payload.get();
                    assert_eq!(pin.block(), owner);
                    // A can lose publication under the pin. B stays published until join.
                    if reader_table.has_published_block(chunk, a) {
                        assert_eq!(owner, a);
                    }
                    assert_eq!(reader_table.has_published_block(chunk, b), owner == b);
                }
            });

            assert!(old.unpublish());
            assert!(!table.has_published_block(chunk, a));
            drop(old);
            let recycle = || {
                let lease = table.allocate()?;
                assert_eq!(lease.chunk(), chunk);
                assert!(!table.has_published_block(chunk, a));
                assert!(!table.has_published_block(chunk, b));
                payload.set(b);
                Some(lease.publish(b))
            };
            let new = recycle();
            reader.join().unwrap();
            // A reader of A can delay reuse until it releases its pin.
            let new = new.or_else(recycle).unwrap();
            assert!(!table.has_published_block(chunk, a));
            assert!(table.has_published_block(chunk, b));
            assert!(new.unpublish());
            assert!(!table.has_published_block(chunk, b));
        });
    }

    #[test]
    fn loom_publish_pin_unpublish_and_reallocate_preserves_ownership() {
        loom::model(|| {
            let table = Arc::new(ChunkTable::new(1));
            let payload = Arc::new(UnsafeCell::new(0u64));
            let len_4k = NonZeroU32::new(4096).unwrap();

            let lease = table.allocate().unwrap();
            let chunk = lease.chunk();
            // SAFETY: exclusive lease holder before publishing.
            payload.with_mut(|slot| unsafe { *slot = 1 });
            drop(lease.publish(block(1)));

            let reader_table = Arc::clone(&table);
            let reader_payload = Arc::clone(&payload);
            let reader = thread::spawn(move || {
                if let Some(pin) = reader_table.pin(chunk) {
                    // SAFETY: holding a pin prevents reuse and synchronizes with `publish`.
                    let value = reader_payload.with(|slot| unsafe { *slot });
                    let (expected, expected_len) = if pin.block() == block(1) {
                        (1, ChunkTable::FULL_CHUNK_LEN)
                    } else {
                        (2, len_4k)
                    };
                    assert_eq!(value, expected);
                    assert_eq!(pin.initialized_len(), expected_len);
                    drop(pin);
                }
            });

            let evictor_table = Arc::clone(&table);
            let evictor_payload = Arc::clone(&payload);
            let evictor = thread::spawn(move || {
                let pin = evictor_table.pin(chunk).unwrap();
                if !pin.unpublish_if_sole_holder() {
                    // A concurrent reader blocks replacement. Retirement can still close the slot.
                    assert!(pin.is_published());
                    assert!(pin.unpublish());
                }
                drop(pin);

                if let Some(reused) = evictor_table.allocate() {
                    assert_eq!(reused.chunk(), chunk);
                    // SAFETY: allocation succeeds only after every prior reader has unpinned.
                    evictor_payload.with_mut(|slot| unsafe { *slot = 2 });
                    drop(reused.publish_with_len(block(2), len_4k));
                }
            });

            reader.join().unwrap();
            evictor.join().unwrap();

            if let Some(pin) = table.pin(chunk) {
                assert_eq!(pin.block(), block(2));
                assert_eq!(pin.initialized_len(), len_4k);
                assert!(pin.unpublish());
            }
            assert_eq!(table.free_count(), 1);
            assert_eq!(table.allocate().unwrap().chunk(), chunk);
            assert_eq!(table.free_count(), 1);
        });
    }

    #[test]
    fn loom_concurrent_unpublish_and_reallocate_accounting() {
        loom::model(|| {
            let table = Arc::new(ChunkTable::new(1));
            let payload = Arc::new(UnsafeCell::new(0u64));

            let lease = table.allocate().unwrap();
            let chunk = lease.chunk();
            // SAFETY: exclusive lease holder before publishing.
            payload.with_mut(|slot| unsafe { *slot = 1 });
            drop(lease.publish(block(1)));

            let t1_table = Arc::clone(&table);
            let t1_payload = Arc::clone(&payload);
            let t1 = thread::spawn(move || {
                let unpublished = t1_table
                    .pin(chunk)
                    .map(|pin| pin.unpublish())
                    .unwrap_or(false);
                if let Some(lease) = t1_table.allocate() {
                    assert_eq!(lease.chunk(), chunk);
                    assert_eq!(t1_table.free_count(), 0);
                    // SAFETY: exclusive ownership guaranteed by `allocate`.
                    t1_payload.with_mut(|slot| unsafe { *slot = 10 });
                }
                unpublished
            });

            let t2_table = Arc::clone(&table);
            let t2_payload = Arc::clone(&payload);
            let t2 = thread::spawn(move || {
                let unpublished = t2_table
                    .pin(chunk)
                    .map(|pin| pin.unpublish())
                    .unwrap_or(false);
                if let Some(lease) = t2_table.allocate() {
                    assert_eq!(lease.chunk(), chunk);
                    assert_eq!(t2_table.free_count(), 0);
                    // SAFETY: exclusive ownership guaranteed by `allocate`.
                    t2_payload.with_mut(|slot| unsafe { *slot = 20 });
                }
                unpublished
            });

            let u1 = t1.join().unwrap();
            let u2 = t2.join().unwrap();
            assert_ne!(u1, u2, "exactly one thread must win unpublish");
            assert_eq!(table.free_count(), 1);
        });
    }

    #[test]
    fn loom_publish_unpublish_and_is_published_never_leaves_stale_index() {
        use loom::sync::atomic::AtomicUsize;

        loom::model(|| {
            let table = Arc::new(ChunkTable::new(1));
            // Models `BlockTable`'s entry for `block(1)` (0 = absent, 1 = Memory(chunk 0)),
            // including an Acquire-only empty-root fast path on `remove_if`.
            let indexed = Arc::new(AtomicUsize::new(0));

            let t1_table = Arc::clone(&table);
            let t1_indexed = Arc::clone(&indexed);
            let filler = thread::spawn(move || {
                let lease = t1_table.allocate().unwrap();
                let pin = lease.publish(block(1));
                t1_indexed.store(1, Ordering::Release);
                if !pin.is_published() {
                    let _ = t1_indexed.compare_exchange(1, 0, Ordering::AcqRel, Ordering::Acquire);
                }
                drop(pin);
            });

            let t2_table = Arc::clone(&table);
            let t2_indexed = Arc::clone(&indexed);
            let evictor = thread::spawn(move || {
                let Some(ev) = t2_table.pin(ChunkId::new(0)) else {
                    return false;
                };
                if !ev.unpublish() {
                    return false;
                }
                if t2_indexed.load(Ordering::Acquire) == 1 {
                    let _ = t2_indexed.compare_exchange(1, 0, Ordering::AcqRel, Ordering::Acquire);
                }
                true
            });

            filler.join().unwrap();
            let evicted = evictor.join().unwrap();
            if evicted {
                assert_eq!(
                    indexed.load(Ordering::Acquire),
                    0,
                    "an unpublished chunk must never remain indexed"
                );
                assert_eq!(table.free_count(), 1);
                assert!(table.pin(ChunkId::new(0)).is_none());
            } else {
                assert_eq!(indexed.load(Ordering::Acquire), 1);
                let pin = table.pin(ChunkId::new(0)).unwrap();
                assert!(pin.is_published());
                assert!(pin.unpublish());
                assert!(!pin.is_published());
                drop(pin);
                assert_eq!(table.free_count(), 1);
            }
        });
    }

    #[test]
    fn loom_clock_retire_refill_race() {
        use std::num::NonZeroU32;

        use crate::cache::policy::ClockPolicy;
        use crate::cache::policy::PlacementPolicy;
        use crate::cache::policy::Tier;

        loom::model(|| {
            let table = Arc::new(ChunkTable::new(1));
            let policy = Arc::new(ClockPolicy::new(NonZeroU32::MIN, None));
            let chunk = ChunkId::new(0);

            // Retiring an entry leaves a stale occupied bit on the freed chunk until swept.
            let old = table.allocate().unwrap().publish(block(1));
            policy.on_admit(Tier::Memory, chunk, block(1));
            assert!(old.unpublish());
            drop(old);

            let filler_table = Arc::clone(&table);
            let filler_policy = Arc::clone(&policy);
            let filler = thread::spawn(move || {
                let new = filler_table.allocate().unwrap().publish(block(2));
                filler_policy.on_admit(Tier::Memory, chunk, block(2));
                drop(new);
            });

            let sweeper_table = Arc::clone(&table);
            let sweeper_policy = Arc::clone(&policy);
            let sweeper = thread::spawn(move || {
                for victim in sweeper_policy.pick_memory_victims(1) {
                    if let Some(pin) = sweeper_table.pin(victim.chunk()) {
                        pin.unpublish();
                    }
                }
            });
            filler.join().unwrap();
            sweeper.join().unwrap();

            if let Some(live) = table.pin(chunk) {
                assert_eq!(live.block(), block(2));
                let occupied = policy.occupied_chunks_at_rest(Tier::Memory).unwrap();
                assert!(
                    occupied.contains(&chunk),
                    "live published chunk must remain visible to Clock eviction"
                );
                assert_eq!(policy.pick_memory_victims(1).len(), 1);
                drop(live);
            }
        });
    }
}

#[cfg(test)]
#[cfg(all(not(loom), any(feature = "shuttle", feature = "__fuzz")))]
mod at_rest_tests {
    use super::*;
    use crate::cache::FileVersionId;
    #[cfg(feature = "shuttle")]
    use crate::io::sync::thread;
    use crate::io::test_schedule::TestSchedule;

    #[test]
    #[expect(
        clippy::mem_forget,
        reason = "The test transfers the pin to the raw release path."
    )]
    fn blocks_at_rest_distinguishes_held_releasing_and_both_invariant_corruptions() {
        TestSchedule::once(|| {
            let table = ChunkTable::new(1);
            let chunk = ChunkId::new(0);
            let key = BlockKey::new(FileVersionId::new(1), 0);

            let lease = table.allocate().unwrap();
            std::mem::forget(lease);
            assert!(matches!(
                table.blocks_at_rest(),
                Err(ChunkAtRestError::Held(c)) if c == chunk
            ));

            // Simulate the pre-lock window in `unpin_slot`: `READERS == 0`, `ACTIVE == 1`, `!is_free`.
            table
                .slot(chunk)
                .state
                .store(ChunkTable::ACTIVE, Ordering::Release);
            assert!(matches!(
                table.blocks_at_rest(),
                Err(ChunkAtRestError::Releasing(c)) if c == chunk
            ));

            // Corrupted `!is_free` with `state == 0` is a hard `Invariant`.
            table.slot(chunk).state.store(0, Ordering::Release);
            assert!(matches!(
                table.blocks_at_rest(),
                Err(ChunkAtRestError::Invariant(msg)) if msg.contains("holds no block")
            ));

            // Corrupted `PUBLISHED` while `is_free` is a hard `Invariant`.
            table.free_chunks().free(chunk);
            table.slot(chunk).set_owner(key);
            table.slot(chunk).state.store(
                ChunkTable::PUBLISHED | ChunkTable::ACTIVE,
                Ordering::Release,
            );
            assert!(matches!(
                table.blocks_at_rest(),
                Err(ChunkAtRestError::Invariant(msg)) if msg.contains("yet is free")
            ));
        });
    }

    #[cfg(feature = "shuttle")]
    #[test]
    fn concurrent_allocate_and_drop_never_reports_invariant_at_rest() {
        TestSchedule::iterations(256, || {
            let table = Arc::new(ChunkTable::new(1));
            let worker_table = Arc::clone(&table);
            let worker = thread::spawn(move || {
                drop(worker_table.allocate().unwrap());
            });
            thread::yield_now();
            if let Err(ChunkAtRestError::Invariant(message)) = table.blocks_at_rest() {
                panic!("concurrent allocate/drop reported false invariant: {message}");
            }
            worker.join().unwrap();
            assert_eq!(table.blocks_at_rest().unwrap(), vec![None]);
        });
    }
}
