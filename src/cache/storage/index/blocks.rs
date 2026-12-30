use std::ops::ControlFlow;
use std::ops::Range;

use bbtree::BBTreeMap;

use crate::cache::BlockKey;
use crate::cache::ChunkId;
use crate::cache::FileVersionId;
use crate::cache::InsertOrAbort;
use crate::io::sync::atomic::Ordering;
use crate::io::sync::atomic::fence;
use crate::io::sync::cooperative_yield;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(in crate::cache::storage) enum Location {
    Memory(ChunkId),
    Disk(ChunkId),
}

const _: () = assert!(size_of::<Location>() == 8);
const _: () = assert!(size_of::<Option<Location>>() == 8);

/// Packed `u64` keys, not an `InlineKey` impl: `get_copied` reads them without a latch,
/// which it does for no key under `WithInlineKey`.
pub(in crate::cache::storage) struct BlockTable {
    blocks: BBTreeMap<u64, Location>,
}

impl BlockTable {
    pub(in crate::cache::storage) fn new() -> Self {
        Self {
            blocks: BBTreeMap::new(),
        }
    }

    pub(in crate::cache::storage) fn get(&self, key: BlockKey) -> Option<Location> {
        cooperative_yield();
        self.blocks.get_copied(&key.packed())
    }

    #[cfg(test)]
    pub(in crate::cache::storage) fn insert(
        &self,
        key: BlockKey,
        location: Location,
    ) -> Option<Location> {
        cooperative_yield();
        self.blocks.insert(key.packed(), location).or_abort()
    }

    #[cfg(any(
        all(test, feature = "shuttle"),
        feature = "__fuzz",
        feature = "simulation"
    ))]
    pub(in crate::cache::storage) fn entries(&self) -> Vec<(BlockKey, Location)> {
        let mut entries = Vec::new();
        self.blocks.scan::<u64, ()>(.., |key, location| {
            entries.push((BlockKey::from_packed(*key), *location));
            ControlFlow::Continue(())
        });
        entries
    }

    /// A log reset can strand versions that left the path table.
    /// The caller checks these candidates again under the log lock.
    pub(in crate::cache::storage) fn untracked_versions(
        &self,
        paths: &super::PathTable,
    ) -> Vec<FileVersionId> {
        // Pair with the post-install fence in publish_block, as in remove_version_with.
        fence(Ordering::SeqCst);
        let mut previous = None;
        let mut ids = Vec::new();
        self.blocks.scan::<u64, ()>(.., |key, _| {
            let id = BlockKey::from_packed(*key).file_version();
            if previous != Some(id) {
                previous = Some(id);
                if !paths.contains_id(id) {
                    ids.push(id);
                }
            }
            ControlFlow::Continue(())
        });
        ids
    }

    /// A new block needs an empty slot. A move needs the original location.
    pub(in crate::cache::storage) fn install(
        &self,
        key: BlockKey,
        expected: Option<Location>,
        new: Location,
    ) -> bool {
        cooperative_yield();
        let Some(expected) = expected else {
            return self
                .blocks
                .update_or_insert(key.packed(), new, |_, _, _| ())
                .or_abort()
                .is_none();
        };
        self.blocks
            .update(&key.packed(), |_, location| {
                let at_expected = *location == expected;
                if at_expected {
                    *location = new;
                }
                at_expected
            })
            .unwrap_or(false)
    }

    pub(in crate::cache::storage) fn remove_if(&self, key: BlockKey, expected: Location) -> bool {
        cooperative_yield();
        self.blocks
            .remove_if(&key.packed(), |_, location| *location == expected)
            .is_some()
    }

    pub(in crate::cache::storage) fn remove_version_with(
        &self,
        id: FileVersionId,
        mut on_removed: impl FnMut(BlockKey, Location),
    ) {
        // SeqCst fence: pairs with `publish_block`'s post-install SeqCst fence so removing `id`
        // from `PathTable` before scanning `BlockTable` cannot miss an entry installed before
        // `publish_block` re-checked `PathTable::contains_id` (even on empty-root Acquire loads).
        fence(Ordering::SeqCst);
        cooperative_yield();
        let range =
            BlockKey::new(id, 0).packed()..=BlockKey::new(id, BlockKey::INDEX_LIMIT - 1).packed();
        let mut first = None;
        let mut overflow = Vec::new();
        self.blocks.scan(range, |key, _| {
            let block = BlockKey::from_packed(*key);
            if first.is_none() {
                first = Some(block);
            } else {
                overflow.push(block);
            }
            ControlFlow::<()>::Continue(())
        });
        for block in first.into_iter().chain(overflow) {
            if let Some(location) = self.blocks.remove(&block.packed()) {
                on_removed(block, location);
            }
        }
    }

    #[cfg(test)]
    pub(in crate::cache::storage) fn remove_version(
        &self,
        id: FileVersionId,
    ) -> Vec<(BlockKey, Location)> {
        let mut removed = Vec::new();
        self.remove_version_with(id, |key, location| removed.push((key, location)));
        removed
    }

    pub(super) fn scan_range(
        &self,
        keys: Range<BlockKey>,
        mut visit: impl FnMut(BlockKey, Location),
    ) {
        cooperative_yield();
        if !keys.is_empty() {
            let scanned = keys.start.packed()..keys.end.packed();
            self.blocks.scan(scanned, |key, location| {
                visit(BlockKey::from_packed(*key), *location);
                ControlFlow::<()>::Continue(())
            });
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cache::FileVersionId;

    fn key(file: u64, index: u32) -> BlockKey {
        BlockKey::new(FileVersionId::new(file), index)
    }

    fn memory(chunk: u32) -> Location {
        Location::Memory(ChunkId::new(chunk))
    }

    fn disk(chunk: u32) -> Location {
        Location::Disk(ChunkId::new(chunk))
    }

    #[test]
    fn insert_replaces_and_returns_the_old_location() {
        crate::io::test_schedule::TestSchedule::once(|| {
            let table = BlockTable::new();
            assert_eq!(table.get(key(1, 0)), None);
            assert_eq!(table.insert(key(1, 0), disk(5)), None);
            assert_eq!(table.insert(key(1, 0), memory(3)), Some(disk(5)));
            assert_eq!(table.get(key(1, 0)), Some(memory(3)));
            assert_eq!(table.get(key(1, 1)), None);
            assert_eq!(table.get(key(2, 0)), None);
        });
    }

    #[test]
    fn install_without_expected_location_keeps_the_first() {
        crate::io::test_schedule::TestSchedule::once(|| {
            let table = BlockTable::new();
            assert!(table.install(key(1, 0), None, memory(3)));
            assert!(!table.install(key(1, 0), None, memory(4)));
            assert_eq!(table.get(key(1, 0)), Some(memory(3)));
            assert!(table.install(key(1, 1), None, memory(4)));
        });
    }

    #[test]
    fn install_with_expected_location_moves_a_block_only_from_there() {
        crate::io::test_schedule::TestSchedule::once(|| {
            let table = BlockTable::new();
            assert!(!table.install(key(1, 0), Some(memory(3)), disk(4)));
            assert_eq!(table.get(key(1, 0)), None);

            table.insert(key(1, 0), memory(3));
            // Same chunk number, other tier: not the expected location.
            assert!(!table.install(key(1, 0), Some(disk(3)), disk(4)));
            assert_eq!(table.get(key(1, 0)), Some(memory(3)));
            assert!(table.install(key(1, 0), Some(memory(3)), disk(4)));
            assert_eq!(table.get(key(1, 0)), Some(disk(4)));
        });
    }

    #[test]
    fn remove_if_forgets_a_block_only_where_it_is_expected() {
        crate::io::test_schedule::TestSchedule::once(|| {
            let table = BlockTable::new();
            assert!(!table.remove_if(key(1, 0), disk(4)));

            table.insert(key(1, 0), disk(4));
            assert!(!table.remove_if(key(1, 0), disk(3)));
            assert_eq!(table.get(key(1, 0)), Some(disk(4)));
            assert!(table.remove_if(key(1, 0), disk(4)));
            assert_eq!(table.get(key(1, 0)), None);
            assert!(!table.remove_if(key(1, 0), disk(4)));
        });
    }

    #[test]
    fn remove_version_stays_within_version_range() {
        crate::io::test_schedule::TestSchedule::once(|| {
            let table = BlockTable::new();
            let v2 = FileVersionId::new(2);
            table.insert(key(1, BlockKey::INDEX_LIMIT - 1), memory(1));
            table.insert(key(2, 0), memory(2));
            table.insert(key(2, BlockKey::INDEX_LIMIT - 1), disk(3));
            table.insert(key(3, 0), disk(4));

            let removed = table.remove_version(v2);
            assert_eq!(
                removed,
                vec![
                    (key(2, 0), memory(2)),
                    (key(2, BlockKey::INDEX_LIMIT - 1), disk(3)),
                ]
            );
            assert_eq!(
                table.get(key(1, BlockKey::INDEX_LIMIT - 1)),
                Some(memory(1))
            );
            assert_eq!(table.get(key(3, 0)), Some(disk(4)));

            // Confirm removing a multi-block version clears every block entry.
            let v_many = FileVersionId::new(99);
            for idx in 0..12u32 {
                table.insert(BlockKey::new(v_many, idx), memory(idx));
            }
            let removed_many = table.remove_version(v_many);
            assert_eq!(removed_many.len(), 12);
        });
    }
}
