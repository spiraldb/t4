use std::ops::{ControlFlow, Range};

use bbtree::BBTreeMap;

use super::paths::FileVersion;
use super::read_plan::{ReadPlan, ReadPlanner};
use crate::cache::InsertOrAbort;
use crate::cache::{BlockKey, ChunkId, FileVersionId};
use crate::io::sync::cooperative_yield;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(in crate::cache) enum Location {
    Memory(ChunkId),
    Disk(ChunkId),
}

/// Packed `u64` keys, not an `InlineKey` impl: `get_copied` reads them without a latch,
/// which it does for no key under `WithInlineKey`.
pub(in crate::cache) struct BlockTable {
    blocks: BBTreeMap<u64, Location>,
}

impl BlockTable {
    pub(in crate::cache) fn new() -> Self {
        Self {
            blocks: BBTreeMap::new(),
        }
    }

    pub(in crate::cache) fn get(&self, key: BlockKey) -> Option<Location> {
        cooperative_yield();
        self.blocks.get_copied(&key.packed())
    }

    #[cfg(test)]
    pub(in crate::cache) fn insert(&self, key: BlockKey, location: Location) -> Option<Location> {
        cooperative_yield();
        self.blocks.insert(key.packed(), location).or_abort()
    }

    #[cfg(any(all(test, feature = "shuttle"), feature = "__fuzz"))]
    pub(in crate::cache) fn entries(&self) -> Vec<(BlockKey, Location)> {
        let mut entries = Vec::new();
        self.blocks.scan::<u64, ()>(.., |key, location| {
            entries.push((BlockKey::from_packed(*key), *location));
            ControlFlow::Continue(())
        });
        entries
    }

    pub(in crate::cache) fn insert_if_absent(&self, key: BlockKey, location: Location) -> bool {
        cooperative_yield();
        self.blocks
            .update_or_insert(key.packed(), location, |_, _, _| ())
            .or_abort()
            .is_none()
    }

    pub(in crate::cache) fn replace_if(
        &self,
        key: BlockKey,
        expected: Location,
        new: Location,
    ) -> bool {
        cooperative_yield();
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

    pub(in crate::cache) fn remove_if(&self, key: BlockKey, expected: Location) -> bool {
        cooperative_yield();
        self.blocks
            .remove_if(&key.packed(), |_, location| *location == expected)
            .is_some()
    }

    pub(in crate::cache) fn has_version(&self, id: FileVersionId) -> bool {
        cooperative_yield();
        let range =
            BlockKey::new(id, 0).packed()..=BlockKey::new(id, BlockKey::INDEX_LIMIT - 1).packed();
        self.blocks
            .scan(range, |_, _| ControlFlow::Break(()))
            .is_some()
    }

    pub(in crate::cache) fn remove_version_with(
        &self,
        id: FileVersionId,
        mut on_removed: impl FnMut(BlockKey, Location),
    ) {
        const INLINE_KEYS: usize = 8;
        cooperative_yield();
        let range =
            BlockKey::new(id, 0).packed()..=BlockKey::new(id, BlockKey::INDEX_LIMIT - 1).packed();
        let mut inline = [0u64; INLINE_KEYS];
        let mut inline_len = 0usize;
        let mut spill = Vec::new();
        self.blocks.scan(range, |key, _| {
            if inline_len < INLINE_KEYS {
                inline[inline_len] = *key;
                inline_len += 1;
            } else {
                spill.push(*key);
            }
            ControlFlow::<()>::Continue(())
        });
        for &packed in inline[..inline_len].iter().chain(spill.iter()) {
            if let Some(location) = self.blocks.remove(&packed) {
                on_removed(BlockKey::from_packed(packed), location);
            }
        }
    }

    #[cfg(test)]
    pub(in crate::cache) fn remove_version(&self, id: FileVersionId) -> Vec<(BlockKey, Location)> {
        let mut removed = Vec::new();
        self.remove_version_with(id, |key, location| removed.push((key, location)));
        removed
    }

    /// Neither a snapshot nor a hold: a block may move or leave as eviction goes on.
    pub(in crate::cache) fn plan_read(&self, version: FileVersion, range: Range<u64>) -> ReadPlan {
        cooperative_yield();
        let mut planner = ReadPlanner::new(version, range);
        let keys = planner.keys();
        if !keys.is_empty() {
            let scanned = keys.start.packed()..keys.end.packed();
            self.blocks.scan(scanned, |key, location| {
                planner.found(BlockKey::from_packed(*key), *location);
                ControlFlow::<()>::Continue(())
            });
        }
        planner.finish()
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
    fn insert_if_absent_keeps_the_first() {
        crate::io::test_schedule::TestSchedule::once(|| {
            let table = BlockTable::new();
            assert!(table.insert_if_absent(key(1, 0), memory(3)));
            assert!(!table.insert_if_absent(key(1, 0), memory(4)));
            assert_eq!(table.get(key(1, 0)), Some(memory(3)));
            assert!(table.insert_if_absent(key(1, 1), memory(4)));
        });
    }

    #[test]
    fn replace_if_moves_a_block_only_from_where_it_is_expected() {
        crate::io::test_schedule::TestSchedule::once(|| {
            let table = BlockTable::new();
            assert!(!table.replace_if(key(1, 0), memory(3), disk(4)));
            assert_eq!(table.get(key(1, 0)), None);

            table.insert(key(1, 0), memory(3));
            // Same chunk number, other tier: not the expected location.
            assert!(!table.replace_if(key(1, 0), disk(3), disk(4)));
            assert_eq!(table.get(key(1, 0)), Some(memory(3)));
            assert!(table.replace_if(key(1, 0), memory(3), disk(4)));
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
    fn has_version_and_remove_version_stay_within_version_range() {
        crate::io::test_schedule::TestSchedule::once(|| {
            let table = BlockTable::new();
            let (v1, v2, v3) = (
                FileVersionId::new(1),
                FileVersionId::new(2),
                FileVersionId::new(3),
            );
            table.insert(key(1, BlockKey::INDEX_LIMIT - 1), memory(1));
            table.insert(key(2, 0), memory(2));
            table.insert(key(2, BlockKey::INDEX_LIMIT - 1), disk(3));
            table.insert(key(3, 0), disk(4));

            assert!(table.has_version(v1));
            assert!(table.has_version(v2));
            assert!(table.has_version(v3));
            assert!(!table.has_version(FileVersionId::new(4)));

            let removed = table.remove_version(v2);
            assert_eq!(
                removed,
                vec![
                    (key(2, 0), memory(2)),
                    (key(2, BlockKey::INDEX_LIMIT - 1), disk(3)),
                ]
            );
            assert!(!table.has_version(v2));
            assert_eq!(
                table.get(key(1, BlockKey::INDEX_LIMIT - 1)),
                Some(memory(1))
            );
            assert_eq!(table.get(key(3, 0)), Some(disk(4)));

            // Spill past `INLINE_KEYS` (8 blocks) on one version and confirm every block removes.
            let v_many = FileVersionId::new(99);
            for idx in 0..12u32 {
                table.insert(BlockKey::new(v_many, idx), memory(idx));
            }
            let removed_many = table.remove_version(v_many);
            assert_eq!(removed_many.len(), 12);
            assert!(!table.has_version(v_many));
        });
    }
}
