use std::ops::Range;

#[cfg(verus_only)]
use vstd::prelude::*;

use crate::cache::{BLOCK_SIZE_U64, BlockKey, FileVersionId};

#[cfg_attr(verus_only, verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(in crate::cache) struct FileVersion {
    id: FileVersionId,
    size: u64,
}

const _: () = assert!(size_of::<FileVersion>() == 16);

#[cfg_attr(verus_only, verus_verify)]
impl FileVersion {
    /// Less a block, so the number one past an object's last block is a block number too.
    pub(in crate::cache) const MAX_SIZE: u64 = (BlockKey::INDEX_LIMIT - 1) as u64 * BLOCK_SIZE_U64;

    #[cfg(verus_only)]
    verus_impl! {
        #[verifier::type_invariant]
        spec fn within_max_size(self) -> bool {
            self.size <= Self::MAX_SIZE
        }

        pub(in crate::cache) closed spec fn spec_id(self) -> FileVersionId {
            self.id
        }

        pub(in crate::cache) closed spec fn spec_size(self) -> u64 {
            self.size
        }
    }

    #[cfg_attr(verus_only, verus_spec(version =>
        ensures
            version is Some <==> size <= Self::MAX_SIZE,
            version is Some ==> version->0.id() == id && version->0.size() == size,
    ))]
    pub(in crate::cache) fn named(id: FileVersionId, size: u64) -> Option<Self> {
        if size <= Self::MAX_SIZE {
            Some(Self { id, size })
        } else {
            None
        }
    }

    #[cfg_attr(verus_only, verifier::when_used_as_spec(spec_id))]
    #[cfg_attr(verus_only, verus_spec(id =>
        ensures
            id == self.spec_id(),
    ))]
    pub(in crate::cache) fn id(self) -> FileVersionId {
        self.id
    }

    #[cfg_attr(verus_only, verifier::when_used_as_spec(spec_size))]
    #[cfg_attr(verus_only, verus_spec(size =>
        ensures
            size == self.spec_size(),
            size <= Self::MAX_SIZE,
    ))]
    pub(in crate::cache) fn size(self) -> u64 {
        #[cfg(verus_only)]
        proof! {
            use_type_invariant(self);
        }
        self.size
    }

    #[cfg_attr(verus_only, verus_spec(bytes =>
        requires
            index * BLOCK_SIZE_U64 < self.size(),
        ensures
            bytes.start == index * BLOCK_SIZE_U64,
            bytes.end == vstd::math::min(bytes.start + BLOCK_SIZE_U64, self.size() as int),
    ))]
    pub(in crate::cache) fn block_range(self, index: u32) -> Range<u64> {
        let start = u64::from(index) * BLOCK_SIZE_U64;
        assert!(start < self.size, "block {index} is past the file's end");
        start..(start + BLOCK_SIZE_U64).min(self.size)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn named_enforces_max_size() {
        let id = FileVersionId::new(7);
        let max = FileVersion::named(id, FileVersion::MAX_SIZE).unwrap();
        assert_eq!(max.id(), id);
        assert_eq!(max.size(), FileVersion::MAX_SIZE);
        assert!(FileVersion::named(id, FileVersion::MAX_SIZE + 1).is_none());
    }
}
