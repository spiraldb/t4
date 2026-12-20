//! A cache file's first page names the build that last claimed it, and its trailing guard page
//! repeats that owner and non-zero magic at the very end of the file. A log trusts the file's
//! chunks only while both stamps still name the build the log descends from: a build of other
//! files claims the file before writing a chunk, and any truncation destroys the trailing stamp
//! even if the file is zero-extended again or the log fails to append (`doc/13-persistence.md`).

use std::io;
use std::ops::Range;

use crate::io::file_system::{FileSystem, OpenFile};
use crate::{PAGE_SIZE, PAGE_SIZE_U64};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(in crate::cache) struct CacheFileOwner([u8; 16]);

/// Aligned for `O_DIRECT`.
#[repr(C, align(4096))]
struct OwnerPage([u8; PAGE_SIZE]);

impl CacheFileOwner {
    /// The bytes before a cache file's first chunk.
    pub(in crate::cache) const PAGE: u64 = PAGE_SIZE_U64;
    pub(in crate::cache::storage::disk) const GUARD_STAMP_LEN: usize = 24;
    const MAGIC: [u8; 8] = *b"t4 owner";
    const GUARD_ID_RANGE: Range<usize> = (PAGE_SIZE - Self::GUARD_STAMP_LEN)..(PAGE_SIZE - 8);
    /// Placed at the final 8 bytes so even a 1-byte truncation removes the non-zero `'r'`.
    const GUARD_MAGIC_RANGE: Range<usize> = (PAGE_SIZE - 8)..PAGE_SIZE;

    pub(in crate::cache) fn new(id: [u8; 16]) -> Self {
        Self(id)
    }

    /// One that no file names.
    pub(in crate::cache) fn fresh(file_system: &FileSystem) -> io::Result<Self> {
        file_system.unique_id().map(Self)
    }

    /// `None` for a file no build has claimed: a new one reads zeros.
    pub(in crate::cache) fn of(file: &OpenFile) -> io::Result<Option<Self>> {
        let mut page = Box::new(OwnerPage([0; PAGE_SIZE]));
        let read = file.read_at(&mut page.0, 0)?;
        let (magic, id) = (&page.0[..8], &page.0[8..24]);
        Ok((read == PAGE_SIZE && magic == Self::MAGIC).then(|| Self(id.try_into().unwrap())))
    }

    /// Returns the claimed owner if `file` holds one on its leading page and repeats that exact
    /// owner and `MAGIC` at the end of the trailing guard page at `file_len - Self::PAGE`.
    pub(in crate::cache) fn verified_owner(
        file: &OpenFile,
        file_len: u64,
    ) -> io::Result<Option<Self>> {
        debug_assert!(file_len >= 2 * Self::PAGE && file_len.is_multiple_of(Self::PAGE));
        let Some(owner) = Self::of(file)? else {
            return Ok(None);
        };
        let mut page = Box::new(OwnerPage([0; PAGE_SIZE]));
        let read = file.read_at(&mut page.0, file_len - Self::PAGE)?;
        let matches = read == PAGE_SIZE
            && page.0[Self::GUARD_ID_RANGE] == owner.0
            && page.0[Self::GUARD_MAGIC_RANGE] == Self::MAGIC;
        Ok(matches.then_some(owner))
    }

    pub(in crate::cache::storage::disk) fn guard_stamp(self) -> [u8; Self::GUARD_STAMP_LEN] {
        let mut stamp = [0u8; Self::GUARD_STAMP_LEN];
        stamp[..16].copy_from_slice(&self.0);
        stamp[16..].copy_from_slice(&Self::MAGIC);
        stamp
    }

    /// Verifies the trailing 24-byte guard stamp via a buffered (`direct_io = false`) descriptor.
    /// The kernel keeps the single guard page warm in the page cache while the file is untouched,
    /// and synchronously drops/zeroes it on any truncation, detecting unobserved truncate +
    /// zero-extension without extra physical NVMe reads.
    pub(in crate::cache::storage::disk) fn guard_matches_on_buffered_fd(
        guard: &OpenFile,
        file_len: u64,
        expected_stamp: &[u8; Self::GUARD_STAMP_LEN],
    ) -> bool {
        debug_assert!(file_len >= 2 * Self::PAGE && file_len.is_multiple_of(Self::PAGE));
        let mut stamp = [0u8; Self::GUARD_STAMP_LEN];
        let mut rest = &mut stamp[..];
        let mut offset = file_len - Self::GUARD_STAMP_LEN as u64;
        while !rest.is_empty() {
            match guard.read_at(rest, offset) {
                Ok(0) => return false,
                Ok(read) => {
                    rest = &mut rest[read..];
                    offset += read as u64;
                }
                Err(err) if err.kind() == io::ErrorKind::Interrupted => {}
                Err(_) => return false,
            }
        }
        &stamp == expected_stamp
    }

    /// Before any of their chunks is written: every log that named the files no longer matches.
    pub(in crate::cache) fn claim(self, files: &[OpenFile]) -> io::Result<()> {
        let mut page = Box::new(OwnerPage([0; PAGE_SIZE]));
        page.0[..8].copy_from_slice(&Self::MAGIC);
        page.0[8..24].copy_from_slice(&self.0);
        for file in files {
            if file.write_at(&page.0, 0)? != PAGE_SIZE {
                return Err(io::ErrorKind::WriteZero.into());
            }
        }
        Ok(())
    }

    /// Stamps the end of each file's trailing guard page at `file_len - Self::PAGE`.
    pub(in crate::cache) fn stamp_guards(
        self,
        files: &[OpenFile],
        file_len: u64,
    ) -> io::Result<()> {
        debug_assert!(file_len >= 2 * Self::PAGE && file_len.is_multiple_of(Self::PAGE));
        let offset = file_len - Self::PAGE;
        let mut page = Box::new(OwnerPage([0; PAGE_SIZE]));
        page.0[Self::GUARD_ID_RANGE].copy_from_slice(&self.0);
        page.0[Self::GUARD_MAGIC_RANGE].copy_from_slice(&Self::MAGIC);
        for file in files {
            if file.write_at(&page.0, offset)? != PAGE_SIZE {
                return Err(io::ErrorKind::WriteZero.into());
            }
        }
        Ok(())
    }

    /// Clears the leading owner page on already-open writable descriptors while leaving trailing
    /// guard stamps intact, so live reads continue normally while the next restart starts cold
    /// even if a damaged log file could not be unlinked.
    pub(in crate::cache::storage::disk) fn clear_leading_owners(files: &[OpenFile]) {
        let page = Box::new(OwnerPage([0; PAGE_SIZE]));
        for file in files {
            let _ = file.write_at(&page.0, 0);
        }
    }

    pub(in crate::cache) fn id(&self) -> &[u8; 16] {
        &self.0
    }
}

#[cfg(all(unix, test, not(feature = "shuttle")))]
mod tests {
    use super::*;

    #[test]
    fn trailing_guard_stamp_detects_one_byte_truncation_and_zero_extension() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("cache");
        let fs = FileSystem::default();
        let file = fs.open_cache_file(&path, false).unwrap();
        let guard = fs.open_existing(&path, false).unwrap();
        let file_len = 2 * CacheFileOwner::PAGE;
        let owner = CacheFileOwner::new([1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0]);
        let stamp = owner.guard_stamp();

        owner.claim(std::slice::from_ref(&file)).unwrap();
        file.set_size(file_len).unwrap();
        assert_eq!(
            CacheFileOwner::verified_owner(&file, file_len).unwrap(),
            None,
            "unstamped zero-extended file must not match"
        );
        assert!(!CacheFileOwner::guard_matches_on_buffered_fd(
            &guard, file_len, &stamp
        ));

        owner
            .stamp_guards(std::slice::from_ref(&file), file_len)
            .unwrap();
        assert_eq!(
            CacheFileOwner::verified_owner(&file, file_len).unwrap(),
            Some(owner)
        );
        assert!(CacheFileOwner::guard_matches_on_buffered_fd(
            &guard, file_len, &stamp
        ));

        // Even when the owner id ends in zero bytes and the page was warm in the page cache,
        // truncating by 1 byte removes the trailing non-zero `'r'` of `MAGIC`, which
        // zero-extension cannot reconstruct on either descriptor.
        file.set_size(file_len - 1).unwrap();
        file.set_size(file_len).unwrap();
        assert_eq!(
            CacheFileOwner::verified_owner(&file, file_len).unwrap(),
            None
        );
        assert!(!CacheFileOwner::guard_matches_on_buffered_fd(
            &guard, file_len, &stamp
        ));
    }
}
