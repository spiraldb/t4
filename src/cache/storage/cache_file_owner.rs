//! A cache file's first page names the build that last claimed it. At `Cache::build()` open, a
//! log trusts the file's chunks only while that leading owner page still names the build the log
//! descends from and the file still holds at least `CacheFiles::expected_file_len` bytes: a build
//! of other files claims the file before writing a chunk (`doc/13-persistence.md`).

use std::io;

use crate::PAGE_SIZE;
use crate::PAGE_SIZE_U64;
use crate::io::file_system::FileSystem;
use crate::io::file_system::OpenFile;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct CacheFileOwner([u8; 16]);

/// Aligned for `O_DIRECT`.
#[repr(C, align(4096))]
struct OwnerPage([u8; PAGE_SIZE]);

impl CacheFileOwner {
    /// The bytes before a cache file's first chunk.
    pub(super) const PAGE: u64 = PAGE_SIZE_U64;
    const MAGIC: [u8; 8] = *b"t4 owner";

    pub(super) fn new(id: [u8; 16]) -> Self {
        Self(id)
    }

    /// One that no file names.
    pub(super) fn fresh(file_system: &FileSystem) -> io::Result<Self> {
        file_system.unique_id().map(Self)
    }

    /// `None` for a file no build has claimed: a new one reads zeros.
    #[expect(
        clippy::unwrap_used,
        reason = "The identifier occupies a fixed-size field."
    )]
    pub(super) fn of(file: &OpenFile) -> io::Result<Option<Self>> {
        let mut page = Box::new(OwnerPage([0; PAGE_SIZE]));
        let read = file.read_at(&mut page.0, 0)?;
        let (magic, id) = (&page.0[..8], &page.0[8..24]);
        Ok((read == PAGE_SIZE && magic == Self::MAGIC).then(|| Self(id.try_into().unwrap())))
    }

    /// Before any of their chunks is written: every log that named the files no longer matches.
    pub(super) fn claim(self, files: &[OpenFile]) -> io::Result<()> {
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

    /// Clears the leading owner page on already-open writable descriptors so live reads continue
    /// normally while the next restart starts cold even if a damaged log file could not be
    /// unlinked.
    pub(in crate::cache::storage) fn clear_leading_owners(files: &[OpenFile]) {
        let page = Box::new(OwnerPage([0; PAGE_SIZE]));
        for file in files {
            drop(file.write_at(&page.0, 0));
        }
    }

    pub(super) fn id(&self) -> &[u8; 16] {
        &self.0
    }
}
