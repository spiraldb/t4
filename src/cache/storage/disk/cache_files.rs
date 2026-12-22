use std::future::Future;
use std::num::{NonZeroU32, NonZeroU64};
use std::path::{Path, PathBuf};

use super::CacheFileOwner;
use super::disk_chunks::{DiskChunkReader, DiskChunks};
use super::headroom::{DriveHeadroom, HeadroomBatch};
use crate::cache::BLOCK_SIZE_U64;
use crate::cache::storage::persistence::{LogBase, PersistenceLog};
use crate::io::aligned_buf::AlignedBuf;
use crate::io::error::{Error, Result};
#[cfg(unix)]
use crate::io::file_system::FileIdentity;
use crate::io::file_system::{FileSystem, OpenFile};
use crate::io::io_task::PageWrite;
use crate::io::io_worker::IoWorker;
use crate::io::sync::Arc;

#[derive(Clone, Debug)]
pub(in crate::cache) struct DiskFile {
    path: PathBuf,
    capacity: u64,
}

impl DiskFile {
    pub(in crate::cache) fn new(path: PathBuf, capacity: u64) -> Self {
        Self { path, capacity }
    }

    #[cfg(unix)]
    pub(in crate::cache) fn path(&self) -> &Path {
        &self.path
    }
}

pub(in crate::cache::storage) struct DiskBatchHeadroom<'a>(Option<HeadroomBatch<'a>>);

impl DiskBatchHeadroom<'_> {
    pub(in crate::cache::storage) fn has_free_space(&mut self) -> bool {
        self.0.as_mut().is_none_or(HeadroomBatch::has_free_space)
    }

    pub(in crate::cache::storage) fn try_reserve(&mut self, file_idx: u32) -> bool {
        self.0
            .as_mut()
            .is_none_or(|batch| batch.try_reserve(file_idx))
    }

    pub(in crate::cache::storage) fn mark_writes_submitted(&mut self) {
        if let Some(batch) = &mut self.0 {
            batch.mark_writes_submitted();
        }
    }
}

pub(in crate::cache) struct CacheFiles {
    chunks: Arc<DiskChunks>,
    /// Names its owner's address (`doc/11-shared-mode.md`, decision 6).
    #[cfg(unix)]
    first_file: Option<FileIdentity>,
    log: Option<PersistenceLog>,
    /// The log's blocks, till the cache takes them.
    kept: Option<LogBase>,
    headroom: Option<DriveHeadroom>,
    // Last, so `log` and `headroom` drop their duplicate descriptors before `io` joins the
    // worker thread and releases file locks.
    io: IoWorker,
}

impl CacheFiles {
    pub(in crate::cache) const fn expected_file_len(chunks_per_file: u32) -> u64 {
        CacheFileOwner::PAGE + chunks_per_file as u64 * BLOCK_SIZE_U64
    }

    /// No `O_DSYNC`: a kill loses no write already done, and a log of another boot is never
    /// taken back (`doc/13-persistence.md`). Files whose log it doesn't take back it claims, so
    /// that no other log can name their chunks once it writes them.
    pub(in crate::cache) fn open(
        file_system: &FileSystem,
        files: &[DiskFile],
        log_file: Option<&Path>,
        queue_depth: NonZeroU32,
        direct_io: bool,
    ) -> Result<Self> {
        let count = u32::try_from(files.len())
            .ok()
            .and_then(NonZeroU32::new)
            .ok_or(Error::InvalidArgument(
                "the disk tier needs from 1 to 2^32 - 1 files",
            ))?;
        let smallest = files.iter().map(|file| file.capacity).min().unwrap_or(0);
        let chunks_per_file =
            (smallest / BLOCK_SIZE_U64).clamp(1, u64::from(u32::MAX / count)) as u32;
        let len = Self::expected_file_len(chunks_per_file);
        let mut opened = Vec::with_capacity(files.len());
        let mut leading_owners = Vec::with_capacity(files.len());
        for file in files {
            let (file, owner) = Self::open_file(file_system, &file.path, len, direct_io)?;
            opened.push(file);
            leading_owners.push(owner);
        }
        let open_log = |owners: &[CacheFileOwner]| match log_file {
            Some(path) => {
                PersistenceLog::at_with_owners(file_system, path, &opened, owners, chunks_per_file)
            }
            None => Ok(None),
        };
        let existing_owners: Option<Vec<CacheFileOwner>> = leading_owners.into_iter().collect();
        let (found, kept) = if let Some(owners) = existing_owners.as_deref() {
            let found = open_log(owners)?;
            let kept = found.as_ref().and_then(PersistenceLog::replay);
            (found, kept)
        } else {
            (None, None)
        };
        let log = match (kept.as_ref(), existing_owners) {
            (Some(_), Some(_)) => found,
            _ => {
                let owner = CacheFileOwner::fresh(file_system)?;
                owner.claim(&opened)?;
                for file in &opened {
                    if file.size()? < len {
                        file.set_size(len)?;
                    }
                }
                let owners = vec![owner; opened.len()];
                open_log(&owners)?
            }
        };
        if let Some(log) = &log {
            log.rebase(kept.as_ref())?;
        }
        #[cfg(unix)]
        let first_file = opened[0].identity()?;
        let headroom = DriveHeadroom::of(&opened)?;
        let mut files = Self::on(IoWorker::new(queue_depth, opened)?, count, chunks_per_file)?;
        #[cfg(unix)]
        {
            files.first_file = Some(first_file);
        }
        files.log = log;
        files.kept = kept;
        files.headroom = Some(headroom);
        Ok(files)
    }

    /// The blocks the log kept, which the cache takes back once.
    pub(in crate::cache) fn take_kept(&mut self) -> Option<LogBase> {
        self.kept.take()
    }

    pub(in crate::cache) fn with_max_log_bytes(mut self, max_log_bytes: NonZeroU64) -> Self {
        if let Some(log) = &mut self.log {
            log.set_max_log_bytes(max_log_bytes);
        }
        self
    }

    pub(in crate::cache) fn set_paths_capacity(&mut self, max_paths: std::num::NonZeroUsize) {
        if let Some(log) = &mut self.log {
            log.set_paths_capacity(max_paths.get());
        }
    }

    #[cfg(all(test, feature = "shuttle"))]
    pub(in crate::cache) fn keeping_free(mut self, keep_free: u64) -> Self {
        if let Some(headroom) = &mut self.headroom {
            headroom.set_keep_free(keep_free);
        }
        self
    }

    /// On a simulated disk of its own, with no log or headroom.
    #[cfg(all(test, feature = "shuttle"))]
    pub(in crate::cache) fn in_memory(
        queue_depth: NonZeroU32,
        files: NonZeroU32,
        chunks_per_file: u32,
    ) -> Result<Self> {
        let file_system = FileSystem::default();
        let opened = (0..files.get())
            .map(|file| file_system.open_cache_file(Path::new(&file.to_string()), false))
            .collect::<Result<Vec<_>>>()?;
        Self::on(IoWorker::new(queue_depth, opened)?, files, chunks_per_file)
    }

    pub(in crate::cache) fn on(
        io: IoWorker,
        files: NonZeroU32,
        chunks_per_file: u32,
    ) -> Result<Self> {
        Ok(Self {
            chunks: Arc::new(DiskChunks::new(files, chunks_per_file)?),
            #[cfg(unix)]
            first_file: None,
            log: None,
            kept: None,
            headroom: None,
            io,
        })
    }

    pub(in crate::cache) fn chunks(&self) -> &Arc<DiskChunks> {
        &self.chunks
    }

    pub(in crate::cache) fn queue_depth(&self) -> NonZeroU32 {
        self.io.queue_depth()
    }

    pub(in crate::cache::storage) fn is_io_worker_thread(&self) -> bool {
        self.io.is_current_thread()
    }

    #[cfg(all(unix, test, not(feature = "shuttle")))]
    pub(in crate::cache) fn pausing_next_read(&self) -> crate::io::common::ReadPause {
        self.io.pausing_next_read()
    }

    #[cfg(unix)]
    pub(in crate::cache) fn first_file(&self) -> Option<FileIdentity> {
        self.first_file
    }

    pub(in crate::cache) fn log(&self) -> Option<&PersistenceLog> {
        self.log.as_ref()
    }

    pub(in crate::cache::storage) fn takes_a_block(&self) -> bool {
        !self.chunks.is_closed()
            && self
                .headroom
                .as_ref()
                .is_none_or(DriveHeadroom::has_free_space)
    }

    pub(in crate::cache::storage) fn begin_disk_batch(&self) -> DiskBatchHeadroom<'_> {
        DiskBatchHeadroom(self.headroom.as_ref().map(DriveHeadroom::begin_batch))
    }

    pub(in crate::cache) async fn write_batch(&self, writes: Vec<PageWrite>) -> Result<()> {
        self.io.write(writes)?.await
    }

    pub(in crate::cache) async fn read_chunk_start(
        &self,
        reader: &DiskChunkReader<'_>,
        into: AlignedBuf,
    ) -> Result<AlignedBuf> {
        self.io.read_exact_at(into, reader.position()).await
    }

    /// The bytes `chunk` holds, whether or not the index names it.
    #[cfg(all(
        feature = "object-store",
        any(all(unix, test, feature = "shuttle"), feature = "__fuzz")
    ))]
    pub(in crate::cache) async fn read_whole_chunk(
        &self,
        chunk: crate::cache::ChunkId,
    ) -> Result<AlignedBuf> {
        let block = NonZeroU32::new(BLOCK_SIZE_U64 as u32).expect("a block holds bytes");
        let into = AlignedBuf::new_zeroed(block)?;
        self.io
            .read_exact_at(into, self.chunks.position(chunk))
            .await
    }

    /// Submits now, not when polled, so reads started together run at once.
    pub(in crate::cache) fn read_into(
        &self,
        reader: &DiskChunkReader<'_>,
        from: u32,
        into: AlignedBuf,
    ) -> Result<impl Future<Output = Result<()>> + use<>> {
        let at = reader.position().advanced(u64::from(from));
        let read = self.io.read_at(into, at)?;
        Ok(async move {
            let (buf, read_len) = read.await?;
            if read_len != buf.len() {
                return Err(Error::Io(std::io::Error::new(
                    std::io::ErrorKind::UnexpectedEof,
                    format!("short read of a disk chunk: {read_len} of {}", buf.len()),
                )));
            }
            Ok(())
        })
    }

    /// Locked, so that whoever holds the lock owns the files. Verifies after locking that `path`
    /// still resolves to the locked descriptor's inode so a concurrent unlink/rename cannot split
    /// the cache file from its configured pathname. Reports the leading owner only if the file
    /// already held at least `size` bytes without resizing it: a shorter file may have lost chunks
    /// a prior log still names, and resizing waits until all files are locked and freshly claimed.
    fn open_file(
        file_system: &FileSystem,
        path: &Path,
        size: u64,
        direct_io: bool,
    ) -> Result<(OpenFile, Option<CacheFileOwner>)> {
        let file = file_system.open_cache_file(path, direct_io)?;
        file.try_lock()?;
        Self::verify_opened_identity(file_system, path, &file)?;
        let owner = if file.size()? >= size {
            CacheFileOwner::of(&file)?
        } else {
            None
        };
        Ok((file, owner))
    }

    fn verify_opened_identity(
        file_system: &FileSystem,
        path: &Path,
        opened: &OpenFile,
    ) -> Result<()> {
        let expected = match opened.identity() {
            Ok(id) => id,
            Err(err) if err.kind() == std::io::ErrorKind::Unsupported => return Ok(()),
            Err(err) => return Err(err.into()),
        };
        let current = match file_system.open_existing(path, false)?.identity() {
            Ok(id) => id,
            Err(err) if err.kind() == std::io::ErrorKind::Unsupported => return Ok(()),
            Err(err) => return Err(err.into()),
        };
        if current != expected {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "cache file was replaced during open",
            )
            .into());
        }
        Ok(())
    }
}

#[cfg(all(unix, test, not(feature = "shuttle")))]
mod tests {
    use super::*;

    #[test]
    fn startup_identity_check_rejects_unlinked_or_replaced_cache_file() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("cache.dat");
        let link = dir.path().join("cache.link");
        let fs = FileSystem::default();

        let opened = fs.open_cache_file(&path, false).unwrap();
        opened.try_lock().unwrap();
        CacheFiles::verify_opened_identity(&fs, &path, &opened).unwrap();

        // Symlink-backed cache files follow the target inode while still rejecting replacement.
        std::os::unix::fs::symlink(&path, &link).unwrap();
        CacheFiles::verify_opened_identity(&fs, &link, &opened).unwrap();

        // Replacing the pathname with a new inode fails startup verification.
        std::fs::remove_file(&path).unwrap();
        let replacement = fs.open_cache_file(&path, false).unwrap();
        for candidate in [&path, &link] {
            let err = CacheFiles::verify_opened_identity(&fs, candidate, &opened).unwrap_err();
            assert!(matches!(
                err,
                Error::Io(ref io_err) if io_err.kind() == std::io::ErrorKind::InvalidInput
            ));
        }
        drop(replacement);

        // Unlinking the pathname before verification fails with NotFound.
        std::fs::remove_file(&path).unwrap();
        let err = CacheFiles::verify_opened_identity(&fs, &path, &opened).unwrap_err();
        assert!(matches!(
            err,
            Error::Io(ref io_err) if io_err.kind() == std::io::ErrorKind::NotFound
        ));
    }
}
