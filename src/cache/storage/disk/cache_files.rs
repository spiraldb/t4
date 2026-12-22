use std::future::Future;
use std::num::{NonZeroU32, NonZeroU64};
use std::path::{Path, PathBuf};
use std::sync::PoisonError;

use super::CacheFileOwner;
use super::disk_chunks::{DiskChunkReader, DiskChunks};
use super::headroom::DriveHeadroom;
use crate::cache::storage::persistence::{LogBase, PersistenceLog};
use crate::cache::{BLOCK_SIZE_U64, BlockKey, ChunkId};
use crate::io::aligned_buf::AlignedBuf;
use crate::io::error::{Error, Result};
#[cfg(unix)]
use crate::io::file_system::FileIdentity;
use crate::io::file_system::{FileSystem, OpenFile};
use crate::io::io_task::PageWrite;
use crate::io::io_worker::IoWorker;
use crate::io::sync::atomic::{AtomicBool, Ordering};
use crate::io::sync::{Arc, Mutex, MutexGuard};

#[derive(Clone, Debug)]
pub(in crate::cache) struct DiskFile {
    path: PathBuf,
    capacity: u64,
}

impl DiskFile {
    pub(in crate::cache) fn new(path: PathBuf, capacity: u64) -> Self {
        Self { path, capacity }
    }

    pub(in crate::cache) fn path(&self) -> &Path {
        &self.path
    }
}

pub(in crate::cache::storage) struct UnquarantinedGuard<'a> {
    _guard: MutexGuard<'a, bool>,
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
    quarantined: AtomicBool,
    /// Serializes chunk publication against the one-time quarantine sweep.
    quarantine_swept: Mutex<bool>,
    // Last, so `log` and `headroom` drop their duplicate descriptors before `io` joins the
    // worker thread and releases file locks.
    io: IoWorker,
}

impl CacheFiles {
    /// Reserved trailing guard page past the last chunk: no chunk write ever reaches it, so an
    /// in-flight write to the highest chunk can never re-extend a truncated file back to
    /// `expected_file_len`, and its trailing owner stamp detects truncation even if the file is
    /// externally zero-extended after a failed log append.
    pub(in crate::cache) const GUARD_PAGE: u64 = CacheFileOwner::PAGE;

    pub(in crate::cache) const fn expected_file_len(chunks_per_file: u32) -> u64 {
        CacheFileOwner::PAGE + chunks_per_file as u64 * BLOCK_SIZE_U64 + Self::GUARD_PAGE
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
        let mut verified_owners = Vec::with_capacity(files.len());
        for file in files {
            let (file, owner) = Self::open_file(file_system, &file.path, len, direct_io)?;
            opened.push(file);
            verified_owners.push(owner);
        }
        let open_log = || match log_file {
            Some(path) => PersistenceLog::at(file_system, path, &opened, chunks_per_file),
            None => Ok(None),
        };
        let existing_owners: Option<Vec<CacheFileOwner>> = verified_owners.into_iter().collect();
        let (found, kept) = if existing_owners.is_some() {
            let found = open_log()?;
            let kept = found.as_ref().and_then(PersistenceLog::replay);
            (found, kept)
        } else {
            (None, None)
        };
        let (log, owners) = match (kept.as_ref(), existing_owners) {
            (Some(_), Some(owners)) => (found, owners),
            _ => {
                let owner = CacheFileOwner::fresh(file_system)?;
                owner.claim(&opened)?;
                for file in &opened {
                    if file.size()? < len {
                        file.set_size(len)?;
                    }
                }
                owner.stamp_guards(&opened, len)?;
                (open_log()?, vec![owner; opened.len()])
            }
        };
        if let Some(log) = &log {
            log.rebase(kept.as_ref())?;
        }
        #[cfg(unix)]
        let first_file = opened[0].identity()?;
        let headroom = DriveHeadroom::of(file_system, files, &opened, &owners, len)?;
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

    #[cfg(all(test, feature = "shuttle"))]
    pub(in crate::cache::storage) fn pause_next_write(
        &self,
        drive: usize,
    ) -> crate::io::file_system::WritePause {
        self.headroom
            .as_ref()
            .expect("opened cache files track headroom")
            .pause_next_write(drive)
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
            quarantined: AtomicBool::new(false),
            quarantine_swept: Mutex::new(false),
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

    pub(in crate::cache::storage) fn is_quarantined(&self) -> bool {
        self.quarantined.load(Ordering::Acquire)
    }

    pub(in crate::cache::storage) fn verify_all_intact(&self) -> bool {
        self.check_intact(DriveHeadroom::all_intact)
    }

    pub(in crate::cache::storage) fn verify_drive_intact(&self, file_idx: u32) -> bool {
        self.check_intact(|headroom| headroom.verify_drive_intact(file_idx))
    }

    pub(in crate::cache::storage) fn hold_unquarantined(&self) -> Option<UnquarantinedGuard<'_>> {
        let swept = self
            .quarantine_swept
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        (!*swept && !self.is_quarantined()).then_some(UnquarantinedGuard { _guard: swept })
    }

    /// Latches global quarantine, closes disk allocation, and runs the one-time sweep that
    /// unpublishes every published disk chunk, invokes `forget` to drop its index entry, and
    /// flushes `Free` records to the persistence log.
    pub(in crate::cache::storage) fn quarantine(&self, mut forget: impl FnMut(BlockKey, ChunkId)) {
        self.latch_quarantine();
        let mut swept = self
            .quarantine_swept
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if *swept {
            return;
        }
        let mut changes = self.log.as_ref().map(PersistenceLog::changes);
        for index in 0..self.chunks.chunk_count() {
            let chunk = ChunkId::new(index);
            if let Some(victim) = self.chunks.pin_for_eviction(chunk)
                && victim.unpublish()
            {
                if let Some(log) = &mut changes {
                    log.free(victim.block().file_version(), chunk);
                }
                forget(victim.block(), chunk);
            }
        }
        if let Some(log) = &mut changes {
            let _ = log.flush();
        }
        *swept = true;
    }

    fn latch_quarantine(&self) {
        self.quarantined.store(true, Ordering::Release);
        self.chunks.close();
    }

    fn check_intact(&self, check: impl FnOnce(&DriveHeadroom) -> bool) -> bool {
        if self.is_quarantined() {
            return false;
        }
        let intact = self.headroom.as_ref().is_none_or(check);
        if !intact {
            self.latch_quarantine();
        }
        intact
    }

    pub(in crate::cache::storage) fn truncated_error() -> Error {
        Error::Io(std::io::Error::new(
            std::io::ErrorKind::UnexpectedEof,
            "cache file was truncated",
        ))
    }

    pub(in crate::cache::storage) fn takes_a_block(&self) -> bool {
        !self.is_quarantined()
            && !self.chunks.is_closed()
            && self
                .headroom
                .as_ref()
                .is_none_or(DriveHeadroom::has_free_space)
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

    /// Locked, so that whoever holds the lock owns the files. Reports the verified owner only if
    /// the file already held at least `size` bytes and a matching trailing guard stamp without
    /// resizing it: a shorter or re-extended file may have lost chunks a prior log still names,
    /// and resizing waits until all files are locked and freshly claimed.
    fn open_file(
        file_system: &FileSystem,
        path: &Path,
        size: u64,
        direct_io: bool,
    ) -> Result<(OpenFile, Option<CacheFileOwner>)> {
        let file = file_system.open_cache_file(path, direct_io)?;
        file.try_lock()?;
        let owner = if file.size()? >= size {
            CacheFileOwner::verified_owner(&file, size)?
        } else {
            None
        };
        Ok((file, owner))
    }
}
