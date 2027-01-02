use std::future::Future;
use std::num::NonZeroU32;
use std::num::NonZeroU64;
#[cfg(all(
    feature = "object-store",
    any(all(unix, test, feature = "shuttle"), feature = "__fuzz")
))]
use std::ops::Range;
use std::path::Component;
use std::path::Path;
use std::path::PathBuf;
use std::pin::Pin;
use std::ptr::NonNull;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;
use std::task::Context;
use std::task::Poll;
use std::task::ready;

#[cfg(all(
    feature = "object-store",
    any(all(unix, test, feature = "shuttle"), feature = "__fuzz")
))]
use bytes::Bytes;

use super::disk_chunks::DiskChunkReader;
use super::disk_chunks::DiskChunkWriter;
use super::disk_chunks::DiskChunks;
use super::disk_chunks::DiskStriping;
use super::headroom::DriveHeadroom;
use super::headroom::HeadroomBatch;
use crate::cache::BLOCK_SIZE_U64;
use crate::cache::BlockKey;
use crate::cache::ChunkId;
use crate::cache::FileVersionId;
use crate::cache::storage::cache_file_owner::CacheFileOwner;
#[cfg(any(test, feature = "__verify"))]
use crate::cache::storage::chunks::ChunkAtRestError;
use crate::cache::storage::index::PathTable;
use crate::cache::storage::persistence::LogBase;
use crate::cache::storage::persistence::LogChanges;
use crate::cache::storage::persistence::PersistenceLog;
use crate::cache::storage::persistence::VersionOnDisk;
use crate::io::aligned_buf::AlignedBuf;
#[cfg(all(unix, test, any(not(feature = "shuttle"), feature = "object-store")))]
use crate::io::backend_loop::ReadPause;
use crate::io::error::Error;
use crate::io::error::Result;
use crate::io::file_system::FileIdentity;
use crate::io::file_system::FileSystem;
use crate::io::file_system::OpenFile;
use crate::io::io_task::FileReadTask;
use crate::io::io_task::PageWrite;
use crate::io::io_worker::IoWorker;
use crate::io::sync::Arc;
use crate::io::sync::Mutex;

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

pub(in crate::cache::storage) struct DiskBatchHeadroom<'a> {
    chunks: &'a DiskChunks,
    batch: Option<HeadroomBatch<'a>>,
}

impl<'a> DiskBatchHeadroom<'a> {
    pub(in crate::cache::storage) fn can_place(&mut self, len: u32) -> bool {
        self.batch.as_mut().is_none_or(|batch| batch.can_place(len))
    }

    pub(in crate::cache::storage) fn can_write(&mut self, chunk: ChunkId, len: u32) -> bool {
        self.batch
            .as_mut()
            .is_none_or(|batch| batch.can_write(chunk, len))
    }

    pub(in crate::cache::storage) fn allocate_free(
        &mut self,
        len: u32,
    ) -> Option<DiskChunkWriter<'a>> {
        match &mut self.batch {
            Some(batch) => batch.allocate_free(self.chunks, len),
            None => self.chunks.allocate(),
        }
    }

    pub(in crate::cache::storage) fn reserve_selected_chunk(&mut self, chunk: ChunkId, len: u32) {
        if let Some(batch) = &mut self.batch {
            batch.reserve_selected_chunk(chunk, len);
        }
    }

    pub(in crate::cache::storage) fn mark_writes_submitted(&mut self) {
        if let Some(batch) = &mut self.batch {
            batch.mark_writes_submitted();
        }
    }
}

pub(in crate::cache) struct CacheFiles {
    chunks: Arc<DiskChunks>,
    failed: AtomicBool,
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

/// Expected bytes for a persisted block range (`None` for unknown versions, and for locally
/// retired versions when the caller models retirement).
#[cfg(all(
    feature = "object-store",
    any(all(unix, test, feature = "shuttle"), feature = "__fuzz")
))]
pub type VersionBytes<'a> = dyn Fn(&[u8], &str, u64, Range<u64>) -> Option<Bytes> + 'a;

/// A successful read covers the entire loan, even for a partial block.
pub(in crate::cache::storage) struct DiskRead(FileReadTask);

impl Future for DiskRead {
    type Output = Result<()>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let (buf, read_len) = ready!(Pin::new(&mut self.0).poll(cx))?;
        if read_len != buf.len() {
            return Poll::Ready(Err(Error::Io(std::io::Error::new(
                std::io::ErrorKind::UnexpectedEof,
                format!("short read of a disk chunk: {read_len} of {}", buf.len()),
            ))));
        }
        Poll::Ready(Ok(()))
    }
}

impl CacheFiles {
    /// Default appended record bytes before online log compaction (64 MiB).
    pub(in crate::cache) const DEFAULT_MAX_LOG_BYTES: u64 = PersistenceLog::DEFAULT_MAX_LOG_BYTES;

    pub(in crate::cache) const fn expected_file_len(chunks_per_file: u32) -> u64 {
        CacheFileOwner::PAGE + chunks_per_file as u64 * BLOCK_SIZE_U64
    }

    pub(in crate::cache) fn disk_chunks(files: &[DiskFile]) -> Result<usize> {
        if files.is_empty() {
            return Ok(0);
        }
        let (_, _, striping) = Self::striping(files)?;
        Ok(striping.chunk_count() as usize)
    }

    fn striping(files: &[DiskFile]) -> Result<(NonZeroU32, u32, DiskStriping)> {
        let count = u32::try_from(files.len())
            .ok()
            .and_then(NonZeroU32::new)
            .ok_or(Error::InvalidArgument(
                "the disk tier needs from 1 to 2^32 - 1 files",
            ))?;
        let blocks = files[0].capacity / BLOCK_SIZE_U64;
        if files
            .iter()
            .any(|file| file.capacity / BLOCK_SIZE_U64 != blocks)
        {
            return Err(Error::InvalidArgument(
                "all disk files in a cache must have the same block capacity",
            ));
        }
        if blocks == 0 {
            return Err(Error::InvalidArgument(
                "each disk cache file must hold at least one 1 MiB block",
            ));
        }
        let too_many_chunks =
            || Error::InvalidArgument("a disk tier holds at most 2^32 - 1 chunks");
        let chunks_per_file = u32::try_from(blocks).map_err(|_| too_many_chunks())?;
        let striping = DiskStriping::new(count, chunks_per_file).ok_or_else(too_many_chunks)?;
        Ok((count, chunks_per_file, striping))
    }

    #[expect(clippy::expect_used, reason = "The lower bound is positive.")]
    fn default_queue_depth(devices: usize) -> NonZeroU32 {
        NonZeroU32::new(
            u32::try_from(devices)
                .unwrap_or(u32::MAX)
                .saturating_mul(32)
                .clamp(64, 256),
        )
        .expect("clamped default queue depth is non-zero")
    }

    /// No `O_DSYNC`: a kill loses no write already done, and a log of another boot is never
    /// taken back (`doc/13-persistence.md`). Each build claims the files after replay.
    /// Only the new base can name their chunks after reuse.
    #[expect(
        clippy::cast_possible_truncation,
        reason = "Each restored length fits one chunk."
    )]
    pub(in crate::cache) fn open(
        file_system: &FileSystem,
        files: &[DiskFile],
        log_file: Option<&Path>,
        queue_depth: Option<NonZeroU32>,
        direct_io: bool,
    ) -> Result<Self> {
        let (count, chunks_per_file, striping) = Self::striping(files)?;
        if let Some(log_path) = log_file {
            Self::verify_no_log_path_collision(file_system, files, log_path)?;
        }
        let len = Self::expected_file_len(chunks_per_file);
        let mut opened = Vec::with_capacity(files.len());
        let mut opened_ids = Vec::with_capacity(files.len());
        let mut leading_owners = Vec::with_capacity(files.len());
        for file in files {
            let (file, id, owner) = Self::open_file(file_system, &file.path, len, direct_io)?;
            opened.push(file);
            opened_ids.push(id);
            leading_owners.push(owner);
        }
        if let Some(log_path) = log_file {
            Self::verify_no_opened_log_collision(file_system, &opened_ids, log_path)?;
        }
        let open_log = |owners: &[CacheFileOwner]| match log_file {
            Some(path) => {
                PersistenceLog::at_with_owners(file_system, path, &opened, owners, chunks_per_file)
            }
            None => Ok(None),
        };
        let existing_owners: Option<Vec<CacheFileOwner>> = leading_owners.into_iter().collect();
        let kept = match existing_owners {
            Some(owners) => open_log(&owners)?.as_ref().and_then(PersistenceLog::replay),
            None => None,
        };
        // Publish the new base first. Until rename, a failed build preserves the old pair.
        // A kill between rename and claim leaves a mismatch and forces a cold start.
        let owner = CacheFileOwner::fresh(file_system)?;
        let log = open_log(&vec![owner; opened.len()])?;
        if let Some(log) = &log {
            log.rebase(kept.as_ref())?;
        }
        // Invalidate copies of the old log before any file can grow or reuse a chunk.
        owner.claim(&opened)?;
        for file in &opened {
            if file.size()? < len {
                file.set_size(len)?;
            }
        }
        #[cfg(unix)]
        let first_file = match opened_ids[0] {
            Some(id) => id,
            None => opened[0].identity()?,
        };
        let headroom = DriveHeadroom::of(&opened, chunks_per_file, striping)?;
        let queue_depth =
            queue_depth.unwrap_or_else(|| Self::default_queue_depth(headroom.drive_count()));
        let mut files = Self::on(IoWorker::new(queue_depth, opened)?, count, chunks_per_file)?;
        if let Some(base) = &kept {
            // Only replay proves that a prefix has data. File length includes sparse holes.
            let headroom = &headroom;
            files
                .chunks
                .restore_many(base.versions().iter().flat_map(|entry| {
                    let version = entry.version();
                    entry.blocks().iter().map(move |&(index, chunk)| {
                        let range = version.block_range(index);
                        let len = (range.end - range.start).next_multiple_of(crate::PAGE_SIZE_U64);
                        headroom.record_write(chunk, len as u32);
                        (chunk, BlockKey::new(version.id(), index))
                    })
                }));
        }
        #[cfg(unix)]
        {
            files.first_file = Some(first_file);
        }
        files.log = log;
        files.kept = kept;
        files.headroom = Some(headroom);
        Ok(files)
    }

    /// Restore the path IDs once. The writer must start before the policy admits the blocks.
    pub(in crate::cache::storage) fn restore_paths(
        &mut self,
        paths: &PathTable,
    ) -> Vec<VersionOnDisk> {
        let Some(base) = self.kept.take() else {
            return Vec::new();
        };
        base.restore_paths(paths);
        base.into_versions()
    }

    pub(in crate::cache) fn with_max_log_bytes(mut self, max_log_bytes: NonZeroU64) -> Self {
        self.log = self.log.map(|log| log.with_max_log_bytes(max_log_bytes));
        self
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
            failed: AtomicBool::new(false),
            #[cfg(unix)]
            first_file: None,
            log: None,
            kept: None,
            headroom: None,
            io,
        })
    }

    pub(in crate::cache) fn chunk_count(&self) -> u32 {
        self.chunks.chunk_count()
    }

    #[cfg(all(unix, test, feature = "object-store", feature = "shuttle"))]
    pub(in crate::cache::storage) fn is_chunk_published(&self, chunk: ChunkId) -> bool {
        self.chunks.is_published(chunk)
    }

    #[cfg(all(test, feature = "shuttle"))]
    pub(in crate::cache::storage) fn allocate_chunk(&self) -> Option<DiskChunkWriter<'_>> {
        self.chunks.allocate()
    }

    pub(in crate::cache::storage) fn pin_chunk_for_eviction(
        &self,
        chunk: ChunkId,
    ) -> Option<DiskChunkReader<'_>> {
        self.chunks.pin_for_eviction(chunk)
    }

    pub(in crate::cache::storage) fn read_chunk_handle(
        &self,
        chunk: ChunkId,
        block: BlockKey,
    ) -> Option<DiskChunkReader<'_>> {
        self.chunks.read(chunk, block)
    }

    pub(in crate::cache::storage) fn hold_chunk_for_write(
        &self,
        writer: &DiskChunkWriter<'_>,
    ) -> impl std::any::Any + Send + Sync + use<> {
        writer.hold_for_write(&self.chunks)
    }

    pub(in crate::cache::storage) fn restore_chunk(&self, chunk: ChunkId, block: BlockKey) {
        // The fuzz harness can supply a base directly to a cache without a log.
        #[cfg(all(unix, feature = "__fuzz"))]
        if self.log.is_none() {
            self.chunks.restore_many([(chunk, block)]);
            return;
        }
        // Open already installed the whole base under one lock.
        debug_assert!(self.chunks.read(chunk, block).is_some());
    }

    #[cfg(all(test, any(unix, feature = "shuttle")))]
    pub(in crate::cache::storage) fn close_writes(&self) {
        self.chunks.close();
    }

    pub(in crate::cache::storage) fn is_closed(&self) -> bool {
        self.chunks.is_closed()
    }

    pub(in crate::cache::storage) fn failed(&self) -> bool {
        self.failed.load(Ordering::Relaxed)
    }

    pub(in crate::cache::storage) fn persistence_failed(&self) -> bool {
        self.log.as_ref().is_some_and(PersistenceLog::failed)
    }

    #[cfg(all(test, any(feature = "shuttle", all(unix, feature = "object-store"))))]
    pub(in crate::cache::storage) fn persistence_throttled(&self) -> bool {
        self.log.as_ref().is_some_and(PersistenceLog::retry_pending)
    }

    fn fail_closed(&self) {
        self.failed.store(true, Ordering::Relaxed);
        self.chunks.close();
    }

    pub(in crate::cache::storage) fn seal(&self) -> Result<()> {
        self.chunks.close();
        if let Some(log) = &self.log
            && let Err(error) = log.finish_and_seal()
        {
            // An invalidated log also rejects shutdown. Both error states are terminal.
            if log.changes().is_failed() {
                self.failed.store(true, Ordering::Relaxed);
            }
            return Err(error.into());
        }
        Ok(())
    }

    pub(in crate::cache::storage) fn fail(&self) {
        self.fail_closed();
        if let Some(log) = &self.log {
            log.mark_failed();
        }
    }

    #[cfg(feature = "simulation")]
    pub(in crate::cache::storage) fn abandon_unflushed(&self) {
        self.fail_closed();
        if let Some(log) = &self.log {
            log.abandon_unflushed();
        }
    }

    /// Both a new base and a failed log can drop version registrations.
    pub(in crate::cache::storage) fn compact_log_if_needed(&self, paths: &PathTable) -> bool {
        let Some(log) = &self.log else { return false };
        log.compact_if_needed(paths).unwrap_or_else(|_| {
            self.fail_closed();
            true
        })
    }

    /// Return the number of blocks that the log can accept after the flush.
    pub(in crate::cache::storage) fn flush_batch_paths(
        &self,
        paths: &PathTable,
        retain: impl FnOnce(&mut dyn FnMut(FileVersionId) -> bool),
    ) -> Result<usize> {
        let Some(mut changes) = self.log_changes() else {
            return Ok(usize::MAX);
        };
        retain(&mut |version| changes.ensure_path(paths, version));
        changes.flush().inspect_err(|_| self.fail_closed())?;
        Ok(changes.block_write_capacity())
    }

    pub(in crate::cache::storage) fn retire_logged_versions(
        &self,
        log: &mut LogChanges<'_>,
        paths: &PathTable,
        retired: &[FileVersionId],
    ) -> Result<bool> {
        // A clean seal closes the chunks too. Only a previous failure already
        // triggered the scan for blocks that lost their last log reference.
        if log.is_failed() && self.is_closed() {
            return Ok(false);
        }
        // Both invalidation and failure require a scan for blocks that lost their last name.
        // Only a failure closes the disk tier with an error.
        let result = log.retire_versions(paths, retired);
        if result.is_err() && log.is_failed() {
            self.fail_closed();
        }
        result.map_err(Into::into)
    }

    pub(in crate::cache::storage) fn can_persist_version(
        &self,
        paths: &PathTable,
        version: FileVersionId,
    ) -> bool {
        paths.contains_id(version)
            || self
                .log
                .as_ref()
                .is_some_and(|log| log.accepts_version(version))
    }

    pub(in crate::cache::storage) fn has_log(&self) -> bool {
        self.log.is_some()
    }

    pub(in crate::cache::storage) fn log_changes(&self) -> Option<LogChanges<'_>> {
        self.log.as_ref().map(PersistenceLog::changes)
    }

    pub(in crate::cache::storage) fn free_chunk_count(&self) -> u32 {
        self.chunks.free_count()
    }

    #[cfg(any(test, feature = "__verify"))]
    pub(in crate::cache::storage) fn check_chunks_at_rest(
        &self,
    ) -> std::result::Result<Vec<Option<BlockKey>>, ChunkAtRestError> {
        self.chunks.blocks_at_rest()
    }

    #[cfg(all(unix, test, feature = "object-store"))]
    pub(in crate::cache::storage) fn pending_log_metadata_counts(&self) -> (usize, usize) {
        self.log
            .as_ref()
            .map_or((0, 0), PersistenceLog::pending_metadata_counts)
    }

    #[cfg(all(test, feature = "shuttle"))]
    #[expect(
        clippy::unwrap_in_result,
        clippy::unwrap_used,
        reason = "The test fixture requires a live persistence log."
    )]
    pub(in crate::cache::storage) fn replay_log(&self) -> Option<LogBase> {
        self.log.as_ref().unwrap().replay()
    }

    #[cfg(all(test, feature = "shuttle"))]
    #[expect(
        clippy::unwrap_used,
        reason = "The test fixture requires a live persistence log."
    )]
    pub(in crate::cache::storage) fn log_retains_version(&self, id: FileVersionId) -> bool {
        self.log_changes().unwrap().retains_version(id)
    }

    #[cfg(all(test, feature = "shuttle"))]
    #[expect(
        clippy::unwrap_used,
        reason = "The test fixture requires a live persistence log."
    )]
    pub(in crate::cache::storage) fn inject_log_failure(&self) {
        self.log.as_ref().unwrap().mark_failed();
    }

    #[cfg(all(test, any(feature = "shuttle", all(unix, feature = "object-store"))))]
    #[expect(
        clippy::unwrap_used,
        reason = "The test fixture requires a live persistence log."
    )]
    pub(in crate::cache::storage) fn flush_log(&self) {
        if let Some(mut changes) = self.log_changes() {
            changes.flush().unwrap();
        }
    }

    #[cfg(all(feature = "object-store", any(all(unix, test), feature = "__verify")))]
    pub(in crate::cache::storage) fn abandon_log(&self) {
        if let Some(log) = &self.log {
            log.abandon();
        }
    }

    pub(in crate::cache::storage) fn queue_depth(&self) -> NonZeroU32 {
        self.io.queue_depth()
    }

    pub(in crate::cache::storage) fn is_io_worker_thread(&self) -> bool {
        self.io.is_current_thread()
    }

    #[cfg(all(unix, test, any(not(feature = "shuttle"), feature = "object-store")))]
    pub(in crate::cache) fn pausing_next_read(&self) -> ReadPause {
        self.io.pausing_next_read()
    }

    #[cfg(unix)]
    pub(in crate::cache) fn first_file(&self) -> Option<FileIdentity> {
        self.first_file
    }

    pub(in crate::cache::storage) fn takes_a_block(&self, len: u32) -> bool {
        !self.chunks.is_closed()
            && self
                .headroom
                .as_ref()
                .is_none_or(|headroom| headroom.can_take(len))
            && self
                .log
                .as_ref()
                .is_none_or(|log| !log.is_throttled() || log.changes().can_queue_block())
    }

    pub(in crate::cache::storage) fn begin_disk_batch(&self) -> DiskBatchHeadroom<'_> {
        DiskBatchHeadroom {
            chunks: &self.chunks,
            batch: self.headroom.as_ref().map(DriveHeadroom::begin_batch),
        }
    }

    pub(in crate::cache::storage) fn record_write(&self, chunk: ChunkId, len: u32) {
        if let Some(headroom) = &self.headroom {
            headroom.record_write(chunk, len);
        }
    }

    pub(in crate::cache::storage) async fn write_batch(
        &self,
        writes: Vec<PageWrite>,
    ) -> Result<()> {
        self.io.write(writes)?.await
    }

    /// The worker owns both the destination and the disk pin even if the caller cancels.
    #[expect(
        clippy::expect_used,
        reason = "Only the worker and the caller own the loan."
    )]
    fn lend_for_read(
        &self,
        reader: &DiskChunkReader<'_>,
        mut into: AlignedBuf,
    ) -> (AlignedBuf, impl FnOnce() -> AlignedBuf + use<>) {
        let ptr = NonNull::new(into.as_mut_ptr()).expect("an aligned buffer is non-null");
        let len = NonZeroU32::new(into.len_u32()).expect("an aligned buffer is nonempty");
        // The mutex makes the guard Sync. No thread accesses the original buffer during I/O.
        let guard = Arc::new((Mutex::new(into), reader.hold_for_read(&self.chunks)));
        // SAFETY: The guard owns the original aligned allocation or loan. Only the worker
        // writes these pages. The caller can recover the buffer only after the loan ends.
        let loan = unsafe { AlignedBuf::lent(ptr, len, Arc::clone(&guard) as _) };
        (loan, move || {
            let (buffer, _) = Arc::into_inner(guard).expect("the worker returned the loan");
            buffer.into_inner().expect("the guard never locks")
        })
    }

    pub(in crate::cache::storage) async fn read_chunk_start(
        &self,
        reader: &DiskChunkReader<'_>,
        into: AlignedBuf,
    ) -> Result<AlignedBuf> {
        let (loan, recover) = self.lend_for_read(reader, into);
        drop(self.io.read_exact_at(loan, reader.position()).await?);
        Ok(recover())
    }

    /// Submits now, not when polled, so reads started together run at once.
    pub(in crate::cache::storage) fn read_into(
        &self,
        reader: &DiskChunkReader<'_>,
        from: u32,
        into: AlignedBuf,
    ) -> Result<DiskRead> {
        let at = reader.position().advanced(u64::from(from));
        let (loan, _) = self.lend_for_read(reader, into);
        self.io.read_at(loan, at).map(DiskRead)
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
    ) -> Result<(OpenFile, Option<FileIdentity>, Option<CacheFileOwner>)> {
        let file = file_system.open_cache_file(path, direct_io)?;
        file.try_lock()?;
        let identity = Self::verify_opened_identity(file_system, path, &file)?;
        let owner = if file.size()? >= size {
            CacheFileOwner::of(&file)?
        } else {
            None
        };
        Ok((file, identity, owner))
    }

    fn verify_opened_identity(
        file_system: &FileSystem,
        path: &Path,
        opened: &OpenFile,
    ) -> Result<Option<FileIdentity>> {
        let expected = match opened.identity() {
            Ok(id) => id,
            Err(err) if err.kind() == std::io::ErrorKind::Unsupported => return Ok(None),
            Err(err) => return Err(err.into()),
        };
        let current = match file_system.followed_file_identity(path) {
            Ok(id) => id,
            Err(err) if err.kind() == std::io::ErrorKind::Unsupported => return Ok(Some(expected)),
            Err(err) => return Err(err.into()),
        };
        if current != expected {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "cache file was replaced during open",
            )
            .into());
        }
        Ok(Some(expected))
    }

    fn log_temp_path(log_path: &Path) -> PathBuf {
        let mut tmp = log_path.as_os_str().to_owned();
        tmp.push(".tmp");
        PathBuf::from(tmp)
    }

    fn strip_cur_dir(path: &Path) -> PathBuf {
        path.components()
            .filter(|component| !matches!(component, Component::CurDir))
            .collect()
    }

    fn collect_existing_identities(
        file_system: &FileSystem,
        path: &Path,
        out: &mut Vec<FileIdentity>,
    ) {
        if let Ok((entry, target)) = file_system.path_identities(path) {
            if !out.contains(&entry) {
                out.push(entry);
            }
            if let Some(target) = target
                && !out.contains(&target)
            {
                out.push(target);
            }
        }
    }

    fn reserved_log_identities(file_system: &FileSystem, log_path: &Path) -> Vec<FileIdentity> {
        let tmp_path = Self::log_temp_path(log_path);
        let mut reserved = Vec::new();
        Self::collect_existing_identities(file_system, log_path, &mut reserved);
        Self::collect_existing_identities(file_system, &tmp_path, &mut reserved);
        reserved
    }

    fn verify_no_log_path_collision(
        file_system: &FileSystem,
        files: &[DiskFile],
        log_path: &Path,
    ) -> Result<()> {
        let resolved_log = Self::strip_cur_dir(&file_system.resolve_path(log_path)?);
        let resolved_tmp = Self::log_temp_path(&resolved_log);
        let reserved_ids = Self::reserved_log_identities(file_system, log_path);
        let mut candidate_ids = Vec::new();

        for file in files {
            let resolved_file = Self::strip_cur_dir(&file_system.resolve_path(&file.path)?);
            if resolved_file == resolved_log || resolved_file == resolved_tmp {
                return Err(Error::InvalidArgument(
                    "cache file path must not match persistence log or temporary log path",
                ));
            }
            if !reserved_ids.is_empty() {
                candidate_ids.clear();
                Self::collect_existing_identities(file_system, &file.path, &mut candidate_ids);
                if candidate_ids.iter().any(|id| reserved_ids.contains(id)) {
                    return Err(Error::InvalidArgument(
                        "cache file must not alias persistence log or temporary log file",
                    ));
                }
            }
        }
        Ok(())
    }

    fn verify_no_opened_log_collision(
        file_system: &FileSystem,
        opened_ids: &[Option<FileIdentity>],
        log_path: &Path,
    ) -> Result<()> {
        let reserved_ids = Self::reserved_log_identities(file_system, log_path);
        if reserved_ids.is_empty() {
            return Ok(());
        }
        for id in opened_ids.iter().flatten() {
            if reserved_ids.contains(id) {
                return Err(Error::InvalidArgument(
                    "cache file must not alias persistence log or temporary log file",
                ));
            }
        }
        Ok(())
    }
}

#[cfg(all(
    feature = "object-store",
    any(all(unix, test, feature = "shuttle"), feature = "__fuzz")
))]
impl CacheFiles {
    pub(in crate::cache::storage) async fn check_replay_bytes(
        &self,
        expected: &VersionBytes<'_>,
    ) -> std::result::Result<(), String> {
        let Some(log) = &self.log else {
            return Ok(());
        };
        let base = log.replay().ok_or_else(|| {
            "the log no longer replays: a build after a kill would start cold".to_owned()
        })?;
        for version in base.versions() {
            let size = version.version().size();
            for &(index, chunk) in version.blocks() {
                let named = || {
                    let path = String::from_utf8_lossy(version.path());
                    let e_tag = version.e_tag();
                    format!("{chunk:?}, named for block {index} of {path} at e-tag {e_tag}")
                };
                let start = u64::from(index) * BLOCK_SIZE_U64;
                let range = start..size.min(start + BLOCK_SIZE_U64);
                let want = expected(version.path(), version.e_tag(), size, range)
                    .ok_or_else(|| format!("{}: unknown or locally retired version", named()))?;
                let held = (self.read_whole_chunk(chunk).await)
                    .map_err(|error| format!("{}: {error}", named()))?;
                if held.as_slice()[..want.len()] != want[..] {
                    // A writer can flush Free and reuse this chunk between replay and read.
                    // Reject the mismatch if the log still names the same block.
                    if log.replay().is_some_and(|now| {
                        now.versions().iter().all(|v| {
                            v.version() != version.version()
                                || !v.blocks().contains(&(index, chunk))
                        })
                    }) {
                        continue;
                    }
                    return Err(format!("{} holds other bytes", named()));
                }
            }
        }
        Ok(())
    }

    /// The bytes `chunk` holds, whether or not the index names it.
    #[expect(
        clippy::cast_possible_truncation,
        reason = "The fixed page and block sizes fit the destination type."
    )]
    #[expect(clippy::expect_used, reason = "The block size is positive.")]
    pub(in crate::cache::storage) async fn read_whole_chunk(
        &self,
        chunk: ChunkId,
    ) -> Result<AlignedBuf> {
        let block = NonZeroU32::new(BLOCK_SIZE_U64 as u32).expect("a block holds bytes");
        let into = AlignedBuf::new_zeroed(block)?;
        self.io
            .read_exact_at(into, self.chunks.position(chunk))
            .await
    }
}

#[cfg(test)]
mod queue_depth_tests {
    use super::CacheFiles;

    #[test]
    fn default_queue_depth_scales_with_devices_and_clamps() {
        let expected = [64, 64, 64, 96, 128, 160, 192, 224, 256, 256];
        for (devices, depth) in expected.into_iter().enumerate() {
            assert_eq!(CacheFiles::default_queue_depth(devices).get(), depth);
        }
        assert_eq!(CacheFiles::default_queue_depth(usize::MAX).get(), 256);
    }
}

#[cfg(test)]
#[cfg(all(unix, not(feature = "shuttle")))]
mod tests {
    use std::os::unix::fs::symlink;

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
        symlink(&path, &link).unwrap();
        CacheFiles::verify_opened_identity(&fs, &link, &opened).unwrap();

        // Replacing the pathname with a new inode fails startup verification.
        std::fs::remove_file(&path).unwrap();
        let replacement = fs.open_cache_file(&path, false).unwrap();
        for candidate in [&path, &link] {
            let err = CacheFiles::verify_opened_identity(&fs, candidate, &opened).unwrap_err();
            assert!(matches!(
                &err,
                Error::Io(io_err) if io_err.kind() == std::io::ErrorKind::InvalidInput
            ));
        }
        drop(replacement);

        // Unlinking the pathname before verification fails with NotFound.
        std::fs::remove_file(&path).unwrap();
        let err = CacheFiles::verify_opened_identity(&fs, &path, &opened).unwrap_err();
        assert!(matches!(
            &err,
            Error::Io(io_err) if io_err.kind() == std::io::ErrorKind::NotFound
        ));
    }

    #[test]
    fn oversized_tiers_fail_before_any_file_opens() {
        let dir = tempfile::tempdir().unwrap();
        for count in [1, 2] {
            let capacity = (1_u64 << 32) / count * BLOCK_SIZE_U64;
            let files: Vec<_> = (0..count)
                .map(|i| DiskFile::new(dir.path().join(i.to_string()), capacity))
                .collect();
            assert!(matches!(
                CacheFiles::open(&FileSystem::default(), &files, None, None, false),
                Err(Error::InvalidArgument(_))
            ));
            assert!(files.iter().all(|file| !file.path.exists()));
        }
    }

    #[test]
    fn unequal_block_counts_fail_before_any_file_opens() {
        let dir = tempfile::tempdir().unwrap();
        let files = [
            DiskFile::new(dir.path().join("a"), 2 * BLOCK_SIZE_U64 - 1),
            DiskFile::new(dir.path().join("b"), 2 * BLOCK_SIZE_U64),
        ];
        assert!(matches!(
            CacheFiles::open(&FileSystem::default(), &files, None, None, false),
            Err(Error::InvalidArgument(
                "all disk files in a cache must have the same block capacity"
            ))
        ));
        assert!(files.iter().all(|file| !file.path.exists()));
    }

    #[test]
    fn open_rejects_sub_block_capacities_and_log_or_temp_log_collisions() {
        let dir = tempfile::tempdir().unwrap();
        let fs = FileSystem::default();
        let qd = NonZeroU32::new(4);

        // 1. Capacities smaller than 1 MiB (0 usable chunks) fail with InvalidArgument without
        //    creating files on disk.
        for tiny in [0, 1, crate::PAGE_SIZE_U64, BLOCK_SIZE_U64 - 1] {
            let tiny_path = dir.path().join(format!("tiny-{tiny}.cache"));
            let err = CacheFiles::open(
                &fs,
                &[DiskFile::new(tiny_path.clone(), tiny)],
                None,
                qd,
                false,
            )
            .err()
            .expect("sub-1MiB disk capacity must fail");
            assert!(matches!(err, Error::InvalidArgument(_)), "got {err:?}");
            assert!(!tiny_path.exists());
        }

        // 2. Direct, `./`-normalized, hardlink, existing symlink, and dangling symlink collisions
        //    with `<log>` and `<log>.tmp` are all rejected with InvalidArgument.
        let log_path = dir.path().join("cache.log");
        let tmp_path = dir.path().join("cache.log.tmp");

        for colliding in [
            log_path.clone(),
            tmp_path.clone(),
            dir.path().join("./cache.log"),
            dir.path().join("./cache.log.tmp"),
        ] {
            let err = CacheFiles::open(
                &fs,
                &[DiskFile::new(colliding, BLOCK_SIZE_U64)],
                Some(&log_path),
                qd,
                false,
            )
            .err()
            .expect("log path collision must fail");
            assert!(matches!(err, Error::InvalidArgument(_)), "got {err:?}");
        }
        assert!(!log_path.exists() && !tmp_path.exists());

        // Dangling symlink pointing to not-yet-created `<log>` or `<log>.tmp`.
        let dangling_to_log = dir.path().join("dangling-log.cache");
        symlink(&log_path, &dangling_to_log).unwrap();
        let err = CacheFiles::open(
            &fs,
            &[DiskFile::new(dangling_to_log, BLOCK_SIZE_U64)],
            Some(&log_path),
            qd,
            false,
        )
        .err()
        .expect("dangling symlink to log must fail");
        assert!(matches!(err, Error::InvalidArgument(_)), "got {err:?}");
        drop(std::fs::remove_file(&log_path));

        // Existing `<log>` and `<log>.tmp` aliased via hardlink or symlink preserve contents.
        std::fs::write(&log_path, b"keep-log").unwrap();
        std::fs::write(&tmp_path, b"keep-tmp").unwrap();
        let hardlink_log = dir.path().join("hardlink-log.cache");
        let symlink_tmp = dir.path().join("symlink-tmp.cache");
        std::fs::hard_link(&log_path, &hardlink_log).unwrap();
        symlink(&tmp_path, &symlink_tmp).unwrap();

        for alias in [hardlink_log, symlink_tmp] {
            let err = CacheFiles::open(
                &fs,
                &[DiskFile::new(alias, BLOCK_SIZE_U64)],
                Some(&log_path),
                qd,
                false,
            )
            .err()
            .expect("aliased log/tmp collision must fail");
            assert!(matches!(err, Error::InvalidArgument(_)), "got {err:?}");
        }
        assert_eq!(std::fs::read(&log_path).unwrap(), b"keep-log");
        assert_eq!(std::fs::read(&tmp_path).unwrap(), b"keep-tmp");
    }
}
