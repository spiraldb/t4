use std::collections::{HashMap, HashSet};
use std::hash::{BuildHasherDefault, Hasher};
use std::io;
use std::num::NonZeroU64;
use std::path::{Path, PathBuf};
use std::sync::PoisonError;
use std::time::Duration;

use super::log::{BootId, DiskLog, LogEntry};
use super::{LogBase, LogReader, LogWriter, VersionOnDisk};
use crate::cache::storage::FileVersion;
use crate::cache::storage::disk::CacheFileOwner;
use crate::cache::storage::index::PathTable;
use crate::cache::{BlockKey, ChunkId, FileVersionId};
use crate::io::file_system::{FileIdentity, FileSystem, OpenFile};
use crate::io::sync::{Mutex, MutexGuard};

pub(in crate::cache) struct PersistenceLog {
    file_system: FileSystem,
    path: PathBuf,
    cache_files: Vec<OpenFile>,
    layout: CacheLayout,
    boot: BootId,
    max_log_bytes: NonZeroU64,
    paths_capacity: usize,
    append: Mutex<Option<LogAppend>>,
}

impl PersistenceLog {
    /// Default appended record bytes before online log compaction (64 MiB).
    pub(in crate::cache) const DEFAULT_MAX_LOG_BYTES: u64 = 64 << 20;

    #[cfg(any(all(unix, test, not(feature = "shuttle")), feature = "__fuzz"))]
    pub(in crate::cache) fn at(
        file_system: &FileSystem,
        path: &Path,
        opened: &[OpenFile],
        chunks_per_file: u32,
    ) -> io::Result<Option<Self>> {
        Self::open(
            file_system,
            path,
            opened,
            None,
            chunks_per_file,
            BootId::current(file_system).ok(),
        )
    }

    pub(in crate::cache) fn at_with_owners(
        file_system: &FileSystem,
        path: &Path,
        opened: &[OpenFile],
        owners: &[CacheFileOwner],
        chunks_per_file: u32,
    ) -> io::Result<Option<Self>> {
        Self::open(
            file_system,
            path,
            opened,
            Some(owners),
            chunks_per_file,
            BootId::current(file_system).ok(),
        )
    }

    pub(in crate::cache) fn set_max_log_bytes(&mut self, max_log_bytes: NonZeroU64) {
        self.max_log_bytes = max_log_bytes;
    }

    pub(in crate::cache) fn set_paths_capacity(&mut self, paths_capacity: usize) {
        self.paths_capacity = paths_capacity;
    }

    #[cfg(all(unix, test, not(feature = "shuttle")))]
    pub(super) fn at_in_boot(
        file_system: &FileSystem,
        path: &Path,
        opened: &[OpenFile],
        chunks_per_file: u32,
        boot: Option<BootId>,
    ) -> io::Result<Option<Self>> {
        Self::open(file_system, path, opened, None, chunks_per_file, boot)
    }

    /// With no boot id, nothing could tell a log of another boot, and without a file's creation
    /// time or owner nothing could tell it from another: no log, and none left behind.
    fn open(
        file_system: &FileSystem,
        path: &Path,
        opened: &[OpenFile],
        owners: Option<&[CacheFileOwner]>,
        chunks_per_file: u32,
        boot: Option<BootId>,
    ) -> io::Result<Option<Self>> {
        let path = file_system.resolve_path(path)?;
        let files = match owners {
            Some(owners) => {
                debug_assert_eq!(owners.len(), opened.len());
                (owners.len() == opened.len())
                    .then(|| {
                        opened
                            .iter()
                            .zip(owners.iter().copied())
                            .map(|(file, owner)| FileStamp::of(file, Some(owner)))
                            .collect::<Option<_>>()
                    })
                    .flatten()
            }
            None => opened
                .iter()
                .map(|file| FileStamp::of(file, None))
                .collect::<Option<_>>(),
        };
        let (Some(boot), Some(files)) = (boot, files) else {
            match file_system.remove(&path) {
                Ok(()) => {}
                Err(error) if error.kind() == io::ErrorKind::NotFound => {}
                Err(error) => return Err(error),
            }
            return Ok(None);
        };
        let cache_files = opened
            .iter()
            .map(OpenFile::try_clone)
            .collect::<io::Result<Vec<_>>>()?;
        Ok(Some(Self {
            file_system: file_system.clone(),
            path,
            cache_files,
            layout: CacheLayout {
                chunks_per_file,
                files,
            },
            boot,
            max_log_bytes: NonZeroU64::new(Self::DEFAULT_MAX_LOG_BYTES)
                .expect("default max log bytes is non-zero"),
            paths_capacity: PathTable::DEFAULT_MIN_CAPACITY,
            append: Mutex::new(None),
        }))
    }

    /// The blocks a build may keep: `None` for a log of another boot or of other files, or
    /// one that is absent, unreadable or doubtful.
    pub(in crate::cache) fn replay(&self) -> Option<LogBase> {
        let bytes = self.file_system.read(&self.path).ok()?;
        DiskLog::replay(&bytes, &self.layout, self.boot)
    }

    /// Before a chunk is written, so each record appended after applies to the base: the blocks
    /// kept, or none.
    pub(in crate::cache) fn rebase(&self, kept: Option<&LogBase>) -> io::Result<()> {
        let empty = LogBase::new(0, Vec::new());
        self.replace_base(kept.unwrap_or(&empty))
    }

    fn write_base_file(&self, base: &LogBase) -> io::Result<(OpenFile, u64)> {
        self.write_base_file_inner(DiskLog::base(base, &self.layout, self.boot), None, || {})
            .map_err(BaseWriteError::into_io)
    }

    fn write_base_file_inner<F: FnOnce()>(
        &self,
        encoded: Vec<u8>,
        expected_target: Option<FileIdentity>,
        after_rename: F,
    ) -> Result<(OpenFile, u64), BaseWriteError> {
        let mut temporary = self.path.as_os_str().to_owned();
        temporary.push(".tmp");
        let temporary = PathBuf::from(temporary);
        let file = self
            .file_system
            .write_and_open_read_append(&temporary, &encoded)
            .map_err(BaseWriteError::Io)
            .and_then(|file| {
                if let Some(expected) = expected_target {
                    match self.file_system.file_identity(&self.path) {
                        Ok(id) if id == expected => {}
                        Ok(_) => {
                            return Err(BaseWriteError::DamagedDestination(
                                "the persistence log pathname changed before publication",
                            ));
                        }
                        Err(error) if error.kind() == io::ErrorKind::NotFound => {
                            return Err(BaseWriteError::DamagedDestination(
                                "the persistence log pathname was removed before publication",
                            ));
                        }
                        Err(error) => return Err(BaseWriteError::Io(error)),
                    }
                }
                self.file_system
                    .rename(&temporary, &self.path)
                    .map_err(BaseWriteError::Io)?;
                after_rename();
                Ok(file)
            });
        if file.is_err() {
            let _ = self.file_system.remove(&temporary);
        }
        Ok((file?, encoded.len() as u64))
    }

    fn known_versions_of(base: &LogBase) -> VersionIdSet {
        let mut versions =
            VersionIdSet::with_capacity_and_hasher(base.versions().len(), Default::default());
        for version in base.versions() {
            versions.insert(version.version().id().get());
        }
        versions
    }

    fn read_exact_len(file: &OpenFile, expected_bytes: u64) -> io::Result<Option<Vec<u8>>> {
        if file.size()? != expected_bytes {
            return Ok(None);
        }
        let len = usize::try_from(expected_bytes)
            .map_err(|_| io::Error::other("log file exceeds usize"))?;
        let mut out = vec![0u8; len];
        let mut offset = 0usize;
        while offset < len {
            match file.read_at(&mut out[offset..], offset as u64) {
                Ok(0) => return Ok(None),
                Ok(read) => offset += read,
                Err(err) if err.kind() == io::ErrorKind::Interrupted => {}
                Err(err) => return Err(err),
            }
        }
        Ok(Some(out))
    }

    fn fail_damaged_log(&self, append: &mut LogAppend, message: &'static str) -> io::Error {
        CacheFileOwner::clear_leading_owners(&self.cache_files);
        append.mark_failed(&self.cache_files);
        io::Error::new(io::ErrorKind::InvalidData, message)
    }

    fn lock_append(&self) -> MutexGuard<'_, Option<LogAppend>> {
        self.append.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn replace_base(&self, base: &LogBase) -> io::Result<()> {
        let (file, base_bytes) = self.write_base_file(base)?;
        *self.lock_append() = Some(LogAppend::from_base(file, base_bytes, base));
        Ok(())
    }

    pub(in crate::cache) fn changes(&self) -> LogChanges<'_> {
        LogChanges {
            log: self,
            append: self.lock_append(),
        }
    }

    #[cfg(all(unix, test, any(not(feature = "shuttle"), feature = "object-store")))]
    pub(in crate::cache) fn pending_metadata_counts(&self) -> (usize, usize) {
        self.lock_append().as_ref().map_or((0, 0), |append| {
            (append.pending.len(), append.known_versions.len())
        })
    }

    #[cfg(all(unix, test, not(feature = "shuttle")))]
    pub(in crate::cache) fn pending_prune_scans(&self) -> usize {
        self.lock_append()
            .as_ref()
            .map_or(0, |append| append.prune_scans)
    }

    pub(in crate::cache) fn knows_version(&self, version: FileVersionId) -> bool {
        self.lock_append().as_ref().is_some_and(|append| {
            append.accepts_entries() && append.known_versions.contains(&version.get())
        })
    }

    /// Atomically rebases the log in place once appended records reach
    /// `max_log_bytes.max(base_bytes)`, amortizing base-rewrite bytes against appended records.
    ///
    /// The disk writer compacts between batches. Before publication, eviction checks
    /// `knows_version` again under the append lock.
    pub(in crate::cache) fn compact_if_needed(&self, paths: &PathTable) -> io::Result<bool> {
        self.compact_if_needed_inner(paths, || {}, || {})
    }

    #[cfg(all(unix, test, not(feature = "shuttle")))]
    pub(super) fn compact_if_needed_with_hooks(
        &self,
        paths: &PathTable,
        after_replay: impl FnOnce(),
        after_rename: impl FnOnce(),
    ) -> io::Result<bool> {
        self.compact_if_needed_inner(paths, after_replay, after_rename)
    }

    fn compact_if_needed_inner(
        &self,
        paths: &PathTable,
        after_replay: impl FnOnce(),
        after_rename: impl FnOnce(),
    ) -> io::Result<bool> {
        let mut guard = self.lock_append();
        let Some(append) = guard.as_mut() else {
            return Ok(false);
        };
        if append.state.is_closed_cleanly() {
            return Ok(false);
        }
        if append.state == AppendState::Failed {
            return Err(io::Error::other(
                "the persistence log failed; disk writes are closed",
            ));
        }
        let paths_cap = self.paths_capacity.min(paths.capacity().get());
        if !append.needs_compaction(self.max_log_bytes.get(), paths_cap) {
            return Ok(false);
        }
        self.rebase_live_log_locked(append, paths, None, after_replay, after_rename)?;
        Ok(true)
    }

    /// Replay rejects a Path below the base ID floor. RAM and provisional IDs can
    /// predate disk versions. Those newer disk versions go into the atomic replacement
    /// as records so the base permits a later Path for each older ID.
    fn encode_compacted(&self, base: &mut LogBase, floor: Option<FileVersionId>) -> Vec<u8> {
        let Some(id) = floor else {
            return DiskLog::base(base, &self.layout, self.boot);
        };
        let next_id = std::mem::replace(&mut base.next_id, id.get());
        let newer: Vec<_> = base
            .versions
            .extract_if(.., |v| v.version().id() >= id)
            .collect();
        let mut bytes = DiskLog::base(base, &self.layout, self.boot);
        base.next_id = next_id;
        if !newer.is_empty() {
            for v in &newer {
                let path =
                    VersionOnDisk::new(v.path().into(), v.e_tag().into(), v.version(), vec![]);
                bytes.extend(DiskLog::record(&[LogEntry::Path(path)]));
                for blocks in v.blocks().chunks(65_536) {
                    let adds: Vec<_> = blocks
                        .iter()
                        .map(|&(index, chunk)| LogEntry::Add {
                            version: v.version().id().get(),
                            index,
                            chunk: chunk.index(),
                        })
                        .collect();
                    bytes.extend(DiskLog::record(&adds));
                }
            }
            base.versions.extend(newer);
            base.versions
                .sort_unstable_by(|a, b| a.path().cmp(b.path()));
        }
        bytes
    }

    fn rebase_live_log_locked(
        &self,
        append: &mut LogAppend,
        paths: &PathTable,
        keep_new_id: Option<FileVersionId>,
        after_replay: impl FnOnce(),
        after_rename: impl FnOnce(),
    ) -> io::Result<()> {
        append.prune_unreferenced_pending(paths, &[]);
        append.write_pending(&self.cache_files)?;
        let Some(expected_bytes) = append.base_bytes.checked_add(append.appended_bytes) else {
            return Err(self.fail_damaged_log(append, "the persistence log byte length overflowed"));
        };
        let bytes = match Self::read_exact_len(&append.file, expected_bytes) {
            Ok(Some(bytes)) => bytes,
            Ok(None) => {
                return Err(self.fail_damaged_log(
                    append,
                    "the persistence log length did not match appended records",
                ));
            }
            Err(error) => {
                append.mark_failed(&self.cache_files);
                return Err(error);
            }
        };
        let Some(replayed) = DiskLog::replay_complete(&bytes, &self.layout, self.boot) else {
            return Err(self.fail_damaged_log(
                append,
                "the persistence log could not be replayed completely for compaction",
            ));
        };
        after_replay();
        let open_identity = match append.file.identity() {
            Ok(id) => id,
            Err(error) => {
                append.mark_failed(&self.cache_files);
                return Err(error);
            }
        };
        let next_id = replayed.next_id().max(paths.next_id());
        let mut compacted = LogBase::new(next_id, replayed.into_versions());
        // RAM paths and staged reads can predate disk versions. Replay must accept
        // their IDs when a later batch first appends their Path records.
        let known_versions = Self::known_versions_of(&compacted);
        let (pending, floor) = paths.retain_versions(&known_versions, keep_new_id, next_id);
        let encoded = self.encode_compacted(&mut compacted, floor);
        let (file, base_bytes) =
            match self.write_base_file_inner(encoded, Some(open_identity), after_rename) {
                Ok(written) => written,
                Err(BaseWriteError::DamagedDestination(message)) => {
                    return Err(self.fail_damaged_log(append, message));
                }
                Err(BaseWriteError::Io(error)) => {
                    append.mark_failed(&self.cache_files);
                    return Err(error);
                }
            };
        #[cfg(all(unix, test, not(feature = "shuttle")))]
        let prune_scans = append.prune_scans;
        *append = LogAppend::with_versions(file, base_bytes, &compacted, known_versions);
        #[cfg(all(unix, test, not(feature = "shuttle")))]
        {
            append.prune_scans = prune_scans;
        }
        for path in pending {
            append.queue_named(path);
        }
        Ok(())
    }

    #[cfg(all(unix, test, not(feature = "shuttle")))]
    pub(super) fn flush_pending_chunked(&self, max_body_bytes: usize) -> io::Result<()> {
        match self.changes().append.as_mut() {
            Some(append) if !append.state.is_closed_cleanly() => {
                append.write_pending_chunked(max_body_bytes, &self.cache_files)
            }
            _ => Ok(()),
        }
    }

    /// Appends the last batch and rejects later entries. The caller closes the chunk table
    /// first so the writer cannot reuse a chunk after the log seals.
    pub(in crate::cache) fn finish_and_seal(&self) -> io::Result<()> {
        let mut guard = self.lock_append();
        let Some(append) = guard.as_mut() else {
            return Ok(());
        };
        if append.state.is_closed_cleanly() {
            return Ok(());
        }
        append.write_pending(&self.cache_files)?;
        append.seal();
        Ok(())
    }

    /// Latches the log into `AppendState::Failed` and drops in-memory metadata without writing
    /// pending entries to `<log>` when the disk writer fails or stops uncleanly.
    pub(in crate::cache::storage) fn mark_failed(&self) {
        if let Some(append) = self.lock_append().as_mut()
            && !matches!(append.state, AppendState::Sealed | AppendState::Failed)
        {
            append.mark_failed(&self.cache_files);
        }
    }

    /// Discards unflushed in-memory entries while keeping already-committed `<log>` records intact
    /// (used when dropping a simulated cache without `shutdown().await`, modeling abrupt process
    /// exit per `doc/13-persistence.md` decision 6).
    #[cfg(feature = "simulation")]
    pub(in crate::cache::storage) fn abandon_unflushed(&self) {
        if let Some(append) = self.lock_append().as_mut()
            && !matches!(append.state, AppendState::Sealed | AppendState::Failed)
        {
            append.seal();
        }
    }

    #[cfg(all(feature = "object-store", any(all(unix, test), feature = "__fuzz")))]
    pub(in crate::cache) fn abandon(&self) {
        if let Some(append) = self.lock_append().as_mut()
            && append.state == AppendState::Active
        {
            append.state = AppendState::Abandoned;
        }
    }

    #[cfg(all(unix, test, not(feature = "shuttle")))]
    pub(super) fn seed(&self, base: &LogBase) -> io::Result<()> {
        self.replace_base(base)
    }

    #[cfg(all(unix, test, not(feature = "shuttle")))]
    pub(in crate::cache) fn path(&self) -> &Path {
        &self.path
    }

    #[cfg(all(unix, test, not(feature = "shuttle")))]
    pub(super) fn layout(&self) -> &CacheLayout {
        &self.layout
    }
}

pub(in crate::cache) struct LogChanges<'a> {
    log: &'a PersistenceLog,
    append: MutexGuard<'a, Option<LogAppend>>,
}

enum BaseWriteError {
    DamagedDestination(&'static str),
    Io(io::Error),
}

impl BaseWriteError {
    fn into_io(self) -> io::Error {
        match self {
            Self::DamagedDestination(message) => {
                io::Error::new(io::ErrorKind::InvalidData, message)
            }
            Self::Io(error) => error,
        }
    }
}

impl LogChanges<'_> {
    /// Before any chunk the pending frees name is written again.
    #[cfg(any(all(test, any(unix, feature = "shuttle")), feature = "__fuzz"))]
    pub(in crate::cache::storage) fn flush(&mut self) -> io::Result<()> {
        let cache_files = &self.log.cache_files;
        let append = self
            .append
            .as_mut()
            .expect("the log was rebased before writes");
        append.write_pending(cache_files)
    }

    /// Prunes evicted unreferenced path entries not in `batch_versions` before flushing pending
    /// records for a disk write batch.
    pub(in crate::cache) fn flush_for_batch(
        &mut self,
        paths: &PathTable,
        batch_versions: &[u64],
    ) -> io::Result<()> {
        let cache_files = &self.log.cache_files;
        let append = self
            .append
            .as_mut()
            .expect("the log was rebased before writes");
        let has_non_batch_path = append.pending.iter().any(|entry| {
            matches!(
                entry,
                LogEntry::Path(v) if !batch_versions.contains(&v.version().id().get())
            )
        });
        if has_non_batch_path {
            append.prune_unreferenced_pending(paths, batch_versions);
        }
        append.write_pending(cache_files)
    }

    /// Only persisted names can return from FIFO eviction. Retirement clears the ID.
    pub(in crate::cache::storage) fn matching_version(
        &self,
        path: &[u8],
        e_tag: &str,
        size: u64,
    ) -> Option<FileVersion> {
        let append = self.append.as_ref()?;
        let (version, tag) = match append.logged_paths.get(path) {
            Some(entry) => {
                let flushed = entry.flushed.as_ref()?;
                (flushed.version, flushed.e_tag.as_ref())
            }
            None => append.base_paths.get(path)?,
        };
        (tag == e_tag && version.size() == size && self.knows_version(version.id()))
            .then_some(version)
    }

    pub(in crate::cache) fn knows_version(&self, version: FileVersionId) -> bool {
        self.append.as_ref().is_some_and(|append| {
            append.accepts_entries() && append.known_versions.contains(&version.get())
        })
    }

    #[cfg(all(unix, test, not(feature = "shuttle")))]
    pub(in crate::cache) fn path(&mut self, path: &[u8], e_tag: &str, version: FileVersion) {
        if let Some(append) = self.append.as_mut()
            && append.accepts_entries()
        {
            append.queue_path(path, e_tag, version);
        }
    }

    /// Queues `path`'s version without performing file I/O, pruning unreferenced evicted path
    /// entries in RAM with amortized O(1) scans when `DiskWriter` lags behind.
    pub(in crate::cache) fn record_path(
        &mut self,
        path: &[u8],
        e_tag: &str,
        version: FileVersion,
        paths: &PathTable,
    ) {
        let Some(append) = self.append.as_mut() else {
            return;
        };
        if !append.accepts_entries() {
            return;
        }
        append.queue_path(path, e_tag, version);
        let cap = self.log.paths_capacity.min(paths.capacity().get());
        if append.pending.len() >= append.next_prune_len(cap) {
            append.prune_unreferenced_pending(paths, &[]);
        }
    }

    /// The chunk table handed `chunk` out free, and the index names `block` there.
    pub(in crate::cache) fn add(&mut self, block: BlockKey, chunk: ChunkId) {
        if let Some(append) = self.append.as_mut()
            && append.accepts_entries()
        {
            append.pending.push(LogEntry::Add {
                version: block.file_version().get(),
                index: block.index(),
                chunk: chunk.index(),
            });
        }
    }

    /// Records a pending `Free` for `chunk` when `version` is still tracked in the log.
    /// Versions that compaction already omitted need no record.
    pub(in crate::cache) fn free(&mut self, version: FileVersionId, chunk: ChunkId) {
        if let Some(append) = self.append.as_mut()
            && append.accepts_entries()
            && append.known_versions.contains(&version.get())
        {
            append.pending.push(LogEntry::Free(chunk.index()));
            append.has_pending_frees = true;
        }
    }

    /// FIFO eviction drops the lookup entry before its disk blocks leave the log. Both the
    /// latest queued `Path` and any older version still at the tail of `<log>` on disk are
    /// inspected so an unflushed provisional `Path` never hides a persisted version's blocks.
    pub(in crate::cache::storage) fn collect_path_with(
        &self,
        path: &[u8],
        scope: crate::cache::storage::PathRetirement<'_>,
        mut on_match: impl FnMut(FileVersionId),
    ) {
        let Some(append) = self.append.as_ref() else {
            return;
        };
        if append.state == AppendState::Failed {
            return;
        }
        let logged = append.logged_paths.get(path);
        let queued = logged.map(|entry| (entry.latest.version, entry.latest.e_tag.as_ref()));
        let on_disk = logged
            .and_then(|entry| {
                entry
                    .flushed
                    .as_ref()
                    .map(|stamp| (stamp.version, stamp.e_tag.as_ref()))
            })
            .or_else(|| append.base_paths.get(path));
        for (version, tag) in queued.into_iter().chain(on_disk) {
            if scope.matches_meta(tag, version.size())
                && append.known_versions.contains(&version.id().get())
            {
                on_match(version.id());
            }
        }
    }

    #[cfg(any(unix, feature = "object-store"))]
    pub(in crate::cache::storage) fn collect_all(&self, retired: &mut Vec<FileVersionId>) {
        if let Some(append) = self.append.as_ref() {
            retired.extend(
                append
                    .known_versions
                    .iter()
                    .copied()
                    .map(FileVersionId::new),
            );
            retired.sort_unstable();
            retired.dedup();
        }
    }

    /// Removes retired `FileVersionId`s from `known_versions` after their disk chunks have been
    /// freed under this lock so late in-flight disk writes discard pre-retirement blocks, and
    /// flushes pending `Free` records (whether queued now or during an earlier promotion/eviction)
    /// to the OS page cache so a same-boot crash never resurrects retired disk bytes.
    ///
    /// A live writer takes the compaction request even when its queue is empty.
    ///
    /// If `<log>` was already sealed by `shutdown().await`, retiring a live version invalidates the
    /// sealed log so post-shutdown retirements cannot resurrect on same-boot reopen. Returns
    /// `false` if the log entered `Failed` (so the caller closes disk chunk allocation).
    pub(in crate::cache) fn retire_versions(
        &mut self,
        retired: &[FileVersionId],
        paths: &PathTable,
        keep_new_id: Option<FileVersionId>,
        can_compact_inline: impl FnOnce() -> bool,
    ) -> bool {
        let log = self.log;
        let cache_files = &log.cache_files;
        let Some(append) = self.append.as_mut() else {
            return true;
        };
        if append.state == AppendState::Sealed {
            // `seal()` retains persisted path metadata (`known_versions`, `base_paths`, and
            // `logged_paths`), so `collect_path_with` reports any persisted version matching the
            // retired path — even after `BoundedPathMap` FIFO eviction (`MC-39`) — while leaving
            // `<log>` intact across uncached post-shutdown metadata reads and RAM-only versions
            // that were never logged.
            if !retired
                .iter()
                .any(|id| append.known_versions.contains(&id.get()))
            {
                return true;
            }
            append.mark_failed(cache_files);
            return false;
        }
        if append.accepts_entries() {
            let mut retired_known = false;
            for id in retired {
                retired_known |= append.known_versions.remove(&id.get());
            }
            if retired_known && append.has_pending_frees {
                if append
                    .pending
                    .iter()
                    .any(|entry| matches!(entry, LogEntry::Path(_)))
                {
                    append.prune_unreferenced_pending(paths, &[]);
                }
                if append.write_pending(cache_files).is_ok() {
                    let paths_cap = log.paths_capacity.min(paths.capacity().get());
                    if append.needs_compaction(log.max_log_bytes.get(), paths_cap)
                        && can_compact_inline()
                    {
                        // Every error sets AppendState::Failed, which the return value reports.
                        let _ =
                            log.rebase_live_log_locked(append, paths, keep_new_id, || {}, || {});
                    }
                }
            }
        }
        append.state != AppendState::Failed
    }

    #[cfg(feature = "__fuzz")]
    pub(in crate::cache::storage) fn free_raw(&mut self, chunk: ChunkId) {
        if let Some(append) = self.append.as_mut()
            && append.accepts_entries()
        {
            append.pending.push(LogEntry::Free(chunk.index()));
            append.has_pending_frees = true;
        }
    }
}

/// Sorted base paths stored in a single contiguous byte buffer so startup (`LogAppend::from_base`)
/// and online compaction avoid per-path heap allocations and answer membership queries in place
/// via binary search.
#[derive(Default)]
struct BasePaths {
    bytes: Vec<u8>,
    entries: Vec<BasePath>,
}

struct BasePath {
    start: usize,
    path_end: usize,
    tag_end: usize,
    version: FileVersion,
}

impl BasePaths {
    fn from_base(base: &LogBase) -> Self {
        let total_bytes = base
            .versions()
            .iter()
            .map(|v| v.path().len() + v.e_tag().len())
            .sum();
        let mut bytes = Vec::with_capacity(total_bytes);
        let mut entries = Vec::with_capacity(base.versions().len());
        for version in base.versions() {
            let start = bytes.len();
            bytes.extend_from_slice(version.path());
            let path_end = bytes.len();
            bytes.extend_from_slice(version.e_tag().as_bytes());
            entries.push(BasePath {
                start,
                path_end,
                tag_end: bytes.len(),
                version: version.version(),
            });
        }
        Self { bytes, entries }
    }

    fn len(&self) -> usize {
        self.entries.len()
    }

    fn get(&self, path: &[u8]) -> Option<(FileVersion, &str)> {
        let index = self
            .entries
            .binary_search_by(|entry| self.bytes[entry.start..entry.path_end].cmp(path))
            .ok()?;
        let entry = &self.entries[index];
        let tag = std::str::from_utf8(&self.bytes[entry.path_end..entry.tag_end])
            .expect("base ETag came from str");
        Some((entry.version, tag))
    }

    fn contains(&self, path: &[u8]) -> bool {
        self.get(path).is_some()
    }
}

#[derive(Clone)]
struct PathStamp {
    version: FileVersion,
    e_tag: Box<str>,
}

/// The latest Path can still be in memory. Retaining `flushed` alongside `latest` prevents an
/// unflushed provisional Path from hiding an earlier disk-persisted version during retirement.
struct LoggedPath {
    latest: PathStamp,
    flushed: Option<PathStamp>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum AppendState {
    Active,
    Sealed,
    #[cfg(all(feature = "object-store", any(all(unix, test), feature = "__fuzz")))]
    Abandoned,
    Failed,
}

impl AppendState {
    fn accepts_entries(self) -> bool {
        !matches!(self, Self::Sealed | Self::Failed)
    }

    fn is_closed_cleanly(self) -> bool {
        !matches!(self, Self::Active | Self::Failed)
    }
}

/// Fast splitmix64 mixer for internal `FileVersionId` sets (`known_versions`), avoiding
/// per-entry `RandomState` + SipHash-1-3 overhead during `LogAppend::from_base` on startup
/// and online compaction.
#[derive(Default)]
struct VersionIdHasher(u64);

impl Hasher for VersionIdHasher {
    #[inline]
    fn finish(&self) -> u64 {
        self.0
    }

    #[inline]
    fn write(&mut self, bytes: &[u8]) {
        let mut h = self.0;
        for &byte in bytes {
            h = (h ^ u64::from(byte)).wrapping_mul(0x9e37_79b9_7f4a_7c15);
        }
        self.0 = h;
    }

    #[inline]
    fn write_u64(&mut self, value: u64) {
        let mut x = value.wrapping_add(0x9e37_79b9_7f4a_7c15);
        x = (x ^ (x >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        x = (x ^ (x >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        self.0 = x ^ (x >> 31);
    }
}

type VersionIdSet = HashSet<u64, BuildHasherDefault<VersionIdHasher>>;

struct LogAppend {
    file: OpenFile,
    pending: Vec<LogEntry>,
    has_pending_frees: bool,
    retained_after_prune: usize,
    #[cfg(all(unix, test, not(feature = "shuttle")))]
    prune_scans: usize,
    base_bytes: u64,
    appended_bytes: u64,
    flushed_versions: usize,
    known_versions: VersionIdSet,
    base_paths: BasePaths,
    logged_paths: HashMap<Box<[u8]>, LoggedPath>,
    state: AppendState,
}

impl LogAppend {
    /// Every encoded `LogEntry::Path` is at least 25 bytes (plus record header share), so bounding
    /// `base_cost` by `base_bytes / 24` guarantees `appended_bytes > base_bytes` whenever the
    /// flushed-version bound triggers compaction.
    const MIN_BYTES_PER_LOGGED_VERSION: u64 = 24;

    fn from_base(file: OpenFile, base_bytes: u64, base: &LogBase) -> Self {
        Self::with_versions(
            file,
            base_bytes,
            base,
            PersistenceLog::known_versions_of(base),
        )
    }

    fn with_versions(
        file: OpenFile,
        base_bytes: u64,
        base: &LogBase,
        known_versions: VersionIdSet,
    ) -> Self {
        let base_paths = BasePaths::from_base(base);
        #[cfg(not(feature = "__fuzz"))]
        debug_assert_eq!(known_versions.len(), base_paths.len());
        let flushed_versions = base_paths.len();
        Self {
            file,
            pending: Vec::new(),
            has_pending_frees: false,
            retained_after_prune: 0,
            #[cfg(all(unix, test, not(feature = "shuttle")))]
            prune_scans: 0,
            base_bytes,
            appended_bytes: 0,
            flushed_versions,
            known_versions,
            base_paths,
            logged_paths: HashMap::new(),
            state: AppendState::Active,
        }
    }

    fn accepts_entries(&self) -> bool {
        self.state.accepts_entries()
    }

    fn queue_path(&mut self, path: &[u8], e_tag: &str, version: FileVersion) {
        self.queue_named(VersionOnDisk::new(
            path.into(),
            e_tag.into(),
            version,
            Vec::new(),
        ));
    }

    fn queue_named(&mut self, named: VersionOnDisk) {
        let path = named.path();
        let version = named.version();
        let e_tag = named.e_tag();
        self.known_versions.insert(version.id().get());
        let latest = PathStamp {
            version,
            e_tag: e_tag.into(),
        };
        if let Some(entry) = self.logged_paths.get_mut(path) {
            entry.latest = latest;
        } else {
            self.logged_paths.insert(
                path.into(),
                LoggedPath {
                    latest,
                    flushed: None,
                },
            );
        }
        self.pending.push(LogEntry::Path(named));
    }

    fn is_logged_path(&self, path: &[u8]) -> bool {
        self.logged_paths
            .get(path)
            .is_some_and(|entry| entry.flushed.is_some())
            || self.base_paths.contains(path)
    }

    fn pending_allowance(paths_capacity: usize) -> usize {
        paths_capacity.clamp(64, 4096)
    }

    fn next_prune_len(&self, paths_capacity: usize) -> usize {
        let slack = Self::pending_allowance(paths_capacity);
        self.retained_after_prune
            .saturating_add(self.retained_after_prune.max(slack))
    }

    fn flushed_version_threshold(&self, paths_capacity: usize) -> usize {
        let byte_equivalent = usize::try_from(self.base_bytes / Self::MIN_BYTES_PER_LOGGED_VERSION)
            .unwrap_or(usize::MAX);
        let base_cost = self.base_paths.len().max(byte_equivalent);
        let baseline = base_cost.saturating_add(paths_capacity);
        baseline.saturating_add(baseline.max(64))
    }

    /// Bounds `logged_paths` memory to `O(base_paths.len() + max_tracked_paths)` across path-only
    /// churn; when `with_max_tracked_paths` is explicitly configured small relative to a
    /// `Block`-heavy base snapshot, this memory bound takes precedence over `base_bytes`
    /// amortization.
    fn logged_paths_limit(&self, paths_capacity: usize) -> usize {
        let base_versions = self.base_paths.len();
        let new_path_budget = paths_capacity.saturating_mul(2).max(base_versions).max(64);
        base_versions.saturating_add(new_path_budget)
    }

    fn needs_compaction(&self, max_log_bytes: u64, paths_capacity: usize) -> bool {
        self.state == AppendState::Active
            && (self.appended_bytes >= max_log_bytes.max(self.base_bytes)
                || self.flushed_versions >= self.flushed_version_threshold(paths_capacity)
                || self.logged_paths.len() > self.logged_paths_limit(paths_capacity))
    }

    fn prune_unreferenced_pending(&mut self, paths: &PathTable, keep_ids: &[u64]) {
        if self.pending.is_empty() {
            self.retained_after_prune = 0;
            return;
        }
        #[cfg(all(unix, test, not(feature = "shuttle")))]
        {
            self.prune_scans = self.prune_scans.saturating_add(1);
        }
        let mut referenced: HashSet<u64> = self
            .pending
            .iter()
            .filter_map(|entry| match entry {
                LogEntry::Add { version, .. } => Some(*version),
                _ => None,
            })
            .collect();
        referenced.extend(keep_ids.iter().copied());
        let mut keep_flags = vec![false; self.pending.len()];
        let mut surviving_paths: HashSet<&[u8]> = HashSet::new();
        for (index, entry) in self.pending.iter().enumerate() {
            match entry {
                LogEntry::Path(version) => {
                    let id = version.version().id().get();
                    let live_in_paths =
                        paths.find(version.path(), version.e_tag(), version.version().size())
                            == Some(version.version());
                    let keeps_entry = referenced.contains(&id) || live_in_paths;
                    if keeps_entry {
                        keep_flags[index] = true;
                    }
                    if keeps_entry || self.is_logged_path(version.path()) {
                        surviving_paths.insert(version.path());
                    }
                }
                LogEntry::Add { .. } | LogEntry::Free(_) => {
                    keep_flags[index] = true;
                }
            }
        }
        let mut kept_latest: HashSet<&[u8]> = HashSet::new();
        for (index, entry) in self.pending.iter().enumerate().rev() {
            if let LogEntry::Path(version) = entry {
                let path = version.path();
                if surviving_paths.contains(path) {
                    if kept_latest.insert(path) {
                        keep_flags[index] = true;
                    }
                } else {
                    self.logged_paths.remove(path);
                }
            }
        }
        let kept_versions: HashSet<u64> = self
            .pending
            .iter()
            .zip(&keep_flags)
            .filter_map(|(entry, &keep)| match entry {
                LogEntry::Path(v) if keep => Some(v.version().id().get()),
                _ => None,
            })
            .collect();
        for (entry, &keep) in self.pending.iter().zip(&keep_flags) {
            if let LogEntry::Path(v) = entry
                && !keep
                && !kept_versions.contains(&v.version().id().get())
            {
                self.known_versions.remove(&v.version().id().get());
            }
        }
        drop((surviving_paths, kept_latest));
        let mut iter = keep_flags.into_iter();
        self.pending.retain(|_| iter.next().unwrap_or(true));
        self.retained_after_prune = self.pending.len();
    }

    fn clear_metadata(&mut self) {
        let _ = std::mem::take(&mut self.pending);
        self.has_pending_frees = false;
        self.retained_after_prune = 0;
        self.flushed_versions = 0;
        let _ = std::mem::take(&mut self.known_versions);
        self.base_paths = BasePaths::default();
        let _ = std::mem::take(&mut self.logged_paths);
    }

    fn seal(&mut self) {
        self.state = AppendState::Sealed;
        let _ = std::mem::take(&mut self.pending);
        self.has_pending_frees = false;
        self.retained_after_prune = 0;
    }

    fn mark_failed(&mut self, cache_files: &[OpenFile]) {
        // Later mutations cannot record frees. Invalidate the prefix through the open
        // descriptor because another file can now occupy the same path; if truncating the log
        // descriptor fails, clear the leading cache-file owner stamps so replay starts cold.
        if self.file.set_size(0).is_err() {
            CacheFileOwner::clear_leading_owners(cache_files);
        }
        self.state = AppendState::Failed;
        self.clear_metadata();
    }

    const MAX_RECORD_BODY_BYTES: usize = 16 << 20;

    fn write_pending(&mut self, cache_files: &[OpenFile]) -> io::Result<()> {
        self.write_pending_chunked(Self::MAX_RECORD_BODY_BYTES, cache_files)
    }

    fn write_pending_chunked(
        &mut self,
        max_body_bytes: usize,
        cache_files: &[OpenFile],
    ) -> io::Result<()> {
        if self.state == AppendState::Failed {
            return Err(io::Error::other(
                "the persistence log failed; disk writes are closed",
            ));
        }
        if self.pending.is_empty() {
            return Ok(());
        }
        let max_body_bytes = max_body_bytes.clamp(1, u32::MAX as usize);
        let mut start = 0;
        while start < self.pending.len() {
            let first_len = self.pending[start].encoded_len();
            if first_len > max_body_bytes {
                self.mark_failed(cache_files);
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "persistence log entry exceeds maximum record body size",
                ));
            }
            let mut body_bytes = first_len;
            let mut end = start + 1;
            while end < self.pending.len() {
                let next_len = self.pending[end].encoded_len();
                let Some(sum) = body_bytes.checked_add(next_len) else {
                    break;
                };
                if sum > max_body_bytes {
                    break;
                }
                body_bytes = sum;
                end += 1;
            }
            let slice = &self.pending[start..end];
            let record = DiskLog::record(slice);
            if let Err(error) = self.file.append(&record) {
                self.mark_failed(cache_files);
                return Err(error);
            }
            for entry in slice {
                if let LogEntry::Path(version) = entry {
                    self.logged_paths
                        .get_mut(version.path())
                        .expect("queued Path")
                        .flushed = Some(PathStamp {
                        version: version.version(),
                        e_tag: version.e_tag().into(),
                    });
                    self.flushed_versions = self.flushed_versions.saturating_add(1);
                }
            }
            self.appended_bytes = self.appended_bytes.saturating_add(record.len() as u64);
            start = end;
        }
        self.pending.clear();
        self.has_pending_frees = false;
        self.retained_after_prune = 0;
        Ok(())
    }
}

/// Creation times too: a file made again may reuse the inode. Owners too: a build of other files
/// may have written these since, claiming them first.
#[derive(Debug, PartialEq, Eq)]
pub(super) struct CacheLayout {
    chunks_per_file: u32,
    files: Vec<FileStamp>,
}

impl CacheLayout {
    pub(super) fn chunk_count(&self) -> Option<u32> {
        u32::try_from(self.files.len())
            .ok()?
            .checked_mul(self.chunks_per_file)
    }

    pub(super) fn encode(&self, out: &mut LogWriter) {
        out.u32(self.chunks_per_file);
        out.u32(self.files.len() as u32);
        for file in &self.files {
            out.u64(file.identity.device());
            out.u64(file.identity.inode());
            out.u64(file.created.as_secs());
            out.u32(file.created.subsec_nanos());
            out.raw(file.owner.id());
        }
    }

    pub(super) fn decode(input: &mut LogReader<'_>) -> Option<Self> {
        let chunks_per_file = input.u32()?;
        let files = (0..input.u32()?)
            .map(|_| {
                let identity = FileIdentity::new(input.u64()?, input.u64()?);
                let (seconds, nanos) = (input.u64()?, input.u32()?);
                // A nanosecond count past a second would carry, and could overflow.
                let created = (nanos < 1_000_000_000).then(|| Duration::new(seconds, nanos))?;
                let owner = CacheFileOwner::new(input.take(16)?.try_into().ok()?);
                Some(FileStamp {
                    identity,
                    created,
                    owner,
                })
            })
            .collect::<Option<_>>()?;
        Some(Self {
            chunks_per_file,
            files,
        })
    }
}

#[cfg(all(unix, feature = "__fuzz"))]
impl CacheLayout {
    pub(super) fn fuzzed(chunks_per_file: u32) -> Self {
        let file = FileStamp {
            identity: FileIdentity::new(0, 0),
            created: Duration::ZERO,
            owner: CacheFileOwner::new([1; 16]),
        };
        Self {
            chunks_per_file,
            files: vec![file],
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct FileStamp {
    identity: FileIdentity,
    created: Duration,
    owner: CacheFileOwner,
}

impl FileStamp {
    fn of(file: &OpenFile, owner: Option<CacheFileOwner>) -> Option<Self> {
        let identity = file.identity().ok()?;
        let created = file.created()?;
        let owner = match owner {
            Some(owner) => owner,
            None => CacheFileOwner::of(file).ok()??,
        };
        Some(Self {
            identity,
            created,
            owner,
        })
    }
}

#[cfg(all(unix, test, not(feature = "shuttle")))]
mod tests {
    use super::*;

    #[test]
    fn scoped_retirement_tracks_base_and_pending_versions_through_pruning() {
        use crate::cache::storage::PathRetirement;

        let dir = tempfile::tempdir().unwrap();
        let fs = FileSystem::default();
        let files = [fs
            .open_cache_file(&dir.path().join("cache"), false)
            .unwrap()];
        CacheFileOwner::new([7; 16]).claim(&files).unwrap();
        let log = PersistenceLog::at(&fs, &dir.path().join("log"), &files, 4)
            .unwrap()
            .unwrap();
        let base = FileVersion::named(FileVersionId::new(0), 64).unwrap();
        let chunk = ChunkId::new(0);
        log.rebase(Some(&LogBase::new(
            1,
            vec![VersionOnDisk::new(
                b"a".as_slice().into(),
                "one".into(),
                base,
                vec![(0, chunk)],
            )],
        )))
        .unwrap();
        let paths = PathTable::new();
        let mut changes = log.changes();
        let mut retired = Vec::new();
        let collect = |changes: &LogChanges<'_>, scope, retired: &mut Vec<FileVersionId>| {
            changes.collect_path_with(b"a", scope, |id| {
                if !retired.contains(&id) {
                    retired.push(id);
                }
            });
        };
        collect(
            &changes,
            PathRetirement::ExceptVersion {
                e_tag: "one",
                size: 64,
            },
            &mut retired,
        );
        assert!(retired.is_empty());
        collect(
            &changes,
            PathRetirement::ExceptVersion {
                e_tag: "one",
                size: 65,
            },
            &mut retired,
        );
        assert_eq!(retired, [base.id()]);
        changes.free(base.id(), chunk);
        changes.retire_versions(&retired, &paths, None, || {
            unreachable!("compaction check must be lazy")
        });
        assert!(!changes.knows_version(base.id()));

        // The first pending Path has an Add. The second only masks the first on replay.
        let next = FileVersion::named(FileVersionId::new(1), 64).unwrap();
        let last = FileVersion::named(FileVersionId::new(2), 64).unwrap();
        changes.path(b"a", "two", next);
        changes.add(BlockKey::new(next.id(), 0), chunk);
        retired.clear();
        collect(&changes, PathRetirement::OnlyETag("one"), &mut retired);
        assert!(retired.is_empty());
        collect(&changes, PathRetirement::OnlyETag("two"), &mut retired);
        assert_eq!(retired, [next.id()]);
        changes.free(next.id(), chunk);
        changes.retire_versions(&retired, &paths, None, || {
            unreachable!("compaction check must be lazy")
        });
        changes.path(b"a", "three", last);
        retired.clear();
        collect(&changes, PathRetirement::All, &mut retired);
        assert_eq!(retired, [last.id()]);
        changes.retire_versions(&retired, &paths, None, || {
            unreachable!("compaction check must be lazy")
        });
        changes.flush_for_batch(&paths, &[]).unwrap();
        retired.clear();
        collect(&changes, PathRetirement::All, &mut retired);
        assert!(retired.is_empty());
        assert!(!changes.knows_version(next.id()));
        assert!(!changes.knows_version(last.id()));
        drop(changes);
        assert_eq!(log.replay(), Some(LogBase::new(3, Vec::new())));
    }

    #[test]
    fn a_failed_append_never_appends_past_the_doubtful_record() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("log");
        let file_system = FileSystem::default();
        file_system.write(&path, &[]).unwrap();
        let empty = LogBase::new(0, Vec::new());
        let mut append =
            LogAppend::from_base(file_system.open_existing(&path, false).unwrap(), 0, &empty);
        append.pending.push(LogEntry::Free(0));
        assert!(append.write_pending(&[]).is_err());
        append.file = file_system.write_and_open_read_append(&path, &[]).unwrap();
        assert!(append.write_pending(&[]).is_err());
        assert!(file_system.read(&path).unwrap().is_empty());
    }

    #[test]
    fn base_paths_binary_search_in_place_without_draining_into_logged_paths() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("log");
        let file_system = FileSystem::default();
        let file = file_system.write_and_open_read_append(&path, &[]).unwrap();

        let empty_paths = BasePaths::from_base(&LogBase::new(0, Vec::new()));
        assert_eq!(empty_paths.len(), 0);
        assert!(!empty_paths.contains(b""));
        assert!(!empty_paths.contains(b"base/a"));

        let v0 = FileVersion::named(FileVersionId::new(0), 64).unwrap();
        let v1 = FileVersion::named(FileVersionId::new(1), 64).unwrap();
        let v2 = FileVersion::named(FileVersionId::new(2), 64).unwrap();
        // `BasePaths::from_base` packs `LogBase`'s sorted-unique paths directly in one linear pass.
        let base = LogBase::new(
            3,
            vec![
                VersionOnDisk::new(b"base/a".as_slice().into(), "ea".into(), v0, Vec::new()),
                VersionOnDisk::new(b"base/m".as_slice().into(), "em".into(), v1, Vec::new()),
                VersionOnDisk::new(b"base/z".as_slice().into(), "ez".into(), v2, Vec::new()),
            ],
        );
        let mut append = LogAppend::from_base(file, 0, &base);
        assert_eq!(append.base_paths.len(), 3);
        assert_eq!(append.flushed_versions, 3);
        assert!(append.logged_paths.is_empty());
        assert!(append.base_paths.contains(b"base/a"));
        assert!(append.base_paths.contains(b"base/m"));
        assert!(append.base_paths.contains(b"base/z"));
        assert!(!append.base_paths.contains(b""));
        assert!(!append.base_paths.contains(b"base/"));
        assert!(!append.base_paths.contains(b"base/b"));
        assert!(!append.base_paths.contains(b"base/n"));
        assert!(!append.base_paths.contains(b"base/zz"));

        // A pending overwrite of a base path is retained via in-place binary search without
        // draining `base_paths` into `logged_paths`.
        let paths = PathTable::new();
        let v3 = FileVersion::named(FileVersionId::new(3), 64).unwrap();
        append.queue_path(b"base/m", "e3", v3);
        append.prune_unreferenced_pending(&paths, &[]);
        assert_eq!(append.logged_paths.len(), 1);
        assert!(append.is_logged_path(b"base/m"));
        assert_eq!(append.pending.len(), 1);

        // `seal` drops unflushed `pending` entries while retaining persisted path metadata so
        // post-shutdown retirements can distinguish persisted paths (`MC-39`) from uncached reads.
        append.queue_path(b"extra", "e3", v3);
        append.seal();
        assert!(append.state == AppendState::Sealed);
        assert!(append.pending.is_empty());
        assert!(!append.has_pending_frees);
        assert_eq!(append.retained_after_prune, 0);
        assert!(!append.known_versions.is_empty());
        assert_eq!(append.base_paths.len(), 3);
        assert_eq!(append.logged_paths.len(), 2);

        let mut failed =
            LogAppend::from_base(file_system.open_existing(&path, false).unwrap(), 0, &base);
        let cache_path = directory.path().join("fallback_owner.dat");
        let cache_file = file_system.open_cache_file(&cache_path, false).unwrap();
        CacheFileOwner::new([0x55; 16])
            .claim(std::slice::from_ref(&cache_file))
            .unwrap();
        assert!(CacheFileOwner::of(&cache_file).unwrap().is_some());
        failed.queue_path(b"extra", "e3", v3);
        // `failed.file` was opened read-only (`writable = false`), so `set_size(0)` fails and
        // `mark_failed` falls back to clearing the leading cache-file owner stamp.
        failed.mark_failed(std::slice::from_ref(&cache_file));
        assert!(CacheFileOwner::of(&cache_file).unwrap().is_none());
        assert!(
            failed.state == AppendState::Failed
                && failed.flushed_versions == 0
                && failed.known_versions.is_empty()
                && failed.base_paths.bytes.is_empty()
                && failed.logged_paths.is_empty()
        );
    }

    #[test]
    fn at_with_owners_reuses_supplied_owners_without_rereading_leading_page() {
        let dir = tempfile::tempdir().unwrap();
        let fs = FileSystem::default();
        let cache_path = dir.path().join("cache.dat");
        let log_path = dir.path().join("cache.log");
        let file = fs.open_cache_file(&cache_path, false).unwrap();
        let owner = CacheFileOwner::new([0x2A; 16]);

        // An unclaimed file has no leading owner page on disk, so `PersistenceLog::at` returns
        // `None`, while `at_with_owners` succeeds directly from the supplied owner without
        // re-reading page 0.
        assert!(
            PersistenceLog::at(&fs, &log_path, std::slice::from_ref(&file), 4)
                .unwrap()
                .is_none()
        );
        let supplied = PersistenceLog::at_with_owners(
            &fs,
            &log_path,
            std::slice::from_ref(&file),
            std::slice::from_ref(&owner),
            4,
        )
        .unwrap()
        .expect("at_with_owners uses caller-provided owners");

        // Once claimed on disk, `at` and `at_with_owners` produce identical layouts.
        owner.claim(std::slice::from_ref(&file)).unwrap();
        let from_disk = PersistenceLog::at(&fs, &log_path, std::slice::from_ref(&file), 4)
            .unwrap()
            .expect("claimed file opens via PersistenceLog::at");
        assert_eq!(supplied.layout(), from_disk.layout());
    }

    enum Retirement {
        Forget,
        Fresh,
        Promoted,
    }

    impl Retirement {
        fn check_compaction(self, writer_is_idle: bool) {
            use crate::cache::storage::PathRetirement;

            let dir = tempfile::tempdir().unwrap();
            let fs = FileSystem::default();
            let files = [fs
                .open_cache_file(&dir.path().join("cache"), false)
                .unwrap()];
            CacheFileOwner::new([7; 16]).claim(&files).unwrap();
            let mut log = PersistenceLog::at(&fs, &dir.path().join("log"), &files, 4)
                .unwrap()
                .unwrap();
            log.set_max_log_bytes(NonZeroU64::MIN);
            let paths = PathTable::new();
            let (old, _) = paths.name(b"a", "old", 64);
            log.rebase(Some(&LogBase::new(
                paths.next_id(),
                vec![VersionOnDisk::new(
                    b"a".as_slice().into(),
                    "old".into(),
                    old,
                    vec![(0, ChunkId::new(0))],
                )],
            )))
            .unwrap();
            let staged = matches!(self, Self::Promoted)
                .then(|| paths.stage_read(b"a", "new", 64).unwrap().0);
            // A later ID with a live block forces the promoted ID below the replay high-water mark.
            let tag = "x".repeat(512);
            let (other, _) = paths.name(b"b", &tag, 64);
            let mut changes = log.changes();
            changes.record_path(b"b", &tag, other, &paths);
            changes.add(BlockKey::new(other.id(), 0), ChunkId::new(1));
            changes.flush().unwrap();
            assert!(
                changes
                    .append
                    .as_ref()
                    .unwrap()
                    .needs_compaction(1, paths.capacity().get())
            );
            let (new, retired) = match self {
                Self::Forget => (None, paths.forget(b"a", PathRetirement::All)),
                Self::Fresh | Self::Promoted => {
                    let (outcome, retired) = paths.name_for_write(b"a", "new", 64);
                    let version = outcome.unwrap().0;
                    if let Some(staged) = staged {
                        assert_eq!(version, staged);
                        assert!(version.id() < other.id());
                    } else {
                        assert!(version.id() > other.id());
                    }
                    (Some(version), retired)
                }
            };
            assert_eq!(retired.as_slice(), &[old.id()]);
            changes.free(old.id(), ChunkId::new(0));
            assert!(changes.retire_versions(
                retired.as_slice(),
                &paths,
                new.map(|v| v.id()),
                || writer_is_idle
            ));
            let append = changes.append.as_ref().unwrap();
            assert!(!append.has_pending_frees);
            assert_eq!(
                append.needs_compaction(1, paths.capacity().get()),
                !writer_is_idle
            );
            assert_eq!(append.logged_paths.is_empty(), writer_is_idle);
            assert_eq!(paths.find(b"a", "new", 64), new);
            assert!(changes.knows_version(other.id()));
            if let Some(version) = new {
                changes.record_path(b"a", "new", version, &paths);
                assert!(changes.knows_version(version.id()));
                changes.add(BlockKey::new(version.id(), 0), ChunkId::new(0));
                changes.flush().unwrap();
            }
            assert!(
                changes.append.as_ref().unwrap().logged_paths.len()
                    <= if writer_is_idle { 1 } else { 2 }
            );
            drop(changes);
            let bytes = fs.read(log.path()).unwrap();
            let replayed = DiskLog::replay_complete(&bytes, &log.layout, log.boot).unwrap();
            let mut versions = replayed.versions().iter();
            if let Some(version) = new {
                let restored = versions.next().unwrap();
                assert_eq!(restored.version(), version);
                assert_eq!(restored.blocks(), &[(0, ChunkId::new(0))]);
            }
            let restored = versions.next().unwrap();
            assert_eq!(restored.version(), other);
            assert_eq!(restored.blocks(), &[(0, ChunkId::new(1))]);
            assert!(versions.next().is_none());
        }
    }

    #[test]
    fn busy_writer_defers_compaction_but_flushes_frees() {
        for mode in [Retirement::Forget, Retirement::Fresh, Retirement::Promoted] {
            mode.check_compaction(false);
        }
    }

    #[test]
    fn retirement_compacts_on_forget_path() {
        Retirement::Forget.check_compaction(true);
    }

    #[test]
    fn retirement_compacts_on_fresh_overwrite() {
        Retirement::Fresh.check_compaction(true);
    }

    #[test]
    fn retirement_compacts_on_promoted_provisional_overwrite() {
        Retirement::Promoted.check_compaction(true);
    }

    #[test]
    fn retiring_unlogged_post_shutdown_version_keeps_sealed_log_intact() {
        use crate::cache::storage::PathRetirement;

        let dir = tempfile::tempdir().unwrap();
        let fs = FileSystem::default();
        let files = [fs
            .open_cache_file(&dir.path().join("cache"), false)
            .unwrap()];
        CacheFileOwner::new([0x5E; 16]).claim(&files).unwrap();
        let log = PersistenceLog::at(&fs, &dir.path().join("log"), &files, 4)
            .unwrap()
            .unwrap();
        let paths = PathTable::new();
        let persisted = FileVersion::named(FileVersionId::new(0), 64).unwrap();
        let base = LogBase::new(
            1,
            vec![VersionOnDisk::new(
                b"persisted".as_slice().into(),
                "v1".into(),
                persisted,
                vec![(0, ChunkId::new(0))],
            )],
        );
        log.rebase(Some(&base)).unwrap();
        paths.restore_versions(base.versions());
        paths.resume_ids_at(1);
        log.finish_and_seal().unwrap();

        // Stage a post-shutdown RAM-only provisional version that was never logged, then retire it:
        // `<log>` must remain sealed and replayable.
        let (ram_only, staged) = paths.stage_read(b"ram-only", "v1", 64).unwrap();
        assert!(staged && ram_only.id().get() == 1);
        let mut changes = log.changes();
        let mut retired = paths.forget(b"ram-only", PathRetirement::All);
        changes.collect_path_with(b"ram-only", PathRetirement::All, |id| {
            retired.push_unique(id);
        });
        assert_eq!(retired.as_slice(), &[ram_only.id()]);
        assert!(
            changes.retire_versions(retired.as_slice(), &paths, None, || {
                unreachable!("sealed log must not check compaction")
            })
        );
        drop(changes);
        assert_eq!(
            log.replay()
                .expect("sealed log stays intact")
                .versions()
                .len(),
            1
        );

        // Retiring a version that WAS persisted in the sealed log invalidates `<log>`.
        let mut changes = log.changes();
        let mut retired = paths.forget(b"persisted", PathRetirement::All);
        changes.collect_path_with(b"persisted", PathRetirement::All, |id| {
            retired.push_unique(id);
        });
        assert!(
            !changes.retire_versions(retired.as_slice(), &paths, None, || {
                unreachable!("sealed log must not check compaction")
            })
        );
        drop(changes);
        assert!(log.replay().is_none());
    }
}
