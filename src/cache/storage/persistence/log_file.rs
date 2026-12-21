use std::collections::HashSet;
use std::io;
use std::num::NonZeroU64;
use std::path::{Path, PathBuf};
use std::time::Duration;

use super::log::{BootId, DiskLog, LogEntry};
use super::{LogBase, LogReader, LogWriter, VersionOnDisk};
use crate::cache::storage::FileVersion;
use crate::cache::storage::disk::CacheFileOwner;
#[cfg(feature = "object-store")]
use crate::cache::storage::index::ForgetCondition;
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

    pub(in crate::cache) fn at(
        file_system: &FileSystem,
        path: &Path,
        opened: &[OpenFile],
        chunks_per_file: u32,
    ) -> io::Result<Option<Self>> {
        let boot = BootId::current(file_system).ok();
        Self::at_in_boot(file_system, path, opened, chunks_per_file, boot)
    }

    pub(in crate::cache) fn set_max_log_bytes(&mut self, max_log_bytes: NonZeroU64) {
        self.max_log_bytes = max_log_bytes;
    }

    pub(in crate::cache) fn set_paths_capacity(&mut self, paths_capacity: usize) {
        self.paths_capacity = paths_capacity;
    }

    /// With no boot id, nothing could tell a log of another boot, and without a file's creation
    /// time or owner nothing could tell it from another: no log, and none left behind.
    pub(super) fn at_in_boot(
        file_system: &FileSystem,
        path: &Path,
        opened: &[OpenFile],
        chunks_per_file: u32,
        boot: Option<BootId>,
    ) -> io::Result<Option<Self>> {
        let path = file_system.resolve_path(path)?;
        let files = opened.iter().map(FileStamp::of).collect::<Option<_>>();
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
        self.write_base_file_inner(base, None, || {})
            .map_err(BaseWriteError::into_io)
    }

    fn write_base_file_inner<F: FnOnce()>(
        &self,
        base: &LogBase,
        expected_target: Option<FileIdentity>,
        after_rename: F,
    ) -> Result<(OpenFile, u64), BaseWriteError> {
        let mut temporary = self.path.as_os_str().to_owned();
        temporary.push(".tmp");
        let temporary = PathBuf::from(temporary);
        let encoded = DiskLog::base(base, &self.layout, self.boot);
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

    fn known_versions_of(base: &LogBase) -> HashSet<u64> {
        let mut versions = HashSet::with_capacity(base.versions().len());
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
        let _ = append.file.set_size(0);
        CacheFileOwner::clear_leading_owners(&self.cache_files);
        append.mark_failed();
        io::Error::new(io::ErrorKind::InvalidData, message)
    }

    fn replace_base(&self, base: &LogBase) -> io::Result<()> {
        let (file, base_bytes) = self.write_base_file(base)?;
        *self.append.lock().unwrap() = Some(LogAppend::from_base(file, base_bytes, base));
        Ok(())
    }

    pub(in crate::cache) fn changes(&self) -> LogChanges<'_> {
        LogChanges {
            log: self,
            append: self.append.lock().unwrap(),
        }
    }

    #[cfg(all(unix, test, any(not(feature = "shuttle"), feature = "object-store")))]
    pub(in crate::cache) fn pending_metadata_counts(&self) -> (usize, usize) {
        self.append
            .lock()
            .unwrap()
            .as_ref()
            .map_or((0, 0), |append| {
                (append.pending.len(), append.known_versions.len())
            })
    }

    #[cfg(all(unix, test, not(feature = "shuttle")))]
    pub(in crate::cache) fn has_retained_metadata(&self) -> bool {
        self.append.lock().unwrap().as_ref().is_some_and(|append| {
            !append.pending.is_empty()
                || !append.pending_live_paths.is_empty()
                || append.retained_after_prune != 0
                || append.flushed_versions != 0
                || !append.known_versions.is_empty()
                || !append.base_paths.bytes.is_empty()
                || !append.base_paths.ends.is_empty()
                || !append.logged_paths.is_empty()
        })
    }

    #[cfg(all(unix, test, not(feature = "shuttle")))]
    pub(in crate::cache) fn pending_prune_scans(&self) -> usize {
        self.append
            .lock()
            .unwrap()
            .as_ref()
            .map_or(0, |append| append.prune_scans)
    }

    pub(in crate::cache) fn knows_version(&self, version: FileVersionId) -> bool {
        self.append.lock().unwrap().as_ref().is_some_and(|append| {
            append.accepts_entries() && append.known_versions.contains(&version.get())
        })
    }

    /// Atomically rebases the log in place once appended records reach
    /// `max_log_bytes.max(base_bytes)`, amortizing base-rewrite bytes against appended records.
    ///
    /// Runs between disk writer batches while holding the append lock, retiring any version
    /// omitted from the compacted base out of `paths` so future reads allocate a fresh version
    /// id `>= compacted.next_id()`.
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
        let mut guard = self.append.lock().unwrap();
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
        self.rebase_live_log_locked(append, paths, after_replay, after_rename)?;
        Ok(true)
    }

    fn rebase_live_log_locked(
        &self,
        append: &mut LogAppend,
        paths: &PathTable,
        after_replay: impl FnOnce(),
        after_rename: impl FnOnce(),
    ) -> io::Result<()> {
        append.prune_unreferenced_pending(paths, &[]);
        append.write_pending()?;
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
                append.mark_failed();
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
        let next_id = replayed.next_id().max(paths.next_id());
        let compacted = LogBase::new(next_id, replayed.into_versions());
        self.replace_live_base_locked(append, paths, &compacted, after_rename)
    }

    fn replace_live_base_locked(
        &self,
        append: &mut LogAppend,
        paths: &PathTable,
        base: &LogBase,
        after_rename: impl FnOnce(),
    ) -> io::Result<()> {
        let open_identity = match append.file.identity() {
            Ok(id) => id,
            Err(error) => {
                append.mark_failed();
                return Err(error);
            }
        };
        let (file, base_bytes) =
            match self.write_base_file_inner(base, Some(open_identity), after_rename) {
                Ok(written) => written,
                Err(BaseWriteError::DamagedDestination(message)) => {
                    return Err(self.fail_damaged_log(append, message));
                }
                Err(BaseWriteError::Io(error)) => {
                    append.mark_failed();
                    return Err(error);
                }
            };
        #[cfg(all(unix, test, not(feature = "shuttle")))]
        let prune_scans = append.prune_scans;
        *append = LogAppend::from_base(file, base_bytes, base);
        #[cfg(all(unix, test, not(feature = "shuttle")))]
        {
            append.prune_scans = prune_scans;
        }
        paths.retain_versions(&append.known_versions);
        Ok(())
    }

    fn invalidate_unwritable_log(&self, append: &mut LogAppend) {
        let _ = append.file.set_size(0);
        CacheFileOwner::clear_leading_owners(&self.cache_files);
        if append.state != AppendState::Sealed {
            append.mark_failed();
        }
    }

    fn flush_and_compact_if_needed(&self, append: &mut LogAppend, paths: &PathTable) {
        if append.write_pending().is_err() {
            self.invalidate_unwritable_log(append);
            return;
        }
        let paths_cap = self.paths_capacity.min(paths.capacity().get());
        if append.needs_compaction(self.max_log_bytes.get(), paths_cap) {
            let _ = self.rebase_live_log_locked(append, paths, || {}, || {});
        }
    }

    fn prune_pending_if_needed(&self, append: &mut LogAppend, paths: &PathTable) {
        let cap = self.paths_capacity.min(paths.capacity().get());
        if append.pending.len() >= append.next_prune_len(cap) {
            append.prune_unreferenced_pending(paths, &[]);
        }
    }

    /// Retires `path` from `paths` when `condition` matches and durably records a zero-block
    /// tombstone on `<log>` when `path` was already persisted (or queues one in `pending` when
    /// `path` is only pending). If `<log>` is sealed or failed and can no longer record
    /// tombstones, invalidates the retained open log descriptor and cache-file ownership stamps
    /// without touching `self.path` by name so the next build starts cold.
    #[cfg(feature = "object-store")]
    pub(in crate::cache) fn forget_matching(
        &self,
        path: &[u8],
        condition: &ForgetCondition,
        paths: &PathTable,
    ) {
        if paths.holds_surviving_version(path, condition) {
            return;
        }
        let mut guard = self.append.lock().unwrap();
        if paths.holds_surviving_version(path, condition) {
            return;
        }
        let removed_from_paths = paths.forget_matching(path, condition);
        let Some(append) = guard.as_mut() else {
            return;
        };
        if !append.accepts_entries() {
            let may_hold_persisted = removed_from_paths
                || paths.has_evicted()
                || !matches!(condition, ForgetCondition::UnlessVersion { .. });
            if matches!(append.state, AppendState::Sealed | AppendState::Failed)
                && may_hold_persisted
            {
                self.invalidate_unwritable_log(append);
            }
            return;
        }
        let live_on_disk = append.is_logged_path(path) && !append.tombstoned_paths.contains(path);
        let live_in_pending = append.pending_live_paths.contains(path);
        if !live_on_disk && !live_in_pending {
            return;
        }
        let tombstone = paths.next_tombstone_version();
        append.push_path(VersionOnDisk::new(
            path.into(),
            "".into(),
            tombstone,
            Vec::new(),
        ));
        if live_on_disk {
            self.flush_and_compact_if_needed(append, paths);
        } else {
            self.prune_pending_if_needed(append, paths);
        }
    }

    #[cfg(all(unix, test, not(feature = "shuttle")))]
    pub(super) fn flush_pending_chunked(&self, max_body_bytes: usize) -> io::Result<()> {
        match self.changes().append.as_mut() {
            Some(append) if !append.state.is_closed_cleanly() => {
                append.write_pending_chunked(max_body_bytes)
            }
            _ => Ok(()),
        }
    }

    /// Appends what the last batch left pending and seals the log so post-shutdown reads
    /// cannot enqueue or append further records.
    ///
    /// Safety invariant: callers (`ObjectCache::shutdown` and `Drop`) close the disk chunk table
    /// before calling `finish_and_seal`, so no new disk chunks can be allocated after sealing and
    /// dropped post-seal `Free` records cannot cause stale block resurrection.
    pub(in crate::cache) fn finish_and_seal(&self) -> io::Result<()> {
        let mut guard = self.append.lock().unwrap();
        let Some(append) = guard.as_mut() else {
            return Ok(());
        };
        if append.state.is_closed_cleanly() {
            return Ok(());
        }
        append.write_pending()?;
        append.seal();
        Ok(())
    }

    /// Latches the log into `AppendState::Failed` and drops in-memory metadata without writing
    /// pending entries to `<log>` when the disk writer fails or stops uncleanly.
    pub(in crate::cache::storage) fn mark_failed(&self) {
        if let Some(append) = self.append.lock().unwrap().as_mut()
            && !matches!(append.state, AppendState::Sealed | AppendState::Failed)
        {
            append.mark_failed();
        }
    }

    #[cfg(all(feature = "object-store", any(all(unix, test), feature = "__fuzz")))]
    pub(in crate::cache) fn abandon(&self) {
        if let Some(append) = self.append.lock().unwrap().as_mut()
            && append.state == AppendState::Active
        {
            append.state = AppendState::Abandoned;
        }
    }

    #[cfg(all(test, any(unix, feature = "shuttle")))]
    pub(in crate::cache) fn fail_appends_with_read_only_fd(&self) -> Option<OpenFile> {
        let read_only = self
            .file_system
            .open_existing(&self.path, false)
            .expect("the persistence log file exists");
        self.append
            .lock()
            .unwrap()
            .as_mut()
            .map(|append| std::mem::replace(&mut append.file, read_only))
    }

    #[cfg(all(unix, test, not(feature = "shuttle")))]
    pub(in crate::cache) fn set_file_for_test(&self, file: OpenFile) {
        if let Some(append) = self.append.lock().unwrap().as_mut() {
            append.file = file;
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
    pub(in crate::cache) fn flush(&mut self) -> io::Result<()> {
        let append = self
            .append
            .as_mut()
            .expect("the log was rebased before writes");
        append.write_pending()
    }

    /// Prunes evicted unreferenced path entries not in `batch_versions` before flushing pending
    /// records for a disk write batch.
    pub(in crate::cache) fn flush_for_batch(
        &mut self,
        paths: &PathTable,
        batch_versions: &[u64],
    ) -> io::Result<()> {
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
        append.write_pending()
    }

    pub(in crate::cache) fn knows_version(&self, version: FileVersionId) -> bool {
        self.append.as_ref().is_some_and(|append| {
            append.accepts_entries() && append.known_versions.contains(&version.get())
        })
    }

    #[cfg(any(all(unix, test, not(feature = "shuttle")), feature = "__fuzz"))]
    pub(in crate::cache) fn path(&mut self, path: &[u8], e_tag: &str, version: FileVersion) {
        if let Some(append) = self.append.as_mut()
            && append.accepts_entries()
        {
            let named = VersionOnDisk::new(path.into(), e_tag.into(), version, Vec::new());
            append.push_path(named);
        }
    }

    /// Flushes a zero-size tombstone (and compacts `<log>` if needed) before `paths` allocates
    /// `path`'s replacement version id so a memory-only replacement cannot leave a superseded
    /// persisted version replayable across crash or shutdown, and online compaction cannot retire
    /// the newly named version id out from under `Tiers::resolve`.
    pub(in crate::cache) fn retire_persisted_before_naming(
        &mut self,
        path: &[u8],
        paths: &PathTable,
    ) {
        let Some(append) = self.append.as_mut() else {
            return;
        };
        if !append.accepts_entries()
            || !append.is_logged_path(path)
            || append.tombstoned_paths.contains(path)
        {
            return;
        }
        let tombstone = paths.next_tombstone_version();
        append.push_path(VersionOnDisk::new(
            path.into(),
            "".into(),
            tombstone,
            Vec::new(),
        ));
        self.log.flush_and_compact_if_needed(append, paths);
    }

    /// Queues `path`'s version without performing file I/O (any live persisted version of `path`
    /// was already retired by [`Self::retire_persisted_before_naming`]).
    /// When `superseded` or `paths.has_evicted()` is true on a sealed or failed log, invalidates
    /// the unwritable log so a replacement cannot replay a superseded disk version.
    pub(in crate::cache) fn record_path_version(
        &mut self,
        path: &[u8],
        e_tag: &str,
        version: FileVersion,
        superseded: bool,
        paths: &PathTable,
    ) {
        let Some(append) = self.append.as_mut() else {
            return;
        };
        if !append.accepts_entries() {
            if matches!(append.state, AppendState::Sealed | AppendState::Failed)
                && (superseded || paths.has_evicted())
            {
                self.log.invalidate_unwritable_log(append);
            }
            return;
        }
        let named = VersionOnDisk::new(path.into(), e_tag.into(), version, Vec::new());
        append.push_path(named);
        self.log.prune_pending_if_needed(append, paths);
    }

    #[cfg(all(unix, test, not(feature = "shuttle")))]
    pub(in crate::cache) fn record_path(
        &mut self,
        path: &[u8],
        e_tag: &str,
        version: FileVersion,
        paths: &PathTable,
    ) {
        self.record_path_version(path, e_tag, version, false, paths);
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

    /// The index stopped naming `chunk`, under this lock, so each chunk is freed once.
    /// Chunks of versions omitted by online compaction need no `Free` record.
    pub(in crate::cache) fn free(&mut self, version: FileVersionId, chunk: ChunkId) {
        if let Some(append) = self.append.as_mut()
            && append.accepts_entries()
            && append.known_versions.contains(&version.get())
        {
            append.pending.push(LogEntry::Free(chunk.index()));
        }
    }

    #[cfg(feature = "__fuzz")]
    pub(in crate::cache::storage) fn free_raw(&mut self, chunk: ChunkId) {
        if let Some(append) = self.append.as_mut()
            && append.accepts_entries()
        {
            append.pending.push(LogEntry::Free(chunk.index()));
        }
    }
}

/// Sorted base paths stored in a single contiguous byte buffer so startup (`LogAppend::from_base`)
/// and online compaction avoid per-path heap allocations and answer membership queries in place
/// via binary search.
#[derive(Default)]
struct BasePaths {
    bytes: Vec<u8>,
    ends: Vec<usize>,
}

impl BasePaths {
    fn from_base(base: &LogBase) -> Self {
        let total_bytes: usize = base.versions().iter().map(|v| v.path().len()).sum();
        let mut bytes = Vec::with_capacity(total_bytes);
        let mut ends = Vec::with_capacity(base.versions().len());
        for version in base.versions() {
            bytes.extend_from_slice(version.path());
            ends.push(bytes.len());
        }
        Self { bytes, ends }
    }

    fn len(&self) -> usize {
        self.ends.len()
    }

    fn slice(&self, index: usize) -> &[u8] {
        let start = index.checked_sub(1).map_or(0, |prev| self.ends[prev]);
        &self.bytes[start..self.ends[index]]
    }

    fn contains(&self, path: &[u8]) -> bool {
        let mut lo = 0;
        let mut hi = self.ends.len();
        while lo < hi {
            let mid = lo + (hi - lo) / 2;
            match self.slice(mid).cmp(path) {
                std::cmp::Ordering::Less => lo = mid + 1,
                std::cmp::Ordering::Greater => hi = mid,
                std::cmp::Ordering::Equal => return true,
            }
        }
        false
    }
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

struct LogAppend {
    file: OpenFile,
    pending: Vec<LogEntry>,
    pending_live_paths: HashSet<Box<[u8]>>,
    retained_after_prune: usize,
    #[cfg(all(unix, test, not(feature = "shuttle")))]
    prune_scans: usize,
    base_bytes: u64,
    appended_bytes: u64,
    flushed_versions: usize,
    known_versions: HashSet<u64>,
    base_paths: BasePaths,
    logged_paths: HashSet<Box<[u8]>>,
    tombstoned_paths: HashSet<Box<[u8]>>,
    state: AppendState,
}

impl LogAppend {
    /// Every encoded `LogEntry::Path` is at least 25 bytes (plus record header share), so bounding
    /// `base_cost` by `base_bytes / 24` guarantees `appended_bytes > base_bytes` whenever the
    /// flushed-version bound triggers compaction.
    const MIN_BYTES_PER_LOGGED_VERSION: u64 = 24;

    fn from_base(file: OpenFile, base_bytes: u64, base: &LogBase) -> Self {
        let known_versions = PersistenceLog::known_versions_of(base);
        let base_paths = BasePaths::from_base(base);
        #[cfg(not(feature = "__fuzz"))]
        debug_assert_eq!(known_versions.len(), base_paths.len());
        let flushed_versions = base_paths.len();
        Self {
            file,
            pending: Vec::new(),
            pending_live_paths: HashSet::new(),
            retained_after_prune: 0,
            #[cfg(all(unix, test, not(feature = "shuttle")))]
            prune_scans: 0,
            base_bytes,
            appended_bytes: 0,
            flushed_versions,
            known_versions,
            base_paths,
            logged_paths: HashSet::new(),
            tombstoned_paths: HashSet::new(),
            state: AppendState::Active,
        }
    }

    fn push_path(&mut self, named: VersionOnDisk) {
        self.known_versions.insert(named.version().id().get());
        if named.version().size() == 0 {
            self.pending_live_paths.remove(named.path());
        } else {
            self.pending_live_paths.insert(named.path().into());
        }
        self.pending.push(LogEntry::Path(named));
    }

    fn accepts_entries(&self) -> bool {
        self.state.accepts_entries()
    }

    fn is_logged_path(&self, path: &[u8]) -> bool {
        self.logged_paths.contains(path) || self.base_paths.contains(path)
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
            self.pending_live_paths.clear();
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
                    if keeps_entry
                        || (self.is_logged_path(version.path())
                            && !self.tombstoned_paths.contains(version.path()))
                    {
                        surviving_paths.insert(version.path());
                    }
                }
                LogEntry::Add { .. } | LogEntry::Free(_) => {
                    keep_flags[index] = true;
                }
            }
        }
        for (index, entry) in self.pending.iter().enumerate().rev() {
            if let LogEntry::Path(version) = entry {
                if surviving_paths.remove(version.path()) {
                    keep_flags[index] = true;
                } else if !keep_flags[index] {
                    self.known_versions.remove(&version.version().id().get());
                }
            }
        }
        drop(surviving_paths);
        let mut iter = keep_flags.into_iter();
        self.pending.retain(|_| iter.next().unwrap_or(true));
        self.pending_live_paths.clear();
        for entry in &self.pending {
            if let LogEntry::Path(version) = entry {
                if version.version().size() == 0 {
                    self.pending_live_paths.remove(version.path());
                } else {
                    self.pending_live_paths.insert(version.path().into());
                }
            }
        }
        self.retained_after_prune = self.pending.len();
    }

    fn clear_metadata(&mut self) {
        let _ = std::mem::take(&mut self.pending);
        let _ = std::mem::take(&mut self.pending_live_paths);
        self.retained_after_prune = 0;
        self.flushed_versions = 0;
        let _ = std::mem::take(&mut self.known_versions);
        self.base_paths = BasePaths::default();
        let _ = std::mem::take(&mut self.logged_paths);
        let _ = std::mem::take(&mut self.tombstoned_paths);
    }

    fn seal(&mut self) {
        self.state = AppendState::Sealed;
        self.clear_metadata();
    }

    fn mark_failed(&mut self) {
        self.state = AppendState::Failed;
        self.clear_metadata();
    }

    const MAX_RECORD_BODY_BYTES: usize = 16 << 20;

    fn write_pending(&mut self) -> io::Result<()> {
        self.write_pending_chunked(Self::MAX_RECORD_BODY_BYTES)
    }

    fn write_pending_chunked(&mut self, max_body_bytes: usize) -> io::Result<()> {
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
                self.mark_failed();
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
                self.mark_failed();
                return Err(error);
            }
            for entry in slice {
                if let LogEntry::Path(version) = entry {
                    if version.version().size() == 0 {
                        if self.is_logged_path(version.path()) {
                            self.tombstoned_paths.insert(version.path().into());
                        }
                    } else {
                        self.tombstoned_paths.remove(version.path());
                        if !self.base_paths.contains(version.path()) {
                            self.logged_paths.insert(version.path().into());
                        }
                    }
                    self.flushed_versions = self.flushed_versions.saturating_add(1);
                }
            }
            self.appended_bytes = self.appended_bytes.saturating_add(record.len() as u64);
            start = end;
        }
        self.pending.clear();
        self.pending_live_paths.clear();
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
    fn of(file: &OpenFile) -> Option<Self> {
        Some(Self {
            identity: file.identity().ok()?,
            created: file.created()?,
            owner: CacheFileOwner::of(file).ok()??,
        })
    }
}

#[cfg(all(unix, test, not(feature = "shuttle")))]
mod tests {
    use super::*;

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
        assert!(append.write_pending().is_err());
        append.file = file_system.write_and_open_read_append(&path, &[]).unwrap();
        assert!(append.write_pending().is_err());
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
        append.push_path(VersionOnDisk::new(
            b"base/m".as_slice().into(),
            "e3".into(),
            v3,
            Vec::new(),
        ));
        append.prune_unreferenced_pending(&paths, &[]);
        assert!(append.logged_paths.is_empty());
        assert!(append.is_logged_path(b"base/m"));
        assert!(append.pending_live_paths.contains(b"base/m".as_slice()));
        assert_eq!(append.pending.len(), 1);

        // Both `seal` and `mark_failed` clear every collection via `clear_metadata`.
        append.logged_paths.insert(b"extra".as_slice().into());
        append.seal();
        assert!(append.pending.is_empty());
        assert!(append.pending_live_paths.is_empty());
        assert_eq!(append.retained_after_prune, 0);
        assert_eq!(append.flushed_versions, 0);
        assert!(append.known_versions.is_empty());
        assert_eq!(append.base_paths.len(), 0);
        assert!(append.base_paths.bytes.is_empty());
        assert!(append.logged_paths.is_empty());
    }
}
