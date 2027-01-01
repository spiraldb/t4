use std::collections::HashMap;
use std::hash::BuildHasherDefault;
use std::hash::Hasher;
use std::io;
use std::num::NonZeroU64;
use std::path::Path;
use std::path::PathBuf;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;

use super::LogBase;
use super::VersionOnDisk;
use super::layout::CacheLayout;
use super::log::BootId;
use super::log::DiskLog;
use super::log::LogEntry;
use crate::cache::BlockKey;
use crate::cache::ChunkId;
use crate::cache::FileVersionId;
use crate::cache::storage::FileVersion;
use crate::cache::storage::PathRetirement;
use crate::cache::storage::cache_file_owner::CacheFileOwner;
use crate::cache::storage::index::PathTable;
use crate::io::file_system::FileIdentity;
use crate::io::file_system::FileSystem;
use crate::io::file_system::OpenFile;
use crate::io::sync::Mutex;
use crate::io::sync::MutexGuard;

pub(in crate::cache::storage) struct PersistenceLog {
    file_system: FileSystem,
    path: PathBuf,
    cache_files: Vec<OpenFile>,
    layout: CacheLayout,
    boot: BootId,
    max_log_bytes: NonZeroU64,
    append: Mutex<Option<LogAppend>>,
    throttled: AtomicBool,
    failed: AtomicBool,
    retry_pending: AtomicBool,
}

impl PersistenceLog {
    /// Default appended record bytes before online log compaction (64 MiB).
    pub(in crate::cache::storage) const DEFAULT_MAX_LOG_BYTES: u64 = 64 << 20;

    #[cfg(all(unix, any(all(test, not(feature = "shuttle")), feature = "__fuzz")))]
    pub(in crate::cache::storage) fn at(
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

    pub(in crate::cache::storage) fn at_with_owners(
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

    pub(in crate::cache::storage) fn with_max_log_bytes(self, max_log_bytes: NonZeroU64) -> Self {
        Self {
            max_log_bytes,
            ..self
        }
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
    #[expect(clippy::expect_used, reason = "The default log limit is positive.")]
    fn open(
        file_system: &FileSystem,
        path: &Path,
        opened: &[OpenFile],
        owners: Option<&[CacheFileOwner]>,
        chunks_per_file: u32,
        boot: Option<BootId>,
    ) -> io::Result<Option<Self>> {
        let path = file_system.resolve_path(path)?;
        let layout = CacheLayout::of(opened, owners, chunks_per_file);
        let (Some(boot), Some(layout)) = (boot, layout) else {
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
            layout,
            boot,
            max_log_bytes: NonZeroU64::new(Self::DEFAULT_MAX_LOG_BYTES)
                .expect("default max log bytes is non-zero"),
            append: Mutex::new(None),
            throttled: AtomicBool::new(true),
            failed: AtomicBool::new(false),
            retry_pending: AtomicBool::new(false),
        }))
    }

    /// The blocks a build may keep: `None` for a log of another boot or of other files, or
    /// one that is absent, unreadable or doubtful.
    pub(in crate::cache::storage) fn replay(&self) -> Option<LogBase> {
        let bytes = self.file_system.read(&self.path).ok()?;
        DiskLog::replay(&bytes, &self.layout, self.boot)
    }

    /// Before a chunk is written, so each record appended after applies to the base: the blocks
    /// kept, or none.
    pub(in crate::cache::storage) fn rebase(&self, kept: Option<&LogBase>) -> io::Result<()> {
        let empty = LogBase::new(0, Vec::new());
        self.replace_base(kept.unwrap_or(&empty))
    }

    fn temporary_path(&self) -> PathBuf {
        let mut temporary = self.path.as_os_str().to_owned();
        temporary.push(".tmp");
        temporary.into()
    }

    fn known_versions_of(base: &LogBase) -> KnownVersions {
        let mut versions =
            KnownVersions::with_capacity_and_hasher(base.versions().len(), Default::default());
        for version in base.versions() {
            LogAppend::insert_known(&mut versions, version.version());
        }
        versions
    }

    fn read_exact_len(file: &OpenFile, expected_bytes: u64) -> io::Result<Option<Vec<u8>>> {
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

    fn replace_base(&self, base: &LogBase) -> io::Result<()> {
        let temporary = self.temporary_path();
        let result = self.prepare_base(base, &temporary).and_then(|append| {
            self.file_system.rename(&temporary, &self.path)?;
            Ok(append)
        });
        if result.is_err() {
            drop(self.file_system.remove(&temporary));
        }
        self.changes().set_base(result?);
        Ok(())
    }

    #[expect(
        clippy::unwrap_used,
        reason = "The log requires an intact append state."
    )]
    pub(in crate::cache::storage) fn changes(&self) -> LogChanges<'_> {
        LogChanges {
            log: self,
            append: self.append.lock().unwrap(),
        }
    }

    pub(in crate::cache::storage) fn is_throttled(&self) -> bool {
        self.throttled.load(Ordering::Acquire)
    }

    pub(in crate::cache::storage) fn failed(&self) -> bool {
        self.failed.load(Ordering::Relaxed)
    }

    pub(in crate::cache::storage) fn retry_pending(&self) -> bool {
        self.retry_pending.load(Ordering::Relaxed)
    }

    fn publish_throttle(&self, throttled: bool) {
        if self.is_throttled() != throttled {
            self.throttled.store(throttled, Ordering::Release);
        }
    }

    #[cfg(all(unix, test, any(not(feature = "shuttle"), feature = "object-store")))]
    #[expect(
        clippy::unwrap_used,
        reason = "The test fixture requires a live persistence log."
    )]
    pub(in crate::cache::storage) fn pending_metadata_counts(&self) -> (usize, usize) {
        self.append
            .lock()
            .unwrap()
            .as_ref()
            .map_or((0, 0), |append| {
                (append.pending.len(), append.known_versions.len())
            })
    }

    pub(in crate::cache::storage) fn accepts_version(&self, version: FileVersionId) -> bool {
        self.changes().accepts_version(version)
    }

    /// Atomically rebases the log in place once appended records reach
    /// `max_log_bytes.max(base_bytes)`, amortizing base-rewrite bytes against appended records.
    ///
    /// Only the disk writer compacts the live log.
    pub(in crate::cache::storage) fn compact_if_needed(
        &self,
        paths: &PathTable,
    ) -> io::Result<bool> {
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

    #[expect(
        clippy::unwrap_used,
        reason = "The log requires an intact append state."
    )]
    fn compact_if_needed_inner(
        &self,
        paths: &PathTable,
        after_replay: impl FnOnce(),
        after_rename: impl FnOnce(),
    ) -> io::Result<bool> {
        let Some(mut attempt) = self.begin_compaction(paths)? else {
            return Ok(false);
        };
        let replayed = self.replay_prefix(&mut attempt)?;
        // Only the disk writer logs `Path` entries; unlogged IDs minted during preparation need
        // not advance `base.next_id` (Decision 11) and advance replay via `Path` if persisted later.
        let next_id = replayed.next_id().max(paths.next_id());
        after_replay();
        let compacted = LogBase::new(next_id, replayed.into_versions());
        let prepared = self.prepare_base(&compacted, &attempt.temporary);
        drop(compacted);

        let mut guard = self.changes();
        let append = guard.current_mut().unwrap();
        let result = self.publish_compaction(append, &attempt, prepared, paths.capacity().get());
        append.compaction = None;
        attempt.settled = true;
        if let Ok(Some(old)) = result {
            after_rename();
            drop(guard);
            drop(old);
            return Ok(true);
        }
        drop(guard);
        drop(self.file_system.remove(&attempt.temporary));
        result.map(|_| false)
    }

    /// Return the old log so that the caller can drop it outside the append lock.
    #[expect(
        clippy::unwrap_used,
        reason = "The log requires an intact append state."
    )]
    fn publish_compaction(
        &self,
        append: &mut LogAppend,
        attempt: &Compaction<'_>,
        prepared: io::Result<LogAppend>,
        paths_capacity: usize,
    ) -> io::Result<Option<LogAppend>> {
        if append.state == AppendState::Failed {
            return Err(io::Error::other("The persistence log failed."));
        }
        if append.state != AppendState::Active {
            return Ok(None);
        }
        // On failure the live log still owns both pending and flushed frees.
        let delta = append.compaction.as_ref().unwrap();
        let result = prepared.and_then(|mut replacement| {
            delta.apply(&mut replacement)?;
            Ok(replacement)
        });
        match self.file_system.file_identity(&self.path) {
            Ok(id) if id != attempt.identity => {
                return Err(self.fail_damaged_log(
                    append,
                    "the persistence log pathname changed before publication",
                ));
            }
            Err(error) if error.kind() == io::ErrorKind::NotFound => {
                return Err(self.fail_damaged_log(
                    append,
                    "the persistence log pathname was removed before publication",
                ));
            }
            Err(_) => return Ok(self.defer_compaction(append, paths_capacity)),
            Ok(_) => {}
        }
        let result = result.and_then(|replacement| {
            self.file_system.rename(&attempt.temporary, &self.path)?;
            Ok(replacement)
        });
        Ok(match result {
            Ok(replacement) => Some(std::mem::replace(append, replacement)),
            Err(_) => self.defer_compaction(append, paths_capacity),
        })
    }

    fn defer_compaction(&self, append: &mut LogAppend, paths_capacity: usize) -> Option<LogAppend> {
        // A failed rotation leaves the live log intact. Only the first
        // deferral per base permits an early retry after retirement.
        let step = (self.max_log_bytes.get() / 8).max(1 << 20);
        append.retry = Some(CompactionRetry {
            bytes: append.appended_bytes.saturating_add(step),
            paths_left: (paths_capacity / 8).max(64),
            on_retirement: append.retry.is_none(),
        });
        None
    }

    fn begin_compaction(&self, paths: &PathTable) -> io::Result<Option<Compaction<'_>>> {
        let mut guard = self.changes();
        let Some(append) = guard.current_mut() else {
            return Ok(None);
        };
        if append.state == AppendState::Failed {
            return Err(io::Error::other(
                "the persistence log failed; disk writes are closed",
            ));
        }
        if append.state != AppendState::Active {
            return Ok(None);
        }
        let paths_cap = paths.capacity().get();
        if !append.needs_compaction(self.max_log_bytes.get(), paths_cap) {
            return Ok(None);
        }
        append.write_pending(&self.cache_files)?;
        let Some(expected) = append.base_bytes.checked_add(append.appended_bytes) else {
            return Err(self.fail_damaged_log(append, "the persistence log byte length overflowed"));
        };
        let snapshot = (|| {
            if append.file.size()? != expected {
                return Ok(None);
            }
            Ok(Some((append.file.identity()?, append.file.try_clone()?)))
        })();
        let (identity, reader) = match snapshot {
            Ok(Some(pair)) => pair,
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
        append.compaction = Some(CompactionDelta::default());
        Ok(Some(Compaction {
            log: self,
            reader,
            expected,
            identity,
            temporary: self.temporary_path(),
            settled: false,
        }))
    }

    #[expect(
        clippy::unwrap_used,
        reason = "Compaction requires a live append state."
    )]
    fn replay_prefix(&self, attempt: &mut Compaction<'_>) -> io::Result<LogBase> {
        // Foreground retirement can append beyond the immutable prefix.
        let replay = Self::read_exact_len(&attempt.reader, attempt.expected).map(|bytes| {
            bytes.and_then(|bytes| DiskLog::replay_complete(&bytes, &self.layout, self.boot))
        });
        match replay {
            Ok(Some(base)) => Ok(base),
            result => {
                let mut guard = self.changes();
                let append = guard.current_mut().unwrap();
                append.compaction = None;
                attempt.settled = true;
                if let Err(error) = result {
                    append.mark_failed(&self.cache_files);
                    drop(guard);
                    drop(self.file_system.remove(&attempt.temporary));
                    return Err(error);
                }
                let err = self.fail_damaged_log(
                    append,
                    "the persistence log could not be replayed completely for compaction",
                );
                drop(guard);
                drop(self.file_system.remove(&attempt.temporary));
                Err(err)
            }
        }
    }

    fn prepare_base(&self, base: &LogBase, temporary: &Path) -> io::Result<LogAppend> {
        let encoded = DiskLog::base(base, &self.layout, self.boot);
        let file = self
            .file_system
            .write_and_open_read_append(temporary, &encoded)?;
        Ok(LogAppend::from_base(file, encoded.len() as u64, base))
    }

    #[cfg(all(unix, test, not(feature = "shuttle")))]
    pub(super) fn flush_pending_chunked(&self, max_body_bytes: usize) -> io::Result<()> {
        match self.changes().current_mut() {
            Some(append) if !append.state.is_closed_cleanly() => {
                append.write_pending_chunked(max_body_bytes, &self.cache_files)
            }
            _ => Ok(()),
        }
    }

    /// Appends the last batch and rejects later entries. The caller closes the chunk table
    /// first so the writer cannot reuse a chunk after the log seals.
    pub(in crate::cache::storage) fn finish_and_seal(&self) -> io::Result<()> {
        let mut guard = self.changes();
        let Some(append) = guard.current_mut() else {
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
        if let Some(append) = self.changes().current_mut()
            && append.accepts_entries()
        {
            append.mark_failed(&self.cache_files);
        }
    }

    /// Discards unflushed in-memory entries while keeping already-committed `<log>` records intact
    /// (used when dropping a simulated cache without `shutdown().await`, modeling abrupt process
    /// exit per `doc/13-persistence.md` decision 6).
    #[cfg(feature = "simulation")]
    pub(in crate::cache::storage) fn abandon_unflushed(&self) {
        if let Some(append) = self.changes().current_mut()
            && append.accepts_entries()
        {
            append.seal();
            self.failed.store(true, Ordering::Relaxed);
        }
    }

    #[cfg(all(feature = "object-store", any(all(unix, test), feature = "__fuzz")))]
    pub(in crate::cache::storage) fn abandon(&self) {
        if let Some(append) = self.changes().current_mut()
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
    pub(in crate::cache::storage) fn path(&self) -> &Path {
        &self.path
    }

    #[cfg(all(unix, test, not(feature = "shuttle")))]
    pub(super) fn layout(&self) -> &CacheLayout {
        &self.layout
    }
}

pub(in crate::cache::storage) struct LogChanges<'a> {
    log: &'a PersistenceLog,
    append: MutexGuard<'a, Option<LogAppend>>,
}

impl Drop for LogChanges<'_> {
    fn drop(&mut self) {
        // Publish every state transition before the mutex unlocks, even on error.
        self.log.publish_throttle(self.is_throttled());
        if let Some(append) = self.append.as_ref() {
            if !matches!(append.state, AppendState::Active | AppendState::Sealed) {
                self.log.failed.store(true, Ordering::Relaxed);
            }
            // The admission gate also closes on seal or failure. Only a retry is a throttle.
            let retry = append.state == AppendState::Active && append.retry.is_some();
            if retry != self.log.retry_pending() {
                self.log.retry_pending.store(retry, Ordering::Relaxed);
            }
        }
    }
}

/// Only the disk writer can add paths or blocks. Other threads can only remove them.
#[derive(Default)]
struct CompactionDelta {
    frees: Vec<LogEntry>,
    retired: Vec<u64>,
}

impl CompactionDelta {
    fn apply(&self, replacement: &mut LogAppend) -> io::Result<()> {
        for id in &self.retired {
            replacement.known_versions.remove(id);
        }
        let per_record = LogAppend::MAX_RECORD_BODY_BYTES / LogEntry::Free(0).encoded_len();
        for frees in self.frees.chunks(per_record) {
            let record = DiskLog::record(frees);
            replacement.file.append(&record)?;
            replacement.appended_bytes += record.len() as u64;
        }
        Ok(())
    }
}

struct Compaction<'a> {
    reader: OpenFile,
    expected: u64,
    identity: FileIdentity,
    log: &'a PersistenceLog,
    temporary: PathBuf,
    settled: bool,
}

impl Drop for Compaction<'_> {
    fn drop(&mut self) {
        if self.settled {
            return;
        }
        drop(self.log.file_system.remove(&self.temporary));
        let mut guard = self
            .log
            .append
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(append) = guard.as_mut() {
            append.compaction = None;
        }
    }
}

impl LogChanges<'_> {
    fn set_base(&mut self, base: LogAppend) {
        *self.append = Some(base);
    }

    fn current_mut(&mut self) -> Option<&mut LogAppend> {
        self.append.as_mut()
    }

    pub(in crate::cache::storage) fn is_throttled(&self) -> bool {
        self.append.as_ref().is_none_or(LogAppend::is_throttled)
    }

    /// Before any chunk the pending frees name is written again.
    #[expect(
        clippy::expect_used,
        reason = "The log requires a base before the first write."
    )]
    pub(in crate::cache::storage) fn flush(&mut self) -> io::Result<()> {
        let cache_files = &self.log.cache_files;
        let append = self
            .append
            .as_mut()
            .expect("the log was rebased before writes");
        append.write_pending(cache_files)
    }

    /// Register the first disk write while the same lock excludes retirement.
    pub(in crate::cache::storage) fn ensure_path(
        &mut self,
        paths: &PathTable,
        id: FileVersionId,
    ) -> bool {
        if self.accepts_version(id) {
            return self.block_write_capacity() != 0;
        }
        self.reserve_block(paths, id, 0, false)
    }

    /// The sole writer queues each new Path once. Pending entries include every
    /// earlier Free. Only the Adds for selected moves still lack log entries.
    pub(in crate::cache::storage) fn reserve_block(
        &mut self,
        paths: &PathTable,
        id: FileVersionId,
        selected: usize,
        evict: bool,
    ) -> bool {
        let registered = self.accepts_version(id);
        let Some(append) = self.append.as_mut().filter(|a| a.accepts_entries()) else {
            return false;
        };
        let path = if registered {
            None
        } else {
            if !append.accepts_new_paths(paths.capacity().get()) {
                append.count_attempt();
                return false;
            }
            let Some(entry) = paths.version_meta(id) else {
                return false;
            };
            let (path, tag, version) = entry.metadata();
            Some(LogEntry::Path(VersionOnDisk::new(
                path.into(),
                tag.into(),
                version,
                Vec::new(),
            )))
        };
        let free = evict.then_some(LogEntry::Free(0));
        let capacity =
            append.block_write_capacity(self.log.max_log_bytes.get(), path.iter().chain(&free));
        if selected >= capacity {
            append.count_attempt();
            return false;
        }
        if let Some(LogEntry::Path(named)) = path {
            append.register_path(named);
        }
        true
    }

    /// A foreground refusal must still wake the sole writer when the retry falls due.
    /// The writer checks the byte limit again before it selects disk victims.
    pub(in crate::cache::storage) fn can_queue_block(&mut self) -> bool {
        if self.block_write_capacity() != 0 {
            return true;
        }
        self.append.as_mut().is_some_and(|append| {
            append.count_attempt();
            append.retry_due()
        })
    }

    pub(in crate::cache::storage) fn block_write_capacity(&self) -> usize {
        self.append.as_ref().map_or(0, |append| {
            append.block_write_capacity(self.log.max_log_bytes.get(), std::iter::empty())
        })
    }

    #[cfg(all(test, feature = "shuttle"))]
    #[expect(
        clippy::unwrap_used,
        reason = "The test fixture requires a live persistence log."
    )]
    pub(in crate::cache::storage) fn registration_counts(&self) -> (usize, usize) {
        let append = self.append.as_ref().unwrap();
        (append.logged_paths.len(), append.known_versions.len())
    }

    pub(in crate::cache::storage) fn is_failed(&self) -> bool {
        self.append
            .as_ref()
            .is_some_and(|append| append.state == AppendState::Failed)
    }

    /// A sealed log still names its versions, but rejects new blocks.
    pub(in crate::cache::storage) fn retains_version(&self, version: FileVersionId) -> bool {
        self.append.as_ref().is_some_and(|append| {
            append.state != AppendState::Failed
                && append.known_versions.contains_key(&version.get())
        })
    }

    #[cfg(any(
        all(test, feature = "shuttle"),
        feature = "__fuzz",
        feature = "simulation"
    ))]
    pub(in crate::cache::storage) fn retained_version_size(
        &self,
        version: FileVersionId,
    ) -> Option<u64> {
        let append = self
            .append
            .as_ref()
            .filter(|a| a.state != AppendState::Failed)?;
        append.known_versions.get(&version.get()).copied()
    }

    /// Registration survives a pause in block writes.
    pub(in crate::cache::storage) fn accepts_version(&self, version: FileVersionId) -> bool {
        self.append.as_ref().is_some_and(|append| {
            append.accepts_entries() && append.known_versions.contains_key(&version.get())
        })
    }

    #[cfg(any(
        all(test, any(unix, feature = "shuttle")),
        all(unix, feature = "__fuzz")
    ))]
    pub(in crate::cache::storage) fn path(
        &mut self,
        path: &[u8],
        e_tag: &str,
        version: FileVersion,
    ) {
        if let Some(append) = self.append.as_mut()
            && append.accepts_entries()
        {
            append.queue_path(path, e_tag, version);
        }
    }

    /// The chunk table handed `chunk` out free, and the index names `block` there.
    pub(in crate::cache::storage) fn add(&mut self, block: BlockKey, chunk: ChunkId) {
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
    pub(in crate::cache::storage) fn free(&mut self, version: FileVersionId, chunk: ChunkId) {
        if let Some(append) = self.append.as_mut()
            && append.accepts_entries()
            && append.known_versions.contains_key(&version.get())
        {
            append.queue_free(chunk);
        }
    }

    /// A committed replacement retires its predecessor before the writer can queue a Path.
    fn persisted(&self, path: &[u8]) -> Option<(FileVersion, &str)> {
        let append = self.append.as_ref()?;
        let (version, tag) = append
            .logged_paths
            .get(path)
            .map(|stamp| (stamp.version, stamp.e_tag.as_ref()))
            .or_else(|| append.base_paths.get(path))?;
        self.retains_version(version.id()).then_some((version, tag))
    }

    pub(in crate::cache::storage) fn adopt_matching(
        &self,
        paths: &PathTable,
        path: &[u8],
        tag: &str,
        size: u64,
    ) -> Option<(FileVersion, Option<FileVersionId>)> {
        let (version, persisted_tag) = self.persisted(path)?;
        if persisted_tag != tag || version.size() != size {
            return None;
        }
        if paths.contains_id(version.id()) {
            paths.find(path, tag, size).map(|found| (found, None))
        } else {
            paths.adopt(path, tag, version)
        }
    }

    pub(in crate::cache::storage) fn collect_path_with(
        &self,
        path: &[u8],
        scope: PathRetirement<'_>,
        mut on_match: impl FnMut(FileVersionId),
    ) {
        if let Some((version, tag)) = self.persisted(path)
            && scope.matches_meta(tag, version.size())
        {
            on_match(version.id());
        }
    }

    #[cfg(any(unix, feature = "object-store", all(test, feature = "shuttle")))]
    pub(in crate::cache::storage) fn collect_all(&self, retired: &mut Vec<FileVersionId>) {
        if let Some(append) = self.append.as_ref() {
            retired.extend(
                append
                    .known_versions
                    .keys()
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
    /// Returns true if the disk writer must compact the log.
    pub(in crate::cache::storage) fn retire_versions(
        &mut self,
        paths: &PathTable,
        retired: &[FileVersionId],
    ) -> io::Result<bool> {
        let log = self.log;
        let cache_files = &log.cache_files;
        let paths_cap = paths.capacity().get();
        let Some(append) = self.append.as_mut() else {
            return Ok(false);
        };
        if append.state == AppendState::Failed {
            return Err(io::Error::other("The persistence log failed."));
        }
        let mut retired_known = false;
        for id in retired {
            if append.known_versions.remove(&id.get()).is_some() {
                retired_known = true;
                if let Some(delta) = &mut append.compaction {
                    delta.retired.push(id.get());
                }
            }
        }
        if !retired_known {
            return Ok(false);
        }
        // A sealed log cannot accept frees. Invalidate it only for a persisted ID.
        if append.state == AppendState::Sealed {
            append.invalidate(cache_files, AppendState::Invalidated)?;
            return Err(io::Error::other(
                "A persisted version retired after shutdown.",
            ));
        }
        if append.has_pending_frees {
            append.write_pending(cache_files)?;
            if let Some(retry) = &mut append.retry
                && retry.on_retirement
            {
                retry.paths_left = 0;
            }
        }
        Ok(append.needs_compaction(log.max_log_bytes.get(), paths_cap))
    }

    #[cfg(all(unix, feature = "__fuzz"))]
    pub(in crate::cache::storage) fn free_raw(&mut self, chunk: ChunkId) {
        if let Some(append) = self.append.as_mut()
            && append.accepts_entries()
        {
            append.queue_free(chunk);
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

    #[expect(
        clippy::expect_used,
        reason = "The base stores the bytes of a UTF-8 ETag."
    )]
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

    #[cfg(all(unix, test, not(feature = "shuttle")))]
    fn contains(&self, path: &[u8]) -> bool {
        self.get(path).is_some()
    }
}

struct PathStamp {
    version: FileVersion,
    e_tag: Box<str>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum AppendState {
    Active,
    Sealed,
    /// The sealed log lost its versions after a successful truncation.
    Invalidated,
    #[cfg(all(feature = "object-store", any(all(unix, test), feature = "__fuzz")))]
    Abandoned,
    Failed,
}

impl AppendState {
    fn accepts_entries(self) -> bool {
        !matches!(self, Self::Sealed | Self::Invalidated | Self::Failed)
    }

    fn is_closed_cleanly(self) -> bool {
        !matches!(self, Self::Active | Self::Invalidated | Self::Failed)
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

#[cfg(any(
    all(test, feature = "shuttle"),
    feature = "__fuzz",
    feature = "simulation"
))]
type TrackedVersionSize = u64;
#[cfg(not(any(
    all(test, feature = "shuttle"),
    feature = "__fuzz",
    feature = "simulation"
)))]
type TrackedVersionSize = ();

type KnownVersions = HashMap<u64, TrackedVersionSize, BuildHasherDefault<VersionIdHasher>>;

struct CompactionRetry {
    bytes: u64,
    paths_left: usize,
    on_retirement: bool,
}

struct LogAppend {
    file: OpenFile,
    pending: Vec<LogEntry>,
    has_pending_frees: bool,
    base_bytes: u64,
    appended_bytes: u64,
    registered_versions: usize,
    known_versions: KnownVersions,
    base_paths: BasePaths,
    logged_paths: HashMap<Box<[u8]>, PathStamp>,
    state: AppendState,
    compaction: Option<CompactionDelta>,
    retry: Option<CompactionRetry>,
}

impl LogAppend {
    /// Each `Path` uses at least 25 bytes. The version threshold thus covers
    /// the cost of the base rewrite after the writer flushes the batch.
    const MIN_BYTES_PER_LOGGED_VERSION: u64 = 24;

    fn from_base(file: OpenFile, base_bytes: u64, base: &LogBase) -> Self {
        let known_versions = PersistenceLog::known_versions_of(base);
        let base_paths = BasePaths::from_base(base);
        #[cfg(not(feature = "__fuzz"))]
        debug_assert_eq!(known_versions.len(), base_paths.len());
        let registered_versions = base_paths.len();
        Self {
            file,
            pending: Vec::new(),
            has_pending_frees: false,
            base_bytes,
            appended_bytes: 0,
            registered_versions,
            known_versions,
            base_paths,
            logged_paths: HashMap::new(),
            state: AppendState::Active,
            compaction: None,
            retry: None,
        }
    }

    fn accepts_entries(&self) -> bool {
        self.state.accepts_entries()
    }

    fn is_throttled(&self) -> bool {
        !self.accepts_entries() || self.retry.is_some()
    }

    fn queue_free(&mut self, chunk: ChunkId) {
        self.pending.push(LogEntry::Free(chunk.index()));
        self.has_pending_frees = true;
        if let Some(delta) = &mut self.compaction {
            delta.frees.push(LogEntry::Free(chunk.index()));
        }
    }

    fn insert_known(versions: &mut KnownVersions, version: FileVersion) {
        #[cfg(any(
            all(test, feature = "shuttle"),
            feature = "__fuzz",
            feature = "simulation"
        ))]
        versions.insert(version.id().get(), version.size());
        #[cfg(not(any(
            all(test, feature = "shuttle"),
            feature = "__fuzz",
            feature = "simulation"
        )))]
        versions.insert(version.id().get(), ());
    }

    #[cfg(any(
        all(test, any(unix, feature = "shuttle")),
        all(unix, feature = "__fuzz")
    ))]
    fn queue_path(&mut self, path: &[u8], e_tag: &str, version: FileVersion) {
        self.register_path(VersionOnDisk::new(
            path.into(),
            e_tag.into(),
            version,
            Vec::new(),
        ));
    }

    fn register_path(&mut self, named: VersionOnDisk) {
        let version = named.version();
        self.count_attempt();
        self.registered_versions = self.registered_versions.saturating_add(1);
        Self::insert_known(&mut self.known_versions, version);
        let latest = PathStamp {
            version,
            e_tag: named.e_tag().into(),
        };
        self.logged_paths.insert(named.path().into(), latest);
        self.pending.push(LogEntry::Path(named));
    }

    fn registered_version_threshold(&self, paths_capacity: usize) -> usize {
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

    fn count_attempt(&mut self) {
        if let Some(retry) = &mut self.retry {
            retry.paths_left = retry.paths_left.saturating_sub(1);
        }
    }

    /// The writer flushes metadata before data I/O, then appends Adds in a separate record.
    fn block_write_capacity<'a>(
        &'a self,
        max_log_bytes: u64,
        extra: impl Iterator<Item = &'a LogEntry>,
    ) -> usize {
        if !self.accepts_entries() {
            return 0;
        }
        if self.retry.is_none() {
            return usize::MAX;
        }
        let bytes = max_log_bytes.max(self.base_bytes);
        let limit = bytes.saturating_add(bytes.max(1 << 20));
        let mut remaining = limit.saturating_sub(self.appended_bytes);
        let mut record = 0;
        for entry in self.pending.iter().chain(extra) {
            let len = entry.encoded_len();
            if record == 0 || record + len > Self::MAX_RECORD_BODY_BYTES {
                remaining = remaining.saturating_sub(DiskLog::RECORD_HEADER_LEN as u64);
                record = 0;
            }
            remaining = remaining.saturating_sub(len as u64);
            record += len;
        }
        let body = remaining.saturating_sub(DiskLog::RECORD_HEADER_LEN as u64);
        let add = LogEntry::Add {
            version: 0,
            index: 0,
            chunk: 0,
        };
        usize::try_from(body / add.encoded_len() as u64).unwrap_or(usize::MAX)
    }

    fn accepts_new_paths(&self, paths_capacity: usize) -> bool {
        if self.retry.is_none() {
            return true;
        }
        let versions = self.registered_version_threshold(paths_capacity);
        let paths = self.logged_paths_limit(paths_capacity);
        self.registered_versions < versions.saturating_mul(2)
            && self.logged_paths.len() < paths.saturating_mul(2)
    }

    fn retry_due(&self) -> bool {
        self.state == AppendState::Active
            && self.compaction.is_none()
            && self
                .retry
                .as_ref()
                .is_some_and(|retry| self.appended_bytes >= retry.bytes || retry.paths_left == 0)
    }

    fn needs_compaction(&self, max_log_bytes: u64, paths_capacity: usize) -> bool {
        if self.retry.is_some() {
            return self.retry_due();
        }
        if self.state != AppendState::Active || self.compaction.is_some() {
            return false;
        }
        self.appended_bytes >= max_log_bytes.max(self.base_bytes)
            || self.registered_versions >= self.registered_version_threshold(paths_capacity)
            || self.logged_paths.len() > self.logged_paths_limit(paths_capacity)
    }

    fn clear_metadata(&mut self) {
        drop(std::mem::take(&mut self.pending));
        self.has_pending_frees = false;
        self.registered_versions = 0;
        drop(std::mem::take(&mut self.known_versions));
        self.base_paths = BasePaths::default();
        drop(std::mem::take(&mut self.logged_paths));
    }

    fn seal(&mut self) {
        self.state = AppendState::Sealed;
        drop(std::mem::take(&mut self.pending));
        self.has_pending_frees = false;
    }

    fn mark_failed(&mut self, cache_files: &[OpenFile]) {
        drop(self.invalidate(cache_files, AppendState::Failed));
    }

    fn invalidate(&mut self, cache_files: &[OpenFile], on_success: AppendState) -> io::Result<()> {
        // Another file can occupy the same path. The open descriptor still names the log.
        let truncated = self.file.set_size(0).inspect_err(|_| {
            CacheFileOwner::clear_leading_owners(cache_files);
        });
        self.state = if truncated.is_ok() {
            on_success
        } else {
            AppendState::Failed
        };
        self.clear_metadata();
        truncated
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
        if matches!(self.state, AppendState::Failed | AppendState::Invalidated) {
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
            let record = DiskLog::record_with_len(slice, body_bytes);
            if let Err(error) = self.file.append(&record) {
                self.mark_failed(cache_files);
                return Err(error);
            }
            self.appended_bytes = self.appended_bytes.saturating_add(record.len() as u64);
            start = end;
        }
        self.pending.clear();
        self.has_pending_frees = false;
        Ok(())
    }
}

#[cfg(test)]
#[cfg(all(unix, not(feature = "shuttle")))]
mod tests;
