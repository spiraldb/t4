use super::super::index::Location;
use super::super::persistence::LogBase;
use super::{ObjectCache, Tiers};
use crate::cache::BlockKey;
use crate::cache::policy::Tier;

impl Tiers {
    /// The base was checked as it was replayed: each chunk in it once, and in the tier.
    pub(super) fn restore(&self, base: &LogBase) {
        self.paths.resume_ids_at(base.next_id());
        self.paths.restore_versions(base.versions());
        for on_disk in base.versions() {
            let version = on_disk.version();
            for &(index, chunk) in on_disk.blocks() {
                let key = BlockKey::new(version.id(), index);
                self.disk().files.chunks().restore(chunk, key);
                let placed = self.blocks.insert_if_absent(key, Location::Disk(chunk));
                assert!(placed, "a base names a block once");
                self.placement.on_admit(Tier::Disk, chunk, key);
            }
        }
    }
}

impl ObjectCache {
    #[cfg(all(unix, test, feature = "object-store", not(feature = "shuttle")))]
    pub(in crate::cache) fn replay_log(
        log: &std::path::Path,
        first: &std::path::Path,
        chunks: u32,
    ) -> Option<LogBase> {
        let file_system = crate::io::file_system::FileSystem::default();
        let file = file_system.open_existing(first, false).unwrap();
        super::super::persistence::PersistenceLog::at(&file_system, log, &[file], chunks)
            .unwrap()?
            .replay()
    }

    #[cfg(all(unix, test, feature = "object-store", not(feature = "shuttle")))]
    pub(in crate::cache) fn flush_persistence_log(&self) {
        if let Some(log) = self.tiers.disk.as_ref().and_then(|disk| disk.files.log()) {
            log.changes().flush().unwrap();
        }
    }

    #[cfg(all(feature = "object-store", any(all(unix, test), feature = "__fuzz")))]
    pub(in crate::cache) fn abandon_persistence(&self) {
        if let Some(log) = self.tiers.disk.as_ref().and_then(|disk| disk.files.log()) {
            log.abandon();
        }
    }

    #[cfg(any(unix, feature = "object-store"))]
    pub(in crate::cache) fn known_size(&self, path: &[u8]) -> Option<u64> {
        self.tiers.paths.known_size(path)
    }

    /// Cleanly drains pending disk writes, closes the disk tier for new writes, and flushes
    /// remaining persistence log records. Idempotent with [`Drop`].
    pub(in crate::cache) async fn shutdown(&self) -> crate::Result<()> {
        let Some(writer) = &self.writer else {
            return Ok(());
        };
        let writer_res = writer.shutdown().await;
        let files = &self.tiers.disk().files;
        files.chunks().close();
        if let Err(err) = writer_res {
            if let Some(log) = files.log() {
                log.mark_failed();
            }
            return Err(err);
        }
        if let Some(log) = files.log() {
            log.finish_and_seal()?;
        }
        Ok(())
    }
}

/// Waits until the writer finishes what waits and releases its `Arc<Tiers>`, before the tier,
/// the log and the cache files' locks close, then appends its last adds.
impl Drop for ObjectCache {
    fn drop(&mut self) {
        let Some(writer) = &self.writer else {
            return;
        };
        let files = &self.tiers.disk().files;
        if files.is_io_worker_thread() {
            // A foreign disk-read waker dropped the final cache handle inline on `t4-io-worker`:
            // `t4-disk-writer` may be blocked waiting for this thread to finish a pending write
            // batch, so do not block here. Mark the log failed, close disk allocation, and signal
            // the writer to stop asynchronously; `t4-disk-writer` retains `Arc<Tiers>` ->
            // `CacheFiles` -> `IoWorker` -> `Arc<UnlockOnDrop>`, so `flock` releases only after
            // both threads exit cleanly.
            if let Some(log) = files.log() {
                log.mark_failed();
            }
            files.chunks().close();
            writer.stop_without_waiting();
            return;
        }
        let flush_log = writer.stop();
        files.chunks().close();
        if let Some(log) = files.log() {
            if flush_log {
                let _ = log.finish_and_seal();
            } else {
                log.mark_failed();
            }
        }
    }
}
