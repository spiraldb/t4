//! Passive gauges use standard atomics so updates add no Shuttle schedule points.

use super::BLOCK_SIZE_U64;

/// This value identifies the role of the cache in this process.
#[non_exhaustive]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CacheMode {
    /// This process owns a private cache.
    InProcess,
    /// This process owns the shared cache.
    SharedOwner,
    /// This process has a connection to the shared owner.
    SharedClient,
    /// This process has no current connection to the shared owner.
    SharedDisconnected,
}

/// This lock-free snapshot covers one cache and all its clones.
///
/// Each value can reflect a different instant. The snapshot scans the memory pool
/// for caller pins. Its cost grows with the number of memory chunks.
///
/// A shared client reports its own network activity, even after a disconnect.
/// Its tier and path counts stay at zero until it becomes the owner.
/// The snapshot never queries another process.
#[non_exhaustive]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CacheStats {
    mode: CacheMode,
    local: LocalStats,
    network: NetworkStats,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(super) struct LocalStats {
    pub(super) memory_chunks: u32,
    pub(super) memory_free: u32,
    pub(super) pinned_chunks: u32,
    pub(super) disk_chunks: u32,
    pub(super) disk_free: u32,
    pub(super) disk_failed: bool,
    pub(super) persistence_failed: bool,
    pub(super) tracked_paths: usize,
    pub(super) evicted_blocks: u64,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(super) struct NetworkStats {
    pub(super) remote_gets: u64,
    pub(super) remote_bytes_read: u64,
}

impl CacheStats {
    pub(super) fn new(mode: CacheMode, local: LocalStats, network: NetworkStats) -> Self {
        Self {
            mode,
            local,
            network,
        }
    }

    /// This method returns the local role at the time of the snapshot.
    pub fn mode(&self) -> CacheMode {
        self.mode
    }

    /// This method returns false if a fatal error closed the local disk tier.
    /// The result is true after a clean shutdown or if the cache has no disk tier.
    pub fn disk_healthy(&self) -> bool {
        !self.local.disk_failed
    }

    /// This method returns false if the local persistence log failed or the cache abandoned it.
    /// A cache without a log reports true.
    pub fn persistence_healthy(&self) -> bool {
        !self.local.persistence_failed
    }

    /// This method returns the total capacity of local memory chunks in bytes.
    pub fn memory_capacity_bytes(&self) -> u64 {
        u64::from(self.local.memory_chunks) * BLOCK_SIZE_U64
    }

    /// This method returns the size of allocated memory chunks, in bytes. Partial blocks occupy whole chunks.
    pub fn memory_used_bytes(&self) -> u64 {
        u64::from(self.local.memory_chunks - self.local.memory_free) * BLOCK_SIZE_U64
    }

    /// This method returns the size in bytes of distinct memory chunks that caller slices pin.
    pub fn memory_pinned_bytes(&self) -> u64 {
        u64::from(self.local.pinned_chunks) * BLOCK_SIZE_U64
    }

    /// This method returns the total capacity of local disk chunks in bytes.
    pub fn disk_capacity_bytes(&self) -> u64 {
        u64::from(self.local.disk_chunks) * BLOCK_SIZE_U64
    }

    /// This method returns the size of allocated disk chunks, in bytes. Partial blocks occupy whole chunks.
    pub fn disk_used_bytes(&self) -> u64 {
        u64::from(self.local.disk_chunks - self.local.disk_free) * BLOCK_SIZE_U64
    }

    /// This method returns the number of live entries in the local path index.
    pub fn tracked_paths(&self) -> usize {
        self.local.tracked_paths
    }

    /// This method returns the total number of range GETs that the local scheduler started.
    /// The count includes bypass reads and late racers.
    /// It excludes requests that the object store adapter forwards directly.
    pub fn remote_gets(&self) -> u64 {
        self.network.remote_gets
    }

    /// This method returns the cumulative payload bytes from [`Self::remote_gets`].
    /// The count includes all bytes that the cache received before each request ended.
    pub fn remote_bytes_read(&self) -> u64 {
        self.network.remote_bytes_read
    }

    /// This method returns the cumulative count of chunks that capacity pressure displaced from either tier.
    /// This includes memory demotions to disk and excludes explicit path retirement.
    pub fn evicted_blocks(&self) -> u64 {
        self.local.evicted_blocks
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn equality_and_debug_use_only_public_gauges() {
        #[cfg(target_pointer_width = "64")]
        assert_eq!(size_of::<CacheStats>(), 64);

        let stats = CacheStats::new(
            CacheMode::SharedOwner,
            LocalStats {
                memory_chunks: 1,
                disk_chunks: 1,
                ..LocalStats::default()
            },
            NetworkStats::default(),
        );
        // Each change affects one getter. Extra free chunks keep usage constant.
        let changes: [fn(&mut CacheStats); 12] = [
            |s| s.mode = CacheMode::InProcess,
            |s| s.local.disk_failed = true,
            |s| s.local.persistence_failed = true,
            |s| {
                s.local.memory_chunks += 1;
                s.local.memory_free += 1;
            },
            |s| s.local.memory_free += 1,
            |s| s.local.pinned_chunks += 1,
            |s| {
                s.local.disk_chunks += 1;
                s.local.disk_free += 1;
            },
            |s| s.local.disk_free += 1,
            |s| s.local.tracked_paths += 1,
            |s| s.network.remote_gets += 1,
            |s| s.network.remote_bytes_read += 1,
            |s| s.local.evicted_blocks += 1,
        ];
        for change in changes {
            let mut changed = stats;
            change(&mut changed);
            assert_ne!(stats, changed);
            assert_ne!(format!("{stats:?}"), format!("{changed:?}"));
        }
    }
}
