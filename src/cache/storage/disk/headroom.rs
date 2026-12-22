use std::io;

use crate::cache::BLOCK_SIZE_U64;
use crate::io::file_system::{FileIdentity, OpenFile};
use crate::io::sync::atomic::{AtomicU64, Ordering};

struct MonitoredDrive {
    drive: OpenFile,
    /// Last `fstatvfs` reading capped at `MAX_CACHED_FREE`, or `UNPROBED` before the first probe
    /// or after a probe failure.
    cached_free: AtomicU64,
    /// Bytes reserved by in-flight sparse disk writes not yet reflected in `fstatvfs`.
    reserved_bytes: AtomicU64,
    #[cfg(test)]
    probe_count: AtomicU64,
}

impl MonitoredDrive {
    const UNPROBED: u64 = u64::MAX;
    const MAX_CACHED_FREE: u64 = u64::MAX - 1;
    /// Margin above `keep_free` where admission checks reuse the cached `fstatvfs` reading without
    /// re-probing (one full 16-block write batch).
    const REFRESH_MARGIN: u64 = 16 * BLOCK_SIZE_U64;

    fn new(drive: OpenFile) -> Self {
        Self {
            drive,
            cached_free: AtomicU64::new(Self::UNPROBED),
            reserved_bytes: AtomicU64::new(0),
            #[cfg(test)]
            probe_count: AtomicU64::new(0),
        }
    }

    fn refresh(&self) -> Option<u64> {
        #[cfg(test)]
        self.probe_count.fetch_add(1, Ordering::Relaxed);
        match self.drive.free_bytes() {
            Ok(free) => {
                let capped = free.min(Self::MAX_CACHED_FREE);
                self.cached_free.store(capped, Ordering::Release);
                Some(capped)
            }
            Err(_) => {
                self.cached_free.store(Self::UNPROBED, Ordering::Release);
                None
            }
        }
    }

    fn has_free_space(&self, keep_free: u64) -> bool {
        let cached = self.cached_free.load(Ordering::Acquire);
        let reserved = self.reserved_bytes.load(Ordering::Acquire);
        let fast_threshold = keep_free.saturating_add(Self::REFRESH_MARGIN);
        if cached != Self::UNPROBED && cached.saturating_sub(reserved) >= fast_threshold {
            return true;
        }
        let Some(fresh) = self.refresh() else {
            return false;
        };
        fresh.saturating_sub(self.reserved_bytes.load(Ordering::Acquire)) >= keep_free
    }

    fn has_cached_free_space(&self, keep_free: u64) -> bool {
        let cached = self.cached_free.load(Ordering::Acquire);
        if cached == Self::UNPROBED {
            return false;
        }
        let reserved = self.reserved_bytes.load(Ordering::Acquire);
        cached.saturating_sub(reserved) >= keep_free
    }

    fn try_reserve(&self, bytes: u64, keep_free: u64) -> bool {
        let cached = self.cached_free.load(Ordering::Acquire);
        if cached == Self::UNPROBED {
            return false;
        }
        let mut reserved = self.reserved_bytes.load(Ordering::Acquire);
        loop {
            let Some(next) = (cached.saturating_sub(reserved) >= keep_free)
                .then(|| reserved.checked_add(bytes))
                .flatten()
            else {
                return false;
            };
            match self.reserved_bytes.compare_exchange_weak(
                reserved,
                next,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => return true,
                Err(actual) => reserved = actual,
            }
        }
    }

    fn release(&self, bytes: u64, consume_cached: bool) {
        if bytes == 0 {
            return;
        }
        // Decrement `cached_free` before releasing `reserved_bytes` so concurrent admission checks
        // never observe a transient upward spike in available headroom.
        if consume_cached {
            let mut cached = self.cached_free.load(Ordering::Acquire);
            while cached != Self::UNPROBED {
                match self.cached_free.compare_exchange_weak(
                    cached,
                    cached.saturating_sub(bytes),
                    Ordering::AcqRel,
                    Ordering::Acquire,
                ) {
                    Ok(_) => break,
                    Err(actual) => cached = actual,
                }
            }
        }
        let prev = self.reserved_bytes.fetch_sub(bytes, Ordering::AcqRel);
        debug_assert!(prev >= bytes, "released more headroom than reserved");
    }
}

/// Cache files are sized, never preallocated, so a block goes to disk only while every distinct
/// filesystem keeps room for it after subtracting outstanding sparse batch reservations.
///
/// Holding a cloned descriptor for every cache file also retains each file's open-file-description
/// `flock` until `DriveHeadroom` drops, even if the I/O worker exits early.
pub(super) struct DriveHeadroom {
    /// One entry per distinct underlying filesystem device (deduplicated via `FileIdentity::device`).
    drives: Vec<MonitoredDrive>,
    /// Maps cache file index (`FilePosition::file()`) to its index in `drives`.
    file_to_drive: Vec<usize>,
    /// Cloned descriptors for cache files deduplicated onto an existing `MonitoredDrive`.
    _locks: Vec<OpenFile>,
    keep_free: u64,
}

impl DriveHeadroom {
    /// Kismet's rule: 64 MiB free, and twice the block a write may take.
    const KEEP_FREE: u64 = (64 << 20) + 2 * BLOCK_SIZE_U64;

    pub(super) fn of(opened: &[OpenFile]) -> io::Result<Self> {
        let mut drives = Vec::new();
        let mut drive_devices = Vec::new();
        let mut file_to_drive = Vec::with_capacity(opened.len());
        let mut locks = Vec::new();

        for file in opened {
            let cloned = file.try_clone()?;
            let device = file.identity().ok().map(FileIdentity::device);
            let drive_idx = if let Some(dev) = device
                && let Some(existing) = drive_devices.iter().position(|&d| d == Some(dev))
            {
                locks.push(cloned);
                existing
            } else {
                let idx = drives.len();
                drives.push(MonitoredDrive::new(cloned));
                drive_devices.push(device);
                idx
            };
            file_to_drive.push(drive_idx);
        }

        Ok(Self {
            drives,
            file_to_drive,
            _locks: locks,
            keep_free: Self::KEEP_FREE,
        })
    }

    #[cfg(all(test, feature = "shuttle"))]
    pub(super) fn set_keep_free(&mut self, keep_free: u64) {
        self.keep_free = keep_free;
    }

    pub(super) fn has_free_space(&self) -> bool {
        self.drives
            .iter()
            .all(|drive| drive.has_free_space(self.keep_free))
    }

    pub(super) fn begin_batch(&self) -> HeadroomBatch<'_> {
        HeadroomBatch {
            headroom: self,
            refreshed: false,
            reserved_per_drive: vec![0; self.drives.len()],
            writes_submitted: false,
        }
    }

    fn refresh_all(&self) {
        for drive in &self.drives {
            let _ = drive.refresh();
        }
    }

    fn has_cached_free_space(&self) -> bool {
        self.drives
            .iter()
            .all(|drive| drive.has_cached_free_space(self.keep_free))
    }
}

/// RAII reservation guard for one disk-write batch: refreshes `fstatvfs` at most once per distinct
/// drive when the batch first checks space, reserves `BLOCK_SIZE_U64` per admitted chunk, and
/// releases every reservation on completion, abort, or unwind.
pub(super) struct HeadroomBatch<'a> {
    headroom: &'a DriveHeadroom,
    refreshed: bool,
    reserved_per_drive: Vec<u64>,
    writes_submitted: bool,
}

impl HeadroomBatch<'_> {
    fn ensure_refreshed(&mut self) {
        if !self.refreshed {
            self.headroom.refresh_all();
            self.refreshed = true;
        }
    }

    pub(super) fn has_free_space(&mut self) -> bool {
        self.ensure_refreshed();
        self.headroom.has_cached_free_space()
    }

    pub(super) fn try_reserve(&mut self, file_idx: u32) -> bool {
        self.ensure_refreshed();
        let Some(&drive_idx) = self.headroom.file_to_drive.get(file_idx as usize) else {
            return false;
        };
        if !self.headroom.drives[drive_idx].try_reserve(BLOCK_SIZE_U64, self.headroom.keep_free) {
            return false;
        }
        self.reserved_per_drive[drive_idx] += BLOCK_SIZE_U64;
        true
    }

    pub(super) fn mark_writes_submitted(&mut self) {
        self.writes_submitted = true;
    }
}

impl Drop for HeadroomBatch<'_> {
    fn drop(&mut self) {
        for (drive, &bytes) in self.headroom.drives.iter().zip(&self.reserved_per_drive) {
            drive.release(bytes, self.writes_submitted);
        }
    }
}

#[cfg(all(unix, test, not(feature = "shuttle")))]
mod tests {
    use super::*;
    use crate::io::file_system::FileSystem;

    #[test]
    fn retains_flocks_deduplicates_device_and_enforces_batch_reservations() {
        let dir = tempfile::tempdir().unwrap();
        let (path_a, path_b) = (dir.path().join("a"), dir.path().join("b"));
        let fs = FileSystem::default();
        let file_a = fs.open_cache_file(&path_a, false).unwrap();
        let file_b = fs.open_cache_file(&path_b, false).unwrap();
        file_a.try_lock().unwrap();
        file_b.try_lock().unwrap();

        let mut headroom = DriveHeadroom::of(&[file_a, file_b]).unwrap();
        assert_eq!(headroom.drives.len(), 1);
        assert_eq!(headroom.file_to_drive, [0, 0]);

        // Both open-file-description flocks remain held after the worker descriptors close.
        let (probe_a, probe_b) = (
            fs.open_existing(&path_a, true).unwrap(),
            fs.open_existing(&path_b, true).unwrap(),
        );
        assert!(matches!(probe_a.try_lock(), Err(crate::Error::Busy)));
        assert!(matches!(probe_b.try_lock(), Err(crate::Error::Busy)));

        // Tight 66 MiB drive: block 0 on file 0 reserves 1 MiB, block 1 on sibling file 1 declines.
        headroom.drives[0]
            .cached_free
            .store(DriveHeadroom::KEEP_FREE, Ordering::Release);
        let mut batch = HeadroomBatch {
            headroom: &headroom,
            refreshed: true,
            reserved_per_drive: vec![0],
            writes_submitted: false,
        };
        assert!(batch.has_free_space() && batch.try_reserve(0));
        assert!(!batch.has_free_space() && !batch.try_reserve(1));
        assert_eq!(
            headroom.drives[0].reserved_bytes.load(Ordering::Acquire),
            BLOCK_SIZE_U64
        );
        drop(batch);
        assert_eq!(headroom.drives[0].reserved_bytes.load(Ordering::Acquire), 0);
        assert_eq!(
            headroom.drives[0].cached_free.load(Ordering::Acquire),
            DriveHeadroom::KEEP_FREE
        );

        let mut submitted = HeadroomBatch {
            headroom: &headroom,
            refreshed: true,
            reserved_per_drive: vec![0],
            writes_submitted: false,
        };
        assert!(submitted.try_reserve(0));
        submitted.mark_writes_submitted();
        drop(submitted);
        assert_eq!(headroom.drives[0].reserved_bytes.load(Ordering::Acquire), 0);
        assert_eq!(
            headroom.drives[0].cached_free.load(Ordering::Acquire),
            DriveHeadroom::KEEP_FREE - BLOCK_SIZE_U64
        );

        // Ample free space: 16 admission checks + 16-block batch perform at most 1 fstatvfs probe.
        headroom.keep_free = 0;
        assert!(headroom.has_free_space());
        if headroom.drives[0].cached_free.load(Ordering::Acquire)
            >= MonitoredDrive::REFRESH_MARGIN + 16 * BLOCK_SIZE_U64
        {
            let before = headroom.drives[0].probe_count.load(Ordering::Relaxed);
            for _ in 0..16 {
                assert!(headroom.has_free_space());
            }
            let mut ample = headroom.begin_batch();
            for i in 0..16u32 {
                assert!(ample.has_free_space() && ample.try_reserve(i % 2));
                assert!(headroom.has_free_space());
            }
            assert_eq!(
                headroom.drives[0].probe_count.load(Ordering::Relaxed),
                before + 1
            );
            drop(ample);
            assert_eq!(headroom.drives[0].reserved_bytes.load(Ordering::Acquire), 0);
        }

        drop(headroom);
        probe_a.try_lock().expect("file a flock releases on drop");
        probe_b.try_lock().expect("file b flock releases on drop");
    }
}
