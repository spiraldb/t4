use std::io;
use std::sync::PoisonError;

use crate::cache::BLOCK_SIZE_U64;
use crate::io::file_system::{FileIdentity, OpenFile};
#[cfg(all(unix, test))]
use crate::io::sync::Arc;
use crate::io::sync::Mutex;
use crate::io::sync::atomic::{AtomicU64, Ordering};

#[cfg(all(unix, test))]
type FreeSpaceProbeHook = Arc<dyn Fn() -> io::Result<u64> + Send + Sync>;

struct SampleState {
    /// Last `fstatvfs` reading capped at `MAX_CACHED_FREE`, or `UNPROBED` before the first probe
    /// or after a probe failure.
    cached_free: u64,
    /// Bytes reserved by the active `HeadroomBatch` not yet reflected in `fstatvfs`.
    reserved_bytes: u64,
    /// Monotonic writer epoch incremented on batch sample and write-consuming release so a reader
    /// probe updates `cached_free` only when zero writer activity overlapped it (`MC-23`).
    generation: u64,
}

struct MonitoredDrive {
    drive: OpenFile,
    state: Mutex<SampleState>,
    /// Single atomic advisory free-byte snapshot (`cached_free - reserved_bytes`, or `UNPROBED`)
    /// published atomically under `state` so lock-free reader checks never observe a torn
    /// `(cached_free, reserved_bytes)` pair or transient upward spike (`MC-24`).
    advisory_available: AtomicU64,
    #[cfg(all(unix, test))]
    probe_count: AtomicU64,
    #[cfg(all(unix, test))]
    probe_hook: Mutex<Option<FreeSpaceProbeHook>>,
}

impl MonitoredDrive {
    const UNPROBED: u64 = u64::MAX;
    const MAX_CACHED_FREE: u64 = u64::MAX - 1;
    /// Margin above `keep_free` where reader admission checks reuse `advisory_available` without
    /// re-probing `fstatvfs` (one full 16-block write batch).
    const REFRESH_MARGIN: u64 = 16 * BLOCK_SIZE_U64;

    fn new(drive: OpenFile) -> Self {
        Self {
            drive,
            state: Mutex::new(SampleState {
                cached_free: Self::UNPROBED,
                reserved_bytes: 0,
                generation: 0,
            }),
            advisory_available: AtomicU64::new(Self::UNPROBED),
            #[cfg(all(unix, test))]
            probe_count: AtomicU64::new(0),
            #[cfg(all(unix, test))]
            probe_hook: Mutex::new(None),
        }
    }

    fn lock_state(&self) -> crate::io::sync::MutexGuard<'_, SampleState> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn publish_advisory(&self, state: &SampleState) {
        let available = if state.cached_free == Self::UNPROBED {
            Self::UNPROBED
        } else {
            state.cached_free.saturating_sub(state.reserved_bytes)
        };
        self.advisory_available.store(available, Ordering::Release);
    }

    fn probe_free_bytes(&self) -> Option<u64> {
        #[cfg(all(unix, test))]
        self.probe_count.fetch_add(1, Ordering::Relaxed);
        #[cfg(all(unix, test))]
        let raw = {
            let hook = self
                .probe_hook
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .clone();
            match hook {
                Some(hook) => hook(),
                None => self.drive.free_bytes(),
            }
        };
        #[cfg(not(all(unix, test)))]
        let raw = self.drive.free_bytes();

        raw.ok().map(|free| free.min(Self::MAX_CACHED_FREE))
    }

    fn has_free_space(&self, keep_free: u64) -> bool {
        let available = self.advisory_available.load(Ordering::Acquire);
        let fast_threshold = keep_free.saturating_add(Self::REFRESH_MARGIN);
        if available != Self::UNPROBED && available >= fast_threshold {
            return true;
        }
        let gen_before = self.lock_state().generation;
        let probed = self.probe_free_bytes();
        let mut state = self.lock_state();
        if state.generation == gen_before && state.reserved_bytes == 0 {
            state.cached_free = probed.unwrap_or(Self::UNPROBED);
            self.publish_advisory(&state);
        }
        let effective_free = match (state.cached_free, probed) {
            (Self::UNPROBED, p) => p.unwrap_or(Self::UNPROBED),
            (cached, Some(p)) if state.generation != gen_before || state.reserved_bytes != 0 => {
                cached.min(p)
            }
            (cached, _) => cached,
        };
        effective_free != Self::UNPROBED
            && effective_free.saturating_sub(state.reserved_bytes) >= keep_free
    }

    /// Samples `fstatvfs` once for the single writer's new `HeadroomBatch`.
    fn sample_for_batch(&self) -> Option<u64> {
        let probed = self.probe_free_bytes();
        let mut state = self.lock_state();
        state.generation = state.generation.wrapping_add(1);
        state.cached_free = probed.unwrap_or(Self::UNPROBED);
        self.publish_advisory(&state);
        probed.map(|free| free.saturating_sub(state.reserved_bytes))
    }

    fn record_reserve(&self, bytes: u64) {
        let mut state = self.lock_state();
        state.reserved_bytes = state
            .reserved_bytes
            .checked_add(bytes)
            .expect("batch headroom reservation overflow");
        self.publish_advisory(&state);
    }

    fn release(&self, bytes: u64, consume_cached: bool) {
        if bytes == 0 {
            return;
        }
        let mut state = self.lock_state();
        if consume_cached {
            state.generation = state.generation.wrapping_add(1);
            if state.cached_free != Self::UNPROBED {
                state.cached_free = state.cached_free.saturating_sub(bytes);
            }
        }
        debug_assert!(
            state.reserved_bytes >= bytes,
            "released more headroom than reserved"
        );
        state.reserved_bytes = state.reserved_bytes.saturating_sub(bytes);
        self.publish_advisory(&state);
    }

    #[cfg(all(unix, test))]
    fn set_probe_hook(&self, hook: Option<FreeSpaceProbeHook>) {
        *self
            .probe_hook
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = hook;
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
            remaining_per_drive: None,
            reserved_per_drive: vec![0; self.drives.len()],
            writes_submitted: false,
        }
    }
}

/// RAII reservation guard for the single `DiskWriter`'s active write batch: samples `fstatvfs` at
/// most once per distinct drive into batch-local `remaining_per_drive`, reserves `BLOCK_SIZE_U64`
/// per admitted chunk without re-reading shared atomics mid-batch, and releases every reservation
/// on completion, abort, or unwind.
pub(super) struct HeadroomBatch<'a> {
    headroom: &'a DriveHeadroom,
    remaining_per_drive: Option<Vec<Option<u64>>>,
    reserved_per_drive: Vec<u64>,
    writes_submitted: bool,
}

impl HeadroomBatch<'_> {
    fn ensure_sampled(&mut self) -> &mut [Option<u64>] {
        let headroom = self.headroom;
        self.remaining_per_drive.get_or_insert_with(|| {
            headroom
                .drives
                .iter()
                .map(MonitoredDrive::sample_for_batch)
                .collect()
        })
    }

    pub(super) fn has_free_space(&mut self) -> bool {
        let keep_free = self.headroom.keep_free;
        self.ensure_sampled()
            .iter()
            .all(|&free| free.is_some_and(|bytes| bytes >= keep_free))
    }

    pub(super) fn try_reserve(&mut self, file_idx: u32) -> bool {
        let Some(&drive_idx) = self.headroom.file_to_drive.get(file_idx as usize) else {
            return false;
        };
        let keep_free = self.headroom.keep_free;
        let Some(remaining) = self.ensure_sampled()[drive_idx].as_mut() else {
            return false;
        };
        if *remaining < keep_free {
            return false;
        }
        *remaining = remaining.saturating_sub(BLOCK_SIZE_U64);
        self.headroom.drives[drive_idx].record_reserve(BLOCK_SIZE_U64);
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

#[cfg(all(unix, test))]
mod tests {
    use std::path::Path;

    use super::*;
    use crate::io::file_system::FileSystem;
    use crate::io::sync::{mpsc, thread};

    #[cfg(not(feature = "shuttle"))]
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
        let simulated_disk = Arc::new(AtomicU64::new(DriveHeadroom::KEEP_FREE));
        let disk_for_hook = Arc::clone(&simulated_disk);
        headroom.drives[0].set_probe_hook(Some(Arc::new(move || {
            Ok(disk_for_hook.load(Ordering::Acquire))
        })));

        let mut batch = headroom.begin_batch();
        assert!(batch.has_free_space() && batch.try_reserve(0));
        assert!(!batch.has_free_space() && !batch.try_reserve(1));
        assert_eq!(
            headroom.drives[0].state.lock().unwrap().reserved_bytes,
            BLOCK_SIZE_U64
        );
        drop(batch);
        assert_eq!(headroom.drives[0].state.lock().unwrap().reserved_bytes, 0);
        assert_eq!(
            headroom.drives[0]
                .advisory_available
                .load(Ordering::Acquire),
            DriveHeadroom::KEEP_FREE
        );

        let mut submitted = headroom.begin_batch();
        assert!(submitted.try_reserve(0));
        submitted.mark_writes_submitted();
        drop(submitted);
        assert_eq!(headroom.drives[0].state.lock().unwrap().reserved_bytes, 0);
        assert_eq!(
            headroom.drives[0]
                .advisory_available
                .load(Ordering::Acquire),
            DriveHeadroom::KEEP_FREE - BLOCK_SIZE_U64
        );

        // Ample free space: 16 admission checks + 16-block batch perform at most 1 fstatvfs probe.
        headroom.drives[0].set_probe_hook(None);
        headroom.keep_free = 0;
        assert!(headroom.has_free_space());
        if headroom.drives[0]
            .advisory_available
            .load(Ordering::Acquire)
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
            assert_eq!(headroom.drives[0].state.lock().unwrap().reserved_bytes, 0);
        }

        drop(headroom);
        probe_a.try_lock().expect("file a flock releases on drop");
        probe_b.try_lock().expect("file b flock releases on drop");
    }

    #[test]
    fn stale_reader_probe_never_clobbers_writer_batch_or_spikes_advisory_headroom() {
        crate::io::test_schedule::TestSchedule::check(|| {
            let fs = FileSystem::default();
            #[cfg(not(feature = "shuttle"))]
            let dir = tempfile::tempdir().unwrap();
            #[cfg(not(feature = "shuttle"))]
            let path_buf = dir.path().join("mc23.cache");
            #[cfg(not(feature = "shuttle"))]
            let path: &Path = &path_buf;
            #[cfg(feature = "shuttle")]
            let path = Path::new("mc23.cache");

            let file = fs.open_cache_file(path, false).unwrap();
            let headroom = Arc::new(DriveHeadroom::of(&[file]).unwrap());

            // Start at 68 MiB (`KEEP_FREE + 2 MiB`): exactly 3 blocks can be admitted before
            // hitting 65 MiB (< KEEP_FREE = 66 MiB), or 2 blocks down to 66 MiB followed by 1 more.
            // Specifically reproduce MC-23: start at `KEEP_FREE + BLOCK_SIZE_U64` (67 MiB -> 2
            // blocks allowed, leaving 65 MiB < 66 MiB).
            let initial_free = DriveHeadroom::KEEP_FREE + BLOCK_SIZE_U64;
            let physical_free = Arc::new(AtomicU64::new(initial_free));
            let (sampled_tx, sampled_rx) = mpsc::channel();
            let (resume_tx, resume_rx) = mpsc::channel();
            let pause_reader_once = Arc::new(Mutex::new(Some((sampled_tx, resume_rx))));

            let phys_for_hook = Arc::clone(&physical_free);
            let pause_for_hook = Arc::clone(&pause_reader_once);
            let writer_thread_id = thread::current().id();
            headroom.drives[0].set_probe_hook(Some(Arc::new(move || {
                let free = phys_for_hook.load(Ordering::Acquire);
                if thread::current().id() != writer_thread_id
                    && let Some((sampled_tx, resume_rx)) = pause_for_hook.lock().unwrap().take()
                {
                    sampled_tx.send(free).unwrap();
                    resume_rx.recv().unwrap();
                }
                Ok(free)
            })));

            let reader_headroom = Arc::clone(&headroom);
            let reader = thread::spawn(move || reader_headroom.has_free_space());

            // 1. Reader samples `67 MiB` and pauses before storing.
            assert_eq!(sampled_rx.recv().unwrap(), initial_free);

            // 2. Writer Batch 1 admits 2 blocks (67 MiB -> 66 MiB -> 65 MiB), writes 2 MiB to disk,
            //    and releases reservations (`consume_cached = true`), leaving 65 MiB (< 66 MiB).
            {
                let mut batch1 = headroom.begin_batch();
                assert!(batch1.try_reserve(0));
                assert!(batch1.try_reserve(0));
                assert!(!batch1.try_reserve(0));
                physical_free.fetch_sub(2 * BLOCK_SIZE_U64, Ordering::AcqRel);
                batch1.mark_writes_submitted();
            }
            let post_batch1 = initial_free - 2 * BLOCK_SIZE_U64;
            assert_eq!(
                headroom.drives[0]
                    .advisory_available
                    .load(Ordering::Acquire),
                post_batch1,
                "MC-24: release must publish post-write available bytes without upward spike"
            );

            // 3. Writer begins Batch 2 (samples 65 MiB < 66 MiB), then stalled reader wakes up and
            //    attempts to store its stale 67 MiB sample.
            let mut batch2 = headroom.begin_batch();
            assert!(!batch2.has_free_space());
            resume_tx.send(()).unwrap();
            assert!(
                !reader.join().unwrap(),
                "reader with stale pre-write sample must observe post-write 65 MiB < KEEP_FREE"
            );

            // 4. Stale reader sample was discarded: neither `advisory_available` nor `batch2`
            //    nor a subsequent `batch3` may admit another block below `KEEP_FREE`.
            assert_eq!(
                headroom.drives[0]
                    .advisory_available
                    .load(Ordering::Acquire),
                post_batch1
            );
            assert!(!batch2.try_reserve(0));
            drop(batch2);

            let mut batch3 = headroom.begin_batch();
            assert!(!batch3.has_free_space());
            assert!(!batch3.try_reserve(0));
        });
    }
}
