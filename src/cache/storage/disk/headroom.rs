use std::io;
use std::sync::PoisonError;
use std::sync::atomic::AtomicU64 as MaskWord;
use std::sync::atomic::Ordering as MaskOrdering;

use super::disk_chunks::DiskChunkWriter;
use super::disk_chunks::DiskChunks;
use super::disk_chunks::DiskStriping;
use crate::cache::BLOCK_SIZE_U64;
use crate::cache::ChunkId;
use crate::io::file_system::OpenFile;
#[cfg(all(unix, test))]
use crate::io::sync::Arc;
use crate::io::sync::Mutex;
use crate::io::sync::MutexGuard;
use crate::io::sync::atomic::AtomicU32;
use crate::io::sync::atomic::AtomicU64;
use crate::io::sync::atomic::AtomicUsize;
use crate::io::sync::atomic::Ordering;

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
    /// Counts all slots on this device that still need space for a full write.
    not_full: AtomicU32,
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
            not_full: AtomicU32::new(0),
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

    fn lock_state(&self) -> MutexGuard<'_, SampleState> {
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

    fn add_file(&self, slots: u32) {
        self.not_full.fetch_add(slots, Ordering::Relaxed);
    }

    fn record_full_extent(&self) {
        self.not_full.fetch_sub(1, Ordering::Release);
    }

    /// When every slot holds a full in-place extent, all writes fit without new space.
    /// The device stays eligible even if pins prevent reuse of every slot.
    fn sample_for_batch(&self) -> Option<u64> {
        if self.not_full.load(Ordering::Acquire) == 0 {
            return Some(u64::MAX);
        }
        let probed = self.probe_free_bytes();
        let mut state = self.lock_state();
        state.generation = state.generation.wrapping_add(1);
        state.cached_free = probed.unwrap_or(Self::UNPROBED);
        self.publish_advisory(&state);
        probed.map(|free| free.saturating_sub(state.reserved_bytes))
    }

    #[expect(
        clippy::expect_used,
        reason = "An overflow violates the batch reservation limit."
    )]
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

struct FileExtents {
    drive: usize,
    /// Only in-place files track the largest page-aligned prefix written to each chunk.
    lengths: Option<Box<[AtomicU32]>>,
}

pub(super) struct DriveHeadroom {
    drives: Vec<MonitoredDrive>,
    files: Vec<FileExtents>,
    striping: DiskStriping,
    keep_free: u64,
    /// Advisory only. The writer checks the exact chunk and length before each write.
    max_overwrite: AtomicU32,
    extent_words: AtomicUsize,
    full_extents: Box<[MaskWord]>,
    partial_extents: Box<[MaskWord]>,
}

impl DriveHeadroom {
    /// Kismet's rule: 64 MiB free, and twice the block a write may take.
    const KEEP_FREE: u64 = (64 << 20) + 2 * BLOCK_SIZE_U64;

    pub(super) fn drive_count(&self) -> usize {
        self.drives.len()
    }

    pub(super) fn of(
        opened: &[OpenFile],
        chunks_per_file: u32,
        striping: DiskStriping,
    ) -> io::Result<Self> {
        let mut drives = Vec::new();
        let mut drive_devices = Vec::new();
        let mut files = Vec::with_capacity(opened.len());
        for file in opened {
            let device = file.identity()?.device();
            let drive_idx = if let Some(existing) = drive_devices.iter().position(|&d| d == device)
            {
                existing
            } else {
                let idx = drives.len();
                drives.push(MonitoredDrive::new(file.try_clone()?));
                drive_devices.push(device);
                idx
            };
            drives[drive_idx].add_file(chunks_per_file);
            files.push(FileExtents {
                drive: drive_idx,
                lengths: (!file.overwrites_allocate_blocks())
                    .then(|| (0..chunks_per_file).map(|_| AtomicU32::new(0)).collect()),
            });
        }
        let words = (striping.chunk_count() as usize).div_ceil(u64::BITS as usize);
        let mask = || (0..words).map(|_| MaskWord::new(0)).collect();

        Ok(Self {
            drives,
            files,
            striping,
            keep_free: Self::KEEP_FREE,
            max_overwrite: AtomicU32::new(0),
            extent_words: AtomicUsize::new(0),
            full_extents: mask(),
            partial_extents: mask(),
        })
    }

    #[cfg(all(test, feature = "shuttle"))]
    pub(super) fn set_keep_free(&mut self, keep_free: u64) {
        self.keep_free = keep_free;
    }

    fn extent(&self, chunk: ChunkId) -> (usize, Option<&AtomicU32>) {
        let (file_idx, slot_idx) = self.striping.file_and_slot(chunk);
        let file = &self.files[file_idx];
        let extent = file.lengths.as_ref().map(|lengths| &lengths[slot_idx]);
        (file.drive, extent)
    }

    fn has_extent(&self, chunk: ChunkId, len: u32) -> bool {
        let (_, extent) = self.extent(chunk);
        extent.is_some_and(|bytes| bytes.load(Ordering::Relaxed) >= len)
    }

    #[expect(
        clippy::cast_possible_truncation,
        reason = "The fixed page and block sizes fit the destination type."
    )]
    pub(super) fn record_write(&self, chunk: ChunkId, len: u32) {
        let (drive, Some(extent)) = self.extent(chunk) else {
            return;
        };
        if extent.load(Ordering::Relaxed) >= len {
            return;
        }
        let prev = extent.fetch_max(len, Ordering::Relaxed);
        if len <= prev {
            return;
        }
        let index = chunk.index() as usize;
        let word = index / u64::BITS as usize;
        let bit = 1u64 << (index % u64::BITS as usize);
        if len >= BLOCK_SIZE_U64 as u32 {
            if prev > 0 {
                self.partial_extents[word].fetch_and(!bit, MaskOrdering::Relaxed);
            }
            self.full_extents[word].fetch_or(bit, MaskOrdering::Release);
            if prev < BLOCK_SIZE_U64 as u32 {
                self.drives[drive].record_full_extent();
            }
        } else if prev == 0 {
            self.partial_extents[word].fetch_or(bit, MaskOrdering::Release);
        }
        self.extent_words.fetch_max(word + 1, Ordering::Release);
        self.max_overwrite.fetch_max(len, Ordering::Release);
    }

    pub(super) fn can_take(&self, len: u32) -> bool {
        self.max_overwrite.load(Ordering::Acquire) >= len
            || self
                .drives
                .iter()
                .any(|drive| drive.has_free_space(self.keep_free))
    }

    pub(super) fn begin_batch(&self) -> HeadroomBatch<'_> {
        HeadroomBatch {
            headroom: self,
            budgets: Vec::new(),
            stripe: Vec::new(),
            miss_state: None,
            writes_submitted: false,
        }
    }
}

struct DriveBudget {
    remaining: Option<u64>,
    reserved: u64,
}

/// The writer samples each drive once, before the first allocation decision.
pub(super) struct HeadroomBatch<'a> {
    headroom: &'a DriveHeadroom,
    budgets: Vec<DriveBudget>,
    /// Repeated eligibility bits for stripes with both restricted and unrestricted drives.
    stripe: Vec<u64>,
    /// `(free_count_at_miss, min_failed_len)`: no chunk can become free without raising `free_count`.
    miss_state: Option<(u32, u32)>,
    writes_submitted: bool,
}

impl<'a> HeadroomBatch<'a> {
    fn sample(&mut self) {
        if self.budgets.is_empty() {
            self.budgets = self
                .headroom
                .drives
                .iter()
                .map(|drive| DriveBudget {
                    remaining: drive.sample_for_batch(),
                    reserved: 0,
                })
                .collect();
        }
    }

    fn eligible(&self, drive: usize) -> bool {
        self.budgets[drive]
            .remaining
            .is_some_and(|free| free >= self.headroom.keep_free)
    }

    /// A device with only full in-place extents qualifies without a free-space probe.
    fn can_allocate(&mut self) -> bool {
        self.sample();
        (0..self.budgets.len()).any(|drive| self.eligible(drive))
    }

    fn stripe_mask(&mut self) {
        if !self.stripe.is_empty() {
            return;
        }
        // Chunk c uses file c % files.len(). After 64 stripes the word pattern repeats.
        let files = &self.headroom.files;
        let words = files.len().min(self.headroom.full_extents.len());
        self.stripe.resize(words, 0);
        for bit in 0..words * u64::BITS as usize {
            if self.eligible(files[bit % files.len()].drive) {
                self.stripe[bit / 64] |= 1 << (bit % 64);
            }
        }
    }

    fn max_overwrite(&self) -> u32 {
        self.headroom.max_overwrite.load(Ordering::Acquire)
    }

    pub(super) fn can_place(&mut self, len: u32) -> bool {
        self.can_allocate() || self.max_overwrite() >= len
    }

    pub(super) fn can_write(&mut self, chunk: ChunkId, len: u32) -> bool {
        self.sample();
        self.eligible(self.headroom.extent(chunk).0) || self.headroom.has_extent(chunk, len)
    }

    #[expect(
        clippy::cast_possible_truncation,
        reason = "The fixed page and block sizes fit the destination type."
    )]
    pub(super) fn allocate_free(
        &mut self,
        chunks: &'a DiskChunks,
        len: u32,
    ) -> Option<DiskChunkWriter<'a>> {
        self.sample();
        if (0..self.budgets.len()).all(|drive| self.eligible(drive)) {
            return chunks.allocate();
        }
        let headroom = self.headroom;
        let words = headroom.extent_words.load(Ordering::Acquire);
        let preferred_words = if self.can_allocate() {
            self.stripe_mask();
            headroom.full_extents.len()
        } else if self.max_overwrite() >= len {
            words
        } else {
            return None;
        };
        let skip = self
            .miss_state
            .and_then(|(free_at_miss, min_len)| (len >= min_len).then_some(free_at_miss));
        let preferred = |word: usize| {
            let healthy = if self.stripe.is_empty() {
                0
            } else {
                self.stripe[word % self.stripe.len()]
            };
            healthy | headroom.full_extents[word].load(MaskOrdering::Relaxed)
        };
        let partial_words = if len < BLOCK_SIZE_U64 as u32 {
            words
        } else {
            0
        };
        let partial = |word: usize| headroom.partial_extents[word].load(MaskOrdering::Relaxed);
        let free_count = match chunks.allocate_masked(
            skip,
            (preferred_words, preferred),
            (partial_words, partial),
            |chunk| headroom.has_extent(chunk, len),
        ) {
            Ok(writer) => {
                if let Some((free, _)) = &mut self.miss_state {
                    *free = free.saturating_sub(1);
                }
                return Some(writer);
            }
            Err(free_count) => free_count,
        };
        self.miss_state = Some(match self.miss_state {
            Some((prev_free, prev_len)) if prev_free == free_count => {
                (free_count, prev_len.min(len))
            }
            _ => (free_count, len),
        });
        None
    }

    pub(super) fn reserve_selected_chunk(&mut self, chunk: ChunkId, len: u32) {
        let (drive, extent) = self.headroom.extent(chunk);
        if extent.is_some_and(|bytes| bytes.load(Ordering::Relaxed) >= len) {
            return;
        }
        self.sample();
        assert!(self.eligible(drive));
        let budget = &mut self.budgets[drive];
        budget.remaining = budget
            .remaining
            .map(|free| free.saturating_sub(BLOCK_SIZE_U64));
        budget.reserved += BLOCK_SIZE_U64;
        self.headroom.drives[drive].record_reserve(BLOCK_SIZE_U64);
        if !self.eligible(drive) {
            self.stripe.clear();
            self.miss_state = None;
        }
    }

    pub(super) fn mark_writes_submitted(&mut self) {
        self.writes_submitted = true;
    }
}

impl Drop for HeadroomBatch<'_> {
    fn drop(&mut self) {
        for (drive, budget) in self.headroom.drives.iter().zip(&self.budgets) {
            drive.release(budget.reserved, self.writes_submitted);
        }
    }
}

#[cfg(test)]
#[cfg(unix)]
#[expect(
    clippy::cast_possible_truncation,
    reason = "The test fixtures use bounded ranges and low bytes for data patterns."
)]
mod tests {
    use std::path::Path;

    use super::*;
    use crate::io::file_system::FileSystem;
    use crate::io::sync::mpsc;
    use crate::io::sync::thread;
    use crate::io::test_schedule::TestSchedule;

    #[cfg(not(feature = "shuttle"))]
    #[test]
    fn deduplicates_device_and_enforces_batch_reservations() {
        let dir = tempfile::tempdir().unwrap();
        let (path_a, path_b) = (dir.path().join("a"), dir.path().join("b"));
        let fs = FileSystem::default();
        let file_a = fs.open_cache_file(&path_a, false).unwrap();
        let file_b = fs.open_cache_file(&path_b, false).unwrap();

        let striping = DiskStriping::new(std::num::NonZeroU32::new(2).unwrap(), 8).unwrap();
        let mut headroom = DriveHeadroom::of(&[file_a, file_b], 8, striping).unwrap();
        assert_eq!(headroom.drives.len(), 1);
        assert!(headroom.files.iter().all(|file| file.drive == 0));

        // Tight 66 MiB drive: block 0 on file 0 reserves 1 MiB, block 1 on sibling file 1 declines.
        let simulated_disk = Arc::new(AtomicU64::new(DriveHeadroom::KEEP_FREE));
        let disk_for_hook = Arc::clone(&simulated_disk);
        headroom.drives[0].set_probe_hook(Some(Arc::new(move || {
            Ok(disk_for_hook.load(Ordering::Acquire))
        })));

        let mut batch = headroom.begin_batch();
        let len = BLOCK_SIZE_U64 as u32;
        assert!(batch.can_write(ChunkId::new(0), len));
        batch.reserve_selected_chunk(ChunkId::new(0), len);
        assert!(!batch.can_write(ChunkId::new(1), len));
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
        submitted.reserve_selected_chunk(ChunkId::new(0), len);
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
        assert!(headroom.can_take(len));
        if headroom.drives[0]
            .advisory_available
            .load(Ordering::Acquire)
            >= MonitoredDrive::REFRESH_MARGIN + 16 * BLOCK_SIZE_U64
        {
            let before = headroom.drives[0].probe_count.load(Ordering::Relaxed);
            for _ in 0..16 {
                assert!(headroom.can_take(len));
            }
            let mut ample = headroom.begin_batch();
            for i in 0..16u32 {
                ample.reserve_selected_chunk(ChunkId::new(i % 2), len);
                assert!(headroom.can_take(len));
            }
            assert_eq!(
                headroom.drives[0].probe_count.load(Ordering::Relaxed),
                before + 1
            );
            drop(ample);
            assert_eq!(headroom.drives[0].state.lock().unwrap().reserved_bytes, 0);
        }
    }

    #[cfg(not(feature = "shuttle"))]
    #[test]
    fn only_materialized_pages_on_in_place_files_skip_the_reserve() {
        let dir = tempfile::tempdir().unwrap();
        let file = FileSystem::default()
            .open_cache_file(&dir.path().join("cache"), false)
            .unwrap();
        let striping = DiskStriping::new(std::num::NonZeroU32::MIN, 2).unwrap();
        let mut headroom = DriveHeadroom::of(&[file], 2, striping).unwrap();
        headroom.drives[0].set_probe_hook(Some(Arc::new(|| Ok(0))));
        let chunk = ChunkId::new(0);
        let page = crate::PAGE_SIZE as u32;
        headroom.files[0].lengths = None;
        headroom.record_write(chunk, page);
        assert!(!headroom.begin_batch().can_write(chunk, page));
        headroom.files[0].lengths = Some((0..2).map(|_| AtomicU32::new(0)).collect());
        headroom.record_write(chunk, 2 * page);
        headroom.record_write(chunk, page);
        assert!(headroom.can_take(2 * page));
        assert!(!headroom.can_take(3 * page));
        let mut batch = headroom.begin_batch();
        assert_eq!(batch.max_overwrite(), 2 * page);
        assert!(batch.can_write(chunk, 2 * page));
        batch.reserve_selected_chunk(chunk, 2 * page);
        assert!(!batch.can_write(chunk, 3 * page));
        assert!(!batch.can_write(ChunkId::new(1), page));
        assert_eq!(headroom.drives[0].lock_state().reserved_bytes, 0);
    }

    #[cfg(all(feature = "simulation", not(feature = "shuttle")))]
    #[test]
    fn simulated_overwrite_preserves_the_reserve_after_the_last_sparse_write() {
        use bytes::Bytes;

        use crate::RemoteByteStream;
        use crate::RemoteCache;
        use crate::RemoteResult;
        use crate::RemoteStorage;
        use crate::cache::policy::Admit;
        use crate::cache::policy::FixedPlacementPolicy;

        #[derive(Debug)]
        struct Source;

        #[async_trait::async_trait]
        impl RemoteStorage for Source {
            async fn get(
                &self,
                path: &str,
                _: Option<&str>,
                range: std::ops::Range<u64>,
            ) -> RemoteResult<RemoteByteStream> {
                let bytes =
                    Bytes::from(vec![path.as_bytes()[0]; (range.end - range.start) as usize]);
                Ok(Box::pin(futures_util::stream::once(async { Ok(bytes) })))
            }
        }

        for (chunks, fail_first) in [(1, false), (2, false), (1, true)] {
            let sim = crate::sim::Simulation::new(15);
            let cache = RemoteCache::builder(Arc::new(Source))
                .with_memory_capacity(BLOCK_SIZE_U64)
                .with_disk_file("cache", chunks * BLOCK_SIZE_U64)
                .with_placement_policy(|sizes| FixedPlacementPolicy::new(sizes, Admit::Disk))
                .with_simulation(&sim)
                .build()
                .unwrap();
            sim.set_free_space(Some(DriveHeadroom::KEEP_FREE));
            pollster::block_on(async {
                if fail_first {
                    sim.fail_next_chunk_write(io::ErrorKind::Other);
                }
                let constrained = DriveHeadroom::KEEP_FREE - BLOCK_SIZE_U64;
                for path in ["a", "b", "b"] {
                    let file = cache.open(path, "v1", BLOCK_SIZE_U64);
                    let bytes = file.read(0..BLOCK_SIZE_U64, None).await.unwrap();
                    assert!(bytes.iter().all(|&byte| byte == path.as_bytes()[0]));
                    if fail_first && path == "a" {
                        assert_eq!(sim.free_space(), Some(DriveHeadroom::KEEP_FREE));
                        sim.set_free_space(Some(constrained));
                    }
                    assert_eq!(sim.free_space(), Some(constrained));
                }
                cache.shutdown().await.unwrap();
            });
            // A sparse neighbor does not prevent reuse. A failed write leaves no extent.
            let reused = !fail_first;
            assert_eq!(sim.io_stats().chunk_reads(), u64::from(reused));
            assert_eq!(sim.io_stats().chunk_writes(), 1 + u64::from(reused));
        }
    }

    #[test]
    fn stale_reader_probe_never_clobbers_writer_batch_or_spikes_advisory_headroom() {
        TestSchedule::check(|| {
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
            let striping = DiskStriping::new(std::num::NonZeroU32::MIN, 4).unwrap();
            let headroom = Arc::new(DriveHeadroom::of(&[file], 4, striping).unwrap());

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
            let reader = thread::spawn(move || reader_headroom.can_take(BLOCK_SIZE_U64 as u32));

            // 1. Reader samples `67 MiB` and pauses before storing.
            assert_eq!(sampled_rx.recv().unwrap(), initial_free);

            // 2. Writer Batch 1 admits 2 blocks (67 MiB -> 66 MiB -> 65 MiB), writes 2 MiB to disk,
            //    and releases reservations (`consume_cached = true`), leaving 65 MiB (< 66 MiB).
            {
                let mut batch1 = headroom.begin_batch();
                batch1.reserve_selected_chunk(ChunkId::new(0), BLOCK_SIZE_U64 as u32);
                batch1.reserve_selected_chunk(ChunkId::new(0), BLOCK_SIZE_U64 as u32);
                assert!(!batch1.can_write(ChunkId::new(0), BLOCK_SIZE_U64 as u32));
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
            assert!(!batch2.can_allocate());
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
            assert!(!batch2.can_write(ChunkId::new(0), BLOCK_SIZE_U64 as u32));
            drop(batch2);

            let mut batch3 = headroom.begin_batch();
            assert!(!batch3.can_allocate());
            assert!(!batch3.can_write(ChunkId::new(0), BLOCK_SIZE_U64 as u32));
        });
    }

    #[cfg(feature = "shuttle")]
    #[test]
    fn mc37_short_miss_cannot_hide_a_concurrent_full_extent_release() {
        use crate::cache::BlockKey;
        use crate::cache::FileVersionId;

        shuttle::check_dfs(
            || {
                let file = FileSystem::default()
                    .open_cache_file(Path::new("mc37.cache"), false)
                    .unwrap();
                let count = std::num::NonZeroU32::MIN;
                let striping = DiskStriping::new(count, 2).unwrap();
                let headroom = DriveHeadroom::of(&[file], 2, striping).unwrap();
                headroom.drives[0].set_probe_hook(Some(Arc::new(|| Ok(0))));
                let chunks = Arc::new(DiskChunks::new(count, 2).unwrap());
                let full = BLOCK_SIZE_U64 as u32;
                let block = BlockKey::new(FileVersionId::new(1), 0);
                let chunk = chunks.allocate().unwrap().publish(block).chunk();
                headroom.record_write(chunk, full);
                let mut batch = headroom.begin_batch();
                assert!(!batch.can_allocate());

                // The second free slot is sparse. Only the last pin can release a usable slot.
                let other = Arc::clone(&chunks);
                let release = thread::spawn(move || {
                    let pin = other.read(chunk, block).unwrap();
                    assert!(pin.unpublish());
                    drop(pin);
                });
                drop(batch.allocate_free(&chunks, crate::PAGE_SIZE as u32));
                release.join().unwrap();
                assert_eq!(batch.allocate_free(&chunks, full).unwrap().chunk(), chunk);
            },
            None,
        );
    }

    #[cfg(not(feature = "shuttle"))]
    #[test]
    fn stripe_budgets_follow_devices_across_words_and_skip_full_devices() {
        let dir = tempfile::tempdir().unwrap();
        let fs = FileSystem::default();
        let files =
            ["a", "b", "c"].map(|name| fs.open_cache_file(&dir.path().join(name), false).unwrap());
        let count = std::num::NonZeroU32::new(3).unwrap();
        let striping = DiskStriping::new(count, 70).unwrap();
        let chunks = DiskChunks::new(count, 70).unwrap();
        let mut headroom = DriveHeadroom::of(&files, 70, striping).unwrap();
        // Files 0 and 2 share a device with a failed probe. Only file 1 has a budget.
        headroom
            .drives
            .push(MonitoredDrive::new(files[1].try_clone().unwrap()));
        headroom.files[1].drive = 1;
        for (drive, slots) in headroom.drives.iter().zip([140, 70]) {
            drive.not_full.store(slots, Ordering::Relaxed);
        }
        headroom.files[0].lengths = Some((0..70).map(|_| AtomicU32::new(0)).collect());
        headroom.files[1].lengths = Some((0..70).map(|_| AtomicU32::new(0)).collect());
        headroom.drives[0].set_probe_hook(Some(Arc::new(|| Err(io::ErrorKind::Other.into()))));
        headroom.drives[1].set_probe_hook(Some(Arc::new(|| {
            Ok(DriveHeadroom::KEEP_FREE + 68 * BLOCK_SIZE_U64)
        })));
        let full = BLOCK_SIZE_U64 as u32;
        // Hold one materialized chunk on drive 0 (chunk 3, leaving chunk 0 unmaterialized) so
        // `max_overwrite == full` forces `allocate_free` through the cached stripe mask once drive 1
        // exhausts its budget.
        let held_on_low = chunks
            .allocate_masked(None, (1, |_| 1 << 3), (0, |_| 0), |_| true)
            .unwrap();
        assert_eq!(held_on_low.chunk(), ChunkId::new(3));
        headroom.record_write(held_on_low.chunk(), full);
        assert!(headroom.can_take(full));
        let mut batch = headroom.begin_batch();
        let mut leases = vec![held_on_low];
        for slot in 0..69 {
            let writer = batch.allocate_free(&chunks, full).unwrap();
            assert_eq!(writer.chunk().index(), 3 * slot + 1);
            batch.reserve_selected_chunk(writer.chunk(), full);
            leases.push(writer);
        }
        assert!(!batch.can_write(ChunkId::new(208), full));
        assert!(batch.allocate_free(&chunks, full).is_none());
        drop(batch);

        for slot in 0..70 {
            headroom.record_write(ChunkId::new(3 * slot + 1), full);
        }
        let before = headroom.drives[1].probe_count.load(Ordering::Relaxed);
        let mut batch = headroom.begin_batch();
        assert!(!batch.can_write(ChunkId::new(0), full));
        assert!(batch.can_write(ChunkId::new(1), full));
        // Even with all reusable slots held, the device stays eligible for a later attempt.
        leases.push(batch.allocate_free(&chunks, full).unwrap());
        assert!(batch.allocate_free(&chunks, full).is_none());
        assert!(batch.can_allocate());
        drop(leases);
        assert_eq!(
            headroom.drives[1].probe_count.load(Ordering::Relaxed),
            before
        );
    }

    #[cfg(not(feature = "shuttle"))]
    #[test]
    fn masked_low_space_allocation_skips_full_tiers_and_handles_mixed_cow_files() {
        let dir = tempfile::tempdir().unwrap();
        let file_inplace = FileSystem::default()
            .open_cache_file(&dir.path().join("inplace"), false)
            .unwrap();
        let file_cow = FileSystem::default()
            .open_cache_file(&dir.path().join("cow"), false)
            .unwrap();
        let count = std::num::NonZeroU32::new(2).unwrap();
        let per_file = 64u32;
        let striping = DiskStriping::new(count, per_file).unwrap();
        let chunks = DiskChunks::new(count, per_file).unwrap();
        let mut headroom =
            DriveHeadroom::of(&[file_inplace, file_cow], per_file, striping).unwrap();
        for drive in &headroom.drives {
            drive.set_probe_hook(Some(Arc::new(|| Ok(0))));
        }
        // File 0 (even chunks) tracks in-place extents; file 1 (odd chunks) models CoW.
        headroom.files[0].lengths = Some((0..per_file).map(|_| AtomicU32::new(0)).collect());
        headroom.files[1].lengths = None;

        let full = BLOCK_SIZE_U64 as u32;
        let page = crate::PAGE_SIZE as u32;

        // Materialize all even chunks (full) except chunk 2 (short page), and lease every chunk.
        let mut leases: Vec<Option<DiskChunkWriter<'_>>> = (0..chunks.chunk_count())
            .map(|_| Some(chunks.allocate().unwrap()))
            .collect();
        for idx in (0..chunks.chunk_count()).step_by(2) {
            let len = if idx == 2 { page } else { full };
            headroom.record_write(ChunkId::new(idx), len);
        }

        let mut batch = headroom.begin_batch();
        assert!(batch.allocate_free(&chunks, full).is_none());

        // A full-block miss must still allow a short write to the same extent.
        drop(leases[2].take());
        assert!(batch.allocate_free(&chunks, full).is_none());
        assert_eq!(batch.miss_state, Some((1, full)));
        let short_writer = batch
            .allocate_free(&chunks, page)
            .expect("mixed tier must find free in-place extent");
        assert_eq!(short_writer.chunk(), ChunkId::new(2));
        assert_eq!(batch.miss_state, Some((0, full)));

        // Only chunk 4 fits a full write. The CoW file needs new space for chunk 5.
        drop(leases[5].take());
        drop(leases[4].take());
        let full_writer = batch
            .allocate_free(&chunks, full)
            .expect("must find free full extent");
        assert_eq!(full_writer.chunk(), ChunkId::new(4));
        drop((short_writer, full_writer, leases));
    }
}
