use std::num::NonZeroU32;

use bytes::Bytes;

use super::ObjectCache;
use super::fill::FetchedBlocks;
use crate::cache::BLOCK_SIZE_U64;
use crate::cache::BlockKey;
use crate::cache::policy::Admit;
use crate::cache::policy::BlockWrite;
use crate::cache::storage::FileVersion;
use crate::cache::storage::VersionHint;
use crate::cache::storage::in_flight::FetchClaim;

impl ObjectCache {
    #[cfg(feature = "object-store")]
    pub(in crate::cache) fn begin_write_admission(&self, path: &[u8]) -> u64 {
        self.tiers.paths.begin_write_admission(path)
    }

    #[cfg(feature = "object-store")]
    pub(in crate::cache) fn cancel_write_admission(&self, path: &[u8]) {
        self.tiers.paths.cancel_write_admission(path);
    }

    /// A current ticket publishes a fresh version before block admission.
    /// Retirement flushes any pending frees for a displaced disk version.
    #[cfg(feature = "object-store")]
    pub(in crate::cache) fn begin_admit_written(
        &self,
        path: &[u8],
        e_tag: &str,
        size: u64,
        ticket: u64,
    ) -> Option<FileVersion> {
        self.tiers.resolve_fresh_write(path, e_tag, size, ticket)
    }

    fn pieces_match_size(pieces: &[Bytes], size: u64) -> bool {
        let total = pieces
            .iter()
            .try_fold(0u64, |acc, piece| acc.checked_add(piece.len() as u64));
        total == Some(size)
    }

    /// Replace the old version even when the piece limit prevents a block fill.
    pub(in crate::cache) fn admit_written_metadata(
        &self,
        path: &[u8],
        e_tag: &str,
        size: u64,
    ) -> Option<VersionHint> {
        let (_, admission) = self.tiers.admit_committed(path, e_tag, size).ok()?;
        Some(admission.hint)
    }

    /// Admit committed bytes directly for a single memory block. Other writes use [`FetchedBlocks`].
    pub(in crate::cache) async fn admit_written(
        &self,
        path: &[u8],
        e_tag: &str,
        size: u64,
        pieces: &[Bytes],
    ) -> Option<VersionHint> {
        if !Self::pieces_match_size(pieces, size) {
            return None;
        }
        let (version, admission) = self.tiers.admit_committed(path, e_tag, size).ok()?;
        self.admit_written_version_checked(path, version, admission.fresh_version, pieces)
            .await;
        Some(admission.hint)
    }

    /// Admits committed bytes directly under a pre-resolved `version` without touching `PathTable`
    /// again.
    #[cfg(feature = "object-store")]
    pub(in crate::cache) async fn admit_written_version(
        &self,
        path: &[u8],
        version: FileVersion,
        pieces: &[Bytes],
    ) {
        if !Self::pieces_match_size(pieces, version.size()) {
            return;
        }
        // A current write ticket always allocates a new version.
        self.admit_written_version_checked(path, version, true, pieces)
            .await;
    }

    fn claim_write_block(
        &self,
        path: &[u8],
        version: FileVersion,
        fresh_version: bool,
        index: u32,
    ) -> Option<(Admit, FetchClaim)> {
        let key = BlockKey::new(version.id(), index);
        if !fresh_version && self.tiers.blocks.get(key).is_some() {
            return None;
        }
        let admit = self
            .tiers
            .placement
            .on_write(&BlockWrite::new(key, version.size(), path));
        if matches!(admit, Admit::Discard | Admit::Bypass) {
            return None;
        }
        let claim = self.in_flight.claim(key, admit).ok()?;
        // A concurrent reader can fill even a fresh version before this claim.
        if let Some(cached) = self.tiers.blocks.get(key) {
            claim.ended(Some(cached));
            return None;
        }
        Some((admit, claim))
    }

    #[expect(
        clippy::cast_possible_truncation,
        clippy::expect_used,
        reason = "The file fits the block limit and a single block fits u32."
    )]
    async fn admit_written_version_checked(
        &self,
        path: &[u8],
        version: FileVersion,
        fresh_version: bool,
        pieces: &[Bytes],
    ) {
        const WRITE_WINDOW_BLOCKS: u32 = 64;

        let size = version.size();
        let block_count =
            u32::try_from(size.div_ceil(BLOCK_SIZE_U64)).expect("cacheable file blocks fit a u32");
        if block_count == 0 {
            return;
        }
        if block_count == 1 {
            let Some((admit, claim)) = self.claim_write_block(path, version, fresh_version, 0)
            else {
                return;
            };
            let fallback = if matches!(admit, Admit::Memory) {
                if let Some(writer) = self.tiers.allocate_memory() {
                    let mut filling = writer.prepare_fill(
                        NonZeroU32::new(size as u32)
                            .expect("single-block write has 0 < size <= BLOCK_SIZE"),
                    );
                    let mut offset = 0;
                    for piece in pieces {
                        if !piece.is_empty() {
                            filling.copy_in(offset, piece);
                            offset += piece.len();
                        }
                    }
                    assert_eq!(offset as u64, size);
                    let key = BlockKey::new(version.id(), 0);
                    let reader = filling.publish(key);
                    self.tiers.publish_memory(&reader, None);
                    self.tiers.settle_memory_claim(key, &reader, offset, claim);
                    return;
                }
                // Memory allocation already tried eviction.
                if self.tiers.placement.spill_to_disk_when_memory_full() {
                    Admit::Disk
                } else {
                    Admit::Discard
                }
            } else {
                admit
            };
            let mut fetched =
                FetchedBlocks::for_single_write(&self.tiers, version, fallback, claim);
            for piece in pieces {
                if !piece.is_empty() && fetched.land(piece.clone()).await.is_err() {
                    return;
                }
            }
            drop(fetched.finish().await);
            return;
        }
        let mut cursor = PieceCursor::new(pieces);
        let mut first = 0u32;
        while first < block_count {
            let end_block = first.saturating_add(WRITE_WINDOW_BLOCKS).min(block_count);
            let window_start = version.block_range(first).start;
            let window_end = version.block_range(end_block - 1).end;
            let window_len = window_end - window_start;

            let mut scheduled = Vec::with_capacity((end_block - first) as usize);
            let mut any_due = false;
            for index in first..end_block {
                let claimed = self.claim_write_block(path, version, fresh_version, index);
                any_due |= claimed.is_some();
                scheduled.push(claimed);
            }

            if !any_due {
                cursor.skip(window_len);
                first = end_block;
                continue;
            }

            let mut fetched = FetchedBlocks::for_write(
                &self.tiers,
                version,
                first,
                window_start..window_end,
                scheduled,
            );

            let mut remaining = window_len;
            while remaining > 0 {
                let Some(slice) = cursor.next_slice(remaining) else {
                    return;
                };
                remaining -= slice.len() as u64;
                if fetched.land(slice).await.is_err() {
                    return;
                }
            }
            if fetched.finish().await.is_err() {
                return;
            }
            first = end_block;
        }
    }
}

struct PieceCursor<'a> {
    pieces: &'a [Bytes],
    index: usize,
    offset: usize,
}

impl<'a> PieceCursor<'a> {
    fn new(pieces: &'a [Bytes]) -> Self {
        Self {
            pieces,
            index: 0,
            offset: 0,
        }
    }

    #[expect(
        clippy::cast_possible_truncation,
        reason = "The slice bounds the number of bytes to skip."
    )]
    fn skip(&mut self, mut bytes: u64) {
        while bytes > 0 && self.index < self.pieces.len() {
            let piece = &self.pieces[self.index];
            let avail = piece.len() - self.offset;
            if (avail as u64) <= bytes {
                bytes -= avail as u64;
                self.index += 1;
                self.offset = 0;
            } else {
                self.offset += bytes as usize;
                bytes = 0;
            }
        }
    }

    fn next_slice(&mut self, max_bytes: u64) -> Option<Bytes> {
        while self.index < self.pieces.len() {
            let piece = &self.pieces[self.index];
            let avail = piece.len() - self.offset;
            if avail == 0 {
                self.index += 1;
                self.offset = 0;
                continue;
            }
            let take = avail.min(usize::try_from(max_bytes).unwrap_or(usize::MAX));
            let start = self.offset;
            let end = start + take;
            if end == piece.len() {
                self.index += 1;
                self.offset = 0;
            } else {
                self.offset = end;
            }
            return Some(piece.slice(start..end));
        }
        None
    }
}

#[cfg(test)]
mod tests {
    use super::ObjectCache;

    #[test]
    fn nonempty_payload_requires_bytes() {
        assert!(!ObjectCache::pieces_match_size(&[], 1));
        let pieces = [bytes::Bytes::from_static(b"abc"), bytes::Bytes::new()];
        for size in 0..=4 {
            assert_eq!(ObjectCache::pieces_match_size(&pieces, size), size == 3);
        }
    }
}

#[cfg(test)]
#[cfg(feature = "shuttle")]
#[expect(
    clippy::cast_possible_truncation,
    reason = "The test fixtures use bounded ranges and low bytes for data patterns."
)]
mod shuttle_tests {
    use bytes::Bytes;
    use shuttle::future::block_on;

    use super::*;
    use crate::cache::policy::ClockPolicy;
    use crate::cache::policy::FetchRuns;
    use crate::cache::policy::FixedPlacementPolicy;
    use crate::cache::policy::PlacementPolicy;
    use crate::cache::policy::TierSizes;
    use crate::cache::storage::CacheFiles;
    use crate::cache::storage::index::Location;
    use crate::io::sync::Arc;
    use crate::io::sync::thread;
    use crate::io::test_schedule::TestSchedule;
    use crate::io::time::Clock;

    #[test]
    fn at_rest_rejects_a_block_without_a_version() {
        TestSchedule::once(|| {
            let memory = NonZeroU32::MIN;
            let cache =
                ObjectCache::new(memory, None, Arc::new(ClockPolicy::new(memory, None))).unwrap();
            block_on(cache.admit_written(b"ram", "v", 3, &[Bytes::from_static(b"abc")])).unwrap();
            assert_eq!(cache.check_at_rest().unwrap().len(), 1);
            // Bypass tier retirement to reproduce a lost capacity victim.
            cache
                .tiers
                .paths
                .forget(b"ram", crate::cache::storage::PathRetirement::All);
            let error = cache.check_at_rest().unwrap_err();
            assert!(!error.is_transient());
            assert!(
                error
                    .to_string()
                    .contains("Neither the path table nor the log")
            );
        });
    }

    fn logged_single_path_cache() -> ObjectCache {
        use std::num::NonZeroUsize;
        use std::path::Path;

        use crate::cache::storage::DiskFile;
        use crate::cache::storage::cache_store::test_policy::TestPolicy;
        use crate::io::file_system::FileSystem;

        let disk = CacheFiles::open(
            &FileSystem::default(),
            &[DiskFile::new("cache".into(), 2 * BLOCK_SIZE_U64)],
            Some(Path::new("cache.log")),
            NonZeroU32::new(4).unwrap(),
            true,
        )
        .unwrap()
        .keeping_free(0);
        let policy = Arc::new(TestPolicy::new());
        policy.set_admit(Admit::Disk);
        ObjectCache::open(
            NonZeroU32::new(2).unwrap(),
            Some(disk),
            policy,
            Some(NonZeroUsize::MIN),
            Clock::default(),
            #[cfg(feature = "simulation")]
            None,
        )
        .unwrap()
    }

    fn persist_block(cache: &ObjectCache, path: &[u8]) -> BlockKey {
        let persisted = cache.resolve(path, Some("v"), 64).unwrap();
        let mut read =
            block_on(cache.read(&persisted, 0..64, None, &FetchRuns::default())).unwrap();
        block_on(cache.take_fetched(&mut read, 0..64, &[7; 64])).unwrap();
        drop(read);
        cache.wait_for_disk_writes();
        BlockKey::new(persisted.version().id(), 0)
    }

    #[test]
    fn sealed_log_keeps_evicted_blocks_until_a_persisted_version_retires() {
        TestSchedule::once(|| {
            let cache = logged_single_path_cache();
            let first = persist_block(&cache, b"first");
            let second = persist_block(&cache, b"second");
            assert!(!cache.tiers.paths.contains_id(first.file_version()));
            block_on(cache.shutdown()).unwrap();
            assert_eq!(cache.check_at_rest().unwrap().len(), 2);
            let (readopted, lease) = cache.resolve_provisional(b"first", Some("v"), 64).unwrap();
            assert!(lease.is_none());
            assert_eq!(readopted.version().id(), first.file_version());
            assert!(!cache.tiers.paths.contains_id(second.file_version()));
            assert_eq!(cache.check_at_rest().unwrap().len(), 2);

            // A replacement invalidates the sealed log. The second block loses its last name.
            cache.admit_written_metadata(b"first", "new", 64).unwrap();
            assert!(cache.tiers.blocks.get(second).is_none());
            assert!(cache.check_at_rest().unwrap().is_empty());
        });
    }

    #[test]
    fn logged_cache_retires_ram_victims_on_commit_write_and_adoption() {
        TestSchedule::once(|| {
            let cache = logged_single_path_cache();
            let disk_key = persist_block(&cache, b"disk");
            let files = &cache.tiers.disk().files;
            assert!(files.log_retains_version(disk_key.file_version()));
            for path in [b"cold".as_slice(), b"disk"] {
                for write in [false, true] {
                    let hint =
                        block_on(cache.admit_written(b"ram", "v", 64, &[Bytes::from(vec![3; 64])]))
                            .unwrap();
                    let id = hint.get().unwrap();
                    let key = BlockKey::new(id, 0);
                    assert!(!files.log_retains_version(id));
                    assert!(!cache.tiers.paths.contains_id(disk_key.file_version()));
                    assert!(matches!(
                        cache.tiers.blocks.get(key),
                        Some(Location::Memory(_))
                    ));
                    assert_eq!(cache.check_at_rest().unwrap().len(), 2);
                    let next = if write {
                        cache
                            .admit_written_metadata(path, "v", 64)
                            .unwrap()
                            .get()
                            .unwrap()
                    } else {
                        cache.resolve(path, Some("v"), 64).unwrap().version().id()
                    };
                    assert_eq!(next == disk_key.file_version(), path == b"disk");
                    assert!(!cache.tiers.paths.contains_id(id));
                    assert_eq!(cache.tiers.blocks.get(key), None);
                    assert!(files.log_retains_version(disk_key.file_version()));
                    assert!(matches!(
                        cache.tiers.blocks.get(disk_key),
                        Some(Location::Disk(_))
                    ));
                    assert_eq!(cache.check_at_rest().unwrap().len(), 1);
                }
            }
        });
    }

    #[test]
    fn admit_written_handles_chunked_pieces_spanning_multiple_blocks() {
        TestSchedule::once(|| {
            let memory = NonZeroU32::new(4).unwrap();
            let policy = Arc::new(ClockPolicy::new(memory, None));
            let cache = ObjectCache::new(memory, None, policy).unwrap();

            let total_len = (2 * BLOCK_SIZE_U64 + 37) as usize;
            let expected: Vec<u8> = (0..total_len).map(|i| (i % 251) as u8).collect();
            let pieces = vec![
                Bytes::new(),
                Bytes::copy_from_slice(&expected[..123]),
                Bytes::copy_from_slice(&expected[123..BLOCK_SIZE_U64 as usize + 500]),
                Bytes::new(),
                Bytes::copy_from_slice(&expected[BLOCK_SIZE_U64 as usize + 500..]),
            ];

            block_on(cache.admit_written(b"chunked", "v1", total_len as u64, &pieces));

            let got = cache
                .try_read_memory(
                    b"chunked",
                    "v1",
                    total_len as u64,
                    0..total_len as u64,
                    None,
                )
                .unwrap();
            assert_eq!(got.as_ref(), expected.as_slice());
            assert!(cache.in_flight.is_empty());
        });
    }

    #[test]
    fn single_memory_block_accepts_fragmented_pieces_in_one_poll() {
        use futures_util::FutureExt;

        TestSchedule::once(|| {
            let memory = NonZeroU32::MIN;
            let cache =
                ObjectCache::new(memory, None, Arc::new(ClockPolicy::new(memory, None))).unwrap();
            let pieces = [
                Bytes::from_static(b"ab"),
                Bytes::new(),
                Bytes::from_static(b"cde"),
            ];
            cache
                .admit_written(b"single", "v1", 5, &pieces)
                .now_or_never()
                .unwrap()
                .unwrap();
            let got = cache
                .try_read_memory(b"single", "v1", 5, 0..5, None)
                .unwrap();
            assert_eq!(&got[..], b"abcde");
            drop(got);
            assert_eq!(cache.check_at_rest().unwrap().len(), 1);
        });
    }

    #[test]
    fn admit_written_spills_to_disk_when_memory_is_pinned_under_clock_policy() {
        use crate::cache::policy::BlockRead;
        use crate::cache::policy::ChunkId;
        use crate::cache::policy::DiskHit;
        use crate::cache::policy::MemoryVictim;
        use crate::cache::policy::Tier;
        use crate::io::sync::atomic::AtomicUsize;
        use crate::io::sync::atomic::Ordering;

        struct CountPicks {
            clock: ClockPolicy,
            picks: AtomicUsize,
        }

        impl PlacementPolicy for CountPicks {
            fn on_memory_hit(&self, chunk: ChunkId, read: &BlockRead<'_>) {
                self.clock.on_memory_hit(chunk, read);
            }
            fn on_disk_hit(&self, chunk: ChunkId, read: &BlockRead<'_>) -> DiskHit {
                self.clock.on_disk_hit(chunk, read)
            }
            fn on_remote_read(&self, read: &BlockRead<'_>) -> Admit {
                self.clock.on_remote_read(read)
            }
            fn on_admit(&self, tier: Tier, chunk: ChunkId, block: BlockKey) {
                self.clock.on_admit(tier, chunk, block);
            }
            fn pick_memory_victims(&self, count: usize) -> Vec<MemoryVictim> {
                self.picks.fetch_add(1, Ordering::Relaxed);
                self.clock.pick_memory_victims(count)
            }
            fn pick_disk_victims(&self, count: usize) -> Vec<ChunkId> {
                self.clock.pick_disk_victims(count)
            }
            fn spill_to_disk_when_memory_full(&self) -> bool {
                self.clock.spill_to_disk_when_memory_full()
            }
        }

        TestSchedule::iterations(200, || {
            let memory = NonZeroU32::new(1).unwrap();
            let disk =
                CacheFiles::in_memory(NonZeroU32::new(4).unwrap(), NonZeroU32::MIN, 4).unwrap();
            let policy = Arc::new(CountPicks {
                clock: ClockPolicy::new(memory, NonZeroU32::new(4)),
                picks: AtomicUsize::new(0),
            });
            let cache = ObjectCache::new(memory, disk, Arc::<CountPicks>::clone(&policy)).unwrap();

            let block0 = Bytes::from(vec![0x11u8; 64]);
            let block1 = Bytes::from(vec![0x22u8; 64]);
            block_on(cache.admit_written(b"pinned", "v1", 64, std::slice::from_ref(&block0)));
            let pinned_file = cache.resolve(b"pinned", Some("v1"), 64).unwrap();
            let pinned_key = BlockKey::new(pinned_file.version().id(), 0);
            let Some(Location::Memory(pinned_chunk)) = cache.tiers.blocks.get(pinned_key) else {
                panic!("expected initial write to land in memory");
            };
            // Hold a live `MemoryChunkReader` so eviction cannot reuse the physical memory chunk.
            let reader = cache
                .tiers
                .memory
                .read(pinned_chunk, pinned_key)
                .expect("pinned memory chunk must be readable");
            assert!(
                cache.tiers.memory.allocate().is_none(),
                "held reader must keep the sole physical memory chunk unavailable"
            );

            block_on(cache.admit_written(b"spilled", "v1", 64, std::slice::from_ref(&block1)));
            cache.wait_for_disk_writes();
            assert_eq!(policy.picks.load(Ordering::Relaxed), 1);
            assert_eq!(
                &reader.bytes()[..64],
                block0.as_ref(),
                "held reader must retain the original bytes"
            );
            assert!(
                cache.tiers.memory.allocate().is_none(),
                "physical chunk must remain unavailable until the reader drops"
            );

            let file = cache.resolve(b"spilled", Some("v1"), 64).unwrap();
            let key = BlockKey::new(file.version().id(), 0);
            assert!(
                matches!(cache.tiers.blocks.get(key), Some(Location::Disk(_))),
                "expected spilled write to land on disk"
            );
            drop(reader);
            assert!(
                cache.tiers.allocate_memory().is_some(),
                "dropping the reader must allow physical chunk reclamation"
            );
            let read = block_on(cache.read(&file, 0..64, None, &FetchRuns::default())).unwrap();
            assert!(read.fetches().is_empty());
            assert_eq!(read.into_bytes().unwrap(), block1);
            assert!(cache.in_flight.is_empty());
        });
    }

    #[test]
    fn concurrent_admit_written_and_read_converge_without_leaking_in_flight() {
        let run = |admit: Admit| {
            let memory = NonZeroU32::new(4).unwrap();
            let disk =
                CacheFiles::in_memory(NonZeroU32::new(4).unwrap(), NonZeroU32::MIN, 4).unwrap();
            let policy: Arc<dyn PlacementPolicy> = Arc::new(FixedPlacementPolicy::new(
                TierSizes::new(memory, NonZeroU32::new(4)),
                admit,
            ));
            let cache = Arc::new(ObjectCache::new(memory, disk, policy).unwrap());
            let payload = Bytes::from(vec![0xABu8; 128]);

            let writer_cache = Arc::clone(&cache);
            let writer_payload = payload.clone();
            let writer = thread::spawn(move || {
                block_on(writer_cache.admit_written(
                    b"race",
                    "v1",
                    writer_payload.len() as u64,
                    std::slice::from_ref(&writer_payload),
                ));
            });

            let reader_cache = Arc::clone(&cache);
            let reader_payload = payload.clone();
            let reader = thread::spawn(move || {
                let file = reader_cache
                    .resolve(b"race", Some("v1"), reader_payload.len() as u64)
                    .unwrap();
                let mut read = block_on(reader_cache.read(
                    &file,
                    0..reader_payload.len() as u64,
                    None,
                    &FetchRuns::default(),
                ))
                .unwrap();
                for fetch in read.fetches() {
                    let slice = &reader_payload[fetch.start as usize..fetch.end as usize];
                    block_on(reader_cache.take_fetched(&mut read, fetch, slice)).unwrap();
                }
                assert_eq!(read.into_bytes().unwrap(), reader_payload);
            });

            writer.join().unwrap();
            reader.join().unwrap();
            cache.wait_for_disk_writes();
            assert!(cache.in_flight.is_empty());
            if matches!(admit, Admit::Memory) {
                let got = cache
                    .try_read_memory(b"race", "v1", 128, 0..128, None)
                    .unwrap();
                assert_eq!(got, payload);
            }
        };
        TestSchedule::check(move || run(Admit::Memory));
        TestSchedule::iterations(200, move || run(Admit::Disk));
    }

    #[test]
    fn admit_written_streams_across_multiple_64_block_windows() {
        TestSchedule::once(|| {
            let memory = NonZeroU32::new(72).unwrap();
            let policy = Arc::new(ClockPolicy::new(memory, None));
            let cache = ObjectCache::new(memory, None, policy).unwrap();

            let total_len = (66 * BLOCK_SIZE_U64 + 513) as usize;
            let expected: Vec<u8> = (0..total_len).map(|i| (i % 251) as u8).collect();
            let split_a = (63 * BLOCK_SIZE_U64 + 777) as usize;
            let split_b = (64 * BLOCK_SIZE_U64 + 333) as usize;
            let pieces = vec![
                Bytes::copy_from_slice(&expected[..split_a]),
                Bytes::copy_from_slice(&expected[split_a..split_b]),
                Bytes::copy_from_slice(&expected[split_b..]),
            ];

            block_on(cache.admit_written(b"multi-window", "v1", total_len as u64, &pieces));

            for block in [0u64, 63, 64, 65, 66] {
                let start = block * BLOCK_SIZE_U64;
                let end = (start + 256).min(total_len as u64);
                let got = cache
                    .try_read_memory(b"multi-window", "v1", total_len as u64, start..end, None)
                    .expect("admitted across 64-block window boundary");
                assert_eq!(got.as_ref(), &expected[start as usize..end as usize]);
            }
            assert!(cache.in_flight.is_empty());
        });
    }
}
