use bytes::Bytes;

use crate::cache::policy::{Admit, BlockWrite};
use crate::cache::storage::FileVersion;
use crate::cache::{BLOCK_SIZE_U64, BlockKey};

use super::ObjectCache;
use super::fill::FetchedBlocks;

impl ObjectCache {
    /// Resolves and publishes `path` under a fresh `FileVersionId` in `PathTable` (retiring any
    /// prior committed or provisional version in place and queueing `LogEntry::Path` in memory
    /// with no disk I/O) before write-through block admission begins.
    #[cfg(feature = "object-store")]
    pub(in crate::cache) fn begin_admit_written(
        &self,
        path: &[u8],
        e_tag: &str,
        size: u64,
    ) -> Option<FileVersion> {
        self.tiers.resolve_fresh_write(path, e_tag, size).ok()
    }

    fn pieces_match_size(pieces: &[Bytes], size: u64) -> bool {
        let total = pieces
            .iter()
            .try_fold(0u64, |acc, piece| acc.checked_add(piece.len() as u64));
        debug_assert!(
            pieces.is_empty() || total == Some(size),
            "admit_written piece lengths ({total:?}) must equal size ({size})"
        );
        pieces.is_empty() || total == Some(size)
    }

    /// Best-effort write-through admission for an object whose bytes have already been
    /// committed to remote storage. Reuses [`FetchedBlocks`] so memory allocation, eviction,
    /// disk spillover, concurrent in-flight reader wakeup, and persistence-log ordering match
    /// the read-fill pipeline.
    pub(in crate::cache) async fn admit_written(
        &self,
        path: &[u8],
        e_tag: &str,
        size: u64,
        pieces: &[Bytes],
    ) {
        if !Self::pieces_match_size(pieces, size) {
            return;
        }
        let Ok(version) = self.tiers.resolve(path, Some(e_tag), size) else {
            return;
        };
        if pieces.is_empty() {
            return;
        }
        self.admit_written_version_checked(path, version, pieces)
            .await;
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
        if pieces.is_empty() || !Self::pieces_match_size(pieces, version.size()) {
            return;
        }
        self.admit_written_version_checked(path, version, pieces)
            .await;
    }

    async fn admit_written_version_checked(
        &self,
        path: &[u8],
        version: FileVersion,
        pieces: &[Bytes],
    ) {
        let size = version.size();
        let block_count =
            u32::try_from(size.div_ceil(BLOCK_SIZE_U64)).expect("cacheable file blocks fit a u32");
        let mut scheduled = Vec::with_capacity(block_count as usize);
        let mut any_due = false;
        for index in 0..block_count {
            let key = BlockKey::new(version.id(), index);
            if self.tiers.blocks.get(key).is_some() {
                scheduled.push(None);
                continue;
            }
            let admit = self
                .tiers
                .placement
                .on_write(&BlockWrite::new(key, size, path));
            if matches!(admit, Admit::Discard | Admit::Bypass) {
                scheduled.push(None);
                continue;
            }
            match self.in_flight.claim(key, admit) {
                Ok(claim) => match self.tiers.blocks.get(key) {
                    Some(cached) => {
                        claim.ended(Some(cached));
                        scheduled.push(None);
                    }
                    None => {
                        any_due = true;
                        scheduled.push(Some((admit, claim)));
                    }
                },
                Err(_in_flight) => scheduled.push(None),
            }
        }
        if !any_due {
            return;
        }
        let mut fetched = FetchedBlocks::for_write(self, version, scheduled);
        for piece in pieces {
            if !piece.is_empty() && fetched.land(piece.clone()).await.is_err() {
                return;
            }
        }
        let _ = fetched.finish().await;
    }
}

#[cfg(all(test, feature = "shuttle"))]
mod shuttle_tests {
    use std::num::NonZeroU32;

    use bytes::Bytes;
    use shuttle::future::block_on;

    use super::*;
    use crate::cache::policy::{ClockPolicy, FetchRuns, FixedPlacementPolicy, PlacementPolicy};
    use crate::cache::storage::CacheFiles;
    use crate::cache::storage::index::Location;
    use crate::io::sync::{Arc, thread};
    use crate::io::test_schedule::TestSchedule;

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
                .try_read_memory(b"chunked", "v1", total_len as u64, 0..total_len as u64)
                .unwrap();
            assert_eq!(got.as_ref(), expected.as_slice());
            assert!(cache.in_flight.is_empty());
        });
    }

    #[test]
    fn admit_written_spills_to_disk_when_memory_is_pinned_under_clock_policy() {
        TestSchedule::iterations(200, || {
            let memory = NonZeroU32::new(1).unwrap();
            let disk =
                CacheFiles::in_memory(NonZeroU32::new(4).unwrap(), NonZeroU32::MIN, 4).unwrap();
            let policy = Arc::new(ClockPolicy::new(memory, NonZeroU32::new(4)));
            let cache = ObjectCache::new(memory, disk, policy).unwrap();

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
        TestSchedule::iterations(200, || {
            let memory = NonZeroU32::new(4).unwrap();
            let disk =
                CacheFiles::in_memory(NonZeroU32::new(4).unwrap(), NonZeroU32::MIN, 4).unwrap();
            let policy: Arc<dyn PlacementPolicy> = Arc::new(FixedPlacementPolicy::new(
                crate::cache::policy::TierSizes::new(memory, NonZeroU32::new(4)),
                Admit::Disk,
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
        });
    }
}
