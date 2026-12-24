use bytes::Bytes;

use crate::cache::policy::{Admit, BlockWrite};
use crate::cache::storage::FileVersion;
use crate::cache::{BLOCK_SIZE_U64, BlockKey};

use super::ObjectCache;
use super::fill::FetchedBlocks;

impl ObjectCache {
    #[cfg(feature = "object-store")]
    pub(in crate::cache) fn begin_write_admission(&self, path: &[u8]) -> u64 {
        self.tiers.paths.begin_write_admission(path)
    }

    #[cfg(feature = "object-store")]
    pub(in crate::cache) fn cancel_write_admission(&self, path: &[u8]) {
        self.tiers.paths.cancel_write_admission(path);
    }

    /// Resolves and publishes `path` under a fresh `FileVersionId` in `PathTable` when `ticket`
    /// remains unrevoked (retiring any prior committed or provisional version in place and
    /// queueing `LogEntry::Path` in memory with no disk I/O unless `Free` records are pending)
    /// before write-through block admission begins.
    #[cfg(feature = "object-store")]
    pub(in crate::cache) fn begin_admit_written(
        &self,
        path: &[u8],
        e_tag: &str,
        size: u64,
        ticket: Option<u64>,
    ) -> Option<FileVersion> {
        self.tiers.resolve_fresh_write(path, e_tag, size, ticket)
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
        let Ok(version) = self.tiers.resolve_for_write(path, e_tag, size) else {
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
        const WRITE_WINDOW_BLOCKS: u32 = 64;

        let size = version.size();
        let block_count =
            u32::try_from(size.div_ceil(BLOCK_SIZE_U64)).expect("cacheable file blocks fit a u32");
        if block_count == 0 {
            return;
        }
        if block_count == 1 {
            let key = BlockKey::new(version.id(), 0);
            if self.tiers.blocks.get(key).is_some() {
                return;
            }
            let admit = self
                .tiers
                .placement
                .on_write(&BlockWrite::new(key, size, path));
            if matches!(admit, Admit::Discard | Admit::Bypass) {
                return;
            }
            let Ok(claim) = self.in_flight.claim(key, admit) else {
                return;
            };
            if let Some(cached) = self.tiers.blocks.get(key) {
                claim.ended(Some(cached));
                return;
            }
            let mut fetched = FetchedBlocks::for_single_write(self, version, admit, claim);
            for piece in pieces {
                if !piece.is_empty() && fetched.land(piece.clone()).await.is_err() {
                    return;
                }
            }
            let _ = fetched.finish().await;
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
                cursor.skip(window_len);
                first = end_block;
                continue;
            }

            let mut fetched =
                FetchedBlocks::for_write(self, version, first, window_start..window_end, scheduled);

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
                    .try_read_memory(b"multi-window", "v1", total_len as u64, start..end)
                    .expect("admitted across 64-block window boundary");
                assert_eq!(got.as_ref(), &expected[start as usize..end as usize]);
            }
            assert!(cache.in_flight.is_empty());
        });
    }
}
