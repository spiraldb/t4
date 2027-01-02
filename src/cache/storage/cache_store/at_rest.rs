use std::time::Duration;
use std::time::Instant;

use super::ObjectCache;
use crate::PAGE_SIZE;
use crate::PAGE_SIZE_U64;
use crate::cache::BLOCK_SIZE;
use crate::cache::BLOCK_SIZE_U64;
use crate::cache::CacheMode;
use crate::cache::CacheStats;
use crate::cache::ChunkId;
use crate::cache::policy::Tier;
use crate::cache::stats::NetworkStats;
use crate::cache::storage::chunks::ChunkAtRestError;
#[cfg(all(
    feature = "object-store",
    any(all(unix, test, feature = "shuttle"), feature = "__fuzz")
))]
use crate::cache::storage::disk::VersionBytes;
use crate::cache::storage::index::Location;
#[cfg(all(unix, feature = "__fuzz"))]
use crate::cache::storage::persistence::LogBase;
use crate::io::sync::thread;

#[derive(Debug, PartialEq, Eq)]
pub(in crate::cache) enum AtRestError {
    BlockInFlight,
    ProvisionalRead,
    ChunkHeld { tier: Tier, chunk: ChunkId },
    ChunkReleasing { tier: Tier, chunk: ChunkId },
    Invariant(String),
}

impl AtRestError {
    pub(super) fn from_chunk(tier: Tier, error: ChunkAtRestError) -> Self {
        match error {
            ChunkAtRestError::Held(chunk) => Self::ChunkHeld { tier, chunk },
            ChunkAtRestError::Releasing(chunk) => Self::ChunkReleasing { tier, chunk },
            ChunkAtRestError::Invariant(message) => {
                Self::Invariant(format!("{} {message}", tier.name()))
            }
        }
    }

    /// True for wind-down states left by cancelled reads after all caller mutations and shared
    /// session frames have settled (`check_at_rest` does not lock across tables, so concurrent
    /// mutations such as version retirement are not at rest).
    pub(super) fn is_transient(&self) -> bool {
        matches!(
            self,
            Self::BlockInFlight
                | Self::ProvisionalRead
                | Self::ChunkHeld { .. }
                | Self::ChunkReleasing { .. }
        )
    }
}

impl std::error::Error for AtRestError {}

impl std::fmt::Display for AtRestError {
    #[expect(
        clippy::use_debug,
        reason = "The diagnostic includes the typed chunk identifier."
    )]
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::BlockInFlight => f.write_str("a block is still in flight"),
            Self::ProvisionalRead => f.write_str("a read still holds a provisional version"),
            Self::ChunkHeld { tier, chunk } => {
                write!(f, "{} {chunk:?} is held", tier.name())
            }
            Self::ChunkReleasing { tier, chunk } => {
                write!(f, "{} {chunk:?} is releasing", tier.name())
            }
            Self::Invariant(message) => f.write_str(message),
        }
    }
}

impl ObjectCache {
    #[cfg(all(unix, feature = "__fuzz"))]
    pub(super) fn restore_and_check(
        &self,
        base: &LogBase,
    ) -> Result<Vec<(Tier, ChunkId)>, AtRestError> {
        base.restore_paths(&self.tiers.paths);
        self.tiers.restore_blocks(base.versions());
        self.check_at_rest()
    }

    /// A build after a kill now would serve each block the log names from the chunk it names:
    /// that chunk must hold what `expected` gives for the block's version and range.
    #[cfg(all(
        feature = "object-store",
        any(all(unix, test, feature = "shuttle"), feature = "__fuzz")
    ))]
    pub(in crate::cache) async fn check_what_a_kill_keeps(
        &self,
        expected: &VersionBytes<'_>,
    ) -> Result<(), String> {
        self.check_replay_bytes(expected).await?;
        self.wait_for_disk_writes();
        self.check_replay_bytes(expected).await
    }

    #[cfg(all(
        feature = "object-store",
        any(all(unix, test, feature = "shuttle"), feature = "__fuzz")
    ))]
    async fn check_replay_bytes(&self, expected: &VersionBytes<'_>) -> Result<(), String> {
        let Some(disk) = &self.tiers.disk else {
            return Ok(());
        };
        disk.files.check_replay_bytes(expected).await
    }

    /// Waits for fetches and I/O holds to drain after caller mutations and shared sessions settle.
    /// A zero timeout requests one check. Invariant errors always return immediately.
    pub(in crate::cache) fn wait_until_at_rest(
        &self,
        timeout: Duration,
    ) -> Result<Vec<(Tier, ChunkId)>, AtRestError> {
        if timeout.is_zero() {
            return self.check_at_rest();
        }
        #[cfg(not(all(feature = "shuttle", any(test, t4_simulated))))]
        let mut yields_left = 4;
        let start = Instant::now();
        loop {
            match self.check_at_rest() {
                Err(error) if error.is_transient() && start.elapsed() < timeout => {
                    #[cfg(all(feature = "shuttle", any(test, t4_simulated)))]
                    thread::yield_now();
                    #[cfg(not(all(feature = "shuttle", any(test, t4_simulated))))]
                    if yields_left > 0 {
                        yields_left -= 1;
                        thread::yield_now();
                    } else {
                        thread::sleep(
                            Duration::from_micros(250).min(timeout.saturating_sub(start.elapsed())),
                        );
                    }
                }
                result => return result,
            }
        }
    }

    /// Bounded-yield Shuttle counterpart to [`Self::wait_until_at_rest`]; requires caller
    /// mutations and shared session frames to have settled, failing fast on `Invariant`.
    #[cfg(all(
        feature = "shuttle",
        any(
            test,
            all(unix, feature = "object-store", feature = "__fuzz", t4_simulated)
        )
    ))]
    pub(in crate::cache) fn yield_until_at_rest(
        &self,
        max_yields: u32,
    ) -> Result<Vec<(Tier, ChunkId)>, AtRestError> {
        for _ in 0..max_yields {
            match self.check_at_rest() {
                Err(error) if error.is_transient() => thread::yield_now(),
                result => return result,
            }
        }
        self.check_at_rest()
    }

    pub(in crate::cache) fn check_at_rest(&self) -> Result<Vec<(Tier, ChunkId)>, AtRestError> {
        self.wait_for_disk_writes();
        // A fetch or a provisional read can still commit a path, so the path check comes after.
        if !self.in_flight.is_empty() {
            return Err(AtRestError::BlockInFlight);
        }
        if self.tiers.paths.has_provisional_reads() {
            return Err(AtRestError::ProvisionalRead);
        }
        let live = self
            .tiers
            .paths
            .check_at_rest()
            .map_err(AtRestError::Invariant)?;
        let mut memory = self
            .tiers
            .memory
            .blocks_at_rest()
            .map_err(|error| AtRestError::from_chunk(Tier::Memory, error))?;
        let mut disk = match &self.tiers.disk {
            Some(disk) => disk
                .files
                .check_chunks_at_rest()
                .map_err(|error| AtRestError::from_chunk(Tier::Disk, error))?,
            None => Vec::new(),
        };
        let mut in_use = Vec::new();
        let log = self.tiers.log_changes();
        for (block, location) in self.tiers.blocks.entries() {
            let id = block.file_version();
            let file_size = self
                .tiers
                .paths
                .version_meta(id)
                .map(|entry| entry.metadata().2.size())
                .or_else(|| log.as_ref().and_then(|log| log.retained_version_size(id)));
            let Some(file_size) = file_size else {
                return Err(AtRestError::Invariant(format!(
                    "Neither the path table nor the log names the version of {block:?} at {location:?}"
                )));
            };
            let block_offset = u64::from(block.index()) * BLOCK_SIZE_U64;
            if block_offset >= file_size {
                return Err(AtRestError::Invariant(format!(
                    "{block:?} at {location:?} starts at offset {block_offset} >= file size {file_size}"
                )));
            }
            let (chunks, tier, chunk) = match location {
                Location::Memory(chunk) => (&mut memory, Tier::Memory, chunk),
                Location::Disk(chunk) => (&mut disk, Tier::Disk, chunk),
            };
            in_use.push((tier, chunk));
            // Taken, so that a second entry naming the chunk finds none.
            let held = chunks
                .get_mut(chunk.index() as usize)
                .and_then(Option::take);
            if held != Some(block) {
                return Err(AtRestError::Invariant(format!(
                    "{block:?} is at {location:?}, which holds {held:?}"
                )));
            }
            // A memory fill initializes at least the block's page-aligned file extent. Disk
            // publication and restore both set the length in the chunk table to a full block.
            let min_memory_len = (file_size - block_offset)
                .min(BLOCK_SIZE_U64)
                .next_multiple_of(PAGE_SIZE_U64) as usize;
            let len = match location {
                Location::Memory(chunk) => self
                    .tiers
                    .memory
                    .read_from_table(chunk, block)
                    .map(|reader| reader.write_len() as usize),
                Location::Disk(chunk) => self
                    .tiers
                    .disk()
                    .files
                    .read_chunk_handle(chunk, block)
                    .map(|reader| reader.initialized_len() as usize),
            };
            let valid = len.is_some_and(|len| match tier {
                Tier::Memory => {
                    (min_memory_len..=BLOCK_SIZE).contains(&len) && len.is_multiple_of(PAGE_SIZE)
                }
                Tier::Disk => len == BLOCK_SIZE,
            });
            if !valid {
                return Err(AtRestError::Invariant(format!(
                    "{block:?} at {location:?} has invalid initialized length {len:?} (min {min_memory_len})"
                )));
            }
        }
        drop(log);
        for (tier, chunks) in [(Tier::Memory, memory), (Tier::Disk, disk)] {
            if let Some((index, block)) = (0..)
                .zip(chunks)
                .find_map(|(index, block)| Some((index, block?)))
            {
                return Err(AtRestError::Invariant(format!(
                    "{} chunk {index} holds {block:?}, which no entry names",
                    tier.name()
                )));
            }
        }
        self.check_policy_occupied_at_rest(&in_use)
            .map_err(AtRestError::Invariant)?;
        self.check_gauges(&in_use, live)?;
        Ok(in_use)
    }

    fn check_gauges(&self, in_use: &[(Tier, ChunkId)], live: usize) -> Result<(), AtRestError> {
        // ObjectCache owns only local counters. Exercise the public conversions too.
        let stats = CacheStats::new(
            CacheMode::InProcess,
            self.stats(),
            NetworkStats {
                bytes_in_flight: 0,
                gets_waiting: 0,
                remote_gets: 0,
                remote_bytes_read: 0,
            },
        );
        let memory = in_use
            .iter()
            .filter(|(tier, _)| *tier == Tier::Memory)
            .count();
        let disk = in_use.len() - memory;
        // The chunk scan rejects all held readers before this check.
        if stats.in_flight_blocks() != 0
            || stats.memory_used_bytes() != memory as u64 * BLOCK_SIZE_U64
            || stats.disk_used_bytes() != disk as u64 * BLOCK_SIZE_U64
            || stats.tracked_paths() != live
            || stats.memory_pinned_bytes() != 0
        {
            return Err(AtRestError::Invariant(format!(
                "at rest expected {memory} memory chunks, {disk} disk chunks, no pins, {live} paths and no claims, got {stats:?}"
            )));
        }
        Ok(())
    }

    /// Verifies that every live chunk in `in_use` is marked occupied in `PlacementPolicy` (no
    /// leaked un-evictable chunk) and every occupied bit in the policy names a valid unique chunk
    /// below `chunk_count` (where any extra bit not in `in_use` was already verified free in
    /// `FreeChunks` by `blocks_at_rest` above, from non-eviction unpublishes such as version
    /// retirement, disk-to-memory promotion, or disk-read error eviction).
    #[cfg(any(test, feature = "__fuzz", feature = "simulation"))]
    fn check_policy_occupied_at_rest(&self, in_use: &[(Tier, ChunkId)]) -> Result<(), String> {
        let mut tiers_to_check = vec![(Tier::Memory, self.tiers.memory.chunk_count())];
        if let Some(disk) = &self.tiers.disk {
            tiers_to_check.push((Tier::Disk, disk.files.chunk_count()));
        }
        for (tier, chunk_count) in tiers_to_check {
            let Some(mut policy_chunks) = self.tiers.placement.occupied_chunks_at_rest(tier) else {
                continue;
            };
            policy_chunks.sort_unstable_by_key(|chunk| chunk.index());
            for window in policy_chunks.windows(2) {
                if window[0] == window[1] {
                    return Err(format!(
                        "{tier:?} policy occupied bitmap lists {:?} twice",
                        window[0]
                    ));
                }
            }
            if let Some(&out_of_range) = policy_chunks
                .iter()
                .find(|chunk| chunk.index() >= chunk_count)
            {
                return Err(format!(
                    "{tier:?} policy occupied bitmap marks {out_of_range:?} >= chunk_count {chunk_count}"
                ));
            }
            for &(used_tier, chunk) in in_use {
                if used_tier == tier
                    && policy_chunks
                        .binary_search_by_key(&chunk.index(), |c| c.index())
                        .is_err()
                {
                    return Err(format!(
                        "{tier:?} {chunk:?} holds a live block in in_use, yet placement policy marks it unoccupied (policy={policy_chunks:?})"
                    ));
                }
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::num::NonZeroU32;

    use super::*;
    use crate::cache::BlockKey;
    use crate::cache::policy::ClockPolicy;
    use crate::io::sync::Arc;
    use crate::io::test_schedule::TestSchedule;
    use crate::io::time::Clock;

    #[test]
    fn wait_until_at_rest_allows_a_provisional_read_to_end() {
        TestSchedule::check(|| {
            let mem = NonZeroU32::MIN;
            let cache = ObjectCache::open(
                mem.get(),
                None,
                Arc::new(ClockPolicy::new(mem.get(), None)),
                None,
                Clock::default(),
                #[cfg(feature = "simulation")]
                None,
            )
            .unwrap();
            let (_, lease) = cache
                .resolve_provisional(b"cold", Some("v1"), 4096)
                .unwrap();
            let lease = lease.unwrap();
            let error = cache.check_at_rest().unwrap_err();
            assert_eq!(error, AtRestError::ProvisionalRead);
            assert!(error.is_transient());

            let worker = thread::spawn(move || drop(lease));
            assert_eq!(cache.wait_until_at_rest(Duration::from_secs(5)), Ok(vec![]));
            worker.join().unwrap();
        });
    }

    #[test]
    fn check_at_rest_rejects_blocks_past_eof_and_under_initialized_memory_chunks() {
        TestSchedule::once(|| {
            let make_cache = || {
                let mem = NonZeroU32::new(4).unwrap();
                ObjectCache::open(
                    mem.get(),
                    None,
                    Arc::new(ClockPolicy::new(mem.get(), None)),
                    None,
                    Clock::default(),
                    #[cfg(feature = "simulation")]
                    None,
                )
                .unwrap()
            };

            // 1. Register a 3-page (9 KiB) file version, then publish a memory chunk initialized
            //    to only 1 page (4 KiB < 12 KiB minimum page-aligned extent).
            let cache = make_cache();
            let file = cache.resolve(b"short-ram", Some("v1"), 9000).unwrap();
            let block0 = BlockKey::new(file.version.id(), 0);
            let writer = cache.tiers.memory.allocate().unwrap();
            let (buf0, lent0) =
                writer.lend_for_read(&cache.tiers.memory, NonZeroU32::new(4096).unwrap());
            let chunk0 = lent0.publish(buf0, block0).chunk();
            let _ = cache.tiers.blocks.insert(block0, Location::Memory(chunk0));
            let err = cache.check_at_rest().unwrap_err();
            assert!(
                matches!(&err, AtRestError::Invariant(msg) if msg.contains("invalid initialized length")),
                "expected short RAM length invariant failure, got {err:?}"
            );

            // 2. Publish block index 1 (offset 1 MiB >= 9000-byte file size).
            let cache = make_cache();
            let file = cache.resolve(b"oob-block", Some("v1"), 9000).unwrap();
            let oob_block = BlockKey::new(file.version.id(), 1);
            let writer = cache.tiers.memory.allocate().unwrap();
            let (buf1, lent1) =
                writer.lend_for_read(&cache.tiers.memory, NonZeroU32::new(4096).unwrap());
            let chunk1 = lent1.publish(buf1, oob_block).chunk();
            let _ = cache
                .tiers
                .blocks
                .insert(oob_block, Location::Memory(chunk1));
            let err = cache.check_at_rest().unwrap_err();
            assert!(
                matches!(&err, AtRestError::Invariant(msg) if msg.contains(">= file size")),
                "expected block_offset >= file_size invariant failure, got {err:?}"
            );
        });
    }
}
