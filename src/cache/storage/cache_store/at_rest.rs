#[cfg(all(
    feature = "object-store",
    any(all(unix, test, feature = "shuttle"), feature = "__fuzz")
))]
use crate::cache::storage::disk::VersionBytes;
use std::time::{Duration, Instant};

use super::ObjectCache;
use crate::PAGE_SIZE;
use crate::cache::policy::Tier;
use crate::cache::storage::chunks::ChunkAtRestError;
use crate::cache::storage::index::Location;
use crate::cache::{BLOCK_SIZE, ChunkId};

#[derive(Debug, PartialEq, Eq)]
pub(in crate::cache) enum AtRestError {
    BlockInFlight,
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
            Self::BlockInFlight | Self::ChunkHeld { .. } | Self::ChunkReleasing { .. }
        )
    }
}

impl std::error::Error for AtRestError {}

impl std::fmt::Display for AtRestError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::BlockInFlight => f.write_str("a block is still in flight"),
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
        base: &crate::cache::storage::persistence::LogBase,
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

    /// Waits for cancelled-read fetches and I/O holds to drain once caller mutations and shared
    /// session frames have settled, failing immediately on `AtRestError::Invariant`.
    pub(in crate::cache) fn wait_until_at_rest(
        &self,
        timeout: Duration,
    ) -> Result<Vec<(Tier, ChunkId)>, AtRestError> {
        let start = Instant::now();
        loop {
            match self.check_at_rest() {
                Err(error) if error.is_transient() && start.elapsed() < timeout => {
                    crate::io::sync::thread::yield_now();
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
                Err(error) if error.is_transient() => crate::io::sync::thread::yield_now(),
                result => return result,
            }
        }
        self.check_at_rest()
    }

    pub(in crate::cache) fn check_at_rest(&self) -> Result<Vec<(Tier, ChunkId)>, AtRestError> {
        self.wait_for_disk_writes();
        self.tiers
            .paths
            .check_at_rest()
            .map_err(AtRestError::Invariant)?;
        if !self.in_flight.is_empty() {
            return Err(AtRestError::BlockInFlight);
        }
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
            if !self.tiers.paths.contains_id(id)
                && !log.as_ref().is_some_and(|log| log.retains_version(id))
            {
                return Err(AtRestError::Invariant(format!(
                    "Neither the path table nor the log names the version of {block:?} at {location:?}"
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
            // A memory fill can stop at the last whole page. Disk publication and
            // restore both set the length in the chunk table to a full block.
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
                Tier::Memory => (1..=BLOCK_SIZE).contains(&len) && len.is_multiple_of(PAGE_SIZE),
                Tier::Disk => len == BLOCK_SIZE,
            });
            if !valid {
                return Err(AtRestError::Invariant(format!(
                    "{block:?} at {location:?} has invalid initialized length {len:?}"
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
        #[cfg(any(test, feature = "__fuzz", feature = "simulation"))]
        self.check_policy_occupied_at_rest(&in_use)
            .map_err(AtRestError::Invariant)?;
        Ok(in_use)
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
