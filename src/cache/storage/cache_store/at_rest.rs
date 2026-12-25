#[cfg(all(
    feature = "object-store",
    any(all(unix, test, feature = "shuttle"), feature = "__fuzz")
))]
use std::ops::Range;
use std::time::{Duration, Instant};

#[cfg(all(
    feature = "object-store",
    any(all(unix, test, feature = "shuttle"), feature = "__fuzz")
))]
use bytes::Bytes;

use super::ObjectCache;
#[cfg(all(
    feature = "object-store",
    any(all(unix, test, feature = "shuttle"), feature = "__fuzz")
))]
use crate::cache::BLOCK_SIZE_U64;
use crate::cache::ChunkId;
use crate::cache::policy::Tier;
use crate::cache::storage::chunks::ChunkAtRestError;
use crate::cache::storage::index::Location;

/// Expected bytes for a persisted block range (`None` for unknown versions, and for locally
/// retired versions when the caller models retirement).
#[cfg(all(
    feature = "object-store",
    any(all(unix, test, feature = "shuttle"), feature = "__fuzz")
))]
pub type VersionBytes<'a> = dyn Fn(&[u8], &str, u64, Range<u64>) -> Option<Bytes> + 'a;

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
    pub(in crate::cache) fn is_transient(&self) -> bool {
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
        let Some(log) = disk.files.log() else {
            return Ok(());
        };
        let base = log.replay().ok_or_else(|| {
            "the log no longer replays: a build after a kill would start cold".to_owned()
        })?;
        for version in base.versions() {
            let size = version.version().size();
            for &(index, chunk) in version.blocks() {
                let named = || {
                    let path = String::from_utf8_lossy(version.path());
                    let e_tag = version.e_tag();
                    format!("{chunk:?}, named for block {index} of {path} at e-tag {e_tag}")
                };
                let start = u64::from(index) * BLOCK_SIZE_U64;
                let range = start..size.min(start + BLOCK_SIZE_U64);
                let want = expected(version.path(), version.e_tag(), size, range)
                    .ok_or_else(|| format!("{}: unknown or locally retired version", named()))?;
                let held = (disk.files.read_whole_chunk(chunk).await)
                    .map_err(|error| format!("{}: {error}", named()))?;
                if held.as_slice()[..want.len()] != want[..] {
                    // A writer can flush Free and reuse this chunk between replay and read.
                    // Reject the mismatch if the log still names the same block.
                    if log.replay().is_some_and(|now| {
                        now.versions().iter().all(|v| {
                            v.version() != version.version()
                                || !v.blocks().contains(&(index, chunk))
                        })
                    }) {
                        continue;
                    }
                    return Err(format!("{} holds other bytes", named()));
                }
            }
        }
        Ok(())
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
                .chunks()
                .blocks_at_rest()
                .map_err(|error| AtRestError::from_chunk(Tier::Disk, error))?,
            None => Vec::new(),
        };
        let mut in_use = Vec::new();
        for (block, location) in self.tiers.blocks.entries() {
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
        }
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
        #[cfg(any(test, feature = "__fuzz"))]
        self.check_policy_occupied_at_rest(&in_use)
            .map_err(AtRestError::Invariant)?;
        Ok(in_use)
    }

    /// Verifies that every live chunk in `in_use` is marked occupied in `PlacementPolicy` (no
    /// leaked un-evictable chunk) and every occupied bit in the policy names a valid unique chunk
    /// below `chunk_count` (where any extra bit not in `in_use` was already verified free in
    /// `FreeChunks` by `blocks_at_rest` above, from non-eviction unpublishes such as version
    /// retirement, disk-to-memory promotion, or disk-read error eviction).
    #[cfg(any(test, feature = "__fuzz"))]
    fn check_policy_occupied_at_rest(&self, in_use: &[(Tier, ChunkId)]) -> Result<(), String> {
        let mut tiers_to_check = vec![(Tier::Memory, self.tiers.memory.chunk_count())];
        if let Some(disk) = &self.tiers.disk {
            tiers_to_check.push((Tier::Disk, disk.files.chunks().chunk_count()));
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
