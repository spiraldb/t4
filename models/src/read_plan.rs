#![expect(
    clippy::cast_possible_truncation,
    reason = "The workload uses bounded sizes and low bits for sample data."
)]
#![expect(
    clippy::expect_used,
    reason = "An unexpected result fails the scenario."
)]
use std::num::NonZeroU8;
use std::ops::Range;

use arbitrary::Unstructured;

use crate::BLOCK_SIZE;

/// Store-agnostic representation of `t4::__internal::policy::BlockSource` for read-plan oracle verification.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ModelBlockSource {
    Memory,
    Disk,
    Remote,
    InFlight { requests: u32 },
}

/// Store-agnostic representation of `t4::__internal::policy::PlannedGet`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ModelPlannedGet {
    blocks: Range<u32>,
    race: NonZeroU8,
}

impl ModelPlannedGet {
    pub fn new(blocks: Range<u32>, race: NonZeroU8) -> Self {
        Self { blocks, race }
    }

    pub fn once(blocks: Range<u32>) -> Self {
        Self::new(blocks, NonZeroU8::MIN)
    }

    pub fn blocks(&self) -> Range<u32> {
        self.blocks.clone()
    }

    pub fn race(&self) -> NonZeroU8 {
        self.race
    }
}

/// Independent per-block bitmap oracle for `LocatedRead::accepts`.
///
/// Unlike `t4`'s sorted-interval `partition_point` check, this oracle directly marks a per-block
/// bitmap across `0..file_blocks`, checking bounds, non-emptiness, disjointness, in-flight race
/// counts, and complete remote-block coverage.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ReadPlanOracle {
    file_size: u64,
    first_block: u32,
    sources: Vec<ModelBlockSource>,
}

impl ReadPlanOracle {
    pub fn new(file_size: u64, first_block: u32, sources: Vec<ModelBlockSource>) -> Self {
        Self {
            file_size,
            first_block,
            sources,
        }
    }

    pub fn file_size(&self) -> u64 {
        self.file_size
    }

    pub fn first_block(&self) -> u32 {
        self.first_block
    }

    pub fn sources(&self) -> &[ModelBlockSource] {
        &self.sources
    }

    pub fn file_blocks(&self) -> u32 {
        u32::try_from(self.file_size.div_ceil(BLOCK_SIZE))
            .expect("model file block count fits in u32")
    }

    /// Byte range of `block` within a file of `self.file_size` bytes.
    pub fn block_bytes(&self, block: u32) -> Range<u64> {
        let start = u64::from(block) * BLOCK_SIZE;
        start.min(self.file_size)..(start + BLOCK_SIZE).min(self.file_size)
    }

    /// Evaluates whether `gets` is an acceptable read plan using a per-block bitmap.
    pub fn accepts_bitmap(&self, gets: &[ModelPlannedGet]) -> bool {
        let total_blocks = self.file_blocks();
        let mut covered = vec![false; total_blocks as usize];

        for get in gets {
            let range = get.blocks();
            if range.start >= range.end || range.end > total_blocks {
                return false;
            }
            for block in range {
                let slot = &mut covered[block as usize];
                if *slot {
                    return false;
                }
                *slot = true;
                if let Some(ModelBlockSource::InFlight { requests }) = self.source(block)
                    && u32::from(get.race().get()) <= requests
                {
                    return false;
                }
            }
        }

        for (offset, &source) in self.sources.iter().enumerate() {
            if source == ModelBlockSource::Remote {
                let block = self.first_block + offset as u32;
                if !covered.get(block as usize).copied().unwrap_or(false) {
                    return false;
                }
            }
        }

        true
    }

    /// Generates a diverse candidate plan (valid minimal, valid widened/merged/reordered,
    /// valid in-flight race, or targeted invalid mutations) for testing `accepts`.
    pub fn arbitrary_candidate_plan(
        &self,
        u: &mut Unstructured<'_>,
    ) -> arbitrary::Result<Vec<ModelPlannedGet>> {
        let total = self.file_blocks();
        let kind = u.choose_index(8)?;
        match kind {
            // Minimal exact remote runs (valid, optionally shuffled and with random race >= 1).
            0 => {
                let mut gets = self.minimal_remote_runs(u)?;
                Self::shuffle(u, &mut gets)?;
                Ok(gets)
            }
            // Valid widened / merged plan over Memory/Disk hits and outer file blocks.
            1 => self.valid_widened_plan(u),
            // Valid or invalid plan that explicitly covers an InFlight block with chosen racer count.
            2 => {
                let mut gets = self.minimal_remote_runs(u)?;
                if let Some((index, requests)) = self.first_in_flight() {
                    let block = self.first_block + index as u32;
                    let race_u8 = match u.choose_index(3)? {
                        0 => u8::try_from(requests).unwrap_or(u8::MAX).max(1),
                        1 => u8::try_from(requests.saturating_add(1))
                            .unwrap_or(u8::MAX)
                            .max(1),
                        _ => u.int_in_range(1..=4)?,
                    };
                    gets.push(ModelPlannedGet::new(
                        block..block + 1,
                        NonZeroU8::new(race_u8).expect("non-zero"),
                    ));
                }
                Self::shuffle(u, &mut gets)?;
                Ok(gets)
            }
            // Invalid mutation: drop one remote GET (missing remote block).
            3 => {
                let mut gets = self.minimal_remote_runs(u)?;
                if !gets.is_empty() {
                    let drop_at = u.choose_index(gets.len())?;
                    gets.remove(drop_at);
                }
                Ok(gets)
            }
            // Invalid mutation: add an overlapping GET.
            4 => {
                let mut gets = self.minimal_remote_runs(u)?;
                if total > 0 {
                    let start = u.int_in_range(0..=total - 1)?;
                    let end = u.int_in_range(start + 1..=total)?;
                    gets.push(ModelPlannedGet::once(start..end));
                }
                Ok(gets)
            }
            // Invalid mutation: add an out-of-bounds GET (including huge u32::MAX end).
            5 => {
                let mut gets = self.minimal_remote_runs(u)?;
                let oob = if u.arbitrary()? {
                    total..total.saturating_add(1)
                } else {
                    total.saturating_sub(1)..u32::MAX
                };
                gets.push(ModelPlannedGet::once(oob));
                Ok(gets)
            }
            // Invalid mutation: add an empty or inverted GET.
            6 => {
                let mut gets = self.minimal_remote_runs(u)?;
                let at = u.int_in_range(0..=total)?;
                let empty = if u.arbitrary()? {
                    at..at
                } else {
                    at.saturating_add(1)..at
                };
                gets.push(ModelPlannedGet::once(empty));
                Ok(gets)
            }
            // Arbitrary unstructured GET list.
            _ => {
                let count = u.int_in_range(0..=5)?;
                let upper = total.saturating_add(2);
                let mut gets = Vec::with_capacity(count);
                for _ in 0..count {
                    let start = u.int_in_range(0..=upper)?;
                    let end = u.int_in_range(0..=upper)?;
                    let race = NonZeroU8::new(u.int_in_range(1..=4)?).expect("1..=4");
                    gets.push(ModelPlannedGet::new(start..end, race));
                }
                Ok(gets)
            }
        }
    }

    fn source(&self, block: u32) -> Option<ModelBlockSource> {
        let offset = block.checked_sub(self.first_block)?;
        self.sources.get(offset as usize).copied()
    }

    fn first_in_flight(&self) -> Option<(usize, u32)> {
        self.sources
            .iter()
            .enumerate()
            .find_map(|(idx, &src)| match src {
                ModelBlockSource::InFlight { requests } => Some((idx, requests)),
                _ => None,
            })
    }

    fn minimal_remote_runs(
        &self,
        u: &mut Unstructured<'_>,
    ) -> arbitrary::Result<Vec<ModelPlannedGet>> {
        let mut gets = Vec::new();
        let mut idx = 0usize;
        while idx < self.sources.len() {
            if self.sources[idx] != ModelBlockSource::Remote {
                idx += 1;
                continue;
            }
            let start = self.first_block + idx as u32;
            while idx < self.sources.len() && self.sources[idx] == ModelBlockSource::Remote {
                idx += 1;
            }
            let end = self.first_block + idx as u32;
            let race = NonZeroU8::new(u.int_in_range(1..=3)?).expect("1..=3");
            gets.push(ModelPlannedGet::new(start..end, race));
        }
        Ok(gets)
    }

    fn valid_widened_plan(
        &self,
        u: &mut Unstructured<'_>,
    ) -> arbitrary::Result<Vec<ModelPlannedGet>> {
        let total = self.file_blocks();
        if total == 0 {
            return Ok(Vec::new());
        }
        // Build contiguous runs of blocks that may be fetched without violating in-flight races,
        // optionally merging across Memory/Disk/unasked blocks.
        let mut gets = Vec::new();
        let mut block = 0u32;
        while block < total {
            let must_cover = self.source(block) == Some(ModelBlockSource::Remote);
            let is_in_flight =
                matches!(self.source(block), Some(ModelBlockSource::InFlight { .. }));
            if is_in_flight {
                block += 1;
                continue;
            }
            let include = must_cover || u.ratio(1u8, 3u8)?;
            if !include {
                block += 1;
                continue;
            }
            let start = block;
            block += 1;
            while block < total {
                if matches!(self.source(block), Some(ModelBlockSource::InFlight { .. })) {
                    break;
                }
                let next_remote = self.source(block) == Some(ModelBlockSource::Remote);
                if next_remote || u.arbitrary()? {
                    block += 1;
                } else {
                    break;
                }
            }
            let race = NonZeroU8::new(u.int_in_range(1..=2)?).expect("1..=2");
            gets.push(ModelPlannedGet::new(start..block, race));
        }
        Self::shuffle(u, &mut gets)?;
        Ok(gets)
    }

    fn shuffle<T>(u: &mut Unstructured<'_>, items: &mut [T]) -> arbitrary::Result<()> {
        for i in (1..items.len()).rev() {
            let j = u.choose_index(i + 1)?;
            items.swap(i, j);
        }
        Ok(())
    }
}
