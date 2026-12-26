//! Both Shuttle tests and the fuzz target decode scripts here.

use super::*;
use SharedOperation::*;
use arbitrary::{Arbitrary, Unstructured};
#[cfg(test)]
use arbtest::arbitrary;

const BLOCK: u64 = crate::cache::BLOCK_SIZE_U64;
const PAGE: u64 = crate::PAGE_SIZE_U64;

impl SharedScenario {
    const MOST_OPERATIONS: usize = 32;
    const FILES: usize = Model::FILES;
    const CACHE_FILES: usize = 3;
    const PROCESSES: usize = 4;
}

impl<'a> Arbitrary<'a> for SharedScenario {
    fn arbitrary(u: &mut Unstructured<'a>) -> arbitrary::Result<Self> {
        if u.ratio(1, 4)? {
            return Self::compact(u);
        }
        let settings = Self::settings(u)?;
        let mut operations = (0..Self::FILES)
            .map(|file| {
                Ok(SharedOperation::WriteBehind {
                    file,
                    size: Some(Self::size(u)?),
                })
            })
            .collect::<arbitrary::Result<Vec<_>>>()?;
        while !u.is_empty() && operations.len() < Self::MOST_OPERATIONS {
            operations.push(Self::operation(u)?);
        }
        Ok(Self::new(settings, operations))
    }
}

impl SharedScenario {
    /// Tiers that hold every block a script fetches, so its fetches are counted; a memory tier
    /// of 16 chunks, the least that writes the disk in batches of 16; or small ones, so that
    /// eviction, moves to disk and promotions start within a few reads.
    fn settings(u: &mut Unstructured<'_>) -> arbitrary::Result<SharedSettings> {
        let (memory_blocks, disk_blocks) = match u.int_in_range(0..=2)? {
            0 => (64, 64),
            1 => (16, 64),
            _ => (u.int_in_range(1..=4)?, u.int_in_range(1..=6)?),
        };
        let mut settings = SharedSettings::new(u.int_in_range(2..=Self::PROCESSES)?)
            .with_tiers(memory_blocks, disk_blocks)
            .with_network_blocks(u.int_in_range(1..=4)?);
        if u.arbitrary()? {
            settings = settings.with_max_tracked_paths(u.int_in_range(1..=Self::FILES)?);
        }
        if u.arbitrary()? {
            settings = settings.coalescing_frames();
        }
        let settings = match u.ratio(1, 4)? {
            true => settings.on_disk(),
            false => settings,
        };
        Ok(match u.arbitrary()? {
            true => settings.losing_wakeups(),
            false => settings,
        })
    }

    /// Reads two times in five, many on threads of their own.
    fn operation(u: &mut Unstructured<'_>) -> arbitrary::Result<SharedOperation> {
        let process = u.choose_index(Self::PROCESSES)?;
        Ok(match u.choose_index(25)? {
            0..=3 => SharedOperation::Read {
                process,
                read: Self::read(u)?,
            },
            4 => SharedOperation::ReadAtOnce {
                process,
                reads: (0..u.int_in_range(2..=3)?)
                    .map(|_| Self::read(u))
                    .collect::<arbitrary::Result<_>>()?,
            },
            5..=8 => SharedOperation::Spawn {
                process,
                read: Self::read(u)?,
            },
            9 => SharedOperation::Join,
            10 => SharedOperation::GiveUp {
                process,
                read: Self::read(u)?,
                polls: u.int_in_range(1..=4)?,
            },
            11 | 12 => SharedOperation::WriteBehind {
                file: u.choose_index(Self::FILES)?,
                size: match u.ratio(1, 5)? {
                    true => None,
                    false => Some(Self::size(u)?),
                },
            },
            13 => SharedOperation::Drop { process },
            14 => SharedOperation::Kill { process },
            15 => SharedOperation::DropMidRead {
                process,
                read: Self::read(u)?,
                polls: u.int_in_range(1..=4)?,
            },
            16 => SharedOperation::Restart { process },
            17 | 18 => SharedOperation::HoldGets { process },
            19 => SharedOperation::ReleaseGets,
            20 => SharedOperation::Tick,
            21 => SharedOperation::MoveFiles {
                files: Self::cache_files(u)?,
            },
            22 => SharedOperation::Write {
                process,
                file: u.choose_index(Self::FILES)?,
                size: if u.ratio(1, 5)? {
                    None
                } else {
                    Some(Self::size(u)?)
                },
            },
            23 => SharedOperation::Forget {
                process,
                file: u.choose_index(Self::FILES)?,
            },
            _ => SharedOperation::Settle,
        })
    }

    /// One to three of the cache files, each once, in any order: the log lies beside the
    /// first.
    fn cache_files(u: &mut Unstructured<'_>) -> arbitrary::Result<Vec<usize>> {
        let mut left: Vec<usize> = (0..Self::CACHE_FILES).collect();
        let mut files = Vec::new();
        for _ in 0..u.int_in_range(1..=Self::CACHE_FILES)? {
            files.push(left.remove(u.choose_index(left.len())?));
        }
        Ok(files)
    }

    fn read(u: &mut Unstructured<'_>) -> arbitrary::Result<ScenarioRead> {
        let file = u.choose_index(Self::FILES)?;
        let range = match u.int_in_range(0..=3)? {
            0 => None,
            1 => {
                let (start, len) = (Self::offset(u)?, Self::offset(u)?);
                Some(GetRange::Bounded(start..start + len))
            }
            2 => Some(GetRange::Offset(Self::offset(u)?)),
            _ => Some(GetRange::Suffix(Self::offset(u)?)),
        };
        Ok(ScenarioRead::new(file, range))
    }

    /// Up to eight blocks, often a block's edge or a page off it.
    fn size(u: &mut Unstructured<'_>) -> arbitrary::Result<u64> {
        let blocks: u64 = u.int_in_range(0..=7)?;
        Ok(blocks * BLOCK + Self::within_block(u, 1)?)
    }

    fn offset(u: &mut Unstructured<'_>) -> arbitrary::Result<u64> {
        let block: u64 = u.int_in_range(0..=8)?;
        Ok(block * BLOCK + Self::within_block(u, 0)?)
    }

    fn within_block(u: &mut Unstructured<'_>, least: u64) -> arbitrary::Result<u64> {
        Ok(match u.int_in_range(0..=3)? {
            0 => 0,
            1 => u.int_in_range(1..=2 * PAGE)?,
            2 => u.int_in_range(BLOCK - 2 * PAGE..=BLOCK - 1)?,
            _ => u.int_in_range(least..=BLOCK - 1)?,
        })
    }
}

impl SharedScenario {
    // Preserve the regression corpus for small objects and tiny path tables.
    pub(super) fn compact(u: &mut Unstructured<'_>) -> arbitrary::Result<Self> {
        let whole = |file| ScenarioRead::new(file, None);
        let processes = u.int_in_range(2..=3)?;
        let mut settings = SharedSettings::new(processes)
            .with_tiers(4, 4)
            .with_max_tracked_paths(u.int_in_range(1..=2)?);
        // Non-test fuzz builds check `owner.region_all_free()` against `ClientRegion::BYTES`.
        #[cfg(test)]
        {
            settings = settings.with_region_bytes(8 * crate::PAGE_SIZE_U64);
        }
        if u.arbitrary()? {
            settings = settings.coalescing_frames();
        }
        if u.arbitrary()? {
            settings = settings.on_disk();
        }
        let mut operations = Vec::new();
        for file in 0..Model::FILES {
            operations.push(WriteBehind {
                file,
                size: Some(u.int_in_range(32..=256)?),
            });
        }
        for _ in 0..u.int_in_range(5..=12)? {
            let process = u.choose_index(processes)?;
            let file = u.choose_index(Model::FILES)?;
            let read = whole(file);
            operations.push(match u.choose_index(16)? {
                0..=2 => Read { process, read },
                3 | 4 => ReadAtOnce {
                    process,
                    reads: vec![read, whole(u.choose_index(Model::FILES)?)],
                },
                5 | 6 => Spawn { process, read },
                7 => GiveUp {
                    process,
                    read,
                    polls: u.int_in_range(1..=3)?,
                },
                8 => Join,
                9 => WriteBehind {
                    file,
                    size: Some(u.int_in_range(32..=256)?),
                },
                10 => Write {
                    process,
                    file,
                    size: u.arbitrary::<bool>()?.then_some(128),
                },
                11 => Forget { process, file },
                12 => Kill { process: 0 },
                13 => Restart { process },
                14 => HoldGets { process },
                _ => Tick,
            });
        }
        Ok(Self::new(settings, operations))
    }
}
