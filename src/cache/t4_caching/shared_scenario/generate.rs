//! Both Shuttle tests and the fuzz target decode scripts here.

use SharedOperation::*;
use arbitrary::Arbitrary;
use arbitrary::Unstructured;
#[cfg(test)]
use arbtest::arbitrary;

use super::*;

const BLOCK: u64 = crate::cache::BLOCK_SIZE_U64;
const PAGE: u64 = crate::PAGE_SIZE_U64;

impl SharedScenario {
    const MOST_OPERATIONS: usize = 32;
    const PINNED_OPERATIONS: usize = 58;
    const FILES: usize = Model::FILES;
    const CACHE_FILES: usize = 3;
    const PROCESSES: usize = 4;
}

impl<'a> Arbitrary<'a> for SharedScenario {
    fn arbitrary(u: &mut Unstructured<'a>) -> arbitrary::Result<Self> {
        Self::decode_selected(u, 64)
    }
}

impl SharedScenario {
    #[cfg(test)]
    pub(super) fn decode_pinned(u: &mut Unstructured<'_>) -> arbitrary::Result<Self> {
        Self::decode_selected(u, Self::PINNED_OPERATIONS)
    }

    fn decode_selected(
        u: &mut Unstructured<'_>,
        operation_count: usize,
    ) -> arbitrary::Result<Self> {
        // The low two bits select the compact script. Reuse the next three for the threshold.
        let selector = u.peek_bytes(1).map_or(0, |bytes| bytes[0]);
        let mut scenario = Self::decode(u, operation_count)?;
        scenario.settings.zero_copy_min_bytes = match (selector >> 2) % 8 {
            5 => 16 << 10,
            6 => 64 << 10,
            7 => usize::MAX,
            _ => 0,
        };
        // Each process uses a sparse disk tier. Cross the default path limit in one run per 16.
        if scenario.settings.max_tracked_paths.is_none() && selector >> 4 == 15 {
            scenario.settings.disk_blocks = 16_388;
            // Shuttle counts one step per chunk at rest. Keep four operations after setup
            // and one drive per scan, even when the script switches drives.
            scenario.operations.truncate(Self::FILES + 4);
            for operation in &mut scenario.operations {
                if let MoveFiles { files } = operation {
                    files.truncate(1);
                }
            }
        }
        if !scenario.settings.on_disk {
            scenario.settings.bypass_below = [0, 0, 8192, 65536][usize::from(selector >> 6)];
        }
        if selector & 32 != 0
            && (!scenario.settings.on_disk || operation_count > Self::PINNED_OPERATIONS)
        {
            scenario.settings.merged_up_to = if selector & 16 == 0 { 0 } else { BLOCK };
        }
        Ok(scenario)
    }
}

impl SharedScenario {
    // The selector uses the operation count as its modulus. Replay old seeds with
    // their original count so that new operations do not change earlier scripts.
    pub(super) fn decode(
        u: &mut Unstructured<'_>,
        operation_count: usize,
    ) -> arbitrary::Result<Self> {
        let compact = u.ratio(1, 4)?;
        let current = operation_count > Self::PINNED_OPERATIONS;
        // These choices precede the script so even a short input can reach them.
        let list = ListFormat {
            omit_tag: current && u.arbitrary()?,
            subsecond: current && u.arbitrary()?,
        };
        let regionless = current && u.choose_index(4)? == 3;
        let mut scenario = if compact {
            Self::compact(u)?
        } else {
            let settings = Self::settings(u, current)?;
            Self::general(u, settings, operation_count)?
        };
        scenario.settings.list = list;
        if regionless {
            scenario.settings.region_bytes = Some(0);
        }
        Ok(scenario)
    }

    fn general(
        u: &mut Unstructured<'_>,
        settings: SharedSettings,
        operation_count: usize,
    ) -> arbitrary::Result<Self> {
        let mut operations = (0..Self::FILES)
            .map(|file| {
                Ok(WriteBehind {
                    file,
                    size: Some(Self::size(u)?),
                })
            })
            .collect::<arbitrary::Result<Vec<_>>>()?;
        while !u.is_empty() && operations.len() < Self::MOST_OPERATIONS {
            operations.push(Self::operation(u, operation_count, &operations)?);
        }
        Ok(Self::new(settings, operations))
    }
}

impl SharedScenario {
    /// Tiers that hold every block a script fetches, so its fetches are counted; a memory tier
    /// of 16 chunks, the least that writes the disk in batches of 16; or small ones, so that
    /// eviction, moves to disk and promotions start within a few reads.
    fn settings(u: &mut Unstructured<'_>, current: bool) -> arbitrary::Result<SharedSettings> {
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
        settings = settings.with_region_bytes(*u.choose(&[1 << 30, 2 * BLOCK, BLOCK])?);
        // Pack four independent flags to offset the three new choices before the script.
        [
            settings.write_through,
            settings.congested_ipc,
            settings.poll_lock_executor,
            settings.custom_reads,
        ] = if current {
            let flags = u.arbitrary::<u8>()?;
            // Spare bits keep the operation stream and the legacy decoder intact.
            settings.disk_only_slots = flags >> 4;
            if flags & 0x30 == 0x30 {
                settings.memory_blocks = 0;
            }
            std::array::from_fn(|bit| flags & (1 << bit) != 0)
        } else {
            u.arbitrary()?
        };
        if let Some(timeout) = *u.choose(&[
            None,
            Some(Duration::from_millis(500)),
            Some(Duration::from_secs(2)),
        ])? {
            settings = settings.with_in_flight_wait_timeout(timeout);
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
    fn operation(
        u: &mut Unstructured<'_>,
        operation_count: usize,
        operations: &[SharedOperation],
    ) -> arbitrary::Result<SharedOperation> {
        let process = u.choose_index(Self::PROCESSES)?;
        Ok(match u.choose_index(operation_count)? {
            0..=2 => Read {
                process,
                read: Self::read(u)?,
            },
            3 => Hold {
                process,
                read: Self::read(u)?,
            },
            4 => ReadAtOnce {
                process,
                reads: (0..u.int_in_range(2..=3)?)
                    .map(|_| Self::read(u))
                    .collect::<arbitrary::Result<_>>()?,
            },
            37 => CheckHeld,
            38 => CancelMetadata {
                process,
                file: u.choose_index(Self::FILES)?,
            },
            5..=8 | 35..=36 => Spawn {
                process,
                action: Self::action(u)?,
            },
            9 => Join,
            10 => GiveUp {
                process,
                read: Self::read(u)?,
                polls: u.int_in_range(1..=4)?,
            },
            11 | 12 => WriteBehind {
                file: u.choose_index(Self::FILES)?,
                size: match u.ratio(1, 5)? {
                    true => None,
                    false => Some(Self::size(u)?),
                },
            },
            13 => Drop { process },
            14 => Kill { process },
            15 => DropMidRead {
                process,
                read: Self::read(u)?,
                polls: u.int_in_range(1..=4)?,
            },
            16 => Restart { process },
            17 | 18 => HoldGets { process },
            19 => ReleaseGets,
            20 => Tick,
            21 => MoveFiles {
                files: Self::cache_files(u)?,
            },
            22 => Write {
                process,
                file: u.choose_index(Self::FILES)?,
                size: if u.ratio(1, 5)? {
                    None
                } else {
                    Some(Self::size(u)?)
                },
            },
            23 => Forget {
                process,
                file: u.choose_index(Self::FILES)?,
            },
            24 => ForgetUnsynced {
                process,
                file: u.choose_index(Self::FILES)?,
                all: u.arbitrary()?,
            },
            25 | 58 => List {
                process,
                delimiter: u.arbitrary()?,
            },
            26 => KnownSize {
                process,
                file: u.choose_index(Self::FILES)?,
            },
            27 | 28 => ReadListed {
                process,
                file: u.choose_index(Self::FILES)?,
                stale: u.arbitrary()?,
                range: Self::listed_range(u)?,
            },
            29 | 59..=60 => ConditionalRead {
                process,
                file: u.choose_index(Self::FILES)?,
                kind: {
                    let kinds = [
                        Condition::Match,
                        Condition::Mismatch,
                        Condition::NoneMatch,
                        Condition::NoneMismatch,
                        Condition::MatchAny,
                        Condition::MatchList,
                        Condition::NoneMatchAny,
                        Condition::NoneMatchList,
                        Condition::UnmodifiedSince,
                        Condition::ModifiedAfter,
                        Condition::Historical,
                    ];
                    *u.choose(if operation_count <= Self::PINNED_OPERATIONS {
                        &kinds[..4]
                    } else {
                        &kinds
                    })?
                },
                head: u.arbitrary()?,
            },
            30 => Shutdown { process },
            31 => CancelShutdown {
                process,
                polls: u.int_in_range(1..=4)?,
            },
            32 => FailNextListen,
            33 => HoldHandshakes,
            39 | 40 => DiskFault(*u.choose(&[
                SharedDiskFault::Read,
                SharedDiskFault::Write,
                SharedDiskFault::Log,
                SharedDiskFault::LowSpace,
                SharedDiskFault::RestoreSpace,
            ])?),
            41 => RebootHost,
            42 => WriteBehindUntagged {
                file: u.choose_index(Self::FILES)?,
                size: Self::size(u)?,
            },
            43 => Copy {
                process,
                from: u.choose_index(Self::FILES)?,
                to: u.choose_index(Self::FILES)?,
                if_not_exists: u.arbitrary()?,
            },
            44 => Rename {
                process,
                from: u.choose_index(Self::FILES)?,
                to: u.choose_index(Self::FILES)?,
                if_not_exists: u.arbitrary()?,
            },
            45 => DeleteStream {
                process,
                files: (0..u.int_in_range(1..=3)?)
                    .map(|_| u.choose_index(Self::FILES))
                    .collect::<arbitrary::Result<_>>()?,
            },
            46 => PutMultipart {
                process,
                file: u.choose_index(Self::FILES)?,
                size: Self::size(u)?,
                abort: u.ratio(1, 4)?,
            },
            47 | 48 => Retain {
                process,
                file: u.choose_index(Self::FILES)?,
                listed: u.arbitrary()?,
            },
            tag @ (49 | 50) => {
                // Target a prior open so that a short script can use the same handle twice.
                let Some(&Retain { process, file, .. }) = operations
                    .iter()
                    .rev()
                    .find(|op| matches!(op, Retain { .. }))
                else {
                    return Ok(Retain {
                        process,
                        file: u.choose_index(Self::FILES)?,
                        listed: true,
                    });
                };
                let range = Self::listed_range(u)?;
                if tag == 49 {
                    ReadRetained {
                        process,
                        file,
                        range,
                    }
                } else {
                    Spawn {
                        process,
                        action: SpawnAction::ReadRetained { file, range },
                    }
                }
            }
            51 => Invalidate {
                process,
                file: u.choose_index(Self::FILES)?,
            },
            52 => InvalidateAll { process },
            53 => Spawn {
                process,
                action: SpawnAction::Invalidate {
                    file: u.choose_index(Self::FILES)?,
                },
            },
            54 => Spawn {
                process,
                action: SpawnAction::InvalidateAll,
            },
            55 => Spawn {
                process,
                action: SpawnAction::Head {
                    file: u.choose_index(Self::FILES)?,
                },
            },
            56 => Spawn {
                process,
                action: SpawnAction::GetRanges {
                    handle: operation_count > Self::PINNED_OPERATIONS && u.arbitrary()?,
                    file: u.choose_index(Self::FILES)?,
                    gap: *u.choose(&[16 << 10, 64 << 10, BLOCK, 2 * BLOCK])?,
                },
            },
            57 => WriteBehindWeak {
                file: u.choose_index(Self::FILES)?,
                size: Self::size(u)?,
            },
            61..=63 => ListedRanges {
                process,
                file: u.choose_index(Self::FILES)?,
                mode: match u.choose_index(3)? {
                    0 => BatchMode::GiveUp(u.int_in_range(1..=4)?),
                    1 => BatchMode::DropMidRead(u.int_in_range(1..=4)?),
                    _ => BatchMode::Hold,
                },
            },
            _ => Settle,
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

    fn listed_range(u: &mut Unstructured<'_>) -> arbitrary::Result<Range<u64>> {
        let start = Self::offset(u)?;
        let len = Self::offset(u)?;
        // Keep two offsets per request so that old scripts retain their operation boundaries.
        Ok(match len % 8 {
            1 => 0..0,
            2 => u64::MAX..u64::MAX,
            3 => start..start.saturating_sub(1),
            4 => 0..len,
            _ => start..start + len + 1,
        })
    }

    fn action(u: &mut Unstructured<'_>) -> arbitrary::Result<SpawnAction> {
        let file = u.choose_index(Self::FILES)?;
        Ok(match u.choose_index(10)? {
            0 => SpawnAction::ReadListed {
                file,
                stale: u.arbitrary()?,
                range: Self::listed_range(u)?,
            },
            1 => SpawnAction::Write {
                file,
                size: if u.arbitrary()? {
                    Some(Self::size(u)?)
                } else {
                    None
                },
            },
            2 => SpawnAction::List {
                delimiter: u.arbitrary()?,
            },
            3 => SpawnAction::KnownSize { file },
            4 => SpawnAction::ForgetUnsynced {
                file,
                all: u.arbitrary()?,
            },
            5 => SpawnAction::Shutdown,
            _ => SpawnAction::Read(Self::read(u)?),
        })
    }

    fn read(u: &mut Unstructured<'_>) -> arbitrary::Result<ScenarioRead> {
        let file = u.choose_index(Self::FILES)?;
        let selector = u.peek_bytes(1).map_or(0, |bytes| bytes[0]);
        let range = match u.int_in_range(0..=3)? {
            0 => None,
            1 => {
                let (start, len) = (Self::offset(u)?, Self::offset(u)?);
                Some(GetRange::Bounded(if selector >> 4 == 15 {
                    start + 1..start
                } else {
                    start..start + len
                }))
            }
            2 => Some(GetRange::Offset(Self::offset(u)?)),
            _ => Some(GetRange::Suffix(Self::offset(u)?)),
        };
        let mut read = ScenarioRead::new(file, range);
        read.intent = [
            None,
            Some(ReadIntent::Warm),
            Some(ReadIntent::Throughput),
            Some(ReadIntent::Latency),
        ][usize::from((selector >> 2) % 4)];
        Ok(read)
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
            .with_max_tracked_paths(u.int_in_range(1..=2)?)
            .with_region_bytes(u.int_in_range(1..=2)? * PAGE);
        if u.arbitrary()? {
            settings = settings.congested_ipc();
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
            operations.push(match u.choose_index(18)? {
                0..=2 => Read { process, read },
                3 | 4 => ReadAtOnce {
                    process,
                    reads: vec![read, whole(u.choose_index(Model::FILES)?)],
                },
                5 | 6 => Spawn {
                    process,
                    action: SpawnAction::Read(read),
                },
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
                15 => KnownSize { process, file },
                16 => ReadListed {
                    process,
                    file,
                    stale: true,
                    range: 0..64,
                },
                _ => Tick,
            });
        }
        Ok(Self::new(settings, operations))
    }
}
