use arbtest::arbitrary;
use arbtest::arbtest;
use pollster::block_on;
#[cfg(feature = "__fuzz")]
use t4::__internal::CacheVerifier;
use t4_models::Op;
use t4_models::Scenario;

use super::PropertyBudget;
use super::equivalence::EquivalenceHarness;
use super::equivalence::WriteIdentity;
use super::equivalence::script;
use super::equivalence::{self};

pub(super) struct ActiveInspector;
impl equivalence::CacheInspector for ActiveInspector {
    #[cfg(feature = "__fuzz")]
    async fn check_what_a_kill_keeps(
        cache: &t4::T4Caching,
        expected: &equivalence::ExpectedVersionBytes<'_>,
    ) -> Result<(), String> {
        CacheVerifier::check_what_a_kill_keeps(cache, expected).await
    }
}

struct T4CachingRunner;

impl T4CachingRunner {
    #[cfg(unix)]
    const SHARED_MEMORY_BLOCKS: [[u64; 2]; 4] = [[16, 16], [0, 0], [16, 0], [0, 16]];

    fn run_in_memory(ops: &[Op]) {
        use arbtest::arbitrary::Unstructured;

        let scenario =
            Scenario::arbitrary_bounded(&mut Unstructured::new(&[255; 64]), 1, 0, true).unwrap();
        assert!(scenario.config().is_memory_only());
        block_on(EquivalenceHarness::<ActiveInspector>::new(&scenario).run(ops));
    }

    fn run(
        scenario: &Scenario,
        u: &mut arbitrary::Unstructured<'_>,
        memory_blocks: u64,
    ) -> arbitrary::Result<()> {
        let mut writes = Vec::new();
        for op in scenario.operations() {
            if matches!(op, Op::Put { .. } | Op::PutBehind { .. }) {
                writes.push(*u.choose(&WriteIdentity::ALL)?);
            }
        }
        let omit_list_tag = u.arbitrary()?;
        let run = |mut harness: EquivalenceHarness<ActiveInspector>| {
            if omit_list_tag {
                harness.omit_list_tag();
            }
            block_on(harness.run(scenario.operations()));
        };
        #[cfg(all(unix, feature = "simulation"))]
        if !scenario.config().is_memory_only()
            && scenario.config().disk_files().indices().len() >= 2
        {
            let sim = t4::sim::Simulation::new(1);
            run(EquivalenceHarness::with_memory(
                scenario,
                writes.clone(),
                memory_blocks,
                Some(Box::new(move |builder, path, file| {
                    // A file keeps its device when a restart changes the stripe order.
                    sim.set_path_device(path, file);
                    builder.with_simulation(&sim)
                })),
            ));
        }
        run(EquivalenceHarness::with_memory(
            scenario,
            writes,
            memory_blocks,
            None,
        ));
        Ok(())
    }
}

#[test]
fn t4_caching_matches_reference_model() {
    let mut completed = 0usize;
    arbtest(|u| {
        let scenario = Scenario::arbitrary_bounded(u, 2, 16, true)?;
        let config = scenario.config();
        let memory = if cfg!(unix) && !config.is_memory_only() && u.int_in_range(0u8..=3)? == 3 {
            0
        } else {
            config.memory_blocks()
        };
        T4CachingRunner::run(&scenario, u, memory)?;
        completed += 1;
        Ok(())
    })
    .budget_ms(PropertyBudget::ms(250))
    .size_min(64)
    .size_max(1024)
    .run();
    assert!(completed > 0, "expected at least one completed scenario");
}

#[test]
fn untagged_versioned_spans_forget_deleted_metadata_after_a_failed_retry() {
    use object_store::OBJECT_STORE_COALESCE_DEFAULT;
    use t4_models::FileName;
    use t4_models::FileSize;
    use t4_models::PAGE_SIZE;

    let mut completed = 0;
    arbtest(|u| {
        let scenario = Scenario::arbitrary_bounded(u, 2, 0, true)?;
        let file = FileName::arbitrary_within(u, scenario.config().active_file_count())?;
        let size = u.int_in_range(2..=2 * PAGE_SIZE)?;
        let split = u.int_in_range(1..=size - 1)?;
        // Pause either a single merged span or two independent spans.
        let gap = if u.arbitrary()? {
            OBJECT_STORE_COALESCE_DEFAULT + 1
        } else {
            0
        };
        block_on(
            EquivalenceHarness::<ActiveInspector>::check_untagged_delete(
                &scenario,
                file,
                FileSize::new(size + gap),
                &[0..split, split + gap..size + gap],
            ),
        );
        completed += 1;
        Ok(())
    })
    .budget_ms(PropertyBudget::ms(250))
    .size_min(64)
    .size_max(256)
    .run();
    assert!(completed > 0);
}

#[test]
fn invalid_range_after_shrink_can_leave_untagged_metadata_for_head() {
    use t4_models::ByteRange;
    use t4_models::FileName;
    use t4_models::FileSize;
    use t4_models::ReadRequest;

    let scenario =
        Scenario::arbitrary_bounded(&mut arbitrary::Unstructured::new(&[5; 64]), 1, 0, true)
            .unwrap();
    let file = FileName::new(0);
    for identity in [WriteIdentity::Version, WriteIdentity::Untagged] {
        for range in [ByteRange::Bounded(80..90), ByteRange::Offset(80)] {
            // The store rejects the range, but it fits the size that the cache knows.
            let ops = [
                Op::Put {
                    file,
                    size: FileSize::new(100),
                },
                Op::PutBehind {
                    file,
                    size: FileSize::new(64),
                },
                Op::Get(ReadRequest::new(file, range)),
                Op::Head { file },
            ];
            let writes = vec![identity, WriteIdentity::ETag];
            block_on(
                EquivalenceHarness::<ActiveInspector>::with_writes(&scenario, writes).run(&ops),
            );
        }
    }
}

#[test]
fn mixed_writes_retire_the_missing_pin_before_the_next_head() {
    use t4_models::FileName;
    use t4_models::FileSize;

    let scenario =
        Scenario::arbitrary_bounded(&mut arbitrary::Unstructured::new(&[5; 64]), 1, 0, true)
            .unwrap();
    let file = FileName::new(0);
    let size = FileSize::new(64);
    let ops = [
        // Step zero opens and lists the first version. The overwrite preserves its size.
        Op::Put { file, size },
        Op::PutBehind { file, size },
        Op::GetRanges {
            file,
            spans: vec![0..8, 8..16],
        },
        Op::Head { file },
        Op::PutBehind { file, size },
        Op::GetRanges {
            file,
            spans: vec![0..8, 64..65],
        },
        Op::Head { file },
    ];
    let writes = vec![
        WriteIdentity::Version,
        WriteIdentity::Untagged,
        WriteIdentity::ETag,
    ];
    block_on(EquivalenceHarness::<ActiveInspector>::with_writes(&scenario, writes).run(&ops));
}

#[test]
fn t4_caching_deterministic_seeds() {
    let mut completed = 0usize;
    let mut default_depth_by_drives = [false; 4];
    let mut saw_small_log = false;
    let mut saw_bounded_paths = false;
    let mut saw_write_through = false;
    let mut saw_no_write_through = false;
    let mut saw_kill = false;

    let seeds = (0u64..12)
        .map(|idx| ((0xCAFE_BAB1u64 + idx) << 32) | 0x0000_0400)
        // Seed verified to trigger online log compaction, bounded-path eviction, and disk kill.
        .chain(std::iter::once(0xCAFE_BB0F_0000_0400))
        .map(|seed| (seed, 24))
        // Preserve the operation count so the write identities use the same input bytes.
        .chain([
            (0x0000_0009_0000_0400, 16), // Default queue depth on two drives.
            (0x0000_0022_0000_0400, 16), // Default queue depth on three drives.
            (0xe5b9_3fbf_0000_0400, 16), // Untagged LIST during a rewrite of A.
            (0x6846_723a_0000_009c, 16), // Bytes-only read after LIST in a later second.
        ]);

    for (seed, max_operations) in seeds {
        arbtest(|u| {
            let scenario = Scenario::arbitrary_bounded(u, 2, max_operations, true)?;
            let config = scenario.config();
            if config.use_default_queue_depth() {
                let drives = if config.is_memory_only() {
                    0
                } else {
                    config.disk_files().indices().len()
                };
                default_depth_by_drives[drives] = true;
            }
            saw_small_log |= config.max_log_bytes().is_some();
            saw_bounded_paths |= config.max_tracked_paths().is_some();
            saw_write_through |= config.write_through_limit().is_some();
            saw_no_write_through |= config.write_through_limit().is_none();
            saw_kill |= scenario
                .operations()
                .iter()
                .any(|op| matches!(op, Op::Kill { .. }));
            T4CachingRunner::run(&scenario, u, config.memory_blocks())?;
            completed += 1;
            Ok(())
        })
        .seed(seed)
        .run();
    }
    assert_eq!(completed, 17);
    assert_eq!(default_depth_by_drives, [true; 4]);
    assert!(
        saw_small_log && saw_bounded_paths && saw_write_through && saw_no_write_through,
        "deterministic T4Caching seeds must exercise small max_log_bytes, max_tracked_paths, and write-through on/off"
    );
    assert!(
        saw_kill,
        "deterministic T4Caching seeds must exercise Op::Kill"
    );
}

#[test]
fn switching_disk_file_sets_scopes_local_retirements_to_each_log() {
    use arbtest::arbitrary::Unstructured;
    use t4_models::BLOCK_SIZE;
    use t4_models::ByteRange;
    use t4_models::CacheFileNames;
    use t4_models::FileName;
    use t4_models::FileSize;
    use t4_models::PAGE_SIZE;
    use t4_models::ReadRequest;

    let mut u = Unstructured::new(&[0u8; 256]);
    let scenario = Scenario::arbitrary_bounded(&mut u, 1, 1, false).unwrap();
    assert!(!scenario.config().is_memory_only());
    let f0 = FileName::new(0);
    let f1 = FileName::new(1);
    let ops = [
        Op::Restart {
            on: Some(CacheFileNames::new(vec![0])),
        },
        Op::Put {
            file: f0,
            size: FileSize::new(2 * BLOCK_SIZE),
        },
        Op::Get(ReadRequest::new(f0, ByteRange::Full)),
        // Spill f0's blocks from memory to cache0.log.
        Op::Put {
            file: f1,
            size: FileSize::new(4 * BLOCK_SIZE),
        },
        Op::Get(ReadRequest::new(f1, ByteRange::Full)),
        // Switch to independent file-set [1] and overwrite f0 there.
        Op::Restart {
            on: Some(CacheFileNames::new(vec![1])),
        },
        Op::Put {
            file: f0,
            size: FileSize::new(PAGE_SIZE),
        },
        // Switch back to untouched file-set [0]; cache0.log legitimately retains f0's first version
        // until slot 0 itself retires or refreshes f0.
        Op::Restart {
            on: Some(CacheFileNames::new(vec![0])),
        },
        Op::Put {
            file: f0,
            size: FileSize::new(2 * PAGE_SIZE),
        },
        Op::Restart {
            on: Some(CacheFileNames::new(vec![0])),
        },
        Op::Get(ReadRequest::new(f0, ByteRange::Full)),
    ];
    let mut harness = EquivalenceHarness::<ActiveInspector>::new(&scenario);
    block_on(harness.run(&ops));
}

#[test]
fn write_through_releases_each_canceled_write_before_the_next_operation() {
    use arbtest::arbitrary::Unstructured;
    use t4_models::FileName;
    use t4_models::FileSize;
    use t4_models::PAGE_SIZE;
    use t4_models::TierConfig;

    let scenario =
        Scenario::arbitrary_bounded(&mut Unstructured::new(&[255; 256]), 1, 1, false).unwrap();
    assert_eq!(
        scenario.config().write_through_limit(),
        Some(TierConfig::DEFAULT_WRITE_THROUGH_LIMIT)
    );
    let file = FileName::new(0);
    let mut ops = Vec::new();
    for (multipart, polls) in [(false, 1), (true, 1), (true, 2), (true, 3)] {
        ops.push(Op::GiveUpWrite {
            file,
            size: FileSize::new(PAGE_SIZE + 1),
            multipart,
            polls,
        });
        ops.push(Op::Put {
            file,
            size: FileSize::new(PAGE_SIZE),
        });
    }
    let mut harness = EquivalenceHarness::<ActiveInspector>::new(&scenario);
    assert_eq!(scenario.config().queue_depth(), 8);
    assert_eq!(scenario.config().disk_blocks(), 4);
    assert_eq!(
        harness.cache().stats().memory_capacity_bytes(),
        t4_models::BLOCK_SIZE
    );
    block_on(harness.run(&ops));
}

#[cfg(unix)]
#[test]
fn disk_only_fuzz_scripts_cover_every_queue_depth() {
    use arbitrary::Unstructured;
    use t4_models::BLOCK_SIZE;
    use t4_models::ByteRange;
    use t4_models::FileName;
    use t4_models::ReadRequest;

    for queue in 0..8 {
        for tail in [0, 16] {
            // One disk file, CLOCK, default reads, then a put of two blocks plus a tail.
            let input = [0, 3, 0, 0, queue, 1, 1, 0, 0, 0, 0, 0, 0, 2, 1, tail, 0];
            let scenario =
                Scenario::arbitrary_bounded(&mut Unstructured::new(&input), 2, 1, false).unwrap();
            assert!(!scenario.config().use_default_queue_depth());
            assert_eq!(scenario.config().queue_depth(), u32::from(queue) + 1);
            let mut harness = EquivalenceHarness::<ActiveInspector>::new(&scenario);
            let memory = if tail == 0 { BLOCK_SIZE } else { 0 };
            assert_eq!(
                harness.cache().stats().memory_capacity_bytes(),
                memory,
                "{scenario:?}"
            );
            if matches!(queue, 0 | 7) {
                let get = Op::Get(ReadRequest::new(FileName::new(0), ByteRange::Full));
                let put = scenario.operations()[0].clone();
                assert!(matches!(put, Op::Put { size, .. } if size.bytes() > 2 * BLOCK_SIZE));
                block_on(harness.run(&[put, get.clone(), Op::Restart { on: None }, get]));
            }
        }
    }
}

#[cfg(unix)]
#[test]
fn shared_owner_and_client_match_the_reference_model() {
    use t4_models::FileName;
    use t4_models::FileSize;
    use t4_models::PAGE_SIZE;

    let mut completed = 0;
    arbtest(|u| {
        let scenario = Scenario::arbitrary_bounded(u, 1, 16, false)?;
        let file = FileName::new(0);
        // Exercise both scopes from both roles even in a script without mutations.
        let put = || {
            script::Op::Store(Op::Put {
                file,
                size: FileSize::new(PAGE_SIZE),
            })
        };
        let mut ops = vec![
            put(),
            script::Op::Store(Op::PutMultipart {
                file,
                size: FileSize::new(2 * t4_models::BLOCK_SIZE + 1),
            }),
            script::Op::Invalidate { file },
            put(),
            script::Op::InvalidateAll,
            put(),
            put(),
            script::Op::Invalidate { file },
            put(),
            script::Op::InvalidateAll,
        ];
        ops.extend(
            scenario
                .operations()
                .iter()
                .cloned()
                .flat_map(script::Op::expand),
        );
        let mut writes = Vec::new();
        for op in &ops {
            if matches!(op, script::Op::Store(Op::Put { .. })) {
                writes.push(*u.choose(&[WriteIdentity::ETag, WriteIdentity::Content])?);
            }
        }
        block_on(EquivalenceHarness::<ActiveInspector>::run_shared(
            &scenario,
            &ops,
            writes,
            *u.choose(&T4CachingRunner::SHARED_MEMORY_BLOCKS)?,
        ));
        completed += 1;
        Ok(())
    })
    .budget_ms(PropertyBudget::ms(250))
    .size_min(128)
    .size_max(1024)
    .run();
    assert!(completed > 0);
}

#[test]
fn failed_copy_retires_the_destination_before_the_next_pinned_read() {
    use t4_models::ByteRange;
    use t4_models::FileName;
    use t4_models::FileSize;
    use t4_models::PAGE_SIZE;
    use t4_models::ReadRequest;

    let file = FileName::new(0);
    let size = FileSize::new(PAGE_SIZE);
    for behind in [false, true] {
        // Step zero retains a warm handle. Each step checks memory before the pinned read.
        let mut ops = vec![Op::Put { file, size }];
        if behind {
            ops.push(Op::PutBehind { file, size });
        }
        ops.push(Op::Copy {
            from: FileName::new(1),
            to: file,
        });
        ops.push(Op::Get(ReadRequest::new(file, ByteRange::Full)));
        T4CachingRunner::run_in_memory(&ops);
    }
}

#[cfg(unix)]
#[test]
fn if_match_can_hit_a_listed_version_from_an_independent_log() {
    use arbtest::arbitrary::Unstructured;
    use t4_models::ByteRange;
    use t4_models::CacheFileNames;
    use t4_models::FileName;
    use t4_models::FileSize;
    use t4_models::PAGE_SIZE;
    use t4_models::PolicyChoice;

    // The write goes to disk. Both the pinned probe and the restart probe leave it there.
    let seed = [0, 0, 0, 0, 0, 0, 1, 1, 1, 0, 1, 0, 0, 1, 0, 0, 0, 1];
    let scenario = Scenario::arbitrary_bounded(&mut Unstructured::new(&seed), 1, 0, false).unwrap();
    let config = scenario.config();
    assert!(config.with_log());
    assert_eq!(config.disk_files().indices(), &[0]);
    assert_eq!(config.policy(), &PolicyChoice::Scripted(vec![1, 0, 0]));
    assert_eq!(config.write_through_limit(), Some(PAGE_SIZE));

    // The generator owns the hint and condition enums.
    let hint = Op::arbitrary_within(&mut Unstructured::new(&[20, 0, 1]), 1).unwrap();
    let get = Op::arbitrary_within(&mut Unstructured::new(&[22, 0, 0, 0, 1]), 1).unwrap();
    let file = FileName::new(0);
    assert!(matches!(hint, Op::OpenListedHint { file: f, kind } if f == file && kind.stale()));
    assert!(
        matches!(get, Op::ConditionalGet { file: f, range: ByteRange::Full, head: false, cond } if f == file && cond.if_match() && cond.stale())
    );
    let size = FileSize::new(PAGE_SIZE);
    let ops = [
        Op::Put { file, size },
        Op::Restart {
            on: Some(CacheFileNames::new(vec![1])),
        },
        Op::Put {
            file,
            size: FileSize::new(2 * PAGE_SIZE),
        },
        Op::Head { file },
        // The next periodic HEAD and LIST probes run after the conditional GET.
        Op::Restart {
            on: Some(CacheFileNames::new(vec![0])),
        },
        hint,
        get,
    ];
    let mut harness = EquivalenceHarness::<ActiveInspector>::new(&scenario);
    block_on(async {
        for (step, op) in ops.iter().enumerate() {
            harness.run_step(step, op).await;
            if matches!(op, Op::OpenListedHint { .. }) {
                // A miss rejects the old tag and removes its blocks before the conditional GET.
                let path = object_store::path::Path::from(file.path_str());
                assert_eq!(harness.cache().known_size(&path).await, Some(PAGE_SIZE));
            }
        }
    });
}

#[test]
fn a_caller_hint_cannot_reject_the_current_if_match() {
    use std::sync::Arc;

    use bytes::Bytes;
    use object_store::Attribute;
    use object_store::Attributes;
    use object_store::GetOptions;
    use object_store::GetRange;
    use object_store::ObjectStore;
    use object_store::ObjectStoreExt;
    use object_store::memory::InMemory;
    use object_store::path::Path;
    use t4_models::BLOCK_SIZE;

    arbtest(|u| {
        let small = u.int_in_range(1..=8192u64)?;
        let end = *u.choose(&[0, 1, 4096, small, BLOCK_SIZE + small])?;
        let size = usize::try_from(end).unwrap();
        let small_hint = u.int_in_range(0..=8192u64)?;
        let hinted = *u.choose(&[
            end,
            small_hint,
            2 * BLOCK_SIZE + small_hint,
            5 * BLOCK_SIZE + small_hint,
        ])?;
        let stale_tag: bool = u.arbitrary()?;
        let verify_empty: bool = u.arbitrary()?;
        let range = u
            .choose(&[
                None,
                Some(GetRange::Bounded(0..1)),
                Some(GetRange::Bounded(BLOCK_SIZE + 17..BLOCK_SIZE + 33)),
                Some(GetRange::Bounded(end..end)),
                Some(GetRange::Bounded(end..u64::MAX)),
                Some(GetRange::Offset(end / 2)),
                Some(GetRange::Offset(hinted / 2)),
                Some(GetRange::Offset(hinted)),
                Some(GetRange::Suffix(0)),
                Some(GetRange::Suffix(end / 2)),
                Some(GetRange::Suffix(end + 1)),
                Some(GetRange::Suffix(hinted)),
                Some(GetRange::Suffix(u64::MAX)),
            ])?
            .clone();
        let origin = Arc::new(InMemory::new());
        let shared = cfg!(unix) && u.arbitrary()?;
        let client = shared && u.arbitrary()?;
        let dir = shared.then(|| tempfile::tempdir().unwrap());
        let build = || {
            let mut builder = t4::T4Caching::builder(Arc::<InMemory>::clone(&origin))
                .with_memory_capacity(8 * BLOCK_SIZE);
            if let Some(dir) = &dir {
                builder = builder
                    .with_disk_file(dir.path().join("cache"), 4 * BLOCK_SIZE)
                    .with_log_file(dir.path().join("cache.log"))
                    .with_direct_io(false)
                    .with_multiprocess_sharing();
            }
            builder.build().unwrap()
        };
        let _owner = client.then(build);
        let cache = build();
        let path = Path::from("hint");
        block_on(async {
            let attrs = Attributes::from_iter([(Attribute::ContentType, "text/plain")]);
            origin
                .put_opts(&path, Bytes::from(vec![7; size]).into(), attrs.into())
                .await
                .unwrap();
            let mut hint = origin.head(&path).await.unwrap();
            let opts = GetOptions::new()
                .with_if_match(hint.e_tag.clone())
                .with_range(range);
            hint.size = hinted;
            if stale_tag {
                hint.e_tag = Some("old".into());
            }
            cache.open_listed(hint);
            let expected = origin.get_opts(&path, opts.clone()).await;
            if verify_empty
                && expected
                    .as_ref()
                    .is_ok_and(|answer| answer.range.is_empty())
            {
                cache.list_with_delimiter(None).await.unwrap();
            }
            let actual = cache.get_opts(&path, opts).await;
            match expected {
                Ok(expected) => {
                    let actual = actual.unwrap();
                    assert_eq!(actual.meta, expected.meta);
                    assert_eq!(actual.attributes, expected.attributes);
                    assert_eq!(actual.range, expected.range);
                    assert_eq!(
                        actual.bytes().await.unwrap(),
                        expected.bytes().await.unwrap()
                    );
                }
                Err(error) => assert_eq!(actual.unwrap_err().to_string(), error.to_string()),
            }
        });
        Ok(())
    })
    .budget_ms(PropertyBudget::ms(250))
    .size_min(16)
    .run();
}

#[test]
fn suffix_refreshes_the_etag_after_an_empty_overwrite() {
    use t4_models::ByteRange;
    use t4_models::FileName;
    use t4_models::FileSize;
    use t4_models::ReadRequest;

    let file = FileName::new(0);
    let size = FileSize::new(0);
    let ops = [
        Op::Put { file, size },
        Op::PutBehind { file, size },
        Op::Get(ReadRequest::new(file, ByteRange::Suffix(1))),
    ];
    T4CachingRunner::run_in_memory(&ops);
}

#[test]
fn offset_get_preserves_page_offsets_across_stream_windows() {
    use t4_models::BLOCK_SIZE;
    use t4_models::ByteRange;
    use t4_models::FileName;
    use t4_models::FileSize;
    use t4_models::ReadRequest;

    let file = FileName::new(0);
    let ops = [
        Op::Put {
            file,
            size: FileSize::new(34 * BLOCK_SIZE),
        },
        Op::Get(ReadRequest::new(file, ByteRange::Offset(1))),
    ];
    T4CachingRunner::run_in_memory(&ops);
}

#[test]
fn invalidation_after_external_writes_matches_the_reference_model() {
    use script::Op::Invalidate;
    use script::Op::InvalidateAll;
    use script::Op::Store;
    use t4_models::ByteRange;
    use t4_models::FileName;
    use t4_models::FileSize;
    use t4_models::ReadRequest;

    let mut completed = 0;
    arbtest(|u| {
        let scenario = Scenario::arbitrary_bounded(u, 2, 0, true)?;
        let file = FileName::arbitrary_within(u, scenario.config().active_file_count())?;
        let other = FileName::new((file.index() + 1) % FileName::COUNT);
        let size = FileSize::new(u.int_in_range(1..=8192)?);
        let get = |file| Store(Op::Get(ReadRequest::new(file, ByteRange::Full)));
        let mut ops = vec![
            Store(Op::Put { file, size }),
            Store(Op::Put { file: other, size }),
            get(file),
            get(other),
        ];
        for invalidation in [Invalidate { file }, InvalidateAll] {
            for file in [file, other] {
                let size = FileSize::new(u.int_in_range(0..=8192)?);
                ops.push(Store(Op::PutBehind { file, size }));
            }
            ops.extend([invalidation, get(file), get(other)]);
        }
        block_on(EquivalenceHarness::<ActiveInspector>::new(&scenario).run_script(ops));
        completed += 1;
        Ok(())
    })
    .budget_ms(PropertyBudget::ms(250))
    .size_min(128)
    .size_max(512)
    .run();
    assert!(completed > 0);
}

#[test]
fn untagged_list_fences_equal_size_writes_and_forwards_extensions() {
    for multipart in [false, true] {
        arbtest(|u| {
            let size = u.int_in_range(1..=8192)?;
            block_on(EquivalenceHarness::<ActiveInspector>::check_revert(
                size, multipart,
            ));
            Ok(())
        })
        .budget_ms(PropertyBudget::ms(100))
        .run();
    }
}

#[test]
fn short_coalesced_results_release_the_memory_chunk_at_rest() {
    use t4_models::FileName;
    use t4_models::FileSize;
    let seed = [3, 0, 0, 0, 1, 40, 1, 1, 0, 0];
    let scenario =
        Scenario::arbitrary_bounded(&mut arbitrary::Unstructured::new(&seed), 1, 0, true).unwrap();
    assert!(scenario.config().is_memory_only());
    assert_eq!(scenario.config().zero_copy_min_bytes(), 16 << 10);
    let file = FileName::new(0);
    let ops = [
        Op::Put {
            file,
            size: FileSize::new(128 << 10),
        },
        Op::GetRanges {
            file,
            spans: vec![65536..65537, 0..1, 0..1],
        },
    ];
    block_on(EquivalenceHarness::<ActiveInspector>::new(&scenario).run(&ops));
}

#[test]
fn t4_caching_stale_weak_hint_observes_the_unconditional_get() {
    use object_store::path::Path;
    use t4_models::FileName;
    use t4_models::FileSize;
    use t4_models::PAGE_SIZE;

    let scenario =
        Scenario::arbitrary_bounded(&mut arbitrary::Unstructured::new(&[255; 64]), 1, 0, true)
            .unwrap();
    let mut harness = EquivalenceHarness::<ActiveInspector>::with_writes(
        &scenario,
        vec![
            WriteIdentity::WeakETag,
            WriteIdentity::ETag,
            WriteIdentity::ETag,
        ],
    );
    let file = FileName::new(0);
    let size = FileSize::new(PAGE_SIZE);
    let hint = Op::arbitrary_within(&mut arbitrary::Unstructured::new(&[20, 0, 1]), 1).unwrap();
    assert!(matches!(hint, Op::OpenListedHint { kind, .. } if kind.stale()));
    block_on(async {
        // Avoid the periodic LIST and handle probes between these seven steps.
        for (step, op) in [
            Op::Put { file, size },
            Op::Delete { file },
            Op::Head { file },
            Op::PutBehind { file, size },
            hint,
            Op::PutBehind { file, size },
        ]
        .iter()
        .enumerate()
        {
            harness.apply(step, op).await;
        }
        let handle = harness
            .cache()
            .open(&Path::from(file.path_str()))
            .await
            .unwrap();
        assert_eq!(handle.meta().e_tag.as_deref(), Some(r#""1""#));
        harness.observe_open(file, handle.meta());
    });
}

#[test]
fn untagged_lists_preserve_content_identity_across_a_revert() {
    use object_store::ObjectStoreExt;
    use object_store::path::Path;
    use t4_models::FileName;
    use t4_models::FileSize;

    let scenario =
        Scenario::arbitrary_bounded(&mut arbitrary::Unstructured::new(&[255; 64]), 1, 0, true)
            .unwrap();
    let mut harness = EquivalenceHarness::<ActiveInspector>::with_writes(
        &scenario,
        vec![WriteIdentity::Content; 3],
    );
    harness.omit_list_tag();
    let file = FileName::new(0);
    let path = Path::from(file.path_str());
    block_on(async {
        let mut tags = Vec::new();
        for (step, bytes) in [64, 128, 64].into_iter().enumerate() {
            let size = FileSize::new(bytes);
            harness.apply(step, &Op::PutBehind { file, size }).await;
            harness
                .apply(
                    step,
                    &Op::List {
                        delimited: step == 1,
                        prefix: false,
                    },
                )
                .await;
            let listed = harness.cache().open(&path).await.unwrap();
            assert!(listed.meta().e_tag.is_none());
            harness.observe_open(file, listed.meta());
            let head = harness.cache().head(&path).await.unwrap();
            harness.observe_open(file, &head);
            tags.push(head.e_tag.unwrap());
        }
        assert_ne!(tags[0], tags[1]);
        assert_eq!(tags[0], tags[2]);
    });
}

impl T4CachingRunner {
    fn if_match_current(file: t4_models::FileName) -> Op {
        use arbtest::arbitrary::Unstructured;
        use t4_models::ByteRange;

        let get = Op::arbitrary_within(&mut Unstructured::new(&[22, 0, 0, 0, 0]), 1).unwrap();
        assert!(
            matches!(get, Op::ConditionalGet { file: f, range: ByteRange::Full, head: false, cond } if f == file && cond.if_match() && !cond.stale())
        );
        get
    }

    async fn list_identical_rewrites() -> (
        EquivalenceHarness<ActiveInspector>,
        object_store::ObjectMeta,
    ) {
        use object_store::ObjectStoreExt;
        use object_store::path::Path;
        use t4_models::FileName;
        use t4_models::FileSize;

        let scenario =
            Scenario::arbitrary_bounded(&mut arbitrary::Unstructured::new(&[255; 64]), 1, 0, true)
                .unwrap();
        let mut harness = EquivalenceHarness::<ActiveInspector>::with_writes(
            &scenario,
            vec![WriteIdentity::Content; 4],
        );
        harness.omit_list_tag();
        let file = FileName::new(0);
        let size = FileSize::new(64);
        harness.apply(0, &Op::Put { file, size }).await;
        let old = harness
            .cache()
            .head(&Path::from(file.path_str()))
            .await
            .unwrap();
        assert_eq!(old.last_modified.timestamp_millis(), 0);
        harness.observe_open(file, &old);
        for step in 1..=3 {
            harness.apply(step, &Op::PutBehind { file, size }).await;
        }
        harness
            .apply(
                4,
                &Op::List {
                    delimited: false,
                    prefix: false,
                },
            )
            .await;
        (harness, old)
    }
}

#[test]
#[should_panic(expected = "metadata predates LIST")]
fn untagged_list_rejects_old_metadata_with_the_current_content_tag() {
    let (mut harness, old) = block_on(T4CachingRunner::list_identical_rewrites());
    harness.observe_open(t4_models::FileName::new(0), &old);
}

#[test]
fn untagged_list_refreshes_metadata_after_identical_rewrites() {
    use t4_models::ByteRange;
    use t4_models::FileName;
    use t4_models::ReadRequest;

    block_on(async {
        let (mut harness, old) = T4CachingRunner::list_identical_rewrites().await;
        let file = FileName::new(0);
        harness.apply(5, &Op::Head { file }).await;
        let get = Op::Get(ReadRequest::new(file, ByteRange::Full));
        harness.apply(6, &get).await;
        harness
            .apply(7, &T4CachingRunner::if_match_current(file))
            .await;
        let handle = harness.cache().open(&old.location).await.unwrap();
        assert_eq!(handle.meta().e_tag, old.e_tag);
        assert_eq!(handle.meta().last_modified.timestamp_millis(), 5500);
        harness.observe_open(file, handle.meta());
    });
}

#[test]
fn if_match_accepts_cached_time_after_an_identical_overwrite() {
    use arbtest::arbitrary::Unstructured;
    use t4_models::FileName;
    use t4_models::FileSize;
    use t4_models::PAGE_SIZE;

    let scenario =
        Scenario::arbitrary_bounded(&mut Unstructured::new(&[255; 64]), 1, 0, true).unwrap();
    let mut harness = EquivalenceHarness::<ActiveInspector>::with_writes(
        &scenario,
        vec![WriteIdentity::Content; 2],
    );
    let file = FileName::new(0);
    let size = FileSize::new(PAGE_SIZE);
    let get = T4CachingRunner::if_match_current(file);
    // The pinned probe observes the same tag after PutBehind. The cache can keep the first time.
    block_on(harness.run(&[Op::Put { file, size }, Op::PutBehind { file, size }, get]));
}

#[test]
fn open_listed_race_accepts_cached_time_after_an_identical_overwrite() {
    use arbtest::arbitrary::Unstructured;
    use t4_models::FileName;
    use t4_models::FileSize;
    use t4_models::PAGE_SIZE;

    let scenario =
        Scenario::arbitrary_bounded(&mut Unstructured::new(&[255; 64]), 1, 0, true).unwrap();
    let mut harness = EquivalenceHarness::<ActiveInspector>::with_writes(
        &scenario,
        vec![WriteIdentity::Content; 2],
    );
    let file = FileName::new(0);
    let size = FileSize::new(PAGE_SIZE);
    let race = Op::arbitrary_within(&mut Unstructured::new(&[23, 0, 4, 0, 0, 0, 0]), 1).unwrap();
    assert!(
        matches!(race, Op::RaceWriteAndObserve { file: f, observe, after_commit: false, .. }
        if f == file && matches!(observe.operation(file), Op::OpenListedHint { .. }))
    );
    block_on(harness.run(&[Op::Put { file, size }, Op::PutBehind { file, size }, race]));
}

#[cfg(unix)]
#[test]
fn shared_open_accepts_cached_time_after_an_identical_overwrite() {
    use arbtest::arbitrary::Unstructured;
    use t4_models::FileName;
    use t4_models::FileSize;
    use t4_models::PAGE_SIZE;

    let scenario =
        Scenario::arbitrary_bounded(&mut Unstructured::new(&[0; 64]), 1, 0, false).unwrap();
    let put = || {
        script::Op::Store(Op::Put {
            file: FileName::new(0),
            size: FileSize::new(PAGE_SIZE),
        })
    };
    for memory_blocks in T4CachingRunner::SHARED_MEMORY_BLOCKS {
        block_on(EquivalenceHarness::<ActiveInspector>::run_shared(
            &scenario,
            &[put(), put()],
            vec![WriteIdentity::Content; 2],
            memory_blocks,
        ));
    }
}

#[test]
fn sparse_handle_batches_match_the_reference_version() {
    use t4_models::BLOCK_SIZE;
    use t4_models::FileName;
    use t4_models::FileSize;

    arbtest(|u| {
        let scenario = Scenario::arbitrary_bounded(u, 1, 0, true)?;
        let file = FileName::new(0);
        let size = 2 * BLOCK_SIZE + u.int_in_range(1..=8192)?;
        let short = u.int_in_range(8192..=BLOCK_SIZE - 1)?;
        let long = u.int_in_range(BLOCK_SIZE + 4096..=size - 1)?;
        let memory = if cfg!(unix) && !scenario.config().is_memory_only() && u.arbitrary()? {
            0
        } else {
            scenario.config().memory_blocks()
        };
        let identity = *u.choose(&WriteIdentity::ALL)?;
        let mut harness = EquivalenceHarness::<ActiveInspector>::with_memory(
            &scenario,
            vec![identity],
            memory,
            None,
        );
        block_on(async {
            harness
                .apply(
                    0,
                    &Op::Put {
                        file,
                        size: FileSize::new(size),
                    },
                )
                .await;
            for (step, spans) in [
                vec![],
                vec![long..u64::MAX, 0..19, short..short + 1, 8..20, 0..19],
                vec![0..1, 4..4],
                vec![0..1, size..1],
                vec![0..1, size..u64::MAX],
                vec![u64::MAX..u64::MAX, 0..7],
            ]
            .iter()
            .enumerate()
            {
                harness.check_range_surfaces(file, spans, step).await;
            }
        });
        Ok(())
    })
    .budget_ms(PropertyBudget::ms(250))
    .size_min(128)
    .size_max(512)
    .run();
}
