#![cfg(test)]
#![cfg(feature = "__internal")]
//! PR-gated `arbtest` property tests and deterministic regression tests backed by `t4-models`.

#[cfg(feature = "object-store")]
#[path = "support/equivalence/mod.rs"]
mod equivalence;

struct PropertyBudget;

impl PropertyBudget {
    /// Honors `ARBTEST_BUDGET_MS` when set in the environment so scheduled runs can scale
    /// property-test budgets, falling back to `default_ms` on PR and local runs.
    fn ms(default_ms: u64) -> u64 {
        match std::env::var("ARBTEST_BUDGET_MS") {
            Ok(raw) => raw.trim().parse::<u64>().unwrap_or_else(|_| {
                panic!("ARBTEST_BUDGET_MS={raw}: expected integer milliseconds")
            }),
            Err(_) => default_ms,
        }
    }
}

/// Deterministic end-to-end verification that `RemoteCache` honors accepted custom `ReadPolicy`
/// plans (including plans strictly distinguishable from `FetchRuns` fallback across `Memory`,
/// `Disk`, `Remote`, and `InFlight` sources) and falls back to `FetchRuns::default()` on every
/// rejection category. Exhaustive random bitmap validation lives in `cache::policy::read::tests`
/// and Verus `ValidatedReadPlan::validate`.
#[path = "properties/read_plan_properties.rs"]
mod read_plan_properties;

#[path = "properties/io_lifecycle_properties.rs"]
mod io_lifecycle_properties;

/// Property 2: `RemoteCache` (runs even under `--no-default-features`) matches `t4-models` across
/// versioned (`Some(etag)`) and immutable (`None`) handles, memory-only and disk-backed tiers,
/// small memory pools forcing `CallerPins` copy fallback and disk spillover, and 4 KiB alignment.
#[path = "properties/remote_cache_properties.rs"]
mod remote_cache_properties;

#[path = "properties/stalled_peer_properties.rs"]
mod stalled_peer_properties;

/// Property 1: `T4Caching` (disk-backed AND memory-only) matches `t4_models::ReferenceStore`
/// across `put`, `put_multipart`, `delete`, external writes, `get`, `get_range`, `get_opts`,
/// `open`, `open_listed`, `FileHandle::read`, `FileHandle::try_read_memory`, `Restart`, `Kill`
/// (with `abandon_persistence`, `check_at_rest`, and `check_what_a_kill_keeps` under `__fuzz`),
/// online log compaction, bounded tracked paths, write-through, and 4 KiB pointer alignment.
#[cfg(feature = "object-store")]
#[path = "properties/t4_caching_properties.rs"]
mod t4_caching_properties;

/// Property 4: Fixed deterministic regression tests for tricky corner cases independent of
/// random `arbtest` budgets.
#[path = "properties/regressions.rs"]
mod regressions;

#[cfg(feature = "object-store")]
#[test]
fn failed_if_match_retires_only_the_rejected_tag() {
    use t4_models::FileName;
    use t4_models::FileSize;
    use t4_models::ReferenceStore;
    let mut model = ReferenceStore::default();
    let file = FileName::new(0);
    for tag in ["old", "rejected", "current"] {
        let version = model.next_content(FileSize::new(64));
        model.write_behind(file, Some(version));
        model.bind_current_etag(file, tag);
        model.mark_observed(file);
    }
    model.observe_precondition(file, "rejected");
    assert!(!model.allows_opened_etag(file, "rejected"));
    assert!(model.allows_opened_etag(file, "old"));
    assert!(model.allows_opened_etag(file, "current"));
    assert!(model.version(&file.path_str(), "rejected").is_some());
}

#[cfg(feature = "object-store")]
mod untagged_and_list_fence_tests {
    use std::sync::Arc;

    use arbtest::arbitrary::Unstructured;
    use bytes::Bytes;
    use futures_util::TryStreamExt;
    use object_store::ObjectMeta;
    use object_store::ObjectStore;
    use object_store::ObjectStoreExt;
    use object_store::memory::InMemory;
    use object_store::path::Path;
    use t4::T4Caching;
    use t4_models::BLOCK_SIZE;
    use t4_models::ByteRange;
    use t4_models::FileName;
    use t4_models::FileSize;
    use t4_models::Op;
    use t4_models::PAGE_SIZE;
    use t4_models::ReadOutcome;
    use t4_models::ReadRequest;
    use t4_models::ReferenceStore;
    use t4_models::Scenario;

    use super::equivalence::EquivalenceHarness;
    use super::equivalence::NoopCacheInspector;
    use super::equivalence::PathReadResult;

    fn seeded_harness() -> (
        EquivalenceHarness<NoopCacheInspector>,
        ReadRequest,
        ObjectMeta,
        ReadOutcome<Bytes>,
    ) {
        let scenario =
            Scenario::arbitrary_bounded(&mut Unstructured::new(&[0u8; 64]), 4, 0, true).unwrap();
        let f0 = FileName::new(0);
        let size = 2 * PAGE_SIZE;
        let mut harness = EquivalenceHarness::<NoopCacheInspector>::new(&scenario);
        pollster::block_on(harness.run(&[Op::Put {
            file: f0,
            size: FileSize::new(size),
        }]));
        let read = ReadRequest::new(f0, ByteRange::Full);
        let result = pollster::block_on(harness.cache().get(&Path::from(f0.path_str()))).unwrap();
        let mut meta = result.meta.clone();
        meta.e_tag = None;
        let outcome = ReadOutcome::Bytes {
            range: result.range.clone(),
            bytes: pollster::block_on(result.bytes()).unwrap(),
        };
        (harness, read, meta, outcome)
    }

    #[test]
    fn check_answer_untagged_accepts_matching_metadata_and_range() {
        let (harness, read, meta, outcome) = seeded_harness();
        harness.check_answer_with_etag_requirement(
            &read,
            &PathReadResult::with_meta(outcome, meta),
            false,
        );
    }

    #[test]
    #[should_panic(expected = "stripped ETag")]
    fn check_answer_rejects_stripped_etag_when_etag_is_required() {
        let (harness, read, meta, outcome) = seeded_harness();
        harness.check_answer(&read, &PathReadResult::with_meta(outcome, meta));
    }

    #[test]
    #[should_panic(expected = "matches no readable version")]
    fn check_answer_untagged_rejects_mismatched_metadata_size() {
        let (harness, read, mut meta, outcome) = seeded_harness();
        meta.size += 1;
        harness.check_answer_with_etag_requirement(
            &read,
            &PathReadResult::with_meta(outcome, meta),
            false,
        );
    }

    #[test]
    fn list_retires_the_fifo_head_but_preserves_a_fenced_pinned_block() {
        // The first entry updates f0 at the FIFO head. The second entry evicts f0.
        // The observation fence then prevents the third entry from replacing f4.
        let scenario =
            Scenario::arbitrary_bounded(&mut Unstructured::new(&[5; 64]), 2, 0, true).unwrap();
        assert_eq!(scenario.config().max_tracked_paths(), Some(3));
        assert_eq!(scenario.config().active_file_count(), 5);
        let harness = EquivalenceHarness::<NoopCacheInspector>::new(&scenario);
        assert!(harness.list_retires_blocks(0));
        assert!(harness.list_retires_blocks(1));
        assert!(!harness.list_retires_blocks(2));

        let store = Arc::new(InMemory::new());
        let cache = T4Caching::builder(Arc::clone(&store) as Arc<dyn ObjectStore>)
            .with_memory_capacity(8 * BLOCK_SIZE)
            .with_max_tracked_paths(3)
            .with_direct_io(false)
            .build()
            .unwrap();
        let mut model = ReferenceStore::default();
        let [f0, f1, f2, f3, f4] = [0, 1, 2, 3, 4].map(FileName::new);
        let v1_size = FileSize::new(2 * PAGE_SIZE);
        let v2_size = FileSize::new(3 * PAGE_SIZE);

        pollster::block_on(async {
            for file in [f0, f1, f2, f4] {
                let content = model.next_content(v1_size);
                let path = Path::from(file.path_str());
                let put = store
                    .put(&path, Bytes::from(content.whole_bytes()).into())
                    .await
                    .unwrap();
                model.write_behind(file, Some(content));
                model.bind_current_etag(file, put.e_tag.unwrap());
            }

            let pinned_f4 = cache.open(&Path::from(f4.path_str())).await.unwrap();
            let f4_v1_tag = pinned_f4.meta().e_tag.clone().unwrap();
            model.observe_refresh(f4, &f4_v1_tag);
            let warmed = pinned_f4.read(0..PAGE_SIZE, None).await.unwrap();
            assert_eq!(pinned_f4.try_read_memory(0..64), Some(warmed.slice(0..64)));

            let pinned_f0 = cache.open(&Path::from(f0.path_str())).await.unwrap();
            let f0_v1_tag = pinned_f0.meta().e_tag.clone().unwrap();
            model.observe_refresh(f0, &f0_v1_tag);
            let f0_bytes = pinned_f0.read(0..PAGE_SIZE, None).await.unwrap();
            for file in [f1, f2] {
                let meta = cache.head(&Path::from(file.path_str())).await.unwrap();
                model.observe_refresh(file, meta.e_tag.as_deref().unwrap());
            }
            assert_eq!(pinned_f4.try_read_memory(0..64), Some(warmed.slice(0..64)));

            for deleted in [f1, f2] {
                store.delete(&Path::from(deleted.path_str())).await.unwrap();
                model.write_behind(deleted, None);
            }
            for file in [f0, f3, f4] {
                let content = model.next_content(v2_size);
                let path = Path::from(file.path_str());
                let put = store
                    .put(&path, Bytes::from(content.whole_bytes()).into())
                    .await
                    .unwrap();
                model.write_behind(file, Some(content));
                model.bind_current_etag(file, put.e_tag.unwrap());
            }

            let f0_hit = pinned_f0.try_read_memory(0..64).unwrap();
            assert_eq!(f0_hit, f0_bytes.slice(0..64));
            assert!(model.allows_pinned_memory_hit(f0, &f0_v1_tag, 0..64, Some(&f0_hit)));

            let listed: Vec<_> = cache.list(None).try_collect().await.unwrap();
            assert_eq!(listed.len(), 3);
            for (index, (meta, file)) in listed.iter().zip([f0, f3, f4]).enumerate() {
                assert_eq!(meta.location, Path::from(file.path_str()));
                model.observe_listed_refresh(
                    file,
                    meta.e_tag.as_deref().unwrap(),
                    harness.list_retires_blocks(index),
                );
            }

            assert_eq!(pinned_f0.try_read_memory(0..64), None);
            assert!(!model.allows_pinned_memory_hit(f0, &f0_v1_tag, 0..64, Some(&f0_hit)));
            let fenced_hit = pinned_f4.try_read_memory(0..64);
            assert_eq!(fenced_hit, Some(warmed.slice(0..64)));
            assert!(model.allows_pinned_memory_hit(f4, &f4_v1_tag, 0..64, fenced_hit.as_deref()));
        });
    }
}
