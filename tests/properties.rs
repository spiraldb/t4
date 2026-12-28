//! PR-gated `arbtest` property tests and deterministic regression tests backed by `t4-models`.

#[cfg(feature = "object-store")]
#[path = "support/equivalence.rs"]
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

/// Property 2: `RemoteCache` (runs even under `--no-default-features`) matches `t4-models` across
/// versioned (`Some(etag)`) and immutable (`None`) handles, memory-only and disk-backed tiers,
/// small memory pools forcing `CallerPins` copy fallback and disk spillover, and 4 KiB alignment.
#[path = "properties/remote_cache_properties.rs"]
mod remote_cache_properties;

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
    use t4_models::{FileName, FileSize, ReferenceStore};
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
