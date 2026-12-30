use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;

use super::cold_point::SingleFileFixture;
use super::compaction_churn::CompactionChurnFixture;
use super::pinned_workers::CpuAffinity;
use super::pinned_workers::PinnedWorkers;
use super::read_batch::ReadBatch;
use super::*;

fn smoke_config(dir: &FsPath, keep_files: bool) -> WorkloadConfig {
    let mut raw = vec![
        "tier_workload",
        "--dir",
        dir.to_str().unwrap(),
        "--smoke",
        "--no-direct-io",
    ];
    if keep_files {
        raw.push("--keep-files");
    }
    WorkloadConfig::from_args(&Args::parse_from(raw))
}

#[test]
fn config_paths_affinity_and_keep_files() {
    let root = tempfile::tempdir().unwrap();
    let cfg = smoke_config(root.path(), false);
    let paths = WorkloadRunner::tail_paths(&cfg);
    assert_eq!(paths.len() as u64, cfg.tail_warmup_files + cfg.tail_files);
    assert!(paths[0].as_ref().ends_with(".parquet"));
    assert!(paths[1].as_ref().ends_with(".vortex"));

    let full_cfg =
        WorkloadConfig::from_args(&Args::parse_from(["tier_workload", "--dir", "/tmp/u"]));
    assert_eq!(full_cfg.bypass_fixtures, 32);
    assert_eq!(
        full_cfg.bypass_fixtures as u64 * full_cfg.bypass_reads_per_fixture,
        81_920
    );
    assert_eq!(
        full_cfg.bypass_warmup_reads % full_cfg.bypass_workers as u64,
        0
    );

    let cache = root.path().join("t4-tail.cache");
    std::fs::write(&cache, vec![1u8; 4096]).unwrap();
    smoke_config(root.path(), true)
        .finish_files(std::slice::from_ref(&cache))
        .unwrap();
    assert!(cache.exists());
    cfg.finish_files(std::slice::from_ref(&cache)).unwrap();
    assert!(!cache.exists());

    let affinity = CpuAffinity::from_process().unwrap();
    std::thread::spawn(move || affinity.pin_current_thread(0).unwrap())
        .join()
        .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cold_bypass_and_fixture_cleanup_invariants() {
    let root = tempfile::tempdir().unwrap();
    let config = smoke_config(root.path(), true);
    let runner = WorkloadRunner::new(&config, ScenarioFilter::ColdBypass);
    let results = runner.run_cold_bypass().await.unwrap();
    let expected_ops = config.bypass_fixtures as u64 * config.bypass_reads_per_fixture;
    assert_eq!(results[0].name, "cold_point_4k_bypass");
    assert_eq!(results[0].source_gets, expected_ops);
    assert_eq!(results[0].fetched_bytes, expected_ops * POINT_BYTES);
    assert!(root.path().join("t4-widen.cache").exists());

    // Non-divisible worker counts & error cleanup.
    let sub_root = tempfile::tempdir().unwrap();
    let mut odd_cfg = smoke_config(sub_root.path(), false);
    odd_cfg.bypass_fixtures = 1;
    odd_cfg.bypass_warmup_reads = 5;
    odd_cfg.bypass_reads_per_fixture = 11;
    let odd_res = WorkloadRunner::new(&odd_cfg, ScenarioFilter::ColdBypass)
        .run_cold_point_bypass()
        .await
        .unwrap();
    assert_eq!(odd_res.ops, 11);

    let missing_obj = Arc::new(WorkloadRunner::build_objects(
        &odd_cfg,
        ScenarioFilter::ColdTail,
    ));
    assert!(
        SingleFileFixture::open_cold_point(
            &odd_cfg,
            &missing_obj,
            "err.cache",
            8,
            16,
            Some(64 << 10)
        )
        .await
        .is_err()
    );
    assert!(!sub_root.path().join("err.cache").exists());
}

#[test]
fn pinned_workers_propagate_setup_and_coordinator_panics_without_deadlocking() {
    let affinity = CpuAffinity::from_process().unwrap();
    let probe = HostProbe::new(&[]).unwrap();
    let counter = RequestCounter::default();
    let measured_ran = AtomicUsize::new(0);
    let err = PinnedWorkers::new("setup_panic", 4, &affinity)
        .run(
            &counter,
            &probe,
            0,
            |id, _| {
                assert!(id != 1, "worker panic");
                Ok(())
            },
            || Ok(()),
            |_, _, _, _| {
                measured_ran.fetch_add(1, Ordering::Relaxed);
                Ok(())
            },
        )
        .err()
        .unwrap();
    assert!(err.to_string().contains("panicked"));
    assert_eq!(measured_ran.load(Ordering::Relaxed), 0);

    let unwind = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        drop(PinnedWorkers::new("coord_panic", 4, &affinity).run(
            &counter,
            &probe,
            0,
            |_, _| Ok(()),
            || -> Result<(), Error> { panic!("coord panic") },
            |_, _, _, _| Ok(()),
        ));
    }));
    assert!(unwind.is_err());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn compaction_path_churn_and_replay_verification() {
    let root = tempfile::tempdir().unwrap();
    let cfg = smoke_config(root.path(), false);
    let runner = WorkloadRunner::new(&cfg, ScenarioFilter::CompactionChurn);
    let results = runner.run_compaction_path_churn().await.unwrap();
    assert_eq!(results[0].name, "compaction_lazy_path_churn");
    assert!(
        results[0]
            .durable_gb_per_s
            .is_some_and(|g| g > 0.0 && g <= results[0].gb_per_s())
    );
    assert!(results[0].json_object().contains("\"durable_gb_per_s\":"));
    assert!(!root.path().join("t4-compaction-churn.cache").exists());

    let paths = Arc::new(WorkloadRunner::compaction_churn_paths(&cfg));
    let floor = paths.iter().map(|p| p.as_ref().len() as u64).sum();
    let log_tmp = root.path().join("t4-compaction-churn.cache.log.tmp");

    // The last batch can retry rotation after the reads finish. Keep the
    // obstruction until shutdown drains the writer and seals the log.
    let fixture = CompactionChurnFixture::open(&cfg, &runner.objects).unwrap();
    std::fs::create_dir(&log_tmp).unwrap();
    let measured = fixture.measure(&cfg, &runner.objects, &paths).await;
    fixture.shutdown().await.unwrap();
    std::fs::remove_dir(&log_tmp).unwrap();
    let err = fixture
        .finish_and_verify_log(&cfg, &runner.objects, &paths, floor, measured)
        .await
        .unwrap_err();
    assert!(
        err.to_string().contains("unexpected compacted log size"),
        "{err}"
    );
    assert!(root.path().read_dir().unwrap().next().is_none());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn compaction_reports_live_log_loss_at_shutdown() {
    let root = tempfile::tempdir().unwrap();
    let cfg = smoke_config(root.path(), false);
    let runner = WorkloadRunner::new(&cfg, ScenarioFilter::CompactionChurn);
    let log = root.path().join("t4-compaction-churn.cache.log");
    let paths = Arc::new(WorkloadRunner::compaction_churn_paths(&cfg));
    let fixture = CompactionChurnFixture::open(&cfg, &runner.objects).unwrap();
    std::fs::remove_file(&log).unwrap();
    let measured = fixture.measure(&cfg, &runner.objects, &paths).await;
    let err = fixture
        .finish_and_verify_log(&cfg, &runner.objects, &paths, u64::MAX, measured)
        .await
        .unwrap_err();
    assert!(err.to_string().contains("persistence failure"), "{err}");
    assert!(root.path().read_dir().unwrap().next().is_none());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn straggler_amplification() {
    let root = tempfile::tempdir().unwrap();
    let cfg = smoke_config(root.path(), false);
    let res = WorkloadRunner::new(&cfg, ScenarioFilter::SimulatedNetwork)
        .run_simulated_network()
        .await
        .unwrap();
    let straggler = res
        .iter()
        .find(|r| r.name == "net_straggler_raced")
        .unwrap();
    assert!(straggler.p99_ns > 0 && straggler.source_gets > straggler.ops);
}

#[tokio::test(flavor = "current_thread")]
async fn indexed_batch_drains_remaining_workers_after_early_error() {
    use tokio::sync::Barrier;

    let completed = Arc::new(AtomicUsize::new(0));
    let c_ref = Arc::clone(&completed);
    let all_started = Arc::new(Barrier::new(4));
    let err = ReadBatch::run_indexed(0..16, 4, move |idx| {
        let c = Arc::clone(&c_ref);
        let all_started = Arc::clone(&all_started);
        async move {
            if idx < 4 {
                all_started.wait().await;
            }
            if idx == 0 {
                return Err("idx 0 failed".into());
            }
            for _ in 0..8 {
                tokio::task::yield_now().await;
            }
            c.fetch_add(1, Ordering::Relaxed);
            Ok(idx as u64)
        }
    })
    .await
    .unwrap_err();
    assert!(err.to_string().contains("idx 0 failed"));
    assert_eq!(completed.load(Ordering::Acquire), 15);
}

#[tokio::test]
async fn clock_scan_promotes_on_hit_two_without_refetches() {
    let dir = tempfile::tempdir().unwrap();
    let args = Args::parse_from([
        "tier_workload",
        "--scenario",
        "clock-hot-scan",
        "--dir",
        dir.path().to_str().unwrap(),
        "--smoke",
        "--no-direct-io",
    ]);
    let config = WorkloadConfig::from_args(&args);
    let result = WorkloadRunner::new(&config, args.scenario)
        .run_clock_hot_scan()
        .await
        .unwrap();
    assert_eq!(result.ops, 28);
    assert_eq!(result.asked_bytes, result.ops * BLOCK_BYTES);
    assert_eq!((result.source_gets, result.fetched_bytes), (0, 0));
    assert!(result.cpu_seconds.unwrap() > 0.0);
    assert_eq!(dir.path().read_dir().unwrap().count(), 0);
}
