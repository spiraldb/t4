# 14 — Simulation and verification

`t4` uses complementary verification layers to check arithmetic bounds, weak-memory atomics, undefined behavior, thread interleavings, crash and fault recovery, and end-to-end storage equivalence.

## Verification layers

| Layer | Target / bug class | Local command | CI schedule |
| --- | --- | --- | --- |
| **Verus** | Arithmetic, range, bitmap, plan-validation, and log-replay invariants | `cargo verus focus --features verus` | PR, `merge_group`, push to `main` (`.#proofs`) |
| **Loom** | Weak-memory atomic orderings in `ChunkTable`, `CallerPins`, `MemoryPool`, `AdmissionGate`, `BellLatch`, `SubmissionBell`, `TaskCompletion` / `PendingCompletion`, and `WakerRelay` | `RUSTFLAGS="--cfg loom" cargo test --locked -p t4 --no-default-features --lib ::loom_` | PR, `merge_group`, push to `main` (`.#loom`) |
| **Miri** | Undefined behavior, aliasing, and alignment in pure-Rust unit tests | CI-only (see [Miri](#undefined-behavior-checking-miri)) | PR, `merge_group`, push to `main` (`miri` job) |
| **Shuttle** | Multi-threaded races and deadlocks under Probabilistic Concurrency Testing (PCT) schedules (`12-seeded-concurrency-tests.md`) | `cargo test --locked --features shuttle` | PR and push to `main` (Linux, macOS, Windows `suite: shuttle`). `merge_group` (Linux, Windows `suite: shuttle`, and `mq-deep-verify` masked-seed pass, without macOS Shuttle). Nightly masked-seed runs |
| **Deterministic simulation (`t4::sim`)** | Zero-thread virtual clock, I/O reordering, disk/log faults, crash, and reboot | `cargo test --locked --features simulation,__verify --test simulation_dst` | PR, `merge_group`, push to `main` (Linux, macOS, Windows). Nightly multi-seed sweep |
| **Properties (`t4-models` + `arbtest`)** | Reference-model equivalence, `CacheVerifier` at-rest/kill invariants, compaction, write-through | `cargo test --locked --features __verify --test properties` | PR, `merge_group`, push to `main` (Linux and macOS via `.#tests`, Windows via Cargo). Nightly extended property and chaos sweep |
| **Transparency (`t4-ephyra`)** | Shrunk `ObjectStore` transparency tests (conditional reads, `HEAD`, listings, `read_ranges`, `delete_stream`) | `cargo test --locked -p t4-ephyra` | Path-filtered PR and `merge_group`, push to `main` (`.#workspace`, fixed seed). Nightly fresh seed |
| **Fuzzing (`t4-fuzz`)** | Coverage-guided libFuzzer targets (cache, log, frames, and shared mode. `shared_owner` and `shared_mode` require `RUSTFLAGS="--cfg t4_simulated"`) | `TMPDIR=/dev/shm cargo fuzz run <target> -- -timeout=10` | Path-filtered PR and `merge_group`, push to `main` compile check (`.#workspace`). Nightly 25-minute run per target (75 m timeout for `shared_mode`, 45 m for others) |

## Deterministic simulation engine (`t4::sim`)

Deterministic simulation splits into a stable core feature (`simulation`) and a SemVer-exempt extension (`unstable-sim = ["simulation"]`). Pass a `&Simulation` to `CacheBuilder::with_simulation` on `RemoteCache::builder` or `T4Caching::builder` to run the production cache engine with zero background OS threads.

### Public API split (`simulation` vs. `unstable-sim`)

- **`simulation` (stable, zero `FaultQueue` overhead):** This stable feature exports `IoCompletionOrder` (`Fifo`, `Lifo`, `SeededRandom`) and the core `t4::sim::Simulation` clock and stepping API. It covers construction (`new`, `manual`, `seed`), virtual time (`now`, `advance_time`, `next_timer_deadline`, `sleep`), and stepping (`has_pending_work`, `step`, `run_until_idle`). It also covers completion ordering (`set_completion_order`, `completion_order`) and lifecycle controls (`crash_process`, `reboot_host`). Without `unstable-sim` or `__verify`, `SimIoState` compiles out `FaultQueue` completely.
- **`unstable-sim` (SemVer-exempt, implies `simulation`):** This SemVer-exempt feature exports `SimIoStats` plus fault-injection, multi-device, and inspection controls on `Simulation`:
  - Manual-stepping controls and inspection: `set_manual_stepping`, `is_manual_stepping`, `pending_io_count`.
  - Multi-device `st_dev`, copy-on-write, and free-space controls: `set_free_space`, `free_space`, `set_overwrites_allocate_blocks`, `overwrites_allocate_blocks`, `set_device_overwrites_allocate_blocks`, `device_overwrites_allocate_blocks`, `set_path_device`, `set_prefix_device`, `file_device`, `set_device_free_space`, `device_free_space`.
  - Fault injection: `fail_next_chunk_read`, `short_read_next_chunk`, `fail_next_chunk_write`, `short_write_next_chunk`, `fail_next_log_append`, `tear_next_log_append`.
  - Raw simulated file, boot ID, and I/O counter inspection: `truncate_file`, `file_size`, `read_file`, `boot_id`, `io_stats`.

### Architecture

- Zero background OS threads: `SimDriver` (`src/sim/driver.rs`) replaces the OS I/O worker thread, and `SimWriterTask` replaces the background disk-writer thread. Both register in `SimCore` and execute cooperatively on the caller's thread.
- Virtual clock and timer queue: `SimClock` (`src/io/time/virtual_clock.rs`) maintains a virtual `Duration` timestamp and a `BTreeMap<(Duration, u64), Option<Waker>>` timer queue. Callers query `now()` and `next_timer_deadline()`, create timers with `sleep(duration)`, and fire expired timers in deterministic `(deadline, id)` order via `advance_time(delta)`.
- Seeded pseudorandom number generator (PRNG): `SimRng` (`src/sim/rng.rs`, `#[doc(hidden)]` behind `simulation` and `__verify`) implements `SplitMix64` with zero external dependencies. It generates deterministic virtual `boot_id` UUIDs and drives randomized I/O completion selection.
- Cooperative and manual stepping:
  - `Simulation::new(seed)` starts in cooperative auto-stepping mode. Awaiting disk reads, disk writes, or `shutdown().await` advances simulated I/O and writer batches automatically so single-threaded `block_on` callers never deadlock.
  - `Simulation::manual(seed)` (or `unstable-sim` `set_manual_stepping(true)`) queues disk I/Os and writer batches until the host calls `step()` or `run_until_idle()`. Hosts inspect pending state with `has_pending_work()` (and `pending_io_count()` under `unstable-sim`).
- Unified in-memory disk: `Simulation` shares `InMemoryDisk` (`src/io/file_system/simulated.rs`) with Shuttle. It models per-inode bytes, `flock` exclusion, 4 KiB direct-I/O alignment checks, allocated-page headroom accounting (1 TiB default virtual drive), and `boot_id`.
- Cross-platform disk simulation: `InMemoryDisk` does not touch OS file descriptors, so simulation tests run on Linux, macOS, and Windows.
- I/O completion ordering: `set_completion_order(IoCompletionOrder)` selects `Fifo` (default), `Lifo`, or `SeededRandom` across globally sequenced in-flight operations.
- Fault injection and inspection (`unstable-sim`):
  - Chunk I/O fault injectors include `fail_next_chunk_read(kind)`, `short_read_next_chunk(max_bytes)`, `fail_next_chunk_write(kind)`, and `short_write_next_chunk(max_bytes)`.
  - Log fault injectors include `fail_next_log_append(kind)` and `tear_next_log_append(keep_bytes)` (writes `keep_bytes`, then returns `WriteZero`).
  - Space, multi-device, and file helpers include `set_free_space`, `set_device_free_space`, `set_path_device`, `set_prefix_device`, `file_device`, `truncate_file`, `file_size`, and `read_file`.
  - `set_device_overwrites_allocate_blocks(device, true)` models [copy-on-write allocation](13-persistence.md) on one device. Other devices retain their own modes.
  - Inspection helpers expose `boot_id()` and `io_stats()`. `SimIoStats` tracks chunk reads, chunk writes, failed chunk writes, log appends, bytes read, and bytes written.
- Straggler racing under simulation: `with_simulation` wires the virtual timer for timeouts and late races, and leaves late racing off by default. Call `.with_straggler_quantile(Some(quantile))` to enable virtual-time late races without `.with_sleep(...)`. When `with_sleep` overrides the simulation timer, `t4` defaults to `Some(0.9)` unless `.with_straggler_quantile(None)` disables it.
- Crash, clean drop, and reboot lifecycles:
  - Clean `IoWorker` drop: `SimIoWorkerRegistration::drop` calls `SimCore::unregister_io_worker`. While the process epoch is alive, it drains queued and in-flight ops via `BackendLoop::drain_worker` and does not abort them. By contrast, `unregister_writer` still aborts pending writer slots.
  - `crash_process()` simulates `SIGKILL`. It advances `process_epoch`, releases simulated `flock` locks, and aborts live workers and writers in that dead epoch. It also discards unlanded in-flight I/Os and unflushed log records and keeps `boot_id` plus landed disk and log bytes.
  - `reboot_host()` runs `crash_process()` and rotates the virtual `boot_id` UUID before waking aborted waiters, so the next cache build starts cold.

### Simulation coverage (`tests/simulation_dst.rs`, `tests/simulation_dst/`)

`tests/simulation_dst.rs` requires `--features simulation,__verify` (or `simulation,__fuzz`) and tests `RemoteCache` and `T4Caching` end to end under `t4::sim`. It delegates to submodules under `tests/simulation_dst/` (`crash_recovery.rs`, `disk_faults.rs`, `disk_only_invalidation.rs`, `executor.rs`, `headroom.rs`, `object_store_dst.rs`, `panic_recovery.rs`, `seeded_replay.rs`, `tiny_clock.rs`, `wake_order.rs`):

- **Zero-thread execution and determinism:** Verifies zero spawned OS threads across read, spill, promotion, and `shutdown()`, and checks bit-for-bit deterministic replay across seeded workloads.
- **Manual reordering:** Exercises `Lifo` and `SeededRandom` completion ordering, including global submission ordering across multiple caches.
- **Virtual-clock timeouts:** Configures late racing via `with_straggler_quantile` (or internal `with_read_policy` tests) and drives late-racer starts via `advance_time()` without wall-clock waits.
- **Disk and log fault recovery:** Injects chunk-read `EIO`, short reads (checking remote fallback and refill), and chunk-write `EIO`. Also tests low disk headroom, `ENOSPC` recovery after truncation or log removal, log-append `EIO`, and torn log tails with valid-prefix replay.
- **Disk-only invalidation replay (`disk_only_invalidation.rs`):** Replays seeded disk-only (`memory_capacity = 0`) caches across invalidations, crashes, reboots, and post-shutdown retirements with and without cache churn. It compares survival traces and raw log bytes across runs.
- **Seeded replay oracle (`seeded_replay.rs`):** `ReplayStore` and `FetchedVersion` track active `(version, size, blocks)` remote GETs per path across crash, reopen, and reboot boundaries. Resurrected blocks from retired versions or mismatched sizes cannot satisfy reads without a fresh remote fetch. Torn-tail tests capture `committed_base_len` immediately before `sim.step()` so truncation cuts only the pending writer append. The suite also rewrites paths under tagged and immutable versions with bypass enabled across clean restarts, crashes, and reboots, and feeds invalid ranges through replay. It further checks sustained compaction outages (`seeded_replay_sustained_compaction_outage_bounds_growth_and_recovers`).
- **`ObjectStore` shutdown and drop lifecycles (`tests/simulation_dst/object_store_dst.rs`):** Checks single-threaded `T4Caching` shutdown persistence (`t4_caching_runs_single_threaded_with_zero_threads_and_persists_on_shutdown`), clean-drop committed-log preservation, and post-shutdown sealed-log invalidation (`post_shutdown_retirement_invalidates_sealed_log_and_simulated_drop_preserves_committed_log`).
- **Crash, reboot, and eviction lifecycles:** Compares clean `shutdown().await`, abrupt `crash_process()`, and `reboot_host()` across live disk eviction, chunk reuse, and persistence log compaction churn.
- **Waker, panic, and epoch isolation:** Checks reentrant completion, shutdown, and queue wakers, custom `RawWaker` clone and drop reentrancy, and writer or replay panic recovery. Also checks cross-reboot isolation so stale writers cannot consume faults from the next boot.

### Limitations

`CacheBuilder::build()` returns `Error::InvalidArgument` when a builder combines `with_multiprocess_sharing()` and `with_simulation()`. Shuttle tests shared-mode concurrency instead (`12-seeded-concurrency-tests.md`).

## Formal verification (Verus)

Verus proves safety and structural invariants across core cache modules under `src/cache/` (plus `PAGE_SIZE`, `PAGE_SIZE_U32`, and `PAGE_SIZE_U64` in `src/lib.rs`):

- `src/cache/mod.rs` — `BlockKey` and `FileVersionId` encoding and ordering.
- `src/cache/page_align.rs` — 4 KiB alignment checks and rounding.
- `src/cache/read_output/mod.rs` — page-rounded output bounds, loans, and copy slice offsets.
- `src/cache/storage/index/read_plan.rs` — block coverage and file-length clamping.
- `src/cache/storage/index/file_version.rs` — file-version bounds and range clamping.
- `src/cache/storage/index/page_window.rs` — per-block page windows within chunks.
- `src/cache/policy/read.rs` — `ValidatedReadPlan::validate` (proves sorted, non-empty, disjoint `GET` requests, miss coverage, file-block bounds, and in-flight join thresholds).
- `src/cache/storage/disk/disk_chunks.rs` — striped disk offsets and `u64` overflow safety.
- `src/cache/storage/chunks/free_chunks.rs` — free-set, mask-membership, and count invariants for allocation, masked allocation, and release.
- `src/cache/storage/memory/caller_pins/mod.rs` — `StripeWord` and `TokenOwners` guards for the striped caller-pin drain single-winner release protocol.
- `src/cache/storage/persistence/log/mod.rs` — replay `next_id` monotonicity, chunk bounds, and unique block placement.
- `src/cache/t4_caching/known_files/mod.rs` — `ObservationFence` (a zero-cost Verus `ghost struct` with `sample: FenceSample` and ghost `current_obs: nat`). Executable samplers and mutations (`KnownBeforeSnapshot::capture`, `FenceSample::capture`, `FenceSample::decides_to_keep`, `MetasMutation::advances_epoch`) bind directly to `lemma_capture` and `lemma_fence`.

Proofs compile only when Verus sets `cfg(verus_only)` alongside `--features verus`. Run `cargo verus focus --features verus` to prove `t4` alone, or `cargo verus verify --features verus` to prove dependencies with Verus metadata such as `bbtree`.

In CI, `nix build -L .#proofs` runs `cargo verus focus`. The check enforces the expected verified-item count in `flake.nix` with zero errors. It also verifies that `vstd` in `Cargo.toml` matches `verusVersion` in `flake.nix`. A regex scan over `src/` rejects unapproved proof bypasses (`external_body`, `assume_specification`, `axiom fn`, `verifier::external`, `assume(`, `admit()`).

The `SeqCst` fences in `Tiers::publish_block` and `BlockTable::remove_version_with` depend on the audited atomic visibility rules of the pinned `bbtree` version in `Cargo.toml`.

Verus upgrades keep `verusVersion` in `flake.nix` and `vstd` in `Cargo.toml` aligned. They also verify `bbtree` compatibility against its audited atomic visibility rules and update the `bbtree` pin only after a new audit.

## Weak-memory model checking (Loom)

Shuttle schedules threads under sequential consistency. To catch missing `Acquire`/`Release` edges and Store-Load reorderings, `t4` runs [Loom](https://github.com/tokio-rs/loom) on its core lock-free synchronization protocols. Under `cfg(all(loom, test))`, `src/io/sync.rs` swaps atomics, locks, and condvars to `loom::sync`:

- `ChunkTable` and `ClockPolicy` (`src/cache/storage/chunks/chunk_table.rs`, which tests `src/cache/policy/clock/mod.rs`): tests check concurrent publish, pin, unpublish, reallocation ownership, and free-count accounting. They also check unindex-then-pinned-evict retirement against stale refills and tier moves, plus `ClockPolicy` victim visibility (`loom_clock_retire_refill_race`).
- The `CallerPins` tests in `src/cache/storage/memory/caller_pins/` check the Dekker fences for promotion from `UNSTRIPED` to `STRIPED`. They check that only one reader releases a drained stripe and that chunk reclamation stays within its limit.
- The `MemoryPool` tests in `src/cache/storage/memory/mod.rs` check the lifetime of the raw `Arc<PoolInner>` across speculative reads.
- The `AdmissionGate` test in `src/cache/storage/write_admission.rs` checks that a reader sees slot retirement when it observes zero active admissions.
- `SessionWaker` / `BellLatch` (`src/cache/cache_stores/shared/owner/session_waker.rs`): tests check the Store-Load wakeup protocol between single or dual producer threads and the owner session consumer.
- The `SubmissionBell` test in `src/io/submission_bell.rs` checks two producers that can share one notification. The worker must see queued work or receive a wakeup if it parks.
- `TaskCompletion` / `PendingCompletion` and `WakerRelay` (`src/io/io_task.rs`, `src/io/waker_relay.rs`): tests check waker replacement, cancellation, disconnect delivery, and relay teardown races.

Use the CI filter to select the Loom models.

```bash
RUSTFLAGS="--cfg loom" cargo test --locked -p t4 --no-default-features --lib ::loom_
```

CI runs `nix build -L .#loom` on every PR, merge group, and push to `main`. That check runs Clippy with `-D warnings` and enforces the expected Loom test count in `flake.nix`.

## Undefined behavior checking (Miri)

Miri runs in CI only. The Linux job uses `nix develop .#miri` to enter the shell that `devShells.miri` defines.
This shell supplies the Miri toolchain and `cargo-nextest`.

The workflow runs both nextest profiles from `.github/miri-nextest.toml`.
Both profiles disable default features and use alternation-free `test(/^.../)` filter clauses. The `default` profile runs with no extra features, and the `simulation` profile adds `--features simulation`.

The default profile runs `concurrent_pins_and_owned_holds_delay_reuse` directly on `ChunkTable`.
Two readers pin the same block while the publisher removes it.
The test checks that the allocator can reuse the chunk only after the last hold ends.

The default profile also covers these cases.

- The preferred and fallback masks in `FreeChunks::allocate_masked`
- Replacement and removal of wakers in `WakerSlots`
- Concurrent release of two slices on one stripe after the pool drops
- Waker delivery and teardown in `WakerRelay`

To select a pure Rust test for Miri, add a filter to `.github/miri-nextest.toml`.
Do not annotate tests with `#[cfg_attr(miri, ignore)]`.

The `miri` job lists the tests before it runs them. The job fails if a filter clause matches zero tests.

Under `cfg(miri)`, `PoolMemory` uses `std::alloc::alloc_zeroed` and `dealloc` for buffers with 2 MiB alignment.
It skips Linux `madvise`.

## Seeded concurrency testing (Shuttle)

Multi-threaded cache, network, policy, I/O-worker, and shared-mode tests run under Shuttle PCT (depth 3) on fixed seeds in `src/io/test_schedule/mod.rs`. Run the full suite without a test-name filter:

```bash
cargo test --locked --features shuttle
```

In `shared_scenario`, each read captures the version floor for its process and file at the start.
Each completed observation raises that floor to the maximum version step seen so far.
A late answer can satisfy its own start floor but cannot lower the floor for later reads.
Confirmed `retired_before` floors persist across `Kill`.

`check_fetches` enforces an upper bound on conditional (`If-Match`) range GETs under custom reads, timeouts, and uncached stream-window allowances.
Dedicated regressions assert exact per-block fetch counts.
Scenarios track weak and repeated tags across writes and untagged `LIST` results.
They reject earlier-second metadata after `LIST` and accept current bytes after stale weak hints.
`ReadListed` exercises invalid, empty, inverted, and past-EOF `FileHandle::read` ranges (`listed_range`).
Scenarios vary `with_zero_copy_min_bytes` and retain short slices until rest, while unit-test (`#[cfg(test)]`) runs verify the scaled `KnownFiles` limit on every shared process.

In `ChaosWorkload` (`src/cache/t4_caching/tests/chaos_linearizability/mod.rs`, `workload.rs`), workers draw random operations such as reads, writes, `Invalidate`, and `InvalidateAll`.
Each worker uses its observed mutation commit sequence (`PathHistory::local_mutations`) as its read-your-writes floor and tracks origin-rejected `Precondition` outcomes (`OriginConditionRejected`).
Workers treat sibling-path pressure under bounded `KnownFiles` capacity as contended for `TimestampRead`, and carry surviving client floors across owner takeover checks.

See [`12-seeded-concurrency-tests.md`](12-seeded-concurrency-tests.md) for seed replay (`T4_SHUTTLE_REPLAY`), `T4_SHUTTLE_SEED` XOR-mask rules, simulated OS boundaries, and real-OS test coverage. Nightly CI (`fuzz.yml`) runs `shuttle-fresh-seeds` for 25 minutes with random `T4_SHUTTLE_SEED` XOR masks and a raised `T4_SHUTTLE_BUDGET`.

## Workspace-private verification features

Workspace-private `#[doc(hidden)]` Cargo features isolate test and fuzz hooks from the public API:

- **`__internal`** (implies `unstable-placement-policy`): exposes `t4::__internal::{PAGE_SIZE, PAGE_SIZE_U64, policy}` (including `ReadPolicy`, `FetchRuns`, `RaceStragglers`, and `FixedPlacementPolicy`) plus hidden builder hooks (`with_read_policy`, `with_waiting_gets_merged`, `with_max_log_bytes`).
- **`__verify`** (implies `__internal`): exposes `t4::__internal::CacheVerifier` (`check_remote_at_rest`, `wait_remote_until_at_rest`, and `remote_tracked_paths_capacity` on `RemoteCache`) plus internal simulation fault hooks. With `object-store`, `CacheVerifier` also exposes `check_at_rest`, `wait_until_at_rest`, and `abandon_persistence` for `T4Caching` only. With `simulation`, `__verify` also exposes `t4::sim::SimRng`.
- **`__fuzz`** (implies `object-store`, `unstable-sim`, `__verify`, `dep:arbitrary`): This feature exposes `CacheVerifier::check_what_a_kill_keeps` and Unix harness types in `t4::__fuzz`. Those types are `FuzzedFrame`, `FuzzedLogBase`, `FuzzedLogRecords`, and (under `shuttle`, `object-store`, and `--cfg t4_simulated`) `FuzzedSession` and `SharedScenario`.

## Model-based equivalence, property testing, and fuzzing

### Reference models (`t4-models`) and equivalence runner

`models/src/lib.rs` defines the shared test oracle used by property tests and fuzz targets:

- `ReferenceStore` tracks every object version written to the underlying store or through `T4Caching`. It checks whether each read outcome is legal under `t4`'s version-trust rules (`03-cache.md`).
- `ReadPlanOracle` provides an independent bitmap oracle that checks `ReadPlan` acceptance rules.
- `Scenario` and `Op` define random workloads that cover reads, `List`, `OpenListedHint`, `ConditionalGet`, puts, multipart puts, deletes, copies, renames, `Invalidate`, `InvalidateAll`, restarts, and kills. They also cover multi-span `GetRanges` (`16 KiB`, `64 KiB`, `1 MiB` gaps and duplicates), `ReadIntent::Bypass`, `GiveUpWrite`, and `RaceWriteAndObserve` (`GetRanges` and untagged-`LIST` rewrite races). `TierConfig` varies `with_zero_copy_min_bytes`, `with_bypass_below`, and `__internal` `with_waiting_gets_merged`, while `EquivalenceHarness` retains short slices until rest.

`tests/support/equivalence/mod.rs` (with submodules `race_store.rs`, `races.rs`, `script.rs`, and `scripted_policies.rs`) runs `Scenario`s against `T4Caching` and `ReferenceStore`. It invokes `CacheVerifier` hooks (`wait_until_at_rest` and `abandon_persistence` behind `__verify`, plus `check_what_a_kill_keeps` behind `__fuzz`).

### Property tests (`tests/properties.rs`, `tests/properties/`)

`tests/properties.rs` requires `--features __verify` and delegates to submodules under `tests/properties/` with `arbtest`. CI runs `--features __verify --test properties` (with and without default features) and `--features __fuzz --lib --test properties` on every PR:

- `read_plan_properties.rs`: tests custom `ReadPolicy`, `ValidatedReadPlan` against `ReadPlanOracle`, and bypass carving and retry.
- `io_lifecycle_properties.rs`: tests I/O callback unwind isolation, loser cancellation, disk-write preservation across abandoned reads, and single disk-failure reporting with exact refetch.
- `remote_cache_properties.rs` (with `ranges.rs` and `regressions.rs`): runs `RemoteHarness` in process, as a shared owner with a connected client, and through owner takeover. The owner uses `ClockPolicy` with random `with_bypass_below` or a scripted policy. Coverage spans `ObjectVersion::{Tag, Immutable, Uncached}`, length-limit keys, `read_ranges`, `ReadIntent::Bypass`, `invalidate` / `invalidate_all`, invalid/empty/past-EOF ranges, `admit_committed`, and `with_zero_copy_min_bytes`. It checks exact `known_size` matching, zero-commit bypass guarantees, 4 KiB pointer-offset alignment, and `CacheVerifier` at-rest invariants (`AtRestError::ProvisionalRead`).
- `stalled_peer_properties.rs`: tests stalled-peer recovery with `__internal` `with_waiting_gets_merged`, shared admission at `MAX_OPEN_READS`, and mismatched-length or oversized responses across disk, memory, and bypass admissions. It also tests owner exits, dropped reads, and stalled fills raced with bypassed oversized responses that revoke uncommitted versions.
- `t4_caching_properties.rs`: tests `T4Caching` against `ReferenceStore` across `with_zero_copy_min_bytes`, `with_bypass_below`, `__internal` `with_waiting_gets_merged`, `invalidate`, `invalidate_all`, online compaction, bounded `max_tracked_paths`, and `with_write_through(limit)`. It also covers weak and repeated tags, untagged `LIST` whole-second timestamp checks, and multi-range short-slice retention. It checks `CacheVerifier::wait_until_at_rest` under `__verify` and `CacheVerifier::check_what_a_kill_keeps` under `__fuzz`.
- `regressions.rs`: covers corner-case regressions such as zero-byte objects, exact 1 MiB boundaries, caller-pin exhaustion, alternating version replacements, and repeated copies.

`tests/public_api.rs` verifies the public API surface without internal hooks (`cargo test --locked --features unstable-placement-policy,unstable-sim --test public_api`).

### `ObjectStore` transparency (`t4-ephyra`)

`ephyra/tests/store_transparency.rs` (`ephyra/README.md`, with submodules `deletes.rs`, `provenance.rs`, `requests.rs`, and `versioned_memory.rs`) enables `__verify` (`CacheVerifier`) and tests `T4Caching` against the underlying store. Operations include `get`, `get_opts` conditional reads, `get_ranges`, `FileHandle::read_ranges`, `head`, `list`, `put`, `delete`, `copy`, `rename`, `open_listed`, `invalidate`, `invalidate_all`, and restarts. `delete_stream` checks cover input errors, per-key `NotFound`, lost `Batch` responses, partial drops, and `InFlightDeletes` overflow past `32,768` distinct paths. Scenarios also test all `ReadIntent` variants (including `ReadIntent::Bypass`), `with_zero_copy_min_bytes`, request `Extensions`, quoted-comma strong ETags (`"v1,{seq}"`), weak ETags (`W/...`), and `VersionedMemory` timestamp progression. Every operation must return matching metadata, attributes, non-`HEAD` body bytes, and error variants. Cached `If-Match` hits on `open_listed` hints can omit store attributes and `version`.

The cancellation tests use the same checks as ordinary reads for each result or error that arrives within the poll budget.
For a current or superseded hint, `open_listed` must preserve the location, size, and ETag.

- PR gate: `.#workspace` runs `cargo test --locked --offline --package t4-ephyra` on a fixed seed.
- Nightly CI: `fuzz.yml` runs `ephyra-fresh-seed` for 25 minutes on a fresh random seed and uploads regression artifacts on failure.

### Coverage-guided fuzzing (`t4-fuzz`)

`fuzz/Cargo.toml` defines the libFuzzer targets (`fuzz/README.md`):

- `cache_equivalence` tests full `T4Caching` vs. `ReferenceStore` equivalence on real tmpfs cache files (`TMPDIR=/dev/shm`) with scripted placement and read policies, dropped reads, restarts, and kill checks.
- `frames` tests shared-mode protocol frame decode/encode round-trips.
- `log_base` checks that each accepted base encodes to the original bytes. `FuzzedLogBase` restores the indexes and checks chunk ownership against the placement policy. It creates no files or worker threads.
- `log_records` tests persistence log appended record replay, CRC32C checks, and torn-tail prefix recovery. It also checks the full `ObjectCache` restore path.
- `shared_owner` (`RUSTFLAGS="--cfg t4_simulated"`) sends misbehaving client frames against a live Shuttle-simulated owner and a well-behaved peer client. Inputs cover `u16` read IDs, `255..=257` open-read batches past `MAX_OPEN_READS = 256`, `Burst` floods around `2,048` frames, `ForgetPath`/`ForgetAllPaths`, and `Oversized` frames.
- `shared_mode` (`RUSTFLAGS="--cfg t4_simulated"`) runs multi-client shared-mode scripts under Shuttle's seeded random scheduler.

PR CI compiles all `t4-fuzz` binaries with `RUSTFLAGS="--cfg t4_simulated"` in `.#workspace`. Nightly CI (`.github/workflows/fuzz.yml`, 10:00 UTC) fuzzes each target for 25 minutes with minimized `actions/cache` corpora and uploads inputs that cause failures. `shared_mode` uses a 75-minute job timeout (versus 45 minutes for the other targets) so `cargo fuzz cmin` finishes.

## CI and benchmark gates

- `.github/workflows/rust-ci.yml` runs on PRs and merge groups. Pushes to `main` and manual dispatches also start the workflow.
  - The Linux `ci` job builds `.#fmt` and `.#lint` alongside the Rust checks. It checks the `Cargo.toml` `rust-version` MSRV (`cargo check --locked -p t4 --lib` across `--no-default-features`, default, `simulation`, `object-store`, and `io-uring`). On the pinned stable toolchain, it runs `cargo check --locked -p t4 --all-targets` and FreeBSD and NetBSD Clippy cross-checks. It also unpacks the packaged `.crate` archive and checks its test targets with `cargo check --tests`.
    - `.#fmt` checks Rust with `rustfmt` and TOML with `taplo`. It runs `yamllint` on the workflow configuration and `ruff format --check` on `bench/ci`.
    - `.#lint` runs `typos` and `ruff check`. Ruff checks the Python code in `bench/ci`.
    - `.#clippy` checks `--all-features`, default, `--no-default-features`, `simulation`, `unstable-placement-policy,unstable-sim`, `shuttle`, `object-store`, `__verify` test targets, rustdoc (`RUSTDOCFLAGS="-D warnings"`), and Linux `--no-default-features --features io-uring`.
    - `.#tests` runs `--features __fuzz`, `--no-default-features`, `--features __verify --test properties` (with and without defaults), `--test public_api` (including `unstable-placement-policy,unstable-sim`), `--no-default-features --features simulation,__verify --test simulation_dst`, and `t4-models`. Linux also builds `.#loom` and `.#proofs`.
    - `.#deslop` runs `deslop-please` across the feature configurations in `flake.nix`. Each run uses `.deslop-please.allow`.
  - `macos` builds `.#clippy` and `.#tests`.
  - `windows` runs on the pinned stable toolchain in `.github/workflows/rust-ci.yml` in a `suite: [tests, shuttle]` matrix. Clippy checks default, `--no-default-features`, `__internal`, `__verify`, `shuttle`, `simulation`, and `simulation,__fuzz`. It tests `t4-models`, Shuttle (`--features shuttle --lib` with and without defaults), and `--features __verify --test properties`. It also runs `--test public_api` (including `unstable-placement-policy,unstable-sim`) and `simulation_dst` under `simulation,__verify` and `simulation,__fuzz`.
  - `shuttle` builds `.#shuttle` (both `--features shuttle` and standalone `--no-default-features --features shuttle --lib`) on Linux and macOS. For merge groups, it runs only on Linux.
  - `miri` runs the `default` and `simulation` profiles in `.github/miri-nextest.toml` on Linux with the per-clause zero-match guard.
  - `workspace` uses path filters on PRs and merge groups. It always runs on pushes to `main` and manual dispatches.
    - `.#workspace` runs Clippy across the workspace and tests the `object-store` feature without defaults. It also tests `query-bench` and runs `t4-ephyra` with a fixed seed.
    - The same check runs Clippy with `--all-targets` on simulated `t4-fuzz` targets. It runs `cargo-deny` with the rules in `deny.toml` for bans, licenses, and sources.
    - `.#bench-smoke` runs Python tests and smoke tests for `tier_workload`, `cold_reads`, and `disk_restart`.
  - `mq-deep-verify` runs on every merge group and manual dispatch. It also runs on internal PRs that change `fuzz/` or `.github/workflows/rust-ci.yml`.
    - It replays native and simulated fuzz corpora. It requires nonempty corpora.
    - It runs multi-seed simulation, fixed-seed property, and linearizability sweeps alongside an extended fixed-seed Ephyra pass.
    - It runs concurrent Shuttle tests with a `T4_SHUTTLE_SEED` XOR mask and a raised `T4_SHUTTLE_BUDGET`. That mask applies an XOR to every default seed to derive each scheduler seed.
  - `nix-store` warms Nix build caches on push to `main`.
  - `required` is the single branch-ruleset gate aggregating all jobs above.
- `.github/workflows/fuzz.yml` runs nightly at 10:00 UTC and on `workflow_dispatch`. It runs all libFuzzer targets (`shared_mode` with a 75-minute timeout, others 45 minutes), `dst-and-chaos-sweep`, `shuttle-fresh-seeds`, and `ephyra-fresh-seed`. On `schedule` or `refs/heads/main`, it reports failures through `.github/actions/report-ci-failure`.
- `.github/workflows/publish-crates.yml` verifies `.#proofs` and checks the `Cargo.toml` MSRV (`--no-default-features`, default, and `--no-default-features --features simulation`) before it publishes on the pinned stable toolchain.
- `.github/workflows/benchmarks.yml` and `.github/workflows/benchmarks-trigger.yml` manage paired bare-metal benchmarks:
  - The workflows run on RunsOn `c8gd.metal-24xl` (ARM64 Graviton4 with local NVMe RAID0) for `benchmark`-labeled internal PRs, benchmark-relevant `merge_group` batches, and daily `main` runs (`benchmarks-trigger.yml`). Internal PRs that change `bench/**` harness files or `.github/workflows/benchmarks.yml` also trigger paired runs automatically without that label. Paired NVMe preconditioning passes `--min-free-after-gib 100` when `T4_BENCH_KEEP_TEMP_DIRS != true`.
  - Only gated full runs with the `[scheduled]` tag can advance the daily reference. Manual dispatches carry the `[manual]` tag.
  - The suite requires direct I/O for `shared_reads`. The standalone binary accepts `T4_BENCH_ALLOW_BUFFERED_IO=1` for local tests.
  - `compaction_lazy_path_churn` requires log rotation after warmup and checks disk hits for measured paths after restart. Warmup paths do not count. Both rates use requested bytes, and `durable_gb_per_s` includes shutdown time.
  - Each paired run compares base and head on the same host in one pass. The workflow reports the result through `benchmarks-required`.
  - The suite checks primary latency (`p50`), throughput, and restart times across `micro`, `workloads`, and `nvme`. The NVMe tests cover one file and three striped files.
  - The default threshold is 10%. Single-thread reads of one block use 6% for warm RAM and 8% for `try_read_memory_hit`.
  - The absolute noise floors are 5.0 ns, 0.25 ms, and 0.003 s/GB. For `net_straggler_raced`, the Tokio timer floors are 0.5 ms for `p50` and 1.2 ms for `p99`.
  - CI fails if a regression meets both limits, a benchmark is absent, or no primary metric compares.
  - Only `net_straggler_raced` uses `p99` as a regression gate. Other tail latencies and teardown times provide context.
  - `bench/baselines/README.md` retains both `v0.3.2` (`c781563-v0.3.2.json`, `c8gd.metal-24xl`) and `v0.4.0-rc` (`ababf10-v0.4.0-rc-i7i.json`, `i7i.48xlarge`). Scheduled `main` runs compare `HEAD` against `anchor_ref=latest-release` on the same host (`bench/ci/workflow_policy.py`). That anchor selects the nearest reachable stable release tag (or nearest `v*` tag without one), not rolling daily JSON snapshots.

## Code map

- `src/sim/` — `Simulation` (core `simulation` API plus `unstable-sim` extensions), `SimDriver`, `FaultQueue`, `IoCompletionOrder`, `SimIoStats` (`unstable-sim`), `SimRng` (`simulation` + `__verify`).
- `src/io/time/virtual_clock.rs` — deterministic virtual clock and timer queue (`SimClock`).
- `src/io/file_system/simulated.rs` — unified `InMemoryDisk` shared by `t4::sim` and Shuttle.
- `src/io/test_schedule/mod.rs` — Shuttle PCT corpus seeds, budgets, and `T4_SHUTTLE_REPLAY`.
- `src/io/sync.rs` — `loom` / `shuttle` / `std` synchronization primitive dispatch.
- `src/cache/t4_caching/mod.rs` — `t4::__internal::CacheVerifier` (`__verify`).
- `src/cache/storage/cache_store/at_rest.rs` — `ObjectCache::check_at_rest`, `wait_until_at_rest`, `yield_until_at_rest`, and `AtRestError::ProvisionalRead`.
- `tests/public_api.rs` — public API contract tests across `simulation`, `unstable-placement-policy`, and `unstable-sim`.
- `tests/simulation_dst.rs`, `tests/simulation_dst/` — deterministic simulation integration and fault-injection suite (`seeded_replay.rs`, `disk_only_invalidation.rs`, `crash_recovery.rs`, `disk_faults.rs`, `headroom.rs`, etc.).
- `models/src/` — `t4-models` (`ReferenceStore`, `ReadPlanOracle`, `Scenario`, `Op`).
- `tests/support/equivalence/` — shared `T4Caching` vs. `ReferenceStore` equivalence harness (`mod.rs`, `race_store.rs`, `races.rs`, `script.rs`, `scripted_policies.rs`).
- `tests/properties.rs`, `tests/properties/` — `arbtest` property suites (`read_plan_properties.rs`, `io_lifecycle_properties.rs`, `remote_cache_properties.rs` + `remote_cache_properties/`, `stalled_peer_properties.rs`, `t4_caching_properties.rs`, `regressions.rs`).
- `ephyra/tests/store_transparency.rs`, `ephyra/tests/store_transparency/` — `t4-ephyra` `ObjectStore` transparency suite (`deletes.rs`, `provenance.rs`, `requests.rs`, `versioned_memory.rs`).
- `fuzz/fuzz_targets/` — libFuzzer targets (`cache_equivalence`, `frames`, `log_base`, `log_records`, `shared_owner`, `shared_mode`).
- `.github/miri-nextest.toml` — Miri test filter list.
- `.github/workflows/rust-ci.yml`, `.github/workflows/fuzz.yml`, `.github/workflows/benchmarks.yml`, `.github/workflows/benchmarks-trigger.yml`, `.github/workflows/publish-crates.yml` — CI verification, release, and benchmark workflows.
- `flake.nix` — `ciChecks` supplies the Nix checks and their corresponding packages. `devShells.miri` defines a separate shell for the Miri job.
