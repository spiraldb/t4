# 14 — Simulation and verification

`t4` uses eight verification layers to check arithmetic bounds, weak-memory atomics, undefined behavior, thread interleavings, crash and fault recovery, and end-to-end storage equivalence.

## Verification layers

| Layer | Target / bug class | Local command | CI schedule |
| --- | --- | --- | --- |
| **Verus** | Arithmetic, range, bitmap, plan-validation, and log-replay invariants | `cargo verus focus --features verus` | PR, `merge_group`, push to `main` (`.#proofs`) |
| **Loom** | Weak-memory atomic orderings in `ChunkTable`, `CallerPins`, `MemoryPool`, `AdmissionGate`, `BellLatch`, `SubmissionBell`, `TaskCompletion` / `PendingCompletion`, and `WakerRelay` | `RUSTFLAGS="--cfg loom" cargo test --locked -p t4 --no-default-features --lib ::loom_` | PR, `merge_group`, push to `main` (`.#loom`, 30 tests) |
| **Miri** | Undefined behavior, aliasing, and alignment in pure-Rust unit tests | CI-only (see [Miri](#undefined-behavior-checking-miri)) | PR, `merge_group`, push to `main` (`miri` job) |
| **Shuttle** | Multi-threaded races and deadlocks under Probabilistic Concurrency Testing (PCT) schedules (`12-seeded-concurrency-tests.md`) | `cargo test --locked --features shuttle` | PR, `merge_group`, push to `main` (Linux, macOS, Windows `suite: shuttle`); `mq-deep-verify` extra-seed pass; nightly fresh seeds |
| **Deterministic simulation (`t4::sim`)** | Zero-thread virtual clock, I/O reordering, disk/log faults, crash, and reboot | `cargo test --locked --features simulation,__fuzz --test simulation_dst` | PR, `merge_group`, push to `main` (Linux, macOS, Windows). Nightly 4096-seed sweep |
| **Properties (`t4-models` + `arbtest`)** | Reference-model equivalence, at-rest/kill invariants, compaction, write-through | `cargo test --locked --features __fuzz --lib --test properties` | PR, `merge_group`, push to `main` (Linux and macOS via `.#tests`, Windows via Cargo). Nightly 30 s budget + chaos sweep |
| **Transparency (`t4-ephyra`)** | Shrunk `ObjectStore` transparency tests (conditional reads, `HEAD`, listings, `delete_stream`) | `cargo test --locked -p t4-ephyra` | PR, `merge_group`, push to `main` (fixed seed). Nightly fresh seed |
| **Fuzzing (`t4-fuzz`)** | Coverage-guided fuzzing across 6 targets (cache, log, frames, shared mode; `shared_owner` and `shared_mode` require `RUSTFLAGS="--cfg t4_simulated"`) | `TMPDIR=/dev/shm cargo fuzz run <target> -- -timeout=10` | PR compile check (`.#workspace`). Nightly 25-minute run per target (75 m timeout for `shared_mode`, 45 m for others) |

## Deterministic simulation engine (`t4::sim`)

Enabling `--features simulation` exposes `t4::sim` (`src/sim/`). Pass a `&Simulation` to `CacheBuilder::with_simulation` on `RemoteCache::builder` or `T4Caching::builder` to run the production cache engine with zero background OS threads and full deterministic control.

### Architecture

- Zero background OS threads: `SimDriver` (`src/sim/driver.rs`) replaces the OS I/O worker thread, and `SimWriterTask` replaces the background disk-writer thread. Both register in `SimCore` and execute cooperatively on the caller's thread.
- Virtual clock and timer queue: `SimClock` (`src/io/time/virtual_clock.rs`) maintains a virtual `Duration` timestamp and a `BTreeMap<(Duration, u64), Option<Waker>>` timer queue. Callers query `now()` and `next_timer_deadline()`, create timers with `sleep(duration)`, and fire expired timers in deterministic `(deadline, id)` order via `advance_time(delta)`.
- Seeded pseudorandom number generator (PRNG): `SimRng` (`src/sim/rng.rs`) implements `SplitMix64` with zero external dependencies. It generates deterministic virtual `boot_id` UUIDs and drives randomized I/O completion selection.
- Cooperative and manual stepping:
  - `Simulation::new(seed)` starts in cooperative auto-stepping mode. Awaiting disk reads, disk writes, or `shutdown().await` advances simulated I/O and writer batches automatically so single-threaded `block_on` callers never deadlock.
  - `Simulation::manual(seed)` (or `set_manual_stepping(true)`) queues disk I/Os and writer batches until the host calls `step()` or `run_until_idle()`. Hosts inspect pending state with `has_pending_work()` and `pending_io_count()`.
- Unified in-memory disk: `Simulation` shares `InMemoryDisk` (`src/io/file_system/simulated.rs`) with Shuttle. It models per-inode bytes, `flock` exclusion, 4 KiB direct-I/O alignment checks, allocated-page headroom accounting (1 TiB default virtual drive), and `boot_id`.
- Cross-platform disk simulation: `InMemoryDisk` does not touch OS file descriptors, so simulation tests run on Linux, macOS, and Windows.
- I/O completion ordering: `set_completion_order(IoCompletionOrder)` selects `Fifo` (default), `Lifo`, or `SeededRandom` across globally sequenced in-flight operations.
- Fault injection and inspection:
  - Chunk I/O fault injectors include `fail_next_chunk_read(kind)`, `short_read_next_chunk(max_bytes)`, and `fail_next_chunk_write(kind)`.
  - Log fault injectors include `fail_next_log_append(kind)` and `tear_next_log_append(keep_bytes)` (writes `keep_bytes`, then returns `WriteZero`).
  - Space and file helpers include `set_free_space(Option<u64>)`, `truncate_file(path, size)`, `file_size(path)`, and `read_file(path)`.
  - `set_device_overwrites_allocate_blocks(device, true)` models [copy-on-write allocation](13-persistence.md) on one device. Other devices retain their own modes.
  - Inspection helpers expose `boot_id()` and `io_stats()`. `SimIoStats` tracks chunk reads, chunk writes, log appends, bytes read, and bytes written.
- Default `ReadPolicy` preservation: `with_simulation` wires the virtual timer for timeouts and explicit `ReadPolicy` late races without changing the default `ReadPolicy` from `FetchRuns`. `RaceStragglers` is selected automatically only when the caller sets `with_sleep` (which overrides the simulation timer) or explicitly passes `with_read_policy(RaceStragglers::default())`.
- Crash, clean drop, and reboot lifecycles:
  - Clean `IoWorker` drop: `SimIoWorkerRegistration::drop` calls `SimCore::unregister_io_worker`, which drains queued and in-flight ops via `BackendLoop::drain_worker` while the process epoch is alive rather than aborting them as crashed (by contrast, `unregister_writer` still aborts pending writer slots).
  - `crash_process()` simulates `SIGKILL`. It advances `process_epoch`, releases simulated `flock` locks, aborts live workers and writers in that dead epoch, and discards unlanded in-flight I/Os and unflushed log records. It preserves `boot_id` and landed disk and log bytes.
  - `reboot_host()` runs `crash_process()` and rotates the virtual `boot_id` UUID before waking aborted waiters, so the next cache build starts cold.

### Simulation coverage (`tests/simulation_dst.rs`, `tests/simulation_dst/`)

`tests/simulation_dst.rs` delegates to submodules under `tests/simulation_dst/` (`crash_recovery.rs`, `disk_faults.rs`, `executor.rs`, `headroom.rs`, `object_store_dst.rs`, `panic_recovery.rs`, `seeded_replay.rs`, `tiny_clock.rs`, `wake_order.rs`) to test `RemoteCache` and `T4Caching` end to end under `t4::sim`:

- **Zero-thread execution and determinism:** Verifies zero spawned OS threads across read, spill, promotion, and `shutdown()`, and checks bit-for-bit deterministic replay across seeded workloads.
- **Manual reordering:** Exercises `Lifo` and `SeededRandom` completion ordering, including global submission ordering across multiple caches.
- **Virtual-clock timeouts:** Drives `RaceStragglers` (explicitly configured via `with_read_policy`, because `with_simulation` keeps `FetchRuns` as the default) late-racer starts through `advance_time()` with no wall-clock waits.
- **Disk and log fault recovery:** Injects chunk-read `EIO`, short reads (checking remote fallback and refill), and chunk-write `EIO`. Also tests low disk headroom, `ENOSPC` recovery after truncation or log removal, log-append `EIO`, and torn log tails with valid-prefix replay.
- **Seeded replay oracle (`seeded_replay.rs`):** `ReplayStore` and `FetchedVersion` track active `(version, size, blocks)` remote GETs per path across crash/reopen and host-reboot boundaries so resurrected blocks from retired versions or mismatched sizes cannot satisfy reads without a fresh remote fetch. Torn-tail tests capture `committed_base_len` immediately before `sim.step()` so truncation cuts only the pending writer append. The suite also checks sustained compaction-outage bounded growth (`seeded_replay_sustained_compaction_outage_bounds_growth_and_recovers`) and clean-drop committed-log preservation (`post_shutdown_retirement_invalidates_sealed_log_and_simulated_drop_preserves_committed_log`).
- **Crash, reboot, and eviction lifecycles:** Compares clean `shutdown().await`, abrupt `crash_process()`, and `reboot_host()` across live disk eviction, chunk reuse, and persistence log compaction churn.
- **Waker, panic, and epoch isolation:** Checks reentrant completion, shutdown, and queue wakers, custom `RawWaker` clone and drop reentrancy, and writer or replay panic recovery. Also checks cross-reboot isolation so stale writers cannot consume faults from the next boot.

### Limitations

`with_multiprocess_sharing()` returns `Error::InvalidArgument` when combined with `with_simulation()`. Shuttle tests shared-mode concurrency instead (`12-seeded-concurrency-tests.md`).

## Formal verification (Verus)

Verus proves safety and structural invariants across 12 modules under `src/cache/` (plus `PAGE_SIZE`, `PAGE_SIZE_U32`, and `PAGE_SIZE_U64` in `src/lib.rs`):

- `src/cache/mod.rs` — `BlockKey` and `FileVersionId` encoding and ordering.
- `src/cache/page_align.rs` — 4 KiB alignment checks and rounding.
- `src/cache/read_output/mod.rs` — page-rounded output bounds, loans, and copy slice offsets.
- `src/cache/storage/index/read_plan.rs` — block coverage and file-length clamping.
- `src/cache/storage/index/file_version.rs` — file-version bounds and range clamping.
- `src/cache/storage/index/page_window.rs` — per-block page windows within chunks.
- `src/cache/policy/read.rs` — `ValidatedReadPlan::validate` (proves sorted, non-empty, disjoint `GET` requests, miss coverage, file-block bounds, and race caps).
- `src/cache/storage/disk/disk_chunks.rs` — striped disk offsets and `u64` overflow safety.
- `src/cache/storage/chunks/free_chunks.rs` — free-set, mask-membership, and count invariants for allocation, masked allocation, and release.
- `src/cache/storage/memory/caller_pins/mod.rs` — `StripeWord` and `TokenOwners` guards for the striped caller-pin drain single-winner release protocol.
- `src/cache/storage/persistence/log/mod.rs` — replay `next_id` monotonicity, chunk bounds, and unique block placement.
- `src/cache/t4_caching/known_files/mod.rs` — `ObservationFence` (a Verus `ghost struct` holding `sample: FenceSample` and ghost `current_obs: nat`, with zero runtime cost) and executable samplers and mutations (`KnownBeforeSnapshot::capture`, `FenceSample::capture`, `FenceSample::decides_to_keep`, `MetasMutation::advances_epoch`) bound directly to `lemma_capture` and `lemma_fence`.

Proofs compile only when Verus sets `cfg(verus_only)` alongside `--features verus`. Run `cargo verus focus --features verus` to prove `t4` alone, or `cargo verus verify --features verus` to prove dependencies with Verus metadata such as `bbtree`.

In CI, `nix build -L .#proofs` runs `cargo verus focus`. The check requires exactly 130 verified items and zero errors, rejects unapproved proof bypasses (`external_body`, `assume_specification`, `axiom fn`, `verifier::external`, `assume(`, `admit()`) via regex scan over `src/`, and checks `Cargo.toml` `vstd` / `verusVersion` alignment.

The `SeqCst` fences in `Tiers::publish_block` and `BlockTable::remove_version_with` depend on the atomic visibility rules in `bbtree 0.2.2`.
The manifest pins that exact version.

For a Verus upgrade, check these versions together.

- `vstd` in `Cargo.toml` (`=0.0.0-2026-11-01-0251`)
- `bbtree` in `Cargo.toml` (`=0.2.2`)
- `verusVersion` in `flake.nix` (`0.2026.11.02.8bf68ee`)

## Weak-memory model checking (Loom)

Shuttle schedules threads under sequential consistency. To catch missing `Acquire`/`Release` edges and Store-Load reorderings, `t4` runs [Loom](https://github.com/tokio-rs/loom) on its core lock-free synchronization protocols. Under `cfg(all(loom, test))`, `src/io/sync.rs` swaps atomics, locks, and condvars to `loom::sync`:

- `ChunkTable` and `ClockPolicy` (`src/cache/storage/chunks/chunk_table.rs`, testing `ClockPolicy` in `src/cache/policy/clock/mod.rs`): tests check concurrent publish, pin, unpublish, reallocation ownership and free-count accounting, unindex-then-pinned-evict retirement against stale refills and tier moves, and `ClockPolicy` victim visibility across retirement and refill (`loom_clock_retire_refill_race` in `chunk_table.rs`).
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

CI runs `nix build -L .#loom` (Clippy with `-D warnings` plus the Loom test suite, enforcing exactly 30 passed tests) on every PR, merge group, and push to `main`.

## Undefined behavior checking (Miri)

Miri runs in CI only. The Linux job uses `nix develop .#miri` to enter the shell that `devShells.miri` defines.
This shell supplies the Miri toolchain and `cargo-nextest`.

The workflow runs both nextest profiles from `.github/miri-nextest.toml`.
Both profiles disable default features. The `default` profile uses no extra features. The `simulation` profile enables the `simulation` feature.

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
Confirmed `retired_before` floors persist across `Kill`, `check_fetches` bounds extra remote GETs under custom reads and timeouts rather than skipping checks, `ReadListed` exercises invalid, empty, inverted, and past-EOF `FileHandle::read` ranges (`listed_range`), and scenarios vary `with_zero_copy_min_bytes`.

In `ChaosWorkload` (`src/cache/t4_caching/tests/chaos_linearizability/mod.rs`, `workload.rs`), each worker uses its observed mutation commit sequence (`PathHistory::local_mutations`) as its read-your-writes floor, treats sibling-path pressure under bounded `KnownFiles` capacity as contended for `TimestampRead`, and carries surviving client floors across owner takeover checks.

See [`12-seeded-concurrency-tests.md`](12-seeded-concurrency-tests.md) for seed replay (`T4_SHUTTLE_REPLAY`), simulated OS boundaries, and real-OS test coverage. Nightly CI (`fuzz.yml`) runs `shuttle-fresh-seeds` for 25 minutes on fresh random seeds at `T4_SHUTTLE_BUDGET=8`.

## Model-based equivalence, property testing, and fuzzing

### Reference models (`t4-models`) and equivalence runner

`models/src/lib.rs` defines the shared test oracle used by property tests and fuzz targets:

- `ReferenceStore` tracks every object version written to the underlying store or through `T4Caching`. It checks whether each read outcome is legal under `t4`'s version-trust rules (`03-cache.md`).
- `ReadPlanOracle` provides an independent bitmap oracle that checks `ReadPlan` acceptance rules.
- `Scenario` and `Op` define structured random workloads covering reads, `List`, `OpenListedHint`, `GetRanges`, `ConditionalGet`, puts, multipart puts, deletes, copies, renames, `RaceWriteAndObserve`, `GiveUpWrite`, `Invalidate`/`InvalidateAll` (`script.rs`), restarts, and kills, while `TierConfig` varies `with_zero_copy_min_bytes`, `with_bypass_below`, and `with_waiting_gets_merged`.

`tests/support/equivalence/mod.rs` (with submodules `race_store.rs`, `script.rs`, and `scripted_policies.rs`) provides the shared harness that runs `Scenario`s against `T4Caching` and `ReferenceStore` and invokes `__fuzz`-gated consistency hooks (`check_at_rest`, `check_what_a_kill_keeps`, and `abandon_persistence`).

### Property tests (`tests/properties.rs`, `tests/properties/`)

`tests/properties.rs` delegates to submodules under `tests/properties/` using `arbtest` and runs in CI on every PR (`cargo test --locked --features __fuzz --lib --test properties`, plus default builds):

- `read_plan_properties.rs`: tests custom `ReadPolicy`, `ValidatedReadPlan` against `ReadPlanOracle`, and bypass carving and retry.
- `io_lifecycle_properties.rs`: tests I/O callback unwind isolation and loser cancellation, abandoned reads preserving disk writes, and single disk-failure reporting with exact refetch.
- `remote_cache_properties.rs`: tests `RemoteCache` across `ObjectVersion::{Tag, Immutable, Uncached}`, `admit_committed`, and `with_zero_copy_min_bytes`, checking 4 KiB pointer-offset alignment on every non-empty read slice.
- `stalled_peer_properties.rs`: tests stalled-peer recovery with `with_waiting_gets_merged` and shared admission at `MAX_OPEN_READS`.
- `t4_caching_properties.rs`: tests `T4Caching` against `ReferenceStore` across `with_zero_copy_min_bytes`, `with_bypass_below`, `with_waiting_gets_merged`, `invalidate` / `invalidate_all`, online log compaction (small `max_log_bytes`), bounded tracked paths (`max_tracked_paths`), and write-through both enabled and disabled, checking `check_at_rest` and `check_what_a_kill_keeps` under `--features __fuzz`.
- `regressions.rs`: covers targeted corner-case regressions including zero-byte objects, exact 1 MiB boundaries, caller-pin exhaustion, alternating version replacements, and repeated copies.

### `ObjectStore` transparency (`t4-ephyra`)

`ephyra/tests/store_transparency.rs` (`ephyra/README.md`, with submodules `ephyra/tests/store_transparency/deletes.rs`, `provenance.rs`, and `requests.rs`) tests `T4Caching` against the underlying store. Operations include `get`, `get_opts` conditional reads, `get_ranges`, `head`, `list`, `put`, `delete`, `copy`, `rename`, `open_listed`, `invalidate`, `invalidate_all`, and restarts. The suite also tests `delete_stream` (input errors, per-key `NotFound`, lost `Batch` responses, partial drops, and `InFlightDeletes` overflow past `32,768` distinct paths), `with_zero_copy_min_bytes`, request `Extensions` checks, and quoted-comma ETags (`"v1,{seq}"`). Every operation must return the same result, including errors.

The cancellation tests use the same checks as ordinary reads for each result or error that arrives within the poll budget.
For a current or superseded hint, `open_listed` must preserve the location, size, and ETag.

- PR gate: `.#workspace` runs `EPHYRA_SEED=1 EPHYRA_TESTS=20000 cargo test --locked --offline --package t4-ephyra`.
- Nightly CI: `fuzz.yml` runs `ephyra-fresh-seed` for 25 minutes on a fresh random seed and uploads regression artifacts on failure.

### Coverage-guided fuzzing (`t4-fuzz`)

`fuzz/Cargo.toml` defines 6 libFuzzer targets (`fuzz/README.md`):

- `cache_equivalence` tests full `T4Caching` vs. `ReferenceStore` equivalence on real tmpfs cache files (`TMPDIR=/dev/shm`) with scripted placement and read policies, dropped reads, restarts, and kill checks.
- `frames` tests shared-mode protocol frame decode/encode round-trips.
- `log_base` checks that each accepted base encodes to the original bytes. `FuzzedLogBase` restores the indexes and checks chunk ownership against the placement policy. It creates no files or worker threads.
- `log_records` tests persistence log appended record replay, CRC32C checks, and torn-tail prefix recovery. It also checks the full `ObjectCache` restore path.
- `shared_owner` (`RUSTFLAGS="--cfg t4_simulated"`) sends misbehaving client frames (including `u16` read IDs, `255..=257` open-read batches past `MAX_OPEN_READS = 256`, `Burst` frame floods around the `2,048`-frame inbox backpressure threshold, `ForgetPath`/`ForgetAllPaths`, and `Oversized` frames) against a live Shuttle-simulated owner and a well-behaved peer client.
- `shared_mode` (`RUSTFLAGS="--cfg t4_simulated"`) runs multi-client shared-mode scripts under Shuttle's seeded random scheduler.

PR CI compiles all `t4-fuzz` binaries with `RUSTFLAGS="--cfg t4_simulated"` in `.#workspace`. Nightly CI (`.github/workflows/fuzz.yml`, 10:00 UTC) fuzzes each of the 6 targets for 25 minutes with minimized cached corpora (`actions/cache`) and uploads failing inputs as artifacts; `shared_mode` uses a 75-minute job timeout (vs. 45 minutes for the other five targets) so `cargo fuzz cmin` finishes.

## CI and benchmark gates

- `.github/workflows/rust-ci.yml` runs on PRs and merge groups. Pushes to `main` and manual dispatches also start the workflow.
  - The Linux `ci` job builds `.#fmt` and `.#lint` alongside the Rust checks, and runs pinned stable Rust `1.100.1` `cargo check --locked -p t4 --all-targets` plus published-`.crate` test compilation checks (with and without default features).
    - `.#fmt` checks Rust with `rustfmt` and TOML with `taplo`. It runs `yamllint` on the workflow configuration and `ruff format --check` on `bench/ci`.
    - `.#lint` runs `typos` and `ruff check`. Ruff checks the Python code in `bench/ci`.
    - The Rust checks include `.#clippy` (checking `--all-features`, default, `--no-default-features`, `--no-default-features --features simulation`, `--no-default-features --features shuttle`, and Linux `--no-default-features --features io-uring`) and `.#tests` (including default-feature `--test properties`). Linux also builds `.#loom` and `.#proofs`.
    - `.#deslop` runs `deslop-please` in ten configurations. Each run uses `.deslop-please.allow`.
  - `macos` builds `.#clippy` and `.#tests`.
  - `windows` runs on pinned stable Rust `1.100.1` in a `suite: [tests, shuttle]` matrix. It runs Clippy across default, `--no-default-features`, `--features shuttle`, `--features simulation`, and `--features simulation,__fuzz --all-targets`, tests `t4-models` and Shuttle (`--features shuttle --lib`), and runs simulation unit, `--test simulation_dst`, and `--test properties` suites with `--features simulation,__fuzz`.
  - `shuttle` builds `.#shuttle` on Linux and macOS. For merge groups, it runs only on Linux.
  - `miri` runs the Linux Miri check with the zero-match filter guard.
  - `workspace` uses path filters on PRs and merge groups. It always runs on pushes to `main` and manual dispatches.
    - `.#workspace` runs Clippy across the workspace and tests the `object-store` feature without defaults. It also tests `query-bench` and runs `t4-ephyra` with a fixed seed.
    - The same check runs Clippy with `--all-targets` on simulated `t4-fuzz` targets. It runs `cargo-deny` with the rules in `deny.toml` for bans, licenses, and sources.
    - `.#bench-smoke` runs Python tests and smoke tests for `tier_workload`, `cold_reads`, and `disk_restart`.
  - `mq-deep-verify` runs on every merge group and manual dispatch. It also runs on internal PRs that change `fuzz/` or `.github/workflows/rust-ci.yml`.
    - It replays native and simulated fuzz corpora. It requires nonempty corpora.
    - It runs 512 simulation seeds and eight fixed property seeds.
    - It checks linearizability with 16 workload seeds and runs Ephyra with `EPHYRA_TESTS=100000`.
    - It runs concurrent Shuttle tests with an extra seed and twice the usual budget.
  - `nix-store` warms Nix build caches on push to `main`.
  - `required` is the single branch-ruleset gate aggregating all jobs above.
- `.github/workflows/fuzz.yml` runs nightly at 10:00 UTC (and on `workflow_dispatch`) for the 6 libFuzzer targets (`shared_mode` with a 75-minute job timeout, others 45 minutes), `dst-and-chaos-sweep`, `shuttle-fresh-seeds`, and `ephyra-fresh-seed`, reporting failures through `.github/actions/report-ci-failure` on `schedule` or `refs/heads/main`.
- `.github/workflows/publish-crates.yml` pins stable Rust `1.100.1` for crate publishing.
- `.github/workflows/benchmarks.yml` and `.github/workflows/benchmarks-trigger.yml` manage paired bare-metal benchmarks:
  - The workflows run on RunsOn `c8gd.metal-24xl` (ARM64 Graviton4 with local NVMe RAID0) for `benchmark`-labeled internal PRs, benchmark-relevant `merge_group` batches, and daily `main` runs (`benchmarks-trigger.yml`). Paired NVMe preconditioning passes `--min-free-after-gib 100` when `T4_BENCH_KEEP_TEMP_DIRS != true`.
  - Only gated full runs with the `[scheduled]` tag can advance the daily reference. Manual dispatches carry the `[manual]` tag.
  - The suite requires direct I/O for `shared_reads`. The standalone binary accepts `T4_BENCH_ALLOW_BUFFERED_IO=1` for local tests.
  - `compaction_lazy_path_churn` requires log rotation after warmup and checks disk hits for measured paths after restart. Warmup paths do not count. Both rates use requested bytes, and `durable_gb_per_s` includes shutdown time.
  - Each paired run compares base and head on the same host in one pass. The workflow reports the result through `benchmarks-required`.
  - The suite checks primary latency (`p50`), throughput, and restart times across `micro`, `workloads`, and `nvme`. The NVMe tests cover one file and three striped files.
  - The default threshold is 10%. Single-thread reads of one block use 6% for warm RAM and 8% for `try_read_memory_hit`.
  - The absolute noise floors are 5.0 ns, 0.25 ms, and 0.003 s/GB. For `net_straggler_raced`, the Tokio timer floors are 0.5 ms for `p50` and 1.2 ms for `p99`.
  - CI fails if a regression meets both limits, a benchmark is absent, or no primary metric compares.
  - Only `net_straggler_raced` uses `p99` as a regression gate. Other tail latencies and teardown times provide context.
  - `bench/baselines/README.md` retains both `v0.3.2` (`bench/baselines/c781563-v0.3.2.json`, `c8gd.metal-24xl`) and `v0.4.0-rc` (`bench/baselines/ababf10-v0.4.0-rc-i7i.json`, `i7i.48xlarge`); scheduled `main` runs compare `HEAD` against the latest `v*` release tag (`anchor_ref=latest-release`) on the same host rather than gating against rolling daily JSON snapshots.

## Code map

- `src/sim/` — `Simulation`, `SimDriver`, `FaultQueue`, `IoCompletionOrder`, `SimIoStats`, `SimRng`.
- `src/io/time/virtual_clock.rs` — deterministic virtual clock and timer queue (`SimClock`).
- `src/io/file_system/simulated.rs` — unified `InMemoryDisk` shared by `t4::sim` and Shuttle.
- `src/io/test_schedule/mod.rs` — Shuttle PCT corpus seeds, budgets, and `T4_SHUTTLE_REPLAY`.
- `src/io/sync.rs` — `loom` / `shuttle` / `std` synchronization primitive dispatch.
- `tests/simulation_dst.rs`, `tests/simulation_dst/` — deterministic simulation integration and fault-injection suite (`seeded_replay.rs`, `crash_recovery.rs`, `disk_faults.rs`, `headroom.rs`, etc.).
- `models/src/` — `t4-models` (`ReferenceStore`, `ReadPlanOracle`, `Scenario`, `Op`).
- `tests/support/equivalence/` — shared `T4Caching` vs. `ReferenceStore` equivalence harness (`mod.rs`, `race_store.rs`, `script.rs`, `scripted_policies.rs`).
- `tests/properties.rs`, `tests/properties/` — `arbtest` property suites (`read_plan_properties.rs`, `io_lifecycle_properties.rs`, `remote_cache_properties.rs`, `stalled_peer_properties.rs`, `t4_caching_properties.rs`, `regressions.rs`).
- `ephyra/tests/store_transparency.rs`, `ephyra/tests/store_transparency/` — `t4-ephyra` `ObjectStore` transparency suite (`deletes.rs`, `provenance.rs`, `requests.rs`).
- `fuzz/fuzz_targets/` — libFuzzer targets (`cache_equivalence`, `frames`, `log_base`, `log_records`, `shared_owner`, `shared_mode`).
- `.github/miri-nextest.toml` — Miri test filter list.
- `.github/workflows/rust-ci.yml`, `.github/workflows/fuzz.yml`, `.github/workflows/benchmarks.yml`, `.github/workflows/benchmarks-trigger.yml`, `.github/workflows/publish-crates.yml` — CI verification, release, and benchmark workflows.
- `flake.nix` — `ciChecks` supplies the Nix checks and their corresponding packages. `devShells.miri` defines a separate shell for the Miri job.
