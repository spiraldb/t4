# 12 — Seeded concurrency tests

This document covers seeded concurrency testing with Shuttle and the real-OS
tests that stay outside Shuttle. It explains the schedule corpus, replay
workflow, modeled OS boundaries, scripted scenarios, and Shuttle CI coverage.

Run both test suites without a test-name filter:

```sh
cargo test --locked
cargo test --locked --features shuttle
```

The default suite runs pure state and format unit tests plus the real-OS
adapter checks listed below. The `--features shuttle` build runs concurrent
cache, network, policy, I/O-worker, and shared-mode tests on deterministic
schedules. Some pure state tests run in both builds. The `shuttle` feature
substitutes synchronization and threading primitives only in unit tests and
`--cfg t4_simulated` builds. Normal library consumers always use real OS
primitives.

## Schedules and replay

`src/io/test_schedule/mod.rs` defines the checked-in schedule corpus. Shuttle
is pinned to version `0.9.12` in `Cargo.lock`. Standard concurrent runs
(`TestSchedule::check` and `TestSchedule::iterations`) use
`PctScheduler::new_from_seed` at depth 3 (`PCT_DEPTH = 3`) with seeds
`0x57bf0283` (derived from regression commit `57bf283`) and `0x0dc82a31`.
Preserved random regressions use `RandomScheduler`
(`TestSchedule::check_with_default_seeds`), and small state spaces use
exhaustive DFS (`TestSchedule::dfs`).
Probabilistic Concurrency Testing (PCT) finds bugs with up to 3 ordering
constraints at a known probability per iteration. Random scheduling gives no
such bound.

Iteration budgets per seed across `src/`:

| Helper | Budget per seed | Scope |
|---|---|---|
| `TestSchedule::check` | 16 iterations | Default for concurrent integration, shared-mode, restart, and multi-block `DiskWriter` batching tests |
| `TestSchedule::check_with_default_seeds` | Configured count | Concurrent tests preserving checked-in random regression seeds |
| `TestSchedule::iterations(1, ...)` | 1 iteration | Large scripted shared-mode scenarios (`shared_scenario/tests/mod.rs`, `lifecycle.rs`) |
| `TestSchedule::iterations(4, ...)` | 4 iterations | Shared-scenario oracle unit checks (`shared_scenario/oracle_tests/mod.rs`) |
| `TestSchedule::iterations(16, ...)` | 16 iterations | Focused owner-shutdown and shared-mode regressions |
| `TestSchedule::iterations(32, ...)` | 32 iterations | `InFlight` `WaitBatch` race checks |
| `TestSchedule::iterations(64, ...)` | 64 iterations | `RemoteCache` and write-through integration concurrency tests |
| `TestSchedule::iterations(128, ...)` | 128 iterations | `cache_store/fill.rs` and `cache_store/shuttle_tests.rs` concurrency checks |
| `TestSchedule::iterations(200, ...)` | 200 iterations | `cache_store::write_through` unit races |
| `TestSchedule::iterations(256, ...)` | 256 iterations | `shared/client/connection/tests.rs`, `cache_store/tests/reads.rs`, and `chunks/chunk_table.rs` race checks |
| `TestSchedule::iterations(500, ...)` | 500 iterations | Focused `get_queue`, `cache_store`, `memory` / `caller_pins`, and `clock` race suites |
| `TestSchedule::iterations(2_000, ...)` | 2,000 iterations | `known_files/shuttle_unit_tests.rs` high-budget interleavings |
| `TestSchedule::dfs` | Exhaustive DFS | Small state-space exhaustive checks (`known_files/shuttle_unit_tests.rs`, `shared_scenario/remote.rs`) |
| `TestSchedule::once` / `TestSchedule::once_panics` | 1 run | Non-concurrent, panic-catching, or single-threaded tests (PCT rejects repeating runs with no concurrency) |

When a test fails, it prints the seed, iteration budget, and Shuttle's
encoded schedule. Rerun the test to reproduce the corpus failure.
`T4_SHUTTLE_SEED` (hex) replaces the two corpus seeds with a single seed, and
`T4_SHUTTLE_BUDGET` multiplies every test's iteration count. Setting
`T4_SHUTTLE_CONCURRENT_ONLY=1` skips single-threaded `once`/`once_panics` and
exhaustive `dfs` tests so extra-seed passes spend budget only on concurrent
PCT/random schedules. Tests never draw seeds from entropy. To replay an exact
schedule on the failing revision, join its lines and run:

```sh
T4_SHUTTLE_REPLAY='<encoded schedule>' cargo test --locked --features shuttle \
  --lib 'full::test::path' -- --exact --nocapture
```

Replay uses the same 512 KiB task stack size as the corpus. Shared call and
read tables use ordered maps (`BTreeMap`) so drop and wakeup order never
depend on hash randomization.

## Shared production code and controlled time

The frame parser, ordered sender, handshake validation, owner listener,
session loop, client paths, region span allocator, and ownership rules all
run production code under Shuttle. Only the OS boundaries are substituted:

- **`src/cache/cache_stores/shared/protocol/frame_socket/simulated.rs`:** This
  module models bounded 64 KiB byte streams, closure, backpressure, descriptor
  handover, and an owned listener registry passed to test builders (no global
  registry).
- **`src/cache/cache_stores/shared/owner/simulated_waker.rs`:** This adapter
  models `SessionWaker` with Shuttle park tokens. Like real `poll`, it
  re-checks on the next clock advance.
- **Shutdown yield:** A simulated socket shutdown yields so the peer thread
  can run before the owner's next step. That yield exposes inter-session
  shutdown races such as the commit `57bf283` regression under seed
  `0x57bf0283`.
- **Lost-wakeup mode:** `losing_shutdown_wakeups` models macOS's lost
  `shutdown(2)` wakeup (`11-shared-mode.md`, decision 7). Shutting down a
  socket does not wake a thread blocked reading its own end until the peer
  closes, sends bytes, or hits the read timeout.
- **Simulated region:** Both simulated peers share one anonymous private
  mapping. Production span allocation, active-span exclusivity, bounds
  checks, volatile staging copies, and `Ended` release rules stay active.
  Real-OS tests cover kernel seals, `SCM_RIGHTS`, and `mmap` checks.
- **Unified `InMemoryDisk` (`src/io/file_system/simulated.rs`):** Shuttle
  tests and the deterministic simulation engine (`--features simulation`,
  `t4::sim`) share `InMemoryDisk` behind `FileSystem` and `OpenFile`
  (`src/io/file_system/os.rs` is production). Every drive operation crosses
  this seam: reads, writes, syncs, sizes, `flock`, and inode identities. It
  also covers sparse allocation, 4 KiB `O_DIRECT` alignment, log appends,
  renames, removals, and boot IDs. Each test owns its `FileSystem` and passes
  it via `with_test_file_system` (no global disk). Each operation holds one
  `std::sync::Mutex`, so it is atomic like a syscall and adds no Shuttle
  switch point.
  - Under Shuttle, `InMemoryDisk` defaults to fault-free synchronous
    durability. Targeted hooks (`fail_writes_to`, `fail_data_writes_to`, and
    `OpenFile::pausing_next_write`) let tests inject specific failures or
    write stalls.
  - Full drive fault injection, torn writes, process crash and reboot
    recovery, and virtual `SimClock` scheduling run in
    `tests/simulation_dst.rs` under `--features simulation` (see
    [doc/14](14-simulation-and-verification.md)).
- **Controlled time (`io::time::Clock`):** Production clones share a
  monotonic clock, while Shuttle clones share manual time owned by the test.
  The modeled transport shares that clock so read deadlines (including
  `Hello::WAIT`), `OWNER_WAIT`, and hand-off retries advance deterministically
  without wall-clock sleeps. Late-race timers use `with_sleep` and release at
  poll boundaries. Tests synchronize on registered waiters, calls, spans, or
  protocol acknowledgements—never on sleeps or elapsed-time assertions.

## Simulated builds outside unit tests

The `shared_owner` and `shared_mode` fuzz targets (`fuzz/README.md`) run the
real owner and clients over the modeled transport outside `cfg(test)`. They
compile with `--cfg t4_simulated`, matching the `--cfg loom` pattern. Gates
selecting simulated sockets, regions, wakers, addresses, clocks, drives, and
primitives use `all(feature = "shuttle", any(test, t4_simulated))` so
`cargo clippy --all-features` still lints production code. Test-only helpers
stay gated on `all(test, feature = "shuttle")`.

`TestSchedule::fuzzed` runs one `RandomScheduler` schedule per input seed.
PCT selects zero change points on its first iteration.

## Scripted multi-process scenarios

`src/cache/t4_caching/shared_scenario/` drives an owner and multiple clients
in one process over the modeled transport and clock. Scripts cover four groups
of operations:

- **Reads and metadata:** Inline, concurrent, or spawned reads (including
  canceled reads), `ConditionalRead`, `List`, `KnownSize`, and
  `Retain` / `ReadRetained` / `ReadListed`. `ReadListed` exercises invalid,
  empty, inverted, and past-EOF `FileHandle::read` ranges from `listed_range`
  (`0..0`, `u64::MAX..u64::MAX`, `start..start.saturating_sub(1)`, and past-EOF
  ranges).
- **Writes and invalidation:** Remote and local writes,
  `Invalidate` / `InvalidateAll`, and `Forget` / `ForgetUnsynced`.
- **Lifecycle and faults:** `Shutdown` / `CancelShutdown` (driven via
  `HostileExecutor`), `DiskFault` (`Read`, `Write`, `Log`, `LowSpace`,
  `RestoreSpace`), `RebootHost`, process drops, kills, restarts, and file-set
  moves.
- **Zero-copy thresholds:** Varying `with_zero_copy_min_bytes` (`0`, `16 KiB`,
  `64 KiB`, `usize::MAX`) with page-offset alignment checks on pinned reads.

After every step, the harness checks returned bytes against valid object
versions. Confirmed `retired_before` floors persist across
`SharedOperation::Kill`, and faulted simulated log appends invalidate the log
before client takeover. When idle, the harness checks tiers, call tables,
region spans, session counts, on-disk persistence log consistency, and bounded
fetch counts. Rather than skipping fetch checks, `check_fetches` bounds extra
remote GETs for custom read policies (`ScriptedReads::MAX_RACERS` and wide-plan
blocks), `WaitBatch` claim-wait timeouts, and same-process `GetQueue`
merged-GET timeouts (`JoinedOutcome::TimedOut`). A dedicated `Ticker` thread
(`ticker.rs`) advances virtual time by `1 s` (`TICK`) every
`QUIET_YIELDS = 32` consecutive idle yields and parks after `IDLE_TICKS = 64`
virtual-second advances without progress so hangs surface as a Shuttle
deadlock.

`src/cache/t4_caching/shared_scenario/tests/` (`mod.rs`, `coherence.rs`,
`lifecycle.rs`) runs 43 scripted and `arbtest` scenarios under the Shuttle
corpus (alongside oracle and retirement suites in `oracle_tests/` and
`run/retirement_tests.rs`), including regressions for past bugs:

| Fix | Regression scenario | How often the corpus fails without the fix |
|---|---|---|
| `a1c1f69`, GETs merged across caches | Wrong bytes served after owner failover (without log) | First schedule |
| `059f38c`, lost macOS shutdown wakeup | Deadlock under lossy transport | First schedule |
| `57bf283`, stopping owner hands claim to waiting client | Block fetched 3 times | ~1 in 220 |
| `#56`, stale log beside files rewritten by another build | Logged chunk holds wrong bytes | First schedule |

Because 32 corpus schedules (16 per seed) do not reliably hit the 1-in-220
window for `57bf283`, a focused regression test covers that race.

## Real-OS coverage retained

These tests stay outside Shuttle because they exercise kernel behavior that
cannot be modeled in-process. Each test synchronizes on protocol
acknowledgements rather than wall-clock delays:

| Tests | Why real OS execution is required |
|---|---|
| `cache::t4_caching::tests::processes::{an_owner_killed_mid_read_leaves_its_client_the_cache, a_client_finds_an_owner_of_another_tmpdir, a_client_killed_holding_a_claim_hands_it_to_its_waiter, eight_processes_starting_at_once_fetch_each_block_once}` and `a_child_process_plays_its_role` | `exec`, `SIGKILL`, descriptor inheritance, kernel `flock` release, cross-`TMPDIR` discovery, and simultaneous multi-process startup. Children exit on stdin EOF so no orphan survives. |
| `cache::cache_stores::shared::tests::handshake::a_client_connects_only_to_an_owner_of_its_user` and `cache::cache_stores::shared::tests::ownership::an_owner_whose_address_is_held_still_owns_its_cache` | Real peer credentials (`SO_PEERCRED` / `getpeereid`), Linux abstract socket ownership, and macOS socket path replacement. |
| `cache::cache_stores::shared::tests::handshake::{a_hellos_descriptors_close_on_exec, the_owner_maps_a_clients_region_that_cannot_shrink}` | Real `SCM_RIGHTS`, `CLOEXEC`, Linux `memfd` seals, and macOS POSIX shared memory resize refusal. |
| `cache::cache_stores::shared::tests::frames::{frames_cross_a_socket_whole, a_batch_longer_than_a_write_takes_goes_whole}` | Real Unix stream EOF/partial reads and scatter-gather writes beyond `IOV_MAX`. Also run under Shuttle. |
| `cache::cache_stores::shared::owner::tests::{a_session_waits_for_its_socket_or_a_wake, a_frame_queued_wakes_the_session_from_another_thread_only}` | Real socket bell and `poll` adapter. Also run against `simulated_waker.rs` under Shuttle. |
| `io::io_worker::test::{basic_io_worker_test, one_worker_reads_and_writes_several_files}` | Smoke tests of real `io_uring` (Linux) and blocking drivers. Concurrent pool and drain tests run under Shuttle. |

`src/cache/cache_stores/shared/protocol/region/tests.rs` also stays outside
Shuttle. Its 19 tests (21 on Linux) are single-threaded checks of real `mmap`
mappings, span allocation, volatile staging copies, and active-span
exclusivity. They also verify rejection of shrinkable or unsealed memory.
Pure frame-format and synchronous log tests also remain in the default suite.

Shuttle models atomics as sequentially consistent and explores bounded PCT
schedules. Loom checks weak-memory atomic orderings separately, and Miri checks
undefined behavior (`14-simulation-and-verification.md`).

## The owner-shutdown regression

`a_stopping_owner_never_hands_a_departing_sessions_claim_to_another_client`
(`src/cache/cache_stores/shared/owner/shuttle_tests.rs`) drives the
production `ClientSession::serve_reads` loop. It registers a waiting client,
sets `stopping`, closes the claiming session, and lets the waiting session
poll while its socket is still open. That interleaving is legal during
sequential session shutdowns. Removing the `stopping` check in `serve_reads`
fails deterministically under seed `0x57bf0283`. The session sends
`Retry { next: Plan(Remote) }` instead of closing, and the failure replays
via `T4_SHUTTLE_REPLAY`.

## CI coverage

`.github/workflows/rust-ci.yml`, `flake.nix`, and `.github/workflows/fuzz.yml`
cover the Shuttle build in five CI jobs:

- **`shuttle` job (Linux and macOS):** Runs `nix build -L .#shuttle`
  independently of lint and proof jobs with a 15-minute step timeout. Both
  Linux and macOS run on `pull_request` and `push` to `main`, while
  `merge_group` runs Linux only.
- **`windows` job (`pull_request`, `merge_group`, `push` to `main`, and
  `workflow_dispatch`):** Runs as a `suite: [tests, shuttle]` matrix on pinned
  stable Rust `1.100.1`, executing
  `cargo test --locked -p t4 --features shuttle --lib` alongside the Windows
  default and simulation suites.
- **`workspace` and `ci` jobs (Linux):** `.#clippy` checks `--all-features`,
  default, `--no-default-features`, `--no-default-features --features simulation`,
  `--no-default-features --features shuttle`, and Linux
  `--no-default-features --features io-uring`. `.#workspace` runs
  `RUSTFLAGS="--cfg t4_simulated" cargo clippy --package t4-fuzz --all-targets -- -D warnings`.
- **`mq-deep-verify` job (`merge_group`, `workflow_dispatch`, and internal PRs
  changing `fuzz/` or `.github/workflows/rust-ci.yml`):** Replays simulated
  `shared_owner` and `shared_mode` fuzz corpora (`RUSTFLAGS="--cfg t4_simulated"`)
  and runs concurrent Shuttle tests with
  `T4_SHUTTLE_SEED=0x5eed130a T4_SHUTTLE_BUDGET=2 T4_SHUTTLE_CONCURRENT_ONLY=1`
  under `--release` with debug assertions and overflow checks.
- **Nightly `shuttle-fresh-seeds` (`.github/workflows/fuzz.yml`):**
  Runs `T4_SHUTTLE_BUDGET=8` under `--release` with debug assertions and
  overflow checks on freshly drawn seeds for 25 minutes (setting
  `T4_SHUTTLE_CONCURRENT_ONLY=1` after the first pass) alongside 25-minute
  `shared_owner` and `shared_mode` fuzz runs (with a 75-minute job timeout for
  `shared_mode` vs. 45 minutes for `shared_owner` and other fuzz targets) and
  `dst-and-chaos-sweep`.

For the full verification and CI matrix (Verus, Loom, Miri, `t4::sim`,
`t4-models`, `t4-ephyra`, and fuzzing), see
[doc/14](14-simulation-and-verification.md).
