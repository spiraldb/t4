# t4 fuzzing

The libFuzzer targets run nightly for 25 minutes in `.github/workflows/fuzz.yml`. `shared_mode` gets a 75-minute job timeout (versus 45 minutes for the other targets) so `cargo fuzz cmin` finishes after the build and fuzz run. The workflow restores, minimizes (`cargo fuzz cmin`), and saves each target's corpus across runs through `actions/cache/restore` and `actions/cache/save`. It also runs nightly release-with-debug-assertions DST/property/chaos sweeps (`dst-and-chaos-sweep`), seeded Shuttle tests on fresh seeds (`shuttle-fresh-seeds`), and ephyra tests on a fresh seed (`ephyra-fresh-seed`). See [ephyra/README.md](../ephyra/README.md) for ephyra details.

`t4-fuzz` enables `t4`'s `__fuzz` and `shuttle` features (`__fuzz` implies `object-store`, `unstable-sim`, `__verify`, and `arbitrary`). On Unix, `t4::__fuzz` exports `FuzzedFrame`, `FuzzedLogBase`, `FuzzedLogRecords`, and (under `--cfg t4_simulated`) `FuzzedSession` and `SharedScenario`. In `cache_equivalence`, at-rest and kill-replay checks use `t4::__internal::CacheVerifier`, while `shared_mode` and `shared_owner` verify internal `ObjectCache` state directly.

| Target | Scope | Extra flags |
| --- | --- | --- |
| `cache_equivalence` | `T4Caching` end-to-end operations, restarts, and scripted policies | None (`TMPDIR=/dev/shm` recommended) |
| `shared_mode` | Shared-mode owner and clients under Shuttle random schedules | `RUSTFLAGS="--cfg t4_simulated"` |
| `frames` | Shared-mode wire frame decode/encode round-trip | None |
| `log_base` | Persistence log base parser and cache reload consistency | None |
| `log_records` | Persistence log appended record parser and replay consistency | None |
| `shared_owner` | Shared-mode owner resilience against malformed or misbehaving clients | `RUSTFLAGS="--cfg t4_simulated"` |

## `cache_equivalence`

`cache_equivalence` runs random sequences of operations on `T4Caching` over an in-memory `object_store`. It shares its harness (`tests/support/equivalence/mod.rs`, with submodules `race_store.rs`, `races.rs`, `script.rs`, and `scripted_policies.rs`) and `t4-models::Scenario` generator with the PR-gated property suite in `tests/properties.rs`. Scenarios vary `max_log_bytes` (`__internal`), `max_tracked_paths`, `with_write_through(limit)`, and `with_zero_copy_min_bytes` (`0`, `16 KiB`, `64 KiB`, `usize::MAX`). They also vary `with_waiting_gets_merged` (`__internal`: `4 MiB`, `0`, `128 KiB`, `1 MiB`), `with_bypass_below` (`0`, `8 KiB`, `64 KiB` on `ClockPolicy`), and `ReadIntent` (including `ReadIntent::Bypass`). Scenarios retain short slices until rest and cover weak or repeated content tags. Each scenario uses `3` active files by default, or `3..=5` when `max_tracked_paths` is `1..=3` (out of `FileName::COUNT = 8`).

Each scenario exercises:

- Writes through the cache: puts, multipart puts, deletes, copies, renames, explicit `Invalidate` and `InvalidateAll` (`tests/support/equivalence/script.rs`), and canceled writes (`GiveUpWrite` via `RaceStore`). `RaceWriteAndObserve` races writes against `List`, `Head`, `Get`, `GetRanges`, and `OpenListed`, plus untagged-`LIST` rewrite races in `races.rs`.
- Direct writes to the underlying store that bypass the cache.
- `HEAD`, `List`, `OpenListedHint`, `ConditionalGet`, and `GetRanges` with `16 KiB`, `64 KiB`, and `1 MiB` gaps plus duplicate spans. Reads cover whole objects, `GetRange::Bounded`, `GetRange::Offset`, and `GetRange::Suffix`. Some reads run concurrently so they interleave at each I/O. The harness cancels other reads after a few polls so their futures drop midway through a fetch, fill, eviction, or promotion.
- Restarts: the harness drops the cache, keeps its disk tier and persistence log, and builds a new cache on those files. The new cache replays and rebases the log. A simulated kill leaves the last batch's add records unappended before rebuilding, so the next build replays only the live appends. One restart in three switches to a different ordered subset of one to three cache files. As a result, a build can encounter files written by another build or a log beside a file that is no longer first. If the file system reports no creation time for the cache files, the cache keeps no state and starts cold.

Tiers hold 1, 2, 15, 16, or 17 blocks in memory and 1 to 6 blocks per disk cache file (up to 18 total). Files span up to 4 blocks. That range covers tiny pin pools and both sides of the 16-chunk disk batch threshold. Eviction, spillover to disk, and promotion start within a few operations. The placement policy is either the default `ClockPolicy` or a scripted policy that also picks empty chunks. The read policy is either the default or a scripted policy whose plans include invalid plans that the cache must reject.

The harness verifies these invariants:

- Every response returns valid bytes (`doc/03-cache.md`, decision 11). That means the current version in the store, or an older version the cache may still serve after a direct store write.
- After every operation and any in-flight I/O from a canceled read completes, the cache's index and tiers agree (`CacheVerifier::wait_until_at_rest`, behind `__verify`). Each index entry names a chunk holding its block, each occupied chunk has an index entry, and every other chunk is free.
- The scripted placement policy can still pick every occupied chunk: the cache either frees each victim or returns it.
- The cache never passes an out-of-range chunk index to the placement policy.
- After every operation, a restart after an abrupt kill serves valid bytes from disk (`CacheVerifier::check_what_a_kill_keeps`, behind `__fuzz`). The on-disk log replays without error, and every chunk it names holds the exact bytes of a version the store previously held. The harness checks this invariant at every step, not only on explicit kill operations.

The kernel can reject a cache build due to temporary thread or `io_uring` ring exhaustion (`EAGAIN`, `ENOMEM`, `EMFILE`, `ENFILE`). In that case, the harness retries with backoff for roughly one second while the kernel reclaims resources from recently dropped caches. If the host disallows `io_uring` (`EPERM` or `ENOSYS`), `t4` uses the blocking thread pool and the target runs the scenario on it.

`cache_equivalence` uses real temporary cache files to exercise the production I/O driver. On `tmpfs`, `io_uring` produces late, out-of-order completions (see [Run a target](#run-a-target)). Although `InMemoryDisk` exists in both the `shuttle` and `simulation` (`t4::sim`) builds, this target intentionally tests the real OS I/O path. Using `tmpfs` keeps temporary directory and log operations fast.

## `shared_mode`

`shared_mode` runs one shared-mode owner and one to three clients in one process over the simulated socket, clock, and in-memory disk (`doc/12-seeded-concurrency-tests.md`), driven by `src/cache/t4_caching/shared_scenario/`. Each fuzz input supplies an operation script and a Shuttle seed. The target executes the single random schedule selected by that seed so every input replays deterministically.

Each script step targets any process and exercises:

- Reads of every shape run on the script thread, join concurrently to interleave, or spawn on separate threads to complete later. Some reads cancel after a few polls. Scripts also run `ConditionalRead`, `List`, `KnownSize`, multi-range reads (`read_ranges` and `get_ranges`), `ReadIntent::Bypass`, and `Retain`/`ReadRetained`/`ReadListed`. `ReadListed` tests invalid, empty, inverted, and past-EOF `FileHandle::read` ranges from `listed_range` (`0..0`, `u64::MAX..u64::MAX`, `start..start.saturating_sub(1)`, and past-EOF ranges).
- Direct writes to the underlying store that bypass every cache.
- Local writes, deletes, `Invalidate`/`InvalidateAll`, and `Forget`/`ForgetUnsynced` through a process.
- Process lifecycle and fault events cover `Shutdown`/`CancelShutdown` (via `HostileExecutor`), `RebootHost`, and `DiskFault` (`Read`, `Write`, `Log`, `LowSpace`, `RestoreSpace`). They also drop, drop mid-read, kill, and rebuild processes on the same files. When an owner drops, its files pass to the next process that opens them. On a simulated kill, a process abandons unflushed persistence records while already-flushed log bytes remain on disk.
- Dropping every process and rebuilding on a different ordered subset of the three cache files. This simulates removing and re-adding a drive, so a log can sit beside files written by another build.
- Scripts hold a process's GET requests (`Hold`/`CheckHeld`), advance virtual time, and yield so other threads run until blocked.

The generator chooses one of three tier sizes:

- Large enough to hold all fetched blocks.
- 16 memory chunks, matching the 16-block disk write batch size so two 8-block files fill a full batch.
- Only a few chunks.

Scripts also vary `with_zero_copy_min_bytes` (`0`, `16 KiB`, `64 KiB`, `usize::MAX`), retain short slices until rest, and check page-offset alignment on pinned reads. They test weak and repeated tags across writes and untagged `LIST` results. Scripts track per-window uncached GET allowances. Additional toggles vary region sizes (`1 GiB`, `2 MiB`, `1 MiB`), `write_through`, path-table limits, `congested_ipc`, `poll_lock_executor`, and `custom_reads`. They also vary `in_flight_wait_timeout` (`None`, `500 ms`, `2 s`), 1-in-4 `compact` mode, and split or combined socket frames.

Placement uses either `ClockPolicy` or disk-only admission. Simulated socket shutdowns can drop the wakeup of a thread reading its own end, matching macOS behavior. Virtual time advances while all threads wait so periodic re-checks wake up.

The harness verifies these invariants:

- Every read returns valid bytes (`doc/03-cache.md`, decision 11): either the current version in the store or an older version the process can still serve. It rejects metadata from an earlier second after `LIST` even when the content tag stays identical, and accepts current bytes after a stale weak hint. Confirmed `retired_before` floors persist across `Kill`, and faulted simulated log appends invalidate the log before client takeover.
- Once no read is in flight, the owner's index and tiers agree and no claim or RPC waits. Every client without retained zero-copy slices has all shared-memory region spans free, and the owner maintains one session per connected client.
- `check_fetches` enforces an upper bound on conditional (`If-Match`) range GETs per block for single-write files with unique content (`single_write_file`). Requests without `If-Match` stay outside this count, while dedicated regressions assert exact fetch counts. The check applies without tier eviction pressure or path-table overflow, and still runs under custom read policies and timeouts. Each block allows one initial fill plus bounded allowances for disruptions, uncached stream windows, canceled reads, and heap-output overflow. The allowance also covers `WideGets::record` racers and wide-plan blocks, `WaitBatch` claim-wait timeouts, and `GetQueue` merged-GET timeouts (`JoinedOutcome::TimedOut`). The harness skips this check when:
  - A later write overwrites the file. The owner tracks one version per path, so a process that trusts an older version replaces it on each read.
  - Another path shares the same content (for example via `copy` or `rename`), so `single_write_file` excludes that content.
  - Fetched blocks plus blocks held by canceled reads exceed the single-tier capacity (`disk_blocks.min(memory_blocks)` in disk-only mode, `memory_blocks` under `ClockPolicy`).
  - The number of paths exceeds the path table limit.
- Once no read is in flight, a restart after a kill serves only valid bytes (`owner.check_what_a_kill_keeps`). Every chunk named in the owner's on-disk log holds its block's bytes.
- No thread remains blocked after all processes drop. Shuttle reports any deadlock.

In production `t4`, disk-bound blocks stage in dedicated pages outside the memory tier until the next write batch (`doc/13-persistence.md`, decision 9). Background disk writes for canceled reads hold their chunks until completion.

All processes use an in-memory disk owned by the current input run, so this target touches no host file system. Like `shared_owner`, it requires `--cfg t4_simulated` to run on Shuttle.

## `frames`

`frames` decodes arbitrary peer bytes as both a client frame and an owner frame in the shared-mode protocol. The codec must either reject the input or decode it to a frame that encodes back to the exact same bytes.

## `log_base`

`log_base` tests the persistence log's base section (`doc/13-persistence.md`) after a valid header. Inputs supply either raw body bytes or versions and blocks encoded into a small base, so many inputs are valid or slightly corrupted. The parser must either reject the input or re-encode it to the exact same bytes. Any accepted base must also load into a cache whose index and tiers agree, with every version's size known. Because this target fuzzes the body without the log CRC, a byte change that forms another valid base loads as written. This target checks structural cache consistency rather than payload content.

`log_base` restores `PathTable` (with bounded capacities), `BlockTable`, `ChunkTable`, and `ClockPolicy` directly in memory. It opens no files, starts no I/O workers, and writes no logs.

## `log_records`

`log_records` tests appended persistence log records (`doc/13-persistence.md`) after a valid header and base. Inputs supply raw bytes or sequences of path, add, and free entries. Entries can have valid or corrupted headers, lengths, CRCs, truncated tails, and invalid or out-of-order chunk and version-ID transitions. The log replayer must reject invalid input or replay a valid prefix when a truncated tail ends the last record. Otherwise, it must leave a consistent replayed state where the index and disk chunks agree. The target runs in memory on `t4::sim::Simulation::new(0)` across `ValidMultiRecord` and `General` modes and chunk counts `8, 64, 65, 130`, and checks `ObjectCache::restore_and_check`.

## `shared_owner`

`shared_owner` tests a shared-mode owner serving two clients at once (`doc/11-shared-mode.md`). One is a misbehaving client whose frames come from the fuzz input, and the other is a well-behaved `T4Caching` client built for sharing. The misbehaving client models an older, buggy, or mid-frame-killed peer process.

The owner and both clients run on Shuttle over the modeled socket, shared-memory region, and in-memory disk (`doc/12-seeded-concurrency-tests.md`). Each input selects a random schedule seed so every run replays deterministically. Both `T4Caching` and `ClientRegion` use the production implementations. The owner holds 2 blocks in memory and 3 on disk.

The misbehaving client starts with a valid hello, a hello with another protocol version, a read-only descriptor, `DescriptorMismatch`, `WrongFile`, or arbitrary bytes. It then sends malformed traffic and well-formed frames in illegal protocol states:

- Unknown or duplicate fetch, call, or `u16` read IDs (working reads `0..8`, `256..264` that differ only above the low byte, and arbitrary `u16`).
- `Batch` steps send short mixed `StartRead`, retirement, and `EndRead` batches or `255..=257` `StartRead` frames that probe around `MAX_OPEN_READS = 256`. `Burst` steps send `2..=16` or `2,047..=2,052` `Abandon` frames that probe around the `2,048`-frame backpressure threshold (`MAX_QUEUED_INBOX_FRAMES / 2`, hard cap `4,096`).
- `ForgetPath` and `ForgetAllPaths` (with 1,025-byte path and ETag bounds), `Oversized` and `oversized_during_fetch`, `KnownSize`, `Fence`, and `coalescing_frames` / `fence_before_close` transport toggles.
- Out-of-order `Land`, `Commit`, and `Abandon` frames.
- Out-of-bounds, overlapping, or reused region spans.
- `EndRead` before `Finish`.
- Arbitrary frame bodies, or truncated frames simulating mid-frame kills.
- Writes to its own region whether lent or not.

`Proceed` steps send valid next client messages based on the owner's responses so malformed steps arrive mid-read. The `u16` read IDs, `<Read>` removal from `FuzzedStep`, and new `Batch`/`Burst` arms change how `shared_owner` decodes pre-existing corpus files.

The harness verifies these invariants:

- The owner never panics and never hangs. After the script finishes, it either answers two probes in turn or closes the connection (unless the script ended mid-frame).
- The well-behaved client reads the exact bytes of every file during and after the misbehaving client's session.
- Once the misbehaving client terminates and activity drains, the owner holds no active session and retains none of the client's region. It still reads every file accurately and passes `owner_cache.yield_until_at_rest`.

The shared-mode protocol trusts a client's committed bytes (`doc/11-shared-mode.md`, decision 8). Accordingly, the misbehaving client lands valid deterministic bytes for files shared with the well-behaved client, and only after the owner assigns a fetch. For a third file and non-existent paths, it lands arbitrary bytes anywhere. It stages shared-file bytes in fresh spans at the start of its region and directs corrupt spans and writes past the region's midpoint.

This target requires `--cfg t4_simulated` to run on Shuttle:

```bash
RUSTFLAGS="--cfg t4_simulated" cargo fuzz run shared_owner -- -timeout=10 -rss_limit_mb=8192
```

Without `--cfg t4_simulated`, the target builds but panics on its first input.

## Run a target

Run targets from the repository root inside the Nix dev shell, which provides `cargo-fuzz` and a nightly toolchain:

```bash
TMPDIR=/dev/shm cargo fuzz run cache_equivalence -- -timeout=10
```

`TMPDIR=/dev/shm` places each run's cache files on `tmpfs`, which `cache_equivalence` can use because it disables direct I/O. On `tmpfs`, `io_uring` completes writes asynchronously in worker threads rather than inline as on `ext4`, so more I/O stays in flight at once. Because each scenario takes milliseconds, `-timeout=10` detects hangs in seconds instead of libFuzzer's default 20 minutes.

```bash
cargo fuzz run frames -- -timeout=10 -max_total_time=600
```

```bash
RUSTFLAGS="--cfg t4_simulated" cargo fuzz run shared_mode -- -timeout=10 -len_control=0 -max_len=1024
```

`-len_control=0` lets libFuzzer explore long scripts from the start rather than beginning under 20 bytes.

On macOS, AddressSanitizer's memory grows across scenarios and exceeds libFuzzer's 2 GiB limit within 30 seconds for `log_base` and 30 minutes for `cache_equivalence`. Passing `-s none` disables ASan and keeps memory below 100 MiB for long macOS runs. On Linux, growth is much slower: over one hour, `log_base` reached 1.2 GiB, `cache_equivalence` reached 500 MiB, and `frames` leveled off at 690 MiB. The nightly CI workflow sets `-rss_limit_mb=8192`.

```bash
TMPDIR=/dev/shm cargo fuzz run cache_equivalence -- -timeout=10 -jobs=8 -workers=8
```

## Replay a failure

A failing run prints the reproducer input. On a nightly CI run, download the failing artifact from `fuzz-<target>`:

```bash
gh run download <run id> -n fuzz-<target> -D fuzz/artifacts/<target>
cargo fuzz fmt <target> fuzz/artifacts/<target>/<file>
cargo fuzz run <target> fuzz/artifacts/<target>/<file>
```

The second command prints the decoded input, and the third replays it. For `shared_owner` and `shared_mode`, prefix both commands with `RUSTFLAGS="--cfg t4_simulated"` so the input's seed replays the exact same Shuttle schedule.

The nightly Shuttle job prints each `T4_SHUTTLE_SEED` XOR mask before each pass and repeats both `T4_SHUTTLE_SEED` and `T4_SHUTTLE_BUDGET` on failure. Replay a failure with that logged XOR mask and the CI job's `T4_SHUTTLE_BUDGET` value (or a local budget multiplier):

```bash
T4_SHUTTLE_SEED=<mask> T4_SHUTTLE_BUDGET=<budget> cargo test --locked --features shuttle --lib <test>
```

Only non-replay `TestSchedule::run_seeded` passes (`check`, `iterations`, and `check_with_default_seeds`) print `shuttle: pct seed=...` or `shuttle: random seed=...` lines. Each printed value is the masked scheduler seed (`default_seed ^ mask`), not the `T4_SHUTTLE_SEED` XOR mask. `TestSchedule::once`, `TestSchedule::once_panics`, `TestSchedule::dfs`, and `TestSchedule::fuzzed` do not print those lines.

`T4_SHUTTLE_REPLAY` applies only to single-schedule `TestSchedule::run_seeded` tests. For chaos tests, it replays both the schedule and the chaos workload seed. Pass `T4_CHAOS_WORKLOAD_SEEDS=<seed>` from the log to explore that workload across other schedules. Run a single-schedule replay with `-- --exact`:

```sh
T4_SHUTTLE_REPLAY='<schedule>' cargo test --locked --features shuttle --lib <test> -- --exact
```

Every `TestSchedule::run_seeded` call in the test process uses the same `T4_SHUTTLE_REPLAY` schedule. Multi-scenario tests such as `arbtest_general_shared_scenarios` call `TestSchedule::run_seeded` more than once, so an earlier scenario rejects an incompatible schedule. Those tests reproduce failures with the `T4_SHUTTLE_SEED=<mask>` and `T4_SHUTTLE_BUDGET=<budget>` command above.

## What these targets leave to others

- **Thread interleavings**: The Shuttle suite (`cargo test --locked --features shuttle`) covers thread interleavings. `cache_equivalence` runs concurrent reads on a single thread. `shared_owner` and `shared_mode` run one random Shuttle schedule per fuzz input.
- **Canceled writes**: `RaceStore` (`tests/support/equivalence/race_store.rs`) with `GiveUpWrite` covers single-threaded pre-commit write cancellation in `cache_equivalence`, while `RaceWriteAndObserve` races concurrent reads against writes that complete. Unit and Shuttle tests such as `a_write_given_up_on_after_it_lands_is_read_back` cover post-commit write cancellation and OS-thread interleavings.
- **Fault injection and recovery**: `tests/simulation_dst.rs` covers disk and log fault injection, torn appends, and crash or reboot recovery using `t4::sim::Simulation` over `InMemoryDisk` (`doc/14-simulation-and-verification.md`). `bench/` exercises real direct I/O on physical NVMe drives.
- **Real OS multiprocess sharing**: The process and adapter tests cover cross-process `SIGKILL` recovery, real Unix sockets, and real shared memory (`doc/12-seeded-concurrency-tests.md`, "Real-OS coverage retained").
- **Client resource exhaustion**: `shared_owner` caps each script at 40 top-level steps. Its `Batch` steps send short mixed batches or `255..=257` open reads around `MAX_OPEN_READS = 256`. Its `Burst` steps send `2..=16` or `2,047..=2,052` pipelined `Abandon` frames around the `2,048`-frame backpressure threshold (hard cap `4,096`). `tests/properties/stalled_peer_properties.rs` also checks admission at `MAX_OPEN_READS`, mismatched-length or oversized responses across disk, memory, and bypass admissions, and bypass-revocation races. No suite covers sustained multi-client memory or bandwidth exhaustion within per-session limits.
