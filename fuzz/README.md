# t4 fuzzing

Six libFuzzer targets run nightly for 25 minutes in `.github/workflows/fuzz.yml` (`shared_mode` gets a 75-minute job timeout vs. 45 minutes for the other five targets so `cargo fuzz cmin` finishes after build and fuzzing). The workflow restores, minimizes (`cargo fuzz cmin`), and saves each target's corpus across runs through `actions/cache/restore` and `actions/cache/save`. It also runs nightly release-with-debug-assertions DST/property/chaos sweeps (`dst-and-chaos-sweep`), seeded Shuttle tests on fresh seeds (`shuttle-fresh-seeds`), and ephyra tests on a fresh seed (`ephyra-fresh-seed`). See [ephyra/README.md](../ephyra/README.md) for ephyra details.

| Target | Scope | Extra flags |
| --- | --- | --- |
| `cache_equivalence` | `T4Caching` end-to-end operations, restarts, and scripted policies | None (`TMPDIR=/dev/shm` recommended) |
| `shared_mode` | Shared-mode owner and clients under Shuttle random schedules | `RUSTFLAGS="--cfg t4_simulated"` |
| `frames` | Shared-mode wire frame decode/encode round-trip | None |
| `log_base` | Persistence log base parser and cache reload consistency | None |
| `log_records` | Persistence log appended record parser and replay consistency | None |
| `shared_owner` | Shared-mode owner resilience against malformed or misbehaving clients | `RUSTFLAGS="--cfg t4_simulated"` |

## `cache_equivalence`

`cache_equivalence` runs random sequences of operations on `T4Caching` over an in-memory `object_store`. It shares its harness (`tests/support/equivalence/mod.rs`, with submodules `race_store.rs`, `script.rs`, and `scripted_policies.rs`) and `t4-models::Scenario` generator with the PR-gated property suite in `tests/properties.rs`. Scenarios vary `max_log_bytes` compaction caps, `max_tracked_paths` limits, `write_through_limit`, `with_zero_copy_min_bytes` (`0`, `16 KiB`, `64 KiB`, `usize::MAX`), `with_waiting_gets_merged` (`4 MiB` default, `0`, `128 KiB`, `1 MiB`), and `with_bypass_below` (`0`, `8 KiB`, `64 KiB`, drawn only with `ClockPolicy`). Each scenario uses `3` active files by default, or `3..=5` when `max_tracked_paths` is `1..=3` (out of `FileName::COUNT = 8`).

Each scenario exercises:

- Writes through the cache: puts, multipart puts, deletes, copies, renames, explicit `Invalidate`/`InvalidateAll` (`tests/support/equivalence/script.rs`), canceled single-shot and multipart writes (`GiveUpWrite` via `RaceStore`), and writes raced against `List`/`Head`/`Get`/`OpenListed` (`RaceWriteAndObserve`).
- Direct writes to the underlying store that bypass the cache.
- `HEAD`, `List`, `OpenListedHint`, `GetRanges`, `ConditionalGet`, and reads of every shape: whole object, `GetRange::Bounded`, `GetRange::Offset`, and `GetRange::Suffix`. Some reads run concurrently so they interleave at each I/O. The harness cancels other reads after a few polls so their futures drop midway through a fetch, fill, eviction, or promotion.
- Restarts: the harness drops the cache, keeps its disk tier and persistence log, and builds a new cache on those files. The new cache replays and rebases the log. A simulated kill leaves the last batch's add records unappended before rebuilding, so the next build replays only the live appends. One restart in three switches to a different ordered subset of one to three cache files. As a result, a build can encounter files written by another build or a log beside a file that is no longer first. If the file system reports no creation time for the cache files, the cache keeps no state and starts cold.

Tiers hold 1, 2, 15, 16, or 17 blocks in memory (covering tiny pin pools and both sides of the 16-chunk disk batch threshold) and 1 to 6 blocks on disk, with files up to 4 blocks long. Eviction, spillover to disk, and promotion start within a few operations. The placement policy is either the default `ClockPolicy` or a scripted policy that also picks empty chunks. The read policy is either the default or a scripted policy whose plans include invalid plans that the cache must reject.

The harness verifies these invariants:

- Every response returns valid bytes (`doc/03-cache.md`, decision 11). That means the current version in the store, or an older version the cache may still serve after a direct store write.
- After every operation and any in-flight I/O from a canceled read completes, the cache's index and tiers agree (`T4Caching::check_at_rest`, behind the `__fuzz` feature). Each index entry names a chunk holding its block, each occupied chunk has an index entry, and every other chunk is free.
- The scripted placement policy can still pick every occupied chunk: the cache either frees each victim or returns it.
- The cache never passes an out-of-range chunk index to the placement policy.
- After every operation, a restart following an abrupt kill would serve valid bytes from disk (`T4Caching::check_what_a_kill_keeps`). The on-disk log replays without error, and every chunk it names holds the exact bytes of a version the store previously held. The harness checks this invariant at every step, not only on explicit kill operations.

The kernel can reject a cache build due to temporary thread or `io_uring` ring exhaustion (`EAGAIN`, `ENOMEM`, `EMFILE`, `ENFILE`). In that case, the harness retries with backoff for roughly one second while the kernel reclaims resources from recently dropped caches. If the host disallows `io_uring` (`EPERM` or `ENOSYS`), `t4` uses the blocking thread pool and the target runs the scenario on it.

`cache_equivalence` uses real temporary cache files to exercise the production I/O driver. On `tmpfs`, `io_uring` produces late, out-of-order completions (see [Run a target](#run-a-target)). Although `InMemoryDisk` exists in both the `shuttle` and `simulation` (`t4::sim`) builds, this target intentionally tests the real OS I/O path. Using `tmpfs` keeps temporary directory and log operations fast.

## `shared_mode`

`shared_mode` runs one shared-mode owner and one to three clients in one process over the simulated socket, clock, and in-memory disk (`doc/12-seeded-concurrency-tests.md`), driven by `src/cache/t4_caching/shared_scenario/`. Each fuzz input supplies an operation script and a Shuttle seed. The target executes the single random schedule selected by that seed so every input replays deterministically.

Each script step targets any process and exercises:

- Reads of every shape on the script thread, joined concurrently to interleave, or spawned on separate threads to complete later (canceling some reads after a few polls). Scripts also run `ConditionalRead`, `List`, `KnownSize`, and `Retain`/`ReadRetained`/`ReadListed`. `ReadListed` tests invalid, empty, inverted, and past-EOF `FileHandle::read` ranges from `listed_range` (`0..0`, `u64::MAX..u64::MAX`, `start..start.saturating_sub(1)`, and past-EOF ranges).
- Direct writes to the underlying store that bypass every cache.
- Local writes, deletes, `Invalidate`/`InvalidateAll`, and `Forget`/`ForgetUnsynced` through a process.
- Process lifecycle and fault events: `Shutdown`/`CancelShutdown` (driven through `HostileExecutor`), dropping a process or dropping mid-read, killing a process, rebuilding on the same files, `DiskFault` (`Read`, `Write`, `Log`, `LowSpace`, `RestoreSpace`), and `RebootHost`. Dropping an owner hands its files to the next process that opens them. Killing a process keeps its appended log without the last batch's add records.
- Dropping every process and rebuilding on a different ordered subset of the three cache files. This simulates removing and re-adding a drive, so a log can sit beside files written by another build.
- Holding a process's GET requests (`Hold`/`CheckHeld`) until released, advancing virtual time, and yielding the script thread so other threads run until blocked.

The generator chooses one of three tier sizes:

- Large enough to hold all fetched blocks.
- 16 memory chunks, matching the 16-block disk write batch size so two 8-block files fill a full batch.
- Only a few chunks.

Scripts also vary `with_zero_copy_min_bytes` (`0`, `16 KiB`, `64 KiB`, `usize::MAX`), checking page-offset alignment on pinned reads. Additional toggles cover region sizes (`1 GiB`, `2 MiB`, `1 MiB`), `write_through`, path-table limits, `congested_ipc`, `poll_lock_executor`, `custom_reads`, `in_flight_wait_timeout` (`None`, `500 ms`, `2 s`), 1-in-4 `compact` mode, and split or combined socket frames.

Placement uses either `ClockPolicy` or disk-only admission. Simulated socket shutdowns can drop the wakeup of a thread reading its own end, matching macOS behavior. Virtual time advances while all threads wait so periodic re-checks wake up.

The harness verifies these invariants:

- Every read returns valid bytes (`doc/03-cache.md`, decision 11): either the current version in the store or an older version the process may still serve. Confirmed `retired_before` floors persist across `Kill`, and faulted simulated log appends invalidate the log before client takeover.
- Once no read is in flight, the owner's index and tiers agree and no claim or RPC waits. Every client's shared-memory region spans are free, and the owner maintains one session per connected client.
- For a file written once, `check_fetches` bounds remote GET counts per block instead of skipping checks under custom reads or timeouts. Each block fetches once, plus bounded extra fetches for process drops, kills, restarts, canceled reads, custom read plans (`ScriptedReads::MAX_RACERS` and wide-plan blocks), `WaitBatch` claim-wait timeouts, same-process `GetQueue` merged-GET timeouts (`JoinedOutcome::TimedOut`), disk-read/log-append faults, and heap-output overflow. The harness skips this check only when:
  - A file is overwritten. The owner tracks one version per path, so a process trusting an older version replaces it on each read.
  - Fetched blocks plus blocks held by canceled reads exceed the single-tier capacity (`disk_blocks.min(memory_blocks)` in disk-only mode, `memory_blocks` under `ClockPolicy`).
  - The number of paths exceeds the path table limit.
- Once no read is in flight, a restart after a kill would serve only valid bytes (`check_what_a_kill_keeps`). Every chunk named in the owner's on-disk log holds its block's bytes.
- No thread remains blocked after all processes drop. Shuttle reports any deadlock.

In production `t4`, disk-bound blocks stage in dedicated pages outside the memory tier until the next write batch (`doc/13-persistence.md`, decision 9). Background disk writes for canceled reads hold their chunks until completion.

All processes use an in-memory disk owned by the current input run, so this target touches no host file system. Like `shared_owner`, it requires `--cfg t4_simulated` to run on Shuttle.

## `frames`

`frames` decodes arbitrary peer bytes as both a client frame and an owner frame in the shared-mode protocol. The codec must either reject the input or decode it to a frame that encodes back to the exact same bytes.

## `log_base`

`log_base` tests the persistence log's base section (`doc/13-persistence.md`) after a valid header. Inputs supply either raw body bytes or versions and blocks encoded into a small base, so many inputs are valid or slightly corrupted. The parser must either reject the input or re-encode it to the exact same bytes. Any accepted base must also load into a cache whose index and tiers agree, with every version's size known. Because this target fuzzes the body without the log CRC, a byte change that forms another valid base loads as written. This target checks structural cache consistency rather than payload content.

`log_base` restores `PathTable` (including bounded capacities), `BlockTable`, `ChunkTable`, and `ClockPolicy` directly in memory without opening files, creating I/O workers, or writing logs.

## `log_records`

`log_records` tests appended persistence log records (`doc/13-persistence.md`) after a valid header and base. Inputs supply raw bytes or sequences of path, add, and free entries. Entries can have valid or corrupted headers, lengths, CRCs, truncated tails, and invalid or out-of-order chunk and version-ID transitions. The log replayer must either reject the input or replay a valid prefix when truncated at the last record. Otherwise, it must leave a consistent replayed state where the index and disk chunks agree. The target runs in memory on `t4::sim::Simulation::new(0)` across `ValidMultiRecord` and `General` modes and chunk counts `8, 64, 65, 130`, checking full `ObjectCache::restore_and_check`.

## `shared_owner`

`shared_owner` tests a shared-mode owner serving two clients at once (`doc/11-shared-mode.md`). One is a misbehaving client whose frames come from the fuzz input, and the other is a well-behaved `T4Caching` client built for sharing. The misbehaving client models an older, buggy, or mid-frame-killed peer process.

The owner and both clients run on Shuttle over the modeled socket, shared-memory region, and in-memory disk (`doc/12-seeded-concurrency-tests.md`). Each input selects a random schedule seed so every run replays deterministically. Both `T4Caching` and `ClientRegion` use the production implementations. The owner holds 2 blocks in memory and 3 on disk.

The misbehaving client starts with a valid hello, a hello with another protocol version, a read-only descriptor, `DescriptorMismatch`, `WrongFile`, or arbitrary bytes. It then sends malformed traffic and well-formed frames in illegal protocol states:

- Unknown or duplicate `u16` read IDs (covering working reads `0..8`, `256..264` differing only above the low byte, and arbitrary `u16`), fetch IDs, or call IDs.
- `Batch` bursts of `255..=257` `StartRead` frames in one write crossing `MAX_OPEN_READS = 256`, and `Burst` floods of `2..=16` or `2,047..=2,052` `Abandon` frames crossing the `2,048`-frame session inbox backpressure threshold (`MAX_QUEUED_INBOX_FRAMES / 2`; hard cap `4,096` frames).
- `ForgetPath` and `ForgetAllPaths` (including 1,025-byte path and ETag bounds), `Oversized` and `oversized_during_fetch`, `KnownSize`, `Fence`, and `coalescing_frames` / `fence_before_close` transport toggles.
- Out-of-order `Land`, `Commit`, and `Abandon` frames.
- Out-of-bounds, overlapping, or reused region spans.
- `EndRead` before `Finish`.
- Arbitrary frame bodies, or truncated frames simulating mid-frame kills.
- Writes to its own region whether lent or not.

`Proceed` steps send valid next client messages based on the owner's responses so malformed steps arrive mid-read. Note that widening read IDs to `u16`, dropping the `<Read>` type parameter from `FuzzedStep`, and adding the `Batch`/`Burst` arms changes how `shared_owner` decodes pre-existing corpus files.

The harness verifies these invariants:

- The owner never panics and never hangs. After the script finishes, it either answers two probes in turn or closes the connection (unless the script ended mid-frame).
- The well-behaved client reads the exact bytes of every file during and after the misbehaving client's session.
- Once the misbehaving client terminates and activity drains, the owner holds no active session and retains none of the client's region. It still reads every file accurately and passes `T4Caching::check_at_rest`.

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

The nightly Shuttle job prints each seed before running the suite and repeats the failing seed in its error message. Replay a failure with the same seed and budget:

```bash
T4_SHUTTLE_SEED=<seed> T4_SHUTTLE_BUDGET=8 cargo test --locked --features shuttle --lib <test>
```

`T4_SHUTTLE_REPLAY` replays both the schedule and the derived chaos workload seed; pass the printed `T4_CHAOS_WORKLOAD_SEEDS=<seed>` to explore that workload across other schedules.

```sh
T4_SHUTTLE_REPLAY=<schedule> cargo test --locked --features shuttle --lib <test>
```

## What these targets leave to others

- **Thread interleavings**: The Shuttle suite (`cargo test --locked --features shuttle`) covers thread interleavings. `cache_equivalence` runs concurrent reads on a single thread. `shared_owner` and `shared_mode` run one random Shuttle schedule per fuzz input.
- **Canceled writes**: `tests/support/equivalence/race_store.rs` (`RaceStore`) with `GiveUpWrite` and `RaceWriteAndObserve` covers single-threaded canceled single-shot and multipart writes (both before and after commit) in `cache_equivalence`; OS-thread write-cancellation interleavings remain covered by Shuttle and unit tests such as `a_write_given_up_on_after_it_lands_is_read_back`.
- **Fault injection and recovery**: `tests/simulation_dst.rs` covers disk and log fault injection, torn appends, and crash or reboot recovery using `t4::sim::Simulation` over `InMemoryDisk` (`doc/14-simulation-and-verification.md`). `bench/` exercises real direct I/O on physical NVMe drives.
- **Real OS multiprocess sharing**: The process and adapter tests cover cross-process `SIGKILL` recovery, real Unix sockets, and real shared memory (`doc/12-seeded-concurrency-tests.md`, "Real-OS coverage retained").
- **Client resource exhaustion**: `shared_owner` caps each script at 40 top-level steps, while its `Batch` (`255..=257` open reads past `MAX_OPEN_READS = 256`) and `Burst` (`2,047..=2,052` pipelined `Abandon` frames crossing the `2,048`-frame inbox backpressure threshold; hard cap `4,096` frames) steps exercise per-session limits. `tests/properties/stalled_peer_properties.rs` (`shared_stalled_peer_admission_at_the_open_read_limit`) also checks admission at `MAX_OPEN_READS`. Sustained multi-client memory or bandwidth exhaustion within per-session limits remains uncovered.
