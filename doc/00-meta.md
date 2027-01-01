# 00 — Meta

## What t4 is

`t4` is a two-tier object-store cache that stores object bytes in fixed-size memory and optional local disk tiers. The project pivoted from a standalone storage prototype to an object-store cache in October 2026.

`t4` targets two performance goals:

- Saturate network interface (NIC) bandwidth on cache misses.
- Saturate local disk bandwidth on cache hits.

`t4` exposes two front ends over the same cache engine (`03-cache.md`):

- `T4Caching` (with the default `object-store` feature): an `object_store::ObjectStore` 0.14 adapter for S3, GCS, Azure, or any other `ObjectStore`. It exposes `open` and `open_listed` for `FileHandle` range reads without extra `HEAD` requests. It also provides `get_range` (without an `Attributes` `HEAD`), `known_size`, `invalidate`, `invalidate_all`, and `stats() -> CacheStats`.
- `RemoteCache` / `RemoteStorage` / `RemoteFile` (also available with `default-features = false`): a core API independent of both async runtimes and `object_store`. Callers implement `RemoteStorage::get` and pass an explicit `ObjectVersion` (`Tag(String)`, `Immutable`, or `Uncached`) to `open(path, version, size)`. The cache also exposes `admit_committed`, `known_size`, and `stats() -> CacheStats`.

Core capabilities built into the engine:

- Memory-only and two-tier modes: omitting disk files runs `t4` in memory-only mode with zero disk worker threads. Adding one or more disk files enables a striped local disk tier (`04-multi-device.md`).
- Pluggable policies and tuning: `PlacementPolicy` controls admission, promotion, spillover, and eviction, and defaults to lock-free CLOCK. `CacheBuilder::with_bypass_below(bytes)` and `PlacementPolicy::bypasses_cold_read` route cold bypasses directly without provisional staging. `ReadPolicy` controls range splitting, merging, widening, and straggler racing (`06-read-modes.md`). `CacheBuilder::with_zero_copy_min_bytes(min_bytes)` copies short single-block memory hits, shared spans, and split `get_ranges` sub-slices out of 1 MiB chunks, shared regions, or heap gap buffers. Both front ends expose lock-free `CacheStats` and `CacheMode` snapshots. `t4::Error` is `#[non_exhaustive]` and forwards `Error::Io` through `std::error::Error::source()`.
- Write-through: `.with_write_through()` on `T4Caching` stages and admits committed remote writes best-effort in local caches or on the shared owner (`03-cache.md`). Connected shared clients skip staging and queue path retirement on the owner. A configurable staging limit (64 MiB by default) bounds buffered writes. On `RemoteCache`, `admit_committed` admits caller-committed vectored writes locally or retires superseded keys on the shared owner.
- Boot-scoped persistence: an append-only persistence log keeps the disk tier warm across clean `shutdown().await` exits and `SIGKILL` crashes within one host boot (`13-persistence.md`). A host reboot starts the cache cold.
- Unix multiprocess sharing: several processes on one host share a cache over a Unix domain socket and shared memory (`11-shared-mode.md`). One owner holds the cache file locks and serves clients. Clients fetch remote misses using their own credentials.

## Crate layout and features

- **Crate and MSRV:** `t4` `0.4.0`, Rust edition `2024`, MSRV `1.95` (`rust-version = "1.95"`). CI checks `t4 --lib` on Rust `1.95.0` across `--no-default-features`, default features, and `--no-default-features --features simulation`. CI also tests pinned stable Rust `1.100.1` (`.github/workflows/rust-ci.yml`) and Nix nightly (`flake.nix`).
- **Workspace members:** `.` (`t4`), `bench` (`t4-bench`), `ephyra` (`t4-ephyra`), `fuzz` (`t4-fuzz`), and `models` (`t4-models`).
- **Feature flags:**
  - `default = ["io-uring", "object-store"]`.
  - `object-store`: enables `T4Caching`, `T4CachingBuilder`, and `FileHandle` over `object_store` `0.14`.
  - `io-uring`: enables Linux `io_uring` support (`UringDriver`, with runtime fallback to `GenericIoDriver`).
  - `simulation`: enables the public `t4::sim` deterministic simulation engine (`Simulation`).
  - `shuttle`: switches concurrency primitives to Shuttle for PCT testing.
  - `verus`: enables the `vstd` dependency for Verus proofs.
  - `__fuzz`: internal-only (`#[doc(hidden)]`, enables `object-store`, `simulation`, and `arbitrary`). It is not part of the public API.

## Documentation

### Current-state documentation

Current docs start at `00` and continue at `03` because the cache pivot omits historical numbers `01` and `02`.

- [`00-meta.md`](00-meta.md): overview, performance goals, platform targets, verification summary, and document index.
- [`03-cache.md`](03-cache.md): core cache architecture, memory and disk tiers, metadata and index, placement policies, write-through, `T4Caching`, and `RemoteCache`.
- [`04-multi-device.md`](04-multi-device.md): disk tier, multi-device chunk striping, `io_uring`, `O_DIRECT`, owner pages, and free-space headroom.
- [`05-network.md`](05-network.md): remote HTTPS transport measurements (`object_store` HTTP vs. kTLS) and `FetchedBlocks` streaming into memory.
- [`06-read-modes.md`](06-read-modes.md): read intents, `ReadPolicy`, `GetQueue`, straggler racing, and stall timeouts.
- [`11-shared-mode.md`](11-shared-mode.md): Unix multiprocess cache sharing over Unix sockets and shared memory.
- [`12-seeded-concurrency-tests.md`](12-seeded-concurrency-tests.md): Shuttle seeded concurrency tests (Probabilistic Concurrency Testing, PCT), simulated OS boundaries, and real-OS coverage inventory.
- [`13-persistence.md`](13-persistence.md): boot-scoped persistence log, online compaction, `shutdown()`, and cache-file verification at open.
- [`14-simulation-and-verification.md`](14-simulation-and-verification.md): deterministic simulation engine (`t4::sim`), reference models, Loom, Miri, Verus, fuzzing, and CI verification gates.

Related crate and harness guides:

- [`../README.md`](../README.md): quick-start usage, builder examples, and crate feature overview.
- [`../fuzz/README.md`](../fuzz/README.md): libFuzzer targets (`t4-fuzz`), local commands, and failure replay.
- [`../ephyra/README.md`](../ephyra/README.md): `ObjectStore` transparency property suite (`t4-ephyra`).
- [`../bench/baselines/README.md`](../bench/baselines/README.md): bare-metal benchmark baselines and paired comparison commands.

### Historical records and unbuilt proposals (`doc/archive/`)

- [`archive/07-prefetch.md`](archive/07-prefetch.md): October 2026 unbuilt prefetch design proposal.
- [`archive/08-spiral-presentation.md`](archive/08-spiral-presentation.md) and [`archive/08-spiral-presentation/`](archive/08-spiral-presentation/): November 2026 presentation outline and HTML slide deck.
- [`archive/09-vortex-integration.md`](archive/09-vortex-integration.md): October 2026 Vortex integration Architecture Decision Record (ADR) and initial benchmark record.
- [`archive/10-spiral-integration.md`](archive/10-spiral-integration.md): October–November 2026 Spiral integration ADR and Kismet comparison study.
- [`archive/98-cachefs-vs-fs.md`](archive/98-cachefs-vs-fs.md): October 2026 storage axioms note comparing cache storage with general-purpose file systems.
- [`archive/99-brainstorm.md`](archive/99-brainstorm.md): October 2026 early brainstorm notes.

## Platforms

- **Linux**: primary design and performance target. Linux builds use `io_uring` (optional default `io-uring` feature), `O_DIRECT`, multi-NVMe striping, boot-scoped persistence logs, and Unix multiprocess sharing. If `io_uring_setup` returns `EPERM` or `ENOSYS` at runtime, `t4` uses the blocking thread pool. Performance work and bare-metal benchmarks target Linux.
- **macOS**: supported and tested in CI for desktop workloads. macOS builds use the fallback `GenericIoDriver` blocking thread pool with `F_NOCACHE` instead of `io_uring` and `O_DIRECT`. They support the disk tier, persistence log, and multiprocess sharing, prioritizing correctness over peak throughput.
- **Windows**: CI builds and tests memory-only mode (`VirtualAlloc` via `windows-sys`) and deterministic simulation (`--features simulation`). Only the OS disk tier, OS persistence log, and Unix multiprocess sharing require Unix. Under `--features simulation`, Windows also runs the simulated disk tier and persistence log. Windows CI checks standalone `--no-default-features` `shuttle` and `simulation` Clippy legs, plus `--features shuttle --lib`, `t4-models`, and `--features simulation,__fuzz` (`simulation_dst` and `properties`).

## Verification

`t4` checks correctness across eight complementary layers.

| Layer | Scope | Local command |
| --- | --- | --- |
| **Verus** | Formal proofs of arithmetic, bounds, bitmap, plan, and log-replay invariants | `cargo verus focus --features verus` |
| **Loom** | Weak-memory model checking of `ChunkTable`, `CallerPins`, `MemoryPool`, `AdmissionGate`, `BellLatch`, `TaskCompletion` / `PendingCompletion`, `SubmissionBell`, and `WakerRelay` atomics (33 tests) | `RUSTFLAGS="--cfg loom" cargo test --locked --no-default-features --lib ::loom_` |
| **Miri** | Undefined behavior checks on pure-Rust unit tests (CI-only via `.github/miri-nextest.toml`) | CI-only (`nix develop .#miri`) |
| **Shuttle** | Seeded PCT concurrency schedules over simulated disk, sockets, and clocks (run with no name filter) | `cargo test --locked --features shuttle` |
| **Deterministic simulation (`t4::sim`)** | Zero-thread virtual clock, I/O reordering, fault injection, crash, and reboot testing | `cargo test --locked --features simulation --test simulation_dst` |
| **Properties (`t4-models` + `arbtest`)** | Model equivalence, `check_at_rest`, `check_what_a_kill_keeps`, compaction, write-through | `cargo test --locked --features __fuzz --lib --test properties` |
| **Transparency (`t4-ephyra`)** | Shrunk `ObjectStore` transparency tests against live storage | `cargo test --locked -p t4-ephyra` |
| **Fuzzing (`t4-fuzz`)** | Six libFuzzer targets covering cache equivalence, log parsing, frames, and shared mode | `TMPDIR=/dev/shm cargo fuzz run cache_equivalence -- -timeout=10` |

See [`12-seeded-concurrency-tests.md`](12-seeded-concurrency-tests.md) and [`14-simulation-and-verification.md`](14-simulation-and-verification.md) for the Verus module inventory, proof floor, concurrency coverage, invariants, and CI schedules.
