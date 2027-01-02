# 00 — Meta

## What t4 is

`t4` is a two-tier object-store cache that stores object bytes in fixed-size memory and optional local disk tiers. The project pivoted from a standalone storage prototype to an object-store cache in October 2026.

`t4` targets two performance goals:

- Saturate network interface (NIC) bandwidth on cache misses.
- Saturate local disk bandwidth on cache hits.

`t4` exposes two front ends over the same cache engine (`03-cache.md`):

- `T4Caching` (with the default `object-store` feature): This front end is an `object_store::ObjectStore` adapter for S3, GCS, Azure, or any other `ObjectStore`. It exposes `open` and `open_listed` for `FileHandle` single-range and sparse multi-range (`read_ranges`) reads without extra `HEAD` requests. It also provides `get_range`, `known_size`, `invalidate`, `invalidate_all`, and `stats() -> CacheStats`.
- `RemoteCache` / `RemoteStorage` / `RemoteFile` (also available with `default-features = false`): a core API independent of both async runtimes and `object_store`. Callers implement `RemoteStorage::get` and pass an explicit `ObjectVersion` (`Tag(String)`, `Immutable`, or `Uncached`) to `open(path, version, size)`. `RemoteFile` supports `read`, `read_ranges`, and `try_read_memory`. `RemoteCache` also exposes `admit_committed`, `known_size`, `invalidate`, `invalidate_all`, and `stats() -> CacheStats`.

Core capabilities built into the engine:

- Memory-only, disk-only, and two-tier modes: without disk files, `t4` runs in memory-only mode with zero disk worker threads. When `memory_capacity` is `0` or omitted with disk files, `t4` runs a disk-only cache without custom policies. One or more disk files enable a striped local disk tier with automatic device-scaled queue depth (`04-multi-device.md`).
- Declarative controls, read intents, and optional placement hooks: `CacheBuilder<T>` unifies configuration across both front ends. Crate-root `t4::ReadIntent` (`Latency`, `Throughput`, `Warm`, `Bypass`) controls per-read fetching and cold bypass behavior (`06-read-modes.md`). `with_straggler_quantile(Option<f64>)`, `with_footer_racing(bool)`, `with_network_bytes_in_flight(u64)`, `with_disk_queue_depth(u32)`, `with_bypass_below(u64)`, and `with_zero_copy_min_bytes(usize)` tune latency, concurrency, and pinning. Custom `PlacementPolicy` hooks sit behind `unstable-placement-policy`, while `ReadPolicy` is workspace-internal (`__internal`). Both front ends expose lock-free `CacheStats` and `CacheMode` snapshots. `t4::Error` is `#[non_exhaustive]` and forwards `Error::Io` through `std::error::Error::source()`.
- Engine-native sparse multi-range reads: `RemoteFile::read_ranges`, `FileHandle::read_ranges`, and strong-ETag `T4Caching::get_ranges` build `ReadSpans` batches and plan touched blocks once. `ReadSpans` merges ranges whose 4 KiB page windows overlap or touch and keeps the exact outer caller byte boundaries. Unpromoted disk hits (`DiskHit::Stay` or no memory room) round their I/O windows to 4 KiB page boundaries without gap DMA. A successful promotion into memory reads the entire block, up to 1 MiB, and cold misses coalesce into shared GETs.
- Write-through: `.with_write_through(max_staged_bytes)` on `T4Caching` (default `0`, off) stages and admits committed remote writes best-effort in local caches or on the shared owner (`03-cache.md`). Connected shared clients skip staging and queue path retirement on the owner. On `RemoteCache`, `admit_committed` admits caller-committed vectored writes locally or retires superseded keys on the shared owner.
- Boot-scoped persistence: an append-only persistence log keeps the disk tier warm across clean `shutdown().await` exits and `SIGKILL` crashes within one host boot (`13-persistence.md`). A host reboot starts the cache cold.
- Unix multiprocess sharing: several processes on one host share a cache over a Unix domain socket and shared memory (`11-shared-mode.md`). One owner holds the cache file locks and serves clients. Clients fetch remote misses using their own credentials.

## Crate layout and features

- **Crate and MSRV:** `Cargo.toml` defines the `t4` crate version, Rust edition, and `rust-version` MSRV. CI checks `t4 --lib` on that MSRV across `--no-default-features`, default features, `simulation`, `object-store`, and `io-uring` combinations. CI also tests the pinned stable toolchain in `.github/workflows/rust-ci.yml` and Nix nightly (`flake.nix`).
- **Workspace members:** `.` (`t4`), `bench` (`t4-bench`), `ephyra` (`t4-ephyra`), `fuzz` (`t4-fuzz`), and `models` (`t4-models`).
- **Feature flags:**
  - `default = ["io-uring", "object-store"]`.
  - `object-store`: This feature enables `T4Caching` and `FileHandle` over `object_store`.
  - `io-uring`: This feature enables Linux `io_uring` support (`UringDriver`, with runtime fallback to `GenericIoDriver`).
  - `simulation`: This feature enables the core `t4::sim::Simulation` clock and stepping API alongside `IoCompletionOrder` with zero fault-queue overhead.
  - `unstable-sim`: This SemVer-exempt feature implies `simulation`. It adds `SimIoStats` plus fault-injection, multi-device, pending-work, and simulated-file controls.
  - `unstable-placement-policy`: This SemVer-exempt feature exposes `t4::policy` and `CacheBuilder::with_placement_policy`.
  - `shuttle`: This feature switches concurrency primitives to Shuttle for PCT tests.
  - `verus`: This feature enables the `vstd` dependency for Verus proofs.
  - `__internal`, `__verify`, `__fuzz`: These workspace-private `#[doc(hidden)]` features support internal tests, `CacheVerifier`, `SimRng`, benchmarks, and `t4::__fuzz` targets. They are not part of the public API.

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
- **FreeBSD and NetBSD**: CI runs Clippy cross-checks for `x86_64-unknown-freebsd` and `x86_64-unknown-netbsd`. Both require `.with_direct_io(false)` for buffered disk files and use a private `t4-<uid>` directory in `std::env::temp_dir()` (for example `/tmp/t4-<uid>`) with `getpeereid`. FreeBSD supports `memfd` seals for full shared-memory reads. NetBSD clients skip socket read IPC locally and coordinate retirements over the socket.
- **Windows**: CI builds and tests memory-only mode (`VirtualAlloc` via `windows-sys`) and deterministic simulation (`--features simulation`). Only the OS disk tier, OS persistence log, and Unix multiprocess sharing require Unix. Under `--features simulation`, Windows also runs the simulated disk tier and persistence log. Windows CI runs standalone `--no-default-features` `shuttle` and `simulation` Clippy legs, plus `t4-models` and `--features shuttle --lib`. It also tests `--features __verify --test properties`, `--test public_api`, and `--features simulation,__verify` / `simulation,__fuzz` (`simulation_dst` and `properties`).

## Verification

`t4` checks correctness across complementary verification layers.

| Layer | Scope | Local command |
| --- | --- | --- |
| **Verus** | Formal proofs of arithmetic, bounds, bitmap, plan, and log-replay invariants | `cargo verus focus --features verus` |
| **Loom** | Weak-memory model checking of `ChunkTable`, `CallerPins`, `MemoryPool`, `AdmissionGate`, `BellLatch`, `TaskCompletion` / `PendingCompletion`, `SubmissionBell`, and `WakerRelay` atomics | `RUSTFLAGS="--cfg loom" cargo test --locked --no-default-features --lib ::loom_` |
| **Miri** | Undefined behavior checks on pure-Rust unit tests (CI-only via `.github/miri-nextest.toml`) | CI-only (`nix develop .#miri`) |
| **Shuttle** | Seeded PCT concurrency schedules over simulated disk, sockets, and clocks (run with no name filter) | `cargo test --locked --features shuttle` |
| **Deterministic simulation (`t4::sim`)** | Zero-thread virtual clock, I/O reordering, fault injection, crash, and reboot testing | `cargo test --locked --features simulation,__verify --test simulation_dst` |
| **Properties (`t4-models` + `arbtest`)** | Model equivalence, `CacheVerifier` at-rest and kill checks, compaction, write-through | `cargo test --locked --features __verify --test properties` |
| **Transparency (`t4-ephyra`)** | Shrunk `ObjectStore` transparency tests against live storage | `cargo test --locked -p t4-ephyra` |
| **Fuzzing (`t4-fuzz`)** | LibFuzzer targets for cache equivalence, log parsing, wire frames, and shared mode | `TMPDIR=/dev/shm cargo fuzz run cache_equivalence -- -timeout=10` |

See [`12-seeded-concurrency-tests.md`](12-seeded-concurrency-tests.md) and [`14-simulation-and-verification.md`](14-simulation-and-verification.md) for the Verus module inventory, proof checks, concurrency coverage, invariants, and CI schedules.
