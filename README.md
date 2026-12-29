# `t4`

[![crates.io](https://img.shields.io/crates/v/t4.svg)](https://crates.io/crates/t4)
[![docs.rs](https://docs.rs/t4/badge.svg)](https://docs.rs/t4)
[![CI](https://github.com/spiraldb/t4/actions/workflows/rust-ci.yml/badge.svg)](https://github.com/spiraldb/t4/actions/workflows/rust-ci.yml)
[![License](https://img.shields.io/badge/license-Apache--2.0-blue.svg)](LICENSE)

`t4` is a fast object store downloader and cache built to saturate both your NIC on cache misses and your local NVMe drives on cache hits.

- **Saturates memory and multi-NVMe disk tiers:** Exclusive 1 MiB block tiers with zero-copy single-block memory hits (~235 ns at 1 MiB on bare-metal ARM64, [baselines](bench/baselines/README.md)), direct-to-output `O_DIRECT` disk reads, and round-robin striping over Linux `io_uring` (47.8 GiB/s across 12 NVMe drives from one I/O worker, [doc/04](doc/04-multi-device.md)).
- **Cuts tail latency on noisy object stores:** Automatic request coalescing, range splitting, queued-GET merging, p90 straggler racing (with `.with_sleep(...)`), and opt-in Parquet/Vortex footer racing.
- **Survives restarts and scales across processes:** Boot-scoped persistence log with online compaction (~2 ms warm restarts on bare-metal NVMe across clean shutdowns and `SIGKILL`, [baselines](bench/baselines/README.md)), optional write-through caching, and zero-daemon Unix multiprocess sharing over shared memory.
- **Pluggable and runtime-agnostic:** Drop-in `object_store` 0.14 wrapper (`T4Caching`) or `object_store`-free core API (`RemoteCache`), customizable `PlacementPolicy` and `ReadPolicy` traits, and a built-in deterministic simulation engine (`simulation`).
- **Verified end to end:** Checked by Verus formal proofs, Loom weak-memory model checking, Miri, seeded Shuttle concurrency tests, deterministic fault/crash simulation, and continuous fuzzing ([doc/14](doc/14-simulation-and-verification.md)).

## Usage

```bash
cargo add t4
```

For an in-process memory cache, set only the memory capacity. This configuration works on Linux, macOS, and Windows and requires no cache file or disk worker.

```rust,no_run
use std::sync::Arc;
use object_store::ObjectStore;
use t4::T4Caching;

let s3: Arc<dyn ObjectStore> = /* any ObjectStore */;
let store = T4Caching::builder(s3)
    .with_memory_capacity(256 << 20)
    .build()?;
```

On Unix, a persistence log and multiprocess sharing each require at least one disk file. All files must have the same capacity in whole 1 MiB blocks. Each log or shared socket must serve one `ObjectStore` namespace. The cache key `(path, e_tag, size)` can identify different bytes in different stores.

`CacheBuilder` defaults to `ClockPolicy` for placement and `FetchRuns` for reads. A timer such as `.with_sleep(...)` changes the default read policy to `RaceStragglers::at(0.9)`. An explicit `.with_read_policy(...)` overrides the default read policy with or without a timer.

```rust,no_run
use std::sync::Arc;
use std::time::Duration;
use object_store::{ObjectStore, ObjectStoreExt, path::Path};
use t4::T4Caching;

let s3: Arc<dyn ObjectStore> = /* any ObjectStore */;
let store = T4Caching::builder(s3)
    .with_memory_capacity(64 << 30)
    .with_disk_file("/mnt/nvme0/t4.cache", 3 << 40)
    .with_disk_file("/mnt/nvme1/t4.cache", 3 << 40)
    .with_log_file("/mnt/nvme0/t4.log") // optional persistence; parent directory must exist
    .with_max_tracked_paths(65_536) // optional cap on path and metadata memory
    .with_sleep(|after| Box::pin(tokio::time::sleep(after))) // enables default p90 straggler racing
    .with_in_flight_wait_timeout(Duration::from_secs(10)) // optional stall recovery; requires with_sleep
    .build()?;

let header = store
    .get_range(&Path::from("data/part-0.parquet"), 0..8192)
    .await?;

// Optional: drain pending disk writes and flush the log before drop.
store.shutdown().await?;
```

### Read from a custom source

`T4Caching` assumes that objects stay immutable outside this instance.
Writes through this instance invalidate the old version.
Conditional responses and reads past EOF can reveal external changes.
A caller with a new ETag or size can use `open_listed` to pin that version.
The hint leaves verified metadata intact until a read confirms the change.

The default `object-store` feature provides `T4Caching`. If an object has no ETag, `T4Caching` reads it from the underlying store without caching because the bytes can change. `T4Caching::open` and `T4Caching::open_listed` return a `FileHandle` for repeated reads of the same object version.

With `default-features = false`, `t4` drops the `object_store` dependency. You can still enable the `io-uring` feature on Linux. A `RemoteStorage` implementation supplies one method, `get(path, version, range)`, which returns a byte stream. The implementation must return an error if the version does not match.

```rust,no_run
use std::sync::Arc;
use t4::{RemoteCache, RemoteStorage};

let source: Arc<dyn RemoteStorage> = /* custom RemoteStorage */;
let cache = RemoteCache::builder(source)
    .with_memory_capacity(64 << 30)
    .with_disk_file("/mnt/nvme0/t4.cache", 3 << 40)
    .build()?;

let file = cache.open("data/part-0.vortex", Some("v1".into()), size);
let bytes = file.read(0..8192, None).await?;
```

The caller provides the file size, so `open` sends no `HEAD` request. Call `RemoteFile::try_read_memory` (or `FileHandle::try_read_memory` on `T4Caching`) to read resident blocks synchronously from memory without async I/O. When `version` is `None` in `open`, the caller guarantees that the path always identifies the same bytes across processes and restarts. `t4` caches unversioned paths separately from every explicit version, including `Some("")`.

### Write-through

Write-through is best effort. It admits the bytes of a committed write into memory or disk so that the first subsequent read does not fetch them from remote storage.

`T4Caching` supports write-through for a local cache or the owner of a shared cache. With `.with_write_through()`, the cache can admit committed single and multipart writes that return an ETag. A connected client skips payload staging and queues retirement of the stale path on the owner. The client does not populate the owner's cache blocks.

Write-through is off by default. With `.with_write_through()`, all clones share a 64 MiB staging budget. `.with_write_through_limit(bytes)` sets a different budget. Staging or local cache errors never fail a committed remote write. While the blocks remain resident, the first read after an admitted write sends at most one `HEAD` and no body `GET`.

```rust,no_run
use std::sync::Arc;
use object_store::{ObjectStore, ObjectStoreExt, path::Path};
use t4::T4Caching;

let s3: Arc<dyn ObjectStore> = /* any ObjectStore */;
let store = T4Caching::builder(s3)
    .with_memory_capacity(64 << 30)
    .with_write_through()
    .build()?;

store.put(&Path::from("data/part-1.parquet"), payload.into()).await?;
```

On `RemoteCache`, call `admit_committed` after the remote write succeeds. It accepts any `IntoIterator<Item = Bytes>` (vectored pieces, capped at 16,384 non-empty pieces), sends no `HEAD` or `GET` request, and returns a `RemoteFile` ready to read.

Caching and write-through admission apply to paths and versions up to 1,024 bytes (1,023 bytes when `version` is `None` on `RemoteCache`). Longer paths or versions bypass the cache without failing.

```rust,no_run
let file = cache
    .admit_committed("data/part-1.vortex", Some("v1".into()), [payload])
    .await;
if let Some(header) = file.try_read_memory(0..8192) {
    // served synchronously from memory
}
```

### Deterministic simulation

The `simulation` feature allows an external test harness to drive `t4` deterministically. Build a `t4::sim::Simulation` from a seed and pass it to `.with_simulation(&sim)`. A simulated cache starts no background OS threads. It runs on a deterministic virtual clock and timer queue (`sim.advance_time`, `sim.next_timer_deadline`). Its disk runs in memory with deterministic file identities and boot IDs, and the harness can inject disk, log, and crash faults.

```toml
t4 = { version = "0.4", features = ["simulation"] }
```

```rust,no_run
use std::io;
use std::sync::Arc;
use t4::{RemoteCache, RemoteStorage};
use t4::sim::{IoCompletionOrder, Simulation};

let source: Arc<dyn RemoteStorage> = /* custom RemoteStorage */;
let sim = Simulation::manual(42);
sim.set_completion_order(IoCompletionOrder::SeededRandom);

let cache = RemoteCache::builder(source)
    .with_memory_capacity(16 << 20)
    .with_disk_file("/sim/t4.cache", 64 << 20)
    .with_log_file("/sim/t4.log")
    .with_simulation(&sim)
    .build()?;

// Run queued disk I/O and writer batches, then advance virtual time to the next timer.
while sim.step() {}
if let Some(deadline) = sim.next_timer_deadline() {
    sim.advance_time(deadline - sim.now());
}

// Inject disk and log faults, or crash the process. A crash keeps landed bytes and the boot ID.
sim.fail_next_chunk_read(io::ErrorKind::Interrupted);
sim.tear_next_log_append(8);
sim.crash_process();
```

`Simulation::manual(seed)` keeps disk I/O and writer batches queued until the harness calls `sim.step()`. With `Simulation::new(seed)`, the simulation advances queued work cooperatively when awaited, so explicit `sim.step()` calls are not necessary.

## Policies

`t4` uses two policies: a `PlacementPolicy` decides where blocks live, and a `ReadPolicy` decides how misses fetch from remote storage.

### Built-in defaults

- **`ClockPolicy`** (default `PlacementPolicy`): Maintains a CLOCK hand per tier. A disk block promotes to memory on its second hit since the hand last passed it, so single-pass scans do not evict hot memory blocks. When memory is full and a disk tier is present, `ClockPolicy` spills new blocks to disk automatically. Call `ClockPolicy::with_bypass_below(bytes)` to bypass the 1 MiB block cache with exact-range GETs for cold reads smaller than `bytes` (excluding `ReadIntent::Warm`).
- **`FetchRuns`** is the default read policy without a timer. It splits normal and `ReadIntent::Latency` runs into GETs of at most 4 MiB (`FetchRuns::NORMAL_GET_MOST`). It fetches each `ReadIntent::Throughput` or `ReadIntent::Warm` run in one GET.
- **`RaceStragglers::at(0.9)`** is the default read policy with a timer. It uses the same GETs as `FetchRuns::default()`. For normal and latency reads, it starts one backup GET after a delay that depends on request size and recent p90 samples.

`FetchRuns::racing_footers(FetchRuns::FOOTER_RACE)` opts into parallel requests for the last 2 MiB of `.parquet` and `.vortex` files.

Override either policy on the builder:

```rust,no_run
use std::sync::Arc;
use object_store::ObjectStore;
use t4::T4Caching;
use t4::policy::{ClockPolicy, FetchRuns, RaceStragglers};

let s3: Arc<dyn ObjectStore> = /* any ObjectStore */;
let store = T4Caching::builder(s3)
    .with_memory_capacity(64 << 30)
    .with_disk_file("/mnt/nvme0/t4.cache", 3 << 40)
    .with_placement_policy(|sizes| {
        ClockPolicy::new(sizes.memory_chunks(), sizes.disk_chunks())
            .with_bypass_below(64 << 10)
    })
    .with_read_policy(
        RaceStragglers::at(0.95)
            .planning_as(FetchRuns::racing_footers(FetchRuns::FOOTER_RACE)),
    )
    .with_sleep(|after| Box::pin(tokio::time::sleep(after)))
    .build()?;
```

### Placement policy: where blocks live

Tiers are exclusive: a 1 MiB block resides in memory or on disk, never both.

```rust
pub trait PlacementPolicy: Send + Sync {
    /// Records a memory hit on the hot path. Keep this method fast.
    fn on_memory_hit(&self, chunk: ChunkId, read: &BlockRead<'_>);

    /// Decides whether a disk hit stays on disk or promotes to memory.
    fn on_disk_hit(&self, chunk: ChunkId, read: &BlockRead<'_>) -> DiskHit;

    /// Decides how to handle a remotely fetched block: Admit::Memory, Admit::Disk,
    /// Admit::Discard, or Admit::Bypass (exact-range fetch without 1 MiB widening).
    fn on_remote_read(&self, read: &BlockRead<'_>) -> Admit;

    /// Decides where a write-through block goes. Defaults to Admit::Memory.
    fn on_write(&self, write: &BlockWrite<'_>) -> Admit {
        let _ = write;
        Admit::Memory
    }

    /// Records that a block entered the given tier and chunk.
    fn on_admit(&self, tier: Tier, chunk: ChunkId, block: BlockKey);

    /// Selects memory chunks to move to disk or drop.
    fn pick_memory_victims(&self, count: usize) -> Vec<MemoryVictim>;

    /// Selects disk chunks to evict.
    fn pick_disk_victims(&self, count: usize) -> Vec<ChunkId>;

    /// Controls whether memory-bound blocks spill to disk when memory remains full
    /// after eviction. Defaults to false for custom policies.
    fn spill_to_disk_when_memory_full(&self) -> bool {
        false
    }
}
```

### Read policy: how a read reaches remote storage

A read policy plans GET requests for blocks that the cache does not hold. A plan can split, widen, or merge runs of blocks. It can also race identical requests to take the first response, or send a late backup request after a delay.

```rust
pub trait ReadPolicy: Send + Sync {
    /// Plans GET requests for blocks that the cache does not hold.
    fn plan(&self, read: &LocatedRead<'_>) -> ReadPlan;

    /// Receives lifecycle events for disk and remote I/O operations.
    fn on_io(&self, event: &IoEvent<'_>);
}
```

Callers can pass a `ReadIntent` (`Latency`, `Throughput`, or `Warm`) via `GetOptions::extensions` on `T4Caching`, or as an argument to `FileHandle::read` and `RemoteFile::read`. Policies read this intent through `LocatedRead::intent` and `BlockRead::intent`.

## Feature Flags and Platform Support

| Feature | Default | Description |
| --- | --- | --- |
| `object-store` | Yes | Provides `T4Caching` and `FileHandle` over `object_store` 0.14. |
| `io-uring` | Yes (Linux) | Uses Linux `io_uring` for the disk tier. If setup returns `EPERM` or `ENOSYS`, `t4` automatically uses the blocking thread pool. This can occur in restricted containers. |
| `simulation` | No | Provides `t4::sim::Simulation` for deterministic, zero-thread testing with fault injection. |
| `shuttle` | No | Uses Shuttle concurrency primitives for seeded schedule testing. |
| `verus` | No | Enables `vstd` specifications for Verus formal verification. |

| Platform | Support |
| --- | --- |
| Linux | Memory tier, disk tier (`io_uring` + `O_DIRECT`, or the blocking thread pool if the feature is off or setup returns `EPERM` or `ENOSYS`), persistence log, multiprocess sharing, and `simulation`. |
| macOS (and other Unix) | Memory tier, disk tier (blocking thread pool + `F_NOCACHE` on macOS), persistence log, multiprocess sharing, and `simulation`. |
| Windows | Memory tier and `simulation` (with simulated disk). Native disk tier, persistence log, and multiprocess sharing are not supported. |

## Tests and Verification

Run the local verification suites from the repository root:

- `cargo test --locked` — unit and integration tests.
- `cargo test --locked --features shuttle` — deterministic concurrency tests on checked-in schedules (see [doc/12-seeded-concurrency-tests.md](doc/12-seeded-concurrency-tests.md) for seed replay and OS-coverage notes).
- `cargo test --locked --features simulation` — deterministic simulation and fault-injection tests (`tests/simulation_dst.rs`).
- `cargo test --locked --features __fuzz --lib --test properties` — `t4-models` equivalence and property tests.
- `cargo test --locked -p t4-ephyra` — Unix store-transparency property tests.
- `RUSTFLAGS="--cfg loom" cargo test --locked --no-default-features --lib loom` — Loom weak-memory concurrency checks.

See [doc/14-simulation-and-verification.md](doc/14-simulation-and-verification.md) for Verus proofs, Miri, fuzzing, and CI gates, and [doc/00-meta.md](doc/00-meta.md) for architecture and design documents.

## Limitations

1. **Fixed 1 MiB block granularity.** Cache slots are 1 MiB. Small point reads inside larger files widen to 1 MiB unless you bypass them with `ClockPolicy::with_bypass_below` or a custom policy that returns `Admit::Bypass`.
2. **Platform support.** Native disk caching, the persistence log, and multiprocess sharing are Unix-only. See [Feature Flags and Platform Support](#feature-flags-and-platform-support) for per-platform backends and capabilities.
3. **Boot-scoped persistence.** The persistence log preserves cached disk blocks across clean shutdowns and process kills within one host boot. A host reboot starts cold.

## License

Licensed under the [Apache License, Version 2.0](LICENSE).
