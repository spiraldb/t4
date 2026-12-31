# `t4`

[![crates.io](https://img.shields.io/crates/v/t4.svg)](https://crates.io/crates/t4)
[![docs.rs](https://docs.rs/t4/badge.svg)](https://docs.rs/t4)
[![CI](https://github.com/spiraldb/t4/actions/workflows/rust-ci.yml/badge.svg)](https://github.com/spiraldb/t4/actions/workflows/rust-ci.yml)
[![License](https://img.shields.io/badge/license-Apache--2.0-blue.svg)](LICENSE)

`t4` is a fast object store downloader and cache built to saturate both your NIC on cache misses and your local NVMe drives on cache hits.

- **Saturates memory and multi-NVMe disk tiers:** Exclusive 1 MiB block tiers with zero-copy single-block memory hits (~235 ns at 1 MiB on bare-metal ARM64, [baselines](bench/baselines/README.md)), direct-to-output `O_DIRECT` disk reads, and round-robin striping over Linux `io_uring` (47.8 GiB/s across 12 NVMe drives from one I/O worker, [doc/04](doc/04-multi-device.md)).
- **Cuts tail latency on noisy object stores:** Automatic request coalescing, range splitting, queued-GET merging, p90 straggler racing (with `.with_sleep(...)`), and opt-in Parquet/Vortex footer racing.
- **Survives restarts and scales across processes:** Boot-scoped persistence log on Linux and macOS with online compaction (~2 ms warm restarts on bare-metal NVMe across clean shutdowns and `SIGKILL`, [baselines](bench/baselines/README.md)), optional write-through caching, and zero-daemon Unix multiprocess sharing over shared memory.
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

fn open_memory_cache(s3: Arc<dyn ObjectStore>) -> t4::Result<T4Caching> {
    T4Caching::builder(s3)
        .with_memory_capacity(256 << 20)
        .build()
}
```

On Linux and macOS, a persistence log requires at least one disk file. Multiprocess sharing works on Unix with at least one disk file; other Unix platforms require `.with_direct_io(false)` because native direct I/O is supported only on Linux and macOS. All disk files must have the same capacity in whole 1 MiB blocks. Each log or shared socket must serve one `ObjectStore` or `RemoteStorage` namespace. The cache key `(path, e_tag, size)` can identify different bytes in different stores.

`CacheBuilder` defaults to `ClockPolicy` for placement and `FetchRuns` for reads. Setting `.with_sleep(...)` changes the default read policy to `RaceStragglers::at(0.9)`. Setting `.with_simulation(&sim)` supplies a virtual timer without changing the default from `FetchRuns`. An explicit `.with_read_policy(...)` overrides the default.

```rust,no_run
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;
use object_store::{ObjectStore, path::Path};
use t4::T4Caching;

async fn read_header(
    s3: Arc<dyn ObjectStore>,
    sleep: impl Fn(Duration) -> Pin<Box<dyn Future<Output = ()> + Send>> + Send + Sync + 'static,
) -> Result<usize, Box<dyn std::error::Error>> {
    let store = T4Caching::builder(s3)
        .with_memory_capacity(64 << 30)
        .with_disk_file("/mnt/nvme0/t4.cache", 3 << 40)
        .with_disk_file("/mnt/nvme1/t4.cache", 3 << 40)
        .with_log_file("/mnt/nvme0/t4.log") // optional persistence; parent directory must exist
        .with_max_tracked_paths(65_536) // optional cap on path and metadata memory
        .with_sleep(sleep) // e.g. |after| Box::pin(tokio::time::sleep(after))
        .with_in_flight_wait_timeout(Duration::from_secs(10)) // optional stall recovery; requires with_sleep or with_simulation
        .build()?;

    let header = store
        .get_range(&Path::from("data/part-0.parquet"), 0..8192)
        .await?;

    // Optional: drain pending disk writes and flush the log before drop.
    store.shutdown().await?;
    Ok(header.len())
}
```

### Memory pinning and zero-copy threshold

Single-block memory hits and shared-client spans default to zero-copy (`CacheBuilder::DEFAULT_ZERO_COPY_MIN_BYTES = 0`), pinning the underlying 1 MiB memory chunk or shared-region span until the caller drops the returned `Bytes`. Call `.with_zero_copy_min_bytes(min_bytes)` (for example, `16 << 10` or `32 << 10` when retaining Parquet or Vortex footers) to copy slices shorter than `min_bytes` into tight page-aligned buffers and release the chunk or span pin immediately. Pass `usize::MAX` to copy all eligible hits.

### Invalidation

Call `store.invalidate(&path).await` or `store.invalidate_all().await` (`T4Caching::invalidate` / `T4Caching::invalidate_all`) after external writes or deletes. Both methods are `async` and perform no invalidation until awaited. They clear local metadata, fence earlier probes, cancel pending write-through admissions, and wait for the shared owner to confirm block retirement (retaining the request for retry if disconnected).

### Read from a custom source

`T4Caching` assumes that objects stay immutable outside this instance.
Writes through this instance invalidate the old version.
Conditional responses and reads past EOF can reveal external changes.
A caller can use `open_listed` to pin a version with a strong ETag and size.
The hint leaves verified metadata intact until a read confirms the change.
Cold `HEAD` probes coalesce single-flight per path when `GetOptions::extensions` is empty.
For strongly tagged objects, `ObjectStore::get_ranges` disables gap coalescing (`coalesce = 0`) so misses merge at 1 MiB block granularity without fetching unused gaps.

The default `object-store` feature provides `T4Caching`. Without a strong ETag, `T4Caching` reads the bytes directly from the store. `T4Caching::open` and `T4Caching::open_listed` return a `FileHandle` for repeated reads of the same object version. Call `store.known_size(&path).await` (`T4Caching::known_size`) to query a cached object's size from the path index without remote I/O (querying the owner in shared mode).

With `default-features = false`, `t4` drops the `object_store` dependency. You can still enable the `io-uring` feature on Linux. A `RemoteStorage` implementation supplies one method, `get(path, version, range)`, which returns a byte stream. The implementation must return an error if the version does not match.

```rust,no_run
use std::sync::Arc;
use t4::{ObjectVersion, RemoteCache, RemoteResult, RemoteStorage};

async fn read_remote(source: Arc<dyn RemoteStorage>, size: u64) -> RemoteResult<usize> {
    let cache = RemoteCache::builder(source)
        .with_memory_capacity(64 << 30)
        .with_disk_file("/mnt/nvme0/t4.cache", 3 << 40)
        .build()?;

    let file = cache.open("data/part-0.vortex", "v1", size);
    let bytes = file.read(0..8192, None).await?;
    let _known = cache
        .known_size("data/part-0.vortex", &ObjectVersion::Tag("v1".into()))
        .await;
    Ok(bytes.len())
}
```

The caller provides the file size, so `open` sends no `HEAD` request. Call `RemoteFile::try_read_memory` (or `FileHandle::try_read_memory` on `T4Caching`) to read resident blocks synchronously from memory without async I/O. Call `cache.known_size(&path, &version).await` (`RemoteCache::known_size`) to query the cached object size from the path index without remote I/O. Shared clients query the owner; `Tag(_)` checks the tagged entry, `Immutable` checks the immutable entry, and `Uncached` returns `None`.

`ObjectVersion` controls caching and validation for each `RemoteCache` file:

- `ObjectVersion::Tag(String)` (also accepted from `&str` or `String`): caches under `(path, tag, size)` and passes `Some(tag)` to `RemoteStorage::get`.
- `ObjectVersion::Immutable`: the caller guarantees that `path` always names the same bytes across processes and restarts. `t4` caches immutable paths in a separate namespace with a 1,023-byte path limit (distinct even from `ObjectVersion::Tag("".into())`) and passes `None` to `RemoteStorage::get`.
- `ObjectVersion::Uncached`: bypasses the cache and reads directly from `RemoteStorage::get` with `None`.

### Write-through

Write-through is best effort. It admits the bytes of a committed write into memory or disk so that the first subsequent read does not fetch them from remote storage.

`T4Caching` supports write-through for a local cache or the owner of a shared cache. With `.with_write_through()`, the cache can admit committed single and multipart writes that return a strong ETag. A connected client skips payload staging and queues retirement of the stale path on the owner. The client does not populate the owner's cache blocks.

Write-through is off by default. With `.with_write_through()`, all clones share a 64 MiB staging budget. `.with_write_through_limit(bytes)` sets a different budget. Staging or local cache errors never fail a committed remote write. While the blocks remain resident, the first read after an admitted write sends at most one `HEAD` and no body `GET`.

```rust,no_run
use std::sync::Arc;
use object_store::{ObjectStore, ObjectStoreExt, path::Path};
use t4::T4Caching;

async fn write_through(
    s3: Arc<dyn ObjectStore>,
    payload: Vec<u8>,
) -> Result<(), Box<dyn std::error::Error>> {
    let store = T4Caching::builder(s3)
        .with_memory_capacity(64 << 30)
        .with_write_through()
        .build()?;

    store
        .put(&Path::from("data/part-1.parquet"), payload.into())
        .await?;
    Ok(())
}
```

On `RemoteCache`, call `admit_committed` after the remote write succeeds. It accepts any `IntoIterator<Item = Bytes>` (vectored pieces, capped at 16,384 non-empty pieces), sends no `HEAD` or `GET` request, and returns a `RemoteFile` ready to read. On a local cache or shared-mode owner:

- `ObjectVersion::Tag` retires the immutable entry and any entry with a different tag or size, while reusing a matching `(path, tag, size)` entry and filling missing blocks.
- `ObjectVersion::Immutable` replaces both cached entries with a fresh entry even if the size matches.
- `ObjectVersion::Uncached` retires both cached entries and admits no blocks.

A connected shared client only computes `file.size()` and does not admit blocks. Caching and write-through admission apply to paths and tags up to 1,024 bytes (1,023 bytes for `ObjectVersion::Immutable` on `RemoteCache`). Longer paths or tags bypass read caching without failing, and on `RemoteCache::admit_committed` retire cached keys for that path on the owner without admitting blocks.

```rust,no_run
use bytes::Bytes;
use t4::RemoteCache;

async fn admit_after_write(cache: &RemoteCache, payload: Bytes) {
    let file = cache
        .admit_committed("data/part-1.vortex", "v1", [payload])
        .await;
    if let Some(header) = file.try_read_memory(0..8192) {
        let _ = header.len(); // served synchronously from memory
    }
}
```

### Cache statistics

Both `T4Caching::stats()` and `RemoteCache::stats()` return a lock-free `CacheStats` snapshot without I/O or IPC. Each snapshot reports:

- Local role (`CacheMode::{InProcess, SharedOwner, SharedClient, SharedDisconnected}`).
- Memory and disk capacity, used bytes, caller-pinned memory bytes, and evicted blocks.
- Health and throttling flags (`disk_healthy`, `persistence_healthy`, `persistence_throttled`).
- Tracked paths, metadata counts, in-flight blocks, network bytes in flight, waiting GETs, and cumulative remote GETs and bytes read (`remote_gets`, `remote_bytes_read`).

Shared clients report zero for local tiers and indexes and report their own network activity.

```rust,no_run
use t4::{CacheMode, T4Caching};

fn inspect_stats(store: &T4Caching) -> bool {
    let stats = store.stats();
    stats.mode() == CacheMode::InProcess
        && stats.disk_healthy()
        && stats.persistence_healthy()
        && stats.memory_pinned_bytes() <= stats.memory_used_bytes()
}
```

### Deterministic simulation

The `simulation` feature allows an external test harness to drive `t4` deterministically. Build a `t4::sim::Simulation` from a seed and pass it to `.with_simulation(&sim)`. A simulated cache starts no background OS threads. It runs on a deterministic virtual clock and timer queue (`sim.advance_time`, `sim.next_timer_deadline`). Its disk runs in memory with deterministic file identities and boot IDs, and the harness can inject disk, log, and crash faults. `.with_simulation(&sim)` keeps `FetchRuns` as the default read policy so simulated tests do not trigger unexpected straggler races. Add `.with_read_policy(RaceStragglers::default())` (without `.with_sleep(...)`, which overrides the virtual timer) to test late racing on virtual time.

```toml
t4 = { version = "0.4", features = ["simulation"] }
```

```rust,no_run
use std::io;
use std::sync::Arc;
use t4::{RemoteCache, RemoteStorage};
use t4::sim::{IoCompletionOrder, Simulation};

fn drive_simulation(source: Arc<dyn RemoteStorage>) -> t4::Result<()> {
    let sim = Simulation::manual(42);
    sim.set_completion_order(IoCompletionOrder::SeededRandom);

    let _cache = RemoteCache::builder(source)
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
    Ok(())
}
```

`Simulation::manual(seed)` keeps disk I/O and writer batches queued until the harness calls `sim.step()`. With `Simulation::new(seed)`, the simulation advances queued work cooperatively when awaited, so explicit `sim.step()` calls are not necessary.

## Policies

`t4` uses two policies: a `PlacementPolicy` decides where blocks live, and a `ReadPolicy` decides how misses fetch from remote storage.

### Built-in defaults

- **`ClockPolicy`** (default `PlacementPolicy`): Maintains a CLOCK hand per tier. A disk block promotes to memory on its second hit since the hand last passed it, so single-pass scans do not evict hot memory blocks. When memory is full and a disk tier is present, `ClockPolicy` spills new blocks to disk automatically. Call `CacheBuilder::with_bypass_below(bytes)` to bypass the 1 MiB block cache with exact-range GETs for cold reads smaller than `bytes` (excluding `ReadIntent::Warm`). A nonzero `with_bypass_below` cannot be combined with a custom `with_placement_policy`; custom `ClockPolicy` builders can still call `ClockPolicy::with_bypass_below(bytes)`.
- **`FetchRuns`** is the default read policy unless `.with_sleep(...)` or `.with_read_policy(...)` is set (including in simulation mode). It splits normal and `ReadIntent::Latency` runs into GETs of at most 4 MiB (`FetchRuns::NORMAL_GET_MOST`) and splits `ReadIntent::Throughput` and `ReadIntent::Warm` runs into GETs of at most 32 MiB (`FetchRuns::BULK_GET_MOST`).
- **`RaceStragglers::at(0.9)`** is the default read policy when `.with_sleep(...)` is set (unless overridden with `.with_read_policy(...)`). It uses the same GETs as `FetchRuns::default()`. For normal and latency reads, it starts one backup GET after a delay that depends on request size and recent p90 samples.

`FetchRuns::racing_footers(FetchRuns::FOOTER_RACE)` opts into parallel requests for the last 2 MiB of `.parquet` and `.vortex` files.

Override either policy on the builder:

```rust,no_run
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;
use object_store::ObjectStore;
use t4::T4Caching;
use t4::policy::{FetchRuns, RaceStragglers};

fn build_with_policies(
    s3: Arc<dyn ObjectStore>,
    sleep: impl Fn(Duration) -> Pin<Box<dyn Future<Output = ()> + Send>> + Send + Sync + 'static,
) -> t4::Result<T4Caching> {
    T4Caching::builder(s3)
        .with_memory_capacity(64 << 30)
        .with_disk_file("/mnt/nvme0/t4.cache", 3 << 40)
        .with_bypass_below(64 << 10)
        .with_read_policy(
            RaceStragglers::at(0.95)
                .planning_as(FetchRuns::racing_footers(FetchRuns::FOOTER_RACE)),
        )
        .with_sleep(sleep)
        .build()
}
```

### Placement policy: where blocks live

Tiers are exclusive: a 1 MiB block resides in memory or on disk, never both.

```rust
use t4::policy::{Admit, BlockKey, BlockRead, BlockWrite, ChunkId, DiskHit, MemoryVictim, Tier};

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
use t4::policy::{IoEvent, LocatedRead, ReadPlan};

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
| macOS | Memory tier, disk tier (blocking thread pool + `F_NOCACHE`), persistence log, multiprocess sharing, and `simulation`. |
| Other Unix | Memory tier, buffered disk tier (requires `.with_direct_io(false)` because direct I/O is unsupported), multiprocess sharing (with `.with_direct_io(false)`), and `simulation`. Native persistence log is not supported (`boot_id` returns `Unsupported`). |
| Windows | Memory tier and `simulation` (with simulated disk). Native disk tier, persistence log, and multiprocess sharing are not supported. |

## Tests and Verification

Run the local verification suites from the repository root:

- `cargo test --locked` — unit and integration tests.
- `cargo test --locked --features shuttle` — deterministic concurrency tests on checked-in schedules (see [doc/12-seeded-concurrency-tests.md](doc/12-seeded-concurrency-tests.md) for seed replay and OS-coverage notes).
- `cargo test --locked --features simulation` — deterministic simulation and fault-injection tests (`tests/simulation_dst.rs`).
- `cargo test --locked --features __fuzz --lib --test properties` — `t4-models` equivalence and property tests.
- `cargo test --locked -p t4-ephyra` — Unix store-transparency property tests.
- `RUSTFLAGS="--cfg loom" cargo test --locked --no-default-features --lib ::loom_` — Loom weak-memory concurrency checks.

See [doc/14-simulation-and-verification.md](doc/14-simulation-and-verification.md) for Verus proofs, Miri, fuzzing, and CI gates, and [doc/00-meta.md](doc/00-meta.md) for architecture and design documents.

## Limitations

1. **Fixed 1 MiB block granularity.** Cache slots are 1 MiB. Small point reads inside larger files widen to 1 MiB unless you bypass them with `CacheBuilder::with_bypass_below`, `ClockPolicy::with_bypass_below`, or a custom policy that returns `Admit::Bypass`.
2. **Platform support.** Native direct I/O and the native persistence log require Linux or macOS; buffered disk caching and multiprocess sharing work on other Unix platforms with `.with_direct_io(false)`. See [Feature Flags and Platform Support](#feature-flags-and-platform-support) for per-platform backends and capabilities.
3. **Boot-scoped persistence.** The persistence log preserves cached disk blocks across clean shutdowns and process kills within one host boot. A host reboot starts cold.

## License

Licensed under the [Apache License, Version 2.0](LICENSE).
