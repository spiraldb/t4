# `t4`

[![crates.io](https://img.shields.io/crates/v/t4.svg)](https://crates.io/crates/t4)
[![docs.rs](https://docs.rs/t4/badge.svg)](https://docs.rs/t4)
[![CI](https://github.com/spiraldb/t4/actions/workflows/rust-ci.yml/badge.svg)](https://github.com/spiraldb/t4/actions/workflows/rust-ci.yml)
[![License](https://img.shields.io/badge/license-Apache--2.0-blue.svg)](LICENSE)

`t4` is a fast object store downloader and cache built to saturate both your NIC on cache misses and your local NVMe drives on cache hits.

- **Saturates memory and multi-NVMe disk tiers:** Exclusive 1 MiB tiers deliver zero-copy memory hits (~235 ns on ARM64, [baselines](bench/baselines/README.md)). Direct-to-output `O_DIRECT` reads and Linux `io_uring` striping reach 47.8 GiB/s on warm replay across 12 NVMe drives ([doc/04](doc/04-multi-device.md)). Engine-native sparse multi-range batches avoid gap DMA on unpromoted disk hits.
- **Cuts tail latency on noisy object stores:** The fetch engine coalesces requests, splits ranges, and merges queued GETs. Declarative options enable straggler racing (`.with_straggler_quantile(...)`) and opt-in Parquet/Vortex footer racing (`.with_footer_racing(true)`).
- **Survives restarts and scales across processes:** A crash-safe, boot-scoped persistence log avoids cold origin re-warming on Linux and macOS. Index rebuilds take `~4–6 ms` on reopen ([baselines](bench/baselines/README.md)). The cache supports disk-only tiers, write-through caching, and zero-daemon Unix multiprocess sharing over shared memory.
- **Pluggable and runtime-agnostic:** Use `T4Caching` over `object_store` 0.14 or the `object_store`-free `RemoteCache` API. Optional features add custom placement policies (`unstable-placement-policy`) and deterministic simulation (`simulation` and `unstable-sim`).
- **Verified end to end:** Verus formal proofs, Loom checks, Miri, seeded Shuttle tests, deterministic fault simulation, and continuous fuzzing verify correctness ([doc/14](doc/14-simulation-and-verification.md)).

## Usage

```bash
cargo add t4
```

For an in-process memory cache, set only the memory capacity. This configuration works on Linux, macOS, and Windows and requires no cache file or disk worker. For a disk-only cache on Unix or in simulation, set `.with_disk_file(...)` with `memory_capacity = 0` or omit `.with_memory_capacity(...)`.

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

On Linux and macOS, a persistence log requires at least one disk file. Full shared-memory client reads require at least one disk file on Linux, FreeBSD, or macOS. Linux and FreeBSD use `memfd` seals, while macOS uses immutable-size `shm_open`. Other Unix targets require `.with_direct_io(false)` because only Linux and macOS support native direct I/O. On FreeBSD and other non-Linux/macOS BSDs, shared sockets use a private `t4-<uid>` directory under `std::env::temp_dir()` (for example `/tmp/t4-<uid>`). If that directory is unavailable, the owner falls back to local mode. On `libc::getpeereid` targets whose `shm_open` accepts same-size `ftruncate` (such as NetBSD), the owner rejects the shared-memory region. Regionless clients skip socket read IPC locally and fetch directly. They still coordinate `known_size` and path retirements over the socket.

All disk files must have the same capacity in whole 1 MiB blocks. The default disk queue depth scales as `(devices * 32).clamp(64, 256)` across distinct `st_dev` devices, excluding the log file. Call `.with_disk_queue_depth(depth)` to override this automatic queue depth. Each log or shared socket must serve one `ObjectStore` or `RemoteStorage` namespace. The cache key `(path, e_tag, size)` can identify different bytes in different stores.

`CacheBuilder<T>` uses CLOCK placement and default run fetching (4 MiB normal/latency, 32 MiB bulk). `.with_sleep(...)` enables p90 late straggler racing (`Some(0.9)`). `.with_simulation(&sim)` supplies a virtual timer and keeps late racing off unless `.with_straggler_quantile(Some(...))` enables it. `.with_straggler_quantile(None)` disables late racing and keeps the timer for timeouts. `.with_footer_racing(true)` enables two-way parallel GETs for Parquet and Vortex footers. `.with_network_bytes_in_flight(bytes)` configures the in-flight GET byte cap (default 200 MB).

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

Single-block memory hits and shared-region spans default to zero-copy (`0`) when the memory pool or shared region reserve permits.
A memory hit pins its 1 MiB chunk until `Bytes` drops. A shared-region read keeps its span until both `Bytes` drops and the read ends.

Call `.with_zero_copy_min_bytes(min_bytes)` to copy slices shorter than `min_bytes` into tight page-aligned buffers and release the caller's hold immediately.
Try `16 << 10` or `32 << 10` for Parquet or Vortex footers. Pass `usize::MAX` to copy all hits.

For landed cold blocks larger than 64 KiB, sub-slices up to 64 KiB always copy out when `zero_copy_min_bytes <= 64 KiB`.
In `RemoteFile::read_ranges`, `FileHandle::read_ranges`, and `T4Caching::get_ranges`, a nonzero threshold also copies merged sub-slices shorter than `min_bytes` into compact page-offset-aligned buffers.
Those split results then release any 1 MiB pool chunk, shared-region span, or large heap gap buffer.
If copy allocation fails on a shared-region span or split range slice, the cache keeps the original slice.

### Invalidation

Call `invalidate` or `invalidate_all` on `T4Caching` or `RemoteCache` after external writes or deletes.

Both methods are `async` and invalidate nothing until a caller awaits them. On `T4Caching`, they clear local metadata, fence earlier probes, and cancel pending write-through admissions. On `RemoteCache`, they retire both tagged and immutable entries for the path or across the cache. Shared clients queue owner retirement and confirm it when an owner is reachable. If disconnected, they retain the request for later retry. If a caller retires a persisted path after `shutdown()`, `persistence_healthy()` becomes false and `disk_healthy()` stays true.

### Read from a custom source

`T4Caching` assumes that objects stay immutable outside this instance.
Writes through this instance invalidate the old version.
Conditional responses and reads past EOF can reveal external changes.
A caller can use `open_listed` to pin a version with a strong ETag and size.
The hint leaves verified metadata intact until a read confirms the change.

Concurrent `HEAD` probes that share the same path and metadata generation coalesce single-flight when `GetOptions::extensions` is empty.
If the shared `HEAD` fails with a store error, waiting callers issue parallel direct `HEAD` requests so retries do not serialize.

`RemoteFile::read_ranges`, `FileHandle::read_ranges`, and strong-ETag `ObjectStore::get_ranges` share engine-native sparse multi-range planning.
`ReadSpans` merges ranges whose 4 KiB page windows overlap or touch, and each merged span keeps its exact outer caller byte boundaries.
The engine plans each touched block once.
Unpromoted disk hits (`DiskHit::Stay` or no memory room) round each I/O window to 4 KiB page boundaries and read without gap DMA.
A successful promotion into memory reads the entire block, up to 1 MiB, and cold misses coalesce into shared GETs.
Every returned slice aligns to its file offset modulo 4 KiB (`ptr % 4096 == start % 4096`).
Without a strong ETag, `T4Caching::get_ranges` coalesces gaps up to `OBJECT_STORE_COALESCE_DEFAULT` (`1 MiB`), reads through the network queue, and caches no blocks.

The default `object-store` feature provides `T4Caching`. Without a strong ETag, `T4Caching::get_range`, `get_ranges`, and `FileHandle` read through the network queue and cache no blocks. Untagged `ObjectStore::get_opts` forwards directly to the inner `ObjectStore` without the network queue or its telemetry. `T4Caching::open` and `T4Caching::open_listed` return a `FileHandle` for repeated reads, and a strong ETag pins reads to one object version. `T4Caching::known_size` reads a cached object's size without remote I/O and queries the owner in shared mode.

With `default-features = false`, `t4` drops the `object_store` dependency. You can still enable the `io-uring` feature on Linux. A `RemoteStorage` implementation supplies one method, `get(path, version, range)`, which returns a byte stream. The implementation must return an error if the version does not match.

```rust,no_run
use std::sync::Arc;
use t4::{ObjectVersion, ReadIntent, RemoteCache, RemoteResult, RemoteStorage};

async fn read_remote(source: Arc<dyn RemoteStorage>, size: u64) -> RemoteResult<usize> {
    let cache = RemoteCache::builder(source)
        .with_memory_capacity(64 << 30)
        .with_disk_file("/mnt/nvme0/t4.cache", 3 << 40)
        .build()?;

    let file = cache.open("data/part-0.vortex", "v1", size);
    let parts = file
        .read_ranges(&[0..8192, size.saturating_sub(4096)..size], Some(ReadIntent::Latency))
        .await?;
    let _known = cache
        .known_size("data/part-0.vortex", &ObjectVersion::Tag("v1".into()))
        .await;
    Ok(parts.iter().map(|b| b.len()).sum())
}
```

The caller provides the file size, so `open` sends no `HEAD` request. `RemoteFile::try_read_memory` and `FileHandle::try_read_memory` read resident blocks synchronously from memory with zero async I/O. `RemoteCache::known_size` queries the cached object size from the path index with zero remote I/O, and shared clients query the owner. `ObjectVersion::Tag(tag)` returns a size only when the cached tagged entry matches `tag`. `ObjectVersion::Immutable` checks the immutable entry, and `ObjectVersion::Uncached` always returns `None`.

`ObjectVersion` controls caching and validation for each `RemoteCache` file:

- `ObjectVersion::Tag(String)` (also accepted from `&str` or `String`): caches under `(path, tag, size)` and passes `Some(tag)` to `RemoteStorage::get`. The tag must be a strong validator (HTTP RFC 9110, Section 8.8.1). While retained, the same `(path, tag, size)` must always identify identical bytes. Weak tags require `ObjectVersion::Uncached`.
- `ObjectVersion::Immutable`: the caller guarantees that `path` always names the same bytes across processes and restarts. `t4` caches immutable paths in a separate namespace with a 1,023-byte path limit (distinct even from `ObjectVersion::Tag("".into())`) and passes `None` to `RemoteStorage::get`.
- `ObjectVersion::Uncached`: bypasses the cache and reads directly from `RemoteStorage::get` with `None`.

### Write-through

Write-through is best effort. It admits the bytes of a committed write into memory or disk so that the first subsequent read does not fetch them from remote storage.

`T4Caching` supports write-through for a local cache or the owner of a shared cache. Pass a positive staging budget such as `.with_write_through(64 << 20)` to admit committed single and multipart writes with a strong ETag. A connected client skips payload staging and queues retirement of the stale path on the owner. The client does not populate the owner's cache blocks.

Write-through is off by default (`0`). All clones of the cache share a positive `.with_write_through(max_staged_bytes)` budget. Local cache or payload-staging errors never fail a committed remote write. While the blocks remain resident, the first unconditional read after an admitted write sends at most one `HEAD` and no body `GET`. A conditional `If-Match` read on cold metadata forwards directly to the origin (`0` `HEAD`s and `1` body `GET`).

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
        .with_write_through(64 << 20)
        .build()?;

    store
        .put(&Path::from("data/part-1.parquet"), payload.into())
        .await?;
    Ok(())
}
```

On `RemoteCache`, call `admit_committed` after the remote write succeeds.

`admit_committed` accepts any `IntoIterator<Item = Bytes>`, sends no `HEAD` or `GET` request, and returns a `RemoteFile` ready to read. If the iterator yields more than 16,384 non-empty pieces (up to `FileVersion::MAX_SIZE`), the owner skips block admission. It still admits metadata, retires superseded versions for the path, and keeps the blocks of an already-matching tagged entry. On a local cache or shared-mode owner:

- `ObjectVersion::Tag` retires the immutable entry and any entry with a different tag or size. It reuses a matching `(path, tag, size)` entry and fills missing blocks.
- `ObjectVersion::Immutable` retires both cached entries and admits a fresh entry (when ID capacity remains) even if the size matches.
- `ObjectVersion::Uncached` retires both cached entries and admits no blocks.

A shared client admits no blocks. It queues retirement of superseded keys on the owner and awaits best-effort confirmation before it returns `RemoteFile`. If no owner is reachable after one reconnect probe, it returns with those retirements queued for later retry.

Caching and write-through admission apply to paths and tags up to 1,024 bytes, or 1,023 bytes for `ObjectVersion::Immutable` on `RemoteCache`. Longer paths or tags bypass read caching and do not fail. On `RemoteCache::admit_committed`, writes over the tag, `FileVersion::MAX_SIZE`, or immutable path limit retire all cacheable keys for that path and admit no blocks. A 1,024-byte path retires only the tagged key, and paths over 1,024 bytes are uncacheable under both keys and need no retirement.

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

Both `T4Caching::stats()` and `RemoteCache::stats()` return a 64-byte lock-free `CacheStats` snapshot without I/O or IPC. `CacheStats` exposes 12 public getters:

- Local role (`mode() -> CacheMode::{InProcess, SharedOwner, SharedClient, SharedDisconnected}`).
- Health flags (`disk_healthy`, `persistence_healthy`). `disk_healthy` stays `true` after clean `shutdown()` and post-shutdown invalidations.
- Tier sizes and live evictions (`memory_capacity_bytes`, `memory_used_bytes`, `memory_pinned_bytes`, `disk_capacity_bytes`, `disk_used_bytes`, `evicted_blocks`).
- Tracked paths and remote network counters (`tracked_paths`, `remote_gets`, `remote_bytes_read`).

`evicted_blocks` counts live block evictions across memory and disk tiers, including demotions, and excludes explicit path retirement. Shared clients report zero for local tiers, tracked paths, and evictions, and still report their own `remote_gets` and `remote_bytes_read`.

```rust,no_run
use t4::{CacheMode, T4Caching};

fn inspect_stats(store: &T4Caching) -> bool {
    let stats = store.stats();
    stats.mode() == CacheMode::InProcess
        && stats.disk_healthy()
        && stats.persistence_healthy()
        && stats.memory_pinned_bytes() <= stats.memory_capacity_bytes()
}
```

### Deterministic simulation

The `simulation` feature exposes the stable 14-method `t4::sim::Simulation` and `IoCompletionOrder` with zero fault-queue overhead. A simulated cache starts no background OS threads. It runs on a deterministic virtual clock (`advance_time`, `next_timer_deadline`) and an in-memory disk with deterministic file identities and boot IDs.

The SemVer-exempt `unstable-sim` feature implies `simulation`. It adds `SimIoStats` and 25 advanced methods for fault injection, multi-device `st_dev` / copy-on-write / free-space control, stepping inspection, and simulated file inspection.

Build a `t4::sim::Simulation` from a seed. Pass it to `.with_simulation(&sim)`.

`.with_simulation(&sim)` keeps late straggler racing off so simulated tests do not trigger unexpected backup GETs.

Add `.with_straggler_quantile(Some(0.9))` to test late GET races on virtual time. Omit `.with_sleep(...)` so the virtual timer stays active.

```bash
cargo add t4 --features unstable-sim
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

    // Fault injection requires `unstable-sim`. A crash keeps landed bytes and the boot ID.
    sim.fail_next_chunk_read(io::ErrorKind::Interrupted);
    sim.tear_next_log_append(8);
    sim.crash_process();
    Ok(())
}
```

`Simulation::manual(seed)` keeps disk I/O and writer batches queued until the harness calls `sim.step()`. With `Simulation::new(seed)`, the simulation advances queued work cooperatively when awaited, so explicit `sim.step()` calls are not necessary.

## Read Intents, Tail Latency, and Placement

`CacheBuilder<T>` exposes declarative controls for read scheduling, tail latency, and cold bypass.

### Read intents and tail-latency controls

Callers pass `t4::ReadIntent` (`#[non_exhaustive]`) to `RemoteFile::{read, read_ranges}`, `FileHandle::{read, read_ranges}`, or `<T4Caching as ObjectStore>::get_opts` via `GetOptions::extensions` (applied across every 32 MiB stream window):

- **`ReadIntent::Latency`** (and `None`): limits planned GETs to 4 MiB and enables configured straggler and footer racing.
- **`ReadIntent::Throughput`**: limits planned GETs to 32 MiB and skips backup requests.
- **`ReadIntent::Warm`**: populates the cache with 32 MiB planned GETs, skips backup requests, and ignores `with_bypass_below`.
- **`ReadIntent::Bypass`**: serves resident memory hits, disk hits, log-restored versions, and matching in-flight fills, and uses bulk 32 MiB planning with no backup requests. Default `ClockPolicy` leaves CLOCK reference bits unchanged, keeps warm disk hits unpromoted, and bypasses cold blocks regardless of `with_bypass_below`. A custom `PlacementPolicy` (`unstable-placement-policy`) receives `ReadIntent::Bypass` and chooses admission and promotion.

Configure tail-latency and network scheduling directly on `CacheBuilder<T>`:

- **`.with_straggler_quantile(Option<f64>)`**: launches one late backup GET for normal and `Latency` reads based on request size and recent latency samples. `.with_straggler_quantile(Some(q))` requires `.with_sleep(...)` or `.with_simulation(&sim)`, while `None` disables late racing without a timer. `.with_sleep(...)` defaults to `Some(0.9)`, while simulation alone defaults to `None`.
- **`.with_footer_racing(bool)`**: sends two parallel GETs for remote blocks that overlap the last 2 MiB of `.parquet` and `.vortex` files on normal and `Latency` reads. This option defaults to `false` and requires no timer.
- **`.with_network_bytes_in_flight(u64)`**: sets the soft in-flight GET byte cap (default 200 MB).
- **`.with_bypass_below(u64)`**: bypasses cold asked reads below the threshold with exact-range GETs (except `ReadIntent::Warm`).

```rust,no_run
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;
use object_store::ObjectStore;
use t4::T4Caching;

fn build_with_controls(
    s3: Arc<dyn ObjectStore>,
    sleep: impl Fn(Duration) -> Pin<Box<dyn Future<Output = ()> + Send>> + Send + Sync + 'static,
) -> t4::Result<T4Caching> {
    T4Caching::builder(s3)
        .with_memory_capacity(64 << 30)
        .with_disk_file("/mnt/nvme0/t4.cache", 3 << 40)
        .with_bypass_below(64 << 10)
        .with_straggler_quantile(Some(0.95))
        .with_footer_racing(true)
        .with_sleep(sleep)
        .build()
}
```

### Placement policy (`unstable-placement-policy`)

Tiers are exclusive: a 1 MiB block resides in memory or on disk, never both. By default, `t4` uses a lock-free CLOCK policy per tier. Disk blocks promote to memory on their second hit after a CLOCK sweep. On disk-only caches (`memory_capacity = 0`), reads and writes admit directly to disk without a custom policy.

Enable the SemVer-exempt `unstable-placement-policy` feature to access `t4::policy` (13 placement items) and `CacheBuilder::with_placement_policy`. A nonzero `with_bypass_below` cannot combine with a custom `with_placement_policy`. Custom `ClockPolicy` builders can still call `ClockPolicy::with_bypass_below(bytes)`.

```rust
use std::ops::Range;
use t4::ReadIntent;
use t4::policy::{
    Admit, BlockKey, BlockRead, BlockWrite, ChunkId, DiskHit, MemoryVictim, Tier,
};

pub trait PlacementPolicy: Send + Sync {
    /// Records a memory hit on the hot path. Keep this method fast.
    fn on_memory_hit(&self, chunk: ChunkId, read: &BlockRead<'_>);

    /// Decides whether a disk hit stays on disk or promotes to memory.
    fn on_disk_hit(&self, chunk: ChunkId, read: &BlockRead<'_>) -> DiskHit;

    /// Returns true when the entire cold read bypasses admission without per-block state.
    /// Defaults to false so on_remote_read decides per block.
    fn bypasses_cold_read(&self, read: Range<u64>, intent: Option<ReadIntent>) -> bool {
        let _ = (read, intent);
        false
    }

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

## Feature Flags and Platform Support

| Feature | Default | Description |
| --- | --- | --- |
| `object-store` | Yes | Provides `T4Caching` and `FileHandle` over `object_store` 0.14. |
| `io-uring` | Yes (Linux) | Uses Linux `io_uring` for the disk tier. If setup returns `EPERM` or `ENOSYS`, `t4` automatically uses the blocking thread pool. |
| `simulation` | No | Exposes the stable 14-method `t4::sim::Simulation` and `IoCompletionOrder` with zero fault-queue overhead. |
| `unstable-sim` | No | SemVer-exempt (implies `simulation`). Adds `SimIoStats` and 25 fault-injection, multi-device, stepping-inspection, and file-inspection methods. |
| `unstable-placement-policy` | No | SemVer-exempt. Exposes `t4::policy` (13 placement items) and `CacheBuilder::with_placement_policy`. |
| `shuttle` | No | Uses Shuttle concurrency primitives for seeded schedule testing. |
| `verus` | No | Enables `vstd` specifications for Verus formal verification. |

Workspace-private features (`__internal`, `__verify`, `__fuzz`) are `#[doc(hidden)]` and reserved for internal tests, benchmarks, and fuzz targets.

| Platform | Support |
| --- | --- |
| Linux | Memory tier, disk tier (`io_uring` + `O_DIRECT`, or the blocking thread pool on `EPERM`/`ENOSYS`), persistence log, multiprocess sharing (`memfd` seals), and `simulation`. |
| macOS | Memory tier, disk tier (blocking thread pool + `F_NOCACHE`), persistence log, multiprocess sharing (immutable-size `shm_open`), and `simulation`. |
| FreeBSD | Memory tier, buffered disk tier (`.with_direct_io(false)`), full multiprocess sharing (`memfd` seals + private `t4-<uid>` socket directory in `std::env::temp_dir()`, `getpeereid`), and `simulation`. No native direct I/O or persistence log. |
| Other Unix | Memory tier, buffered disk tier (`.with_direct_io(false)`), and `simulation`. On `libc::getpeereid` targets (such as NetBSD) where `shm_open` accepts same-size `ftruncate`, owners decline the region. Regionless clients skip socket read IPC locally and fetch directly. They still coordinate `known_size` and path retirements via a private `t4-<uid>` directory in `std::env::temp_dir()`. |
| Windows | Memory tier and `simulation` (with simulated disk). Native disk tier, persistence log, and multiprocess sharing are not supported. |

## Tests and Verification

Run the local verification suites from the repository root:

- `cargo test --locked` — unit and integration tests.
- `cargo test --locked --features unstable-placement-policy,unstable-sim --test public_api` — public API contract tests.
- `cargo test --locked --features shuttle` — deterministic concurrency tests on checked-in schedules (see [doc/12-seeded-concurrency-tests.md](doc/12-seeded-concurrency-tests.md)).
- `cargo test --locked --features simulation,__verify --test simulation_dst` — deterministic simulation and fault-injection tests (also runs with `--features simulation,__fuzz`).
- `cargo test --locked --features __verify --test properties` — `t4-models` equivalence and property tests (add `--features __fuzz` for kill-replay checks).
- `cargo test --locked -p t4-ephyra` — Unix store-transparency property tests.
- `RUSTFLAGS="--cfg loom" cargo test --locked --no-default-features --lib ::loom_` — Loom weak-memory concurrency checks.

See [doc/14-simulation-and-verification.md](doc/14-simulation-and-verification.md) for Verus proofs, Miri, fuzzing, and CI gates, and [doc/00-meta.md](doc/00-meta.md) for architecture and design documents.

## Limitations

1. **Fixed 1 MiB block granularity.** Cache slots are 1 MiB. Small point reads inside larger files widen to 1 MiB. To avoid widening, use `ReadIntent::Bypass` or `CacheBuilder::with_bypass_below` with `ClockPolicy`, or return `Admit::Bypass` from a custom `PlacementPolicy` (`unstable-placement-policy`).
2. **Platform support.** Native direct I/O and the native persistence log require Linux or macOS. Full shared-memory client reads work on Linux (`memfd` seals), FreeBSD (`memfd` seals with `.with_direct_io(false)`), and macOS (immutable-size `shm_open`). Other `libc::getpeereid` Unix targets (such as NetBSD) use buffered disk caching with `.with_direct_io(false)`. There, owners reject shrinkable `shm_open` regions, and clients bypass read IPC locally. They still coordinate retirements over the socket. See [Feature Flags and Platform Support](#feature-flags-and-platform-support) for per-platform backends.
3. **Boot-scoped persistence.** The persistence log preserves cached disk blocks across clean shutdowns and process kills within one host boot. A host reboot starts cold.

## License

Licensed under the [Apache License, Version 2.0](LICENSE).
