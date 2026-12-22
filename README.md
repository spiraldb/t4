# `t4`

[![crates.io](https://img.shields.io/crates/v/t4.svg)](https://crates.io/crates/t4)
[![docs.rs](https://docs.rs/t4/badge.svg)](https://docs.rs/t4)
[![CI](https://github.com/spiraldb/t4/actions/workflows/rust-ci.yml/badge.svg)](https://github.com/spiraldb/t4/actions/workflows/rust-ci.yml)
[![License](https://img.shields.io/badge/license-Apache--2.0-blue.svg)](LICENSE)

`t4` is a fast object store downloader and cache. 
- Request prefetching, splitting, coalesencing, racing read; all handled automatically.
- Customized cache policies. 
- Multi-tier memory, disk, remote. Multi-device stripping/racing/load-balancing. 
- `io_uring` yet async runtime agnostic.

**Warning**: t4 gives you higher ceilings, but requires more understanding to get the best of it. Only use t4 when you're reasonably frustrated with existing solutions.

## Usage

```bash
cargo add t4
```

For an in-process cache in memory, set only the memory capacity.
This works on Windows, macOS, and Linux. No cache file or disk worker is necessary.

```rust,no_run
let store = T4Caching::builder(s3)
    .with_memory_capacity(256 << 20)
    .build()?;
```

On Unix, add a disk tier to keep evicted blocks. A persistence log and
multiprocess sharing both require a disk file.

```rust,no_run
use std::sync::Arc;
use object_store::{ObjectStore, ObjectStoreExt, path::Path};
use t4::T4Caching;

let s3: Arc<dyn ObjectStore> = /* any ObjectStore */;
let store = T4Caching::builder(s3)
    .with_memory_capacity(64 << 30)
    .with_disk_file("/mnt/nvme0/t4.cache", 3 << 40)
    .with_disk_file("/mnt/nvme1/t4.cache", 3 << 40)
    .with_log_file("log/t4.log") // optional, for persistence
    .with_max_tracked_paths(65_536) // optional, bounds path and metadata memory
    .with_placement_policy(|sizes| FixedPlacementPolicy::new(sizes, Admit::Disk))
    .with_read_policy(RaceStragglers::at(0.99).planning_as(FetchRuns::default()))
    .with_sleep(|after| Box::pin(tokio::time::sleep(after)))
    .build()?;

let footer = store
    .get_range(&Path::from("data/part-0.parquet"), 0..8192)
    .await?;

// Optional: drain pending disk writes and seal the log before drop.
store.shutdown().await?;
```

### Read from a custom source

The default `object-store` feature supplies `T4Caching`. Without an ETag,
the adapter reads the object directly because the bytes can change.

With `default-features = false`, T4 needs no `object_store` dependency.
The optional `io-uring` feature works independently. A `RemoteStorage`
source supplies one operation, `get(path, version, range)`, which returns
a stream of bytes. The source must return an error if the version differs.

```rust,no_run
let cache = t4::RemoteCache::builder(source)
    .with_memory_capacity(64 << 30)
    .with_disk_file("/mnt/nvme0/t4.cache", 3 << 40)
    .build()?;
let file = cache.open("data/part-0.vortex", Some("v1".into()), size);
let bytes = file.read(0..8192, None).await?;
```

The caller supplies the size, so `open` sends no HEAD request.
With `None`, the caller guarantees that the path always identifies the same
bytes across processes and restarts. T4 caches those bytes separately from
every explicit version, including `Some("")`.

### Write-through

Write-through is best effort. It caches the bytes of a committed write, in
memory or on disk, so that the first read need not fetch them again.

On `T4Caching`, `.with_write_through()` admits the payloads of committed `put`,
`put_opts`, `put_multipart`, and `put_multipart_opts` calls that return an
ETag. A shared cap bounds the staged bytes: 64 MiB by default, or the value
passed to `.with_write_through_limit(bytes)`. An error in the cache or in
staging never fails a committed remote write. While the blocks stay resident,
the first read after an admitted write sends at most one `HEAD` and no body
`GET`.

```rust,no_run
let store = T4Caching::builder(s3)
    .with_memory_capacity(64 << 30)
    .with_write_through()
    .build()?;

store.put(&Path::from("data/part-1.parquet"), payload.into()).await?;
```

On `RemoteCache`, call `admit_committed` after the remote write succeeds. It
sends no `HEAD` or `GET` request, and it returns a `RemoteFile` that is ready
to read. `try_read_memory` then reads the blocks resident in memory
synchronously, with no async I/O.

```rust,no_run
let file = cache
    .admit_committed("data/part-1.vortex", Some("v1".into()), [payload])
    .await;
if let Some(footer) = file.try_read_memory(0..8192) {
    // served from memory
}
```

### Deterministic simulation

The `simulation` feature lets an external test harness drive `t4`
deterministically. Build a `t4::sim::Simulation` from a seed and pass it to
`.with_simulation(&sim)`. A simulated cache starts no background OS thread. It
runs on a deterministic virtual clock and timer queue (`sim.advance_time`,
`sim.next_timer_deadline`). Its disk is in memory, with deterministic file
identities and boot IDs, and the harness can inject faults into it.

```toml
t4 = { version = "0.4", features = ["simulation"] }
```

```rust,no_run
use std::io;
use t4::RemoteCache;
use t4::sim::{IoCompletionOrder, Simulation};

let sim = Simulation::manual(42);
sim.set_completion_order(IoCompletionOrder::SeededRandom);

let cache = RemoteCache::builder(source)
    .with_memory_capacity(16 << 20)
    .with_disk_file("/sim/t4.cache", 64 << 20)
    .with_log_file("/sim/t4.log")
    .with_simulation(&sim)
    .build()?;

// Run the queued disk I/O and writer batches, then advance virtual time to the next timer.
while sim.step() {}
if let Some(deadline) = sim.next_timer_deadline() {
    sim.advance_time(deadline - sim.now());
}

// Inject disk and log faults, or crash the process. A crash keeps landed bytes and the boot ID.
sim.fail_next_chunk_read(io::ErrorKind::Interrupted);
sim.tear_next_log_append(8);
sim.crash_process();
```

`Simulation::manual(seed)` keeps disk I/O and writer batches queued until the
harness calls `sim.step()`. With `Simulation::new(seed)`, the simulation
advances them as the caller awaits, so no `sim.step()` call is necessary.

## Policies

`t4` has two policies: a `PlacementPolicy` decides where blocks live, and a `ReadPolicy` decides how a read reaches the object store. 

### Placement policy: where blocks live

Tiers are exclusive: a 1 MiB block is in memory or on disk, never both.


```rust
pub trait PlacementPolicy: Send + Sync {
    /// Records a hit; it's on the hit path, so keep it cheap.
    fn on_memory_hit(&self, chunk: ChunkId, read: &BlockRead<'_>);

    /// Stay on disk, or promote to memory.
    fn on_disk_hit(&self, chunk: ChunkId, read: &BlockRead<'_>) -> DiskHit;

    /// Admit a fetched block to memory or disk, or discard it.
    fn on_remote_read(&self, read: &BlockRead<'_>) -> Admit;

    fn on_admit(&self, tier: Tier, chunk: ChunkId, block: BlockKey);

    /// Each victim is moved to disk or dropped.
    fn pick_memory_victims(&self, count: usize) -> Vec<MemoryVictim>;

    fn pick_disk_victims(&self, count: usize) -> Vec<ChunkId>;
}
```

### Read policy: how a read reaches the object store

A read policy plans the GETs for the blocks the cache doesn't hold. A plan may split, widen
or merge runs of blocks, and race a GET: send it several times at once and take the first
answer, or send one more copy only if it is still running after a delay.

```rust
pub trait ReadPolicy: Send + Sync {
    /// The GETs for the read's blocks the cache doesn't hold.
    fn plan(&self, read: &LocatedRead<'_>) -> ReadPlan;

    /// Each disk and remote I/O as it starts and ends, to learn from.
    fn on_io(&self, event: &IoEvent<'_>);
}
```

A caller may say what a read is for, a `ReadIntent` (`Latency`, `Throughput` or `Warm`),
in `GetOptions::extensions`; a policy sees it in `LocatedRead::intent` and
`BlockRead::intent`.

## Tests

Run `cargo test --locked` and `cargo test --locked --features shuttle`.
The latter runs every concurrent scenario on checked-in schedules; see
[the seed and OS-coverage inventory](doc/12-seeded-concurrency-tests.md) for replay
instructions and the real-OS exceptions.

## Limitations

1. T4 caches data at 1MB granularity. It can have high amplification if files are small (< 1MB), but there's a bigger problem if your files are like that. 

2. it works on macOS, but not as tuned as on Linux.

## License

Licensed under the [Apache License, Version 2.0](LICENSE).
