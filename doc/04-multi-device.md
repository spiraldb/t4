# 04 — Several devices

Status: built and measured. Chunks stripe across cache files by chunk number,
driven by one `IoWorker` thread (`t4-io-worker`) over a single Linux `io_uring`
ring. On three local SSDs in Oct 2026, `t4` reached 98% of aggregate drive
bandwidth. On twelve SSDs with direct-to-output reads, it reached 98% on Google
Cloud Platform (GCP) Z3 and 94% on AWS `i7i.48xlarge` ("Measurements").

A single local SSD caps read throughput. A GCP Z3 3 TB Titanium SSD reads at
3,000 MiB/s. On 22 Oct 2026, `t4` read at 3,076 MiB/s on ClickBench, which is
one drive's ceiling. Higher local throughput requires multiple drives. `t4`
stripes across drives itself instead of requiring Linux `md` RAID (Redundant
Array of Independent Disks).

```text
 index:  block -> Disk(chunk)                    unchanged
 disk tier: chunks 0 .. n * k, one chunk table   unchanged
      |
      v  chunk c -> file c mod n, offset 4 KiB + (c / n) MiB
 file 0     file 1     ...     file n-1          one cache file per drive
      \        |                  /
       one IoWorker thread, one io_uring ring
```

## Decisions

1. **The caller supplies one cache file and capacity per drive.** Each call to
   `CacheBuilder::with_disk_file(path, capacity)` registers a Unix cache file
   and hides stripe geometry. Without `with_disk_file`, `t4` runs in
   memory-only mode (`03-cache.md`, decision 10). When `memory_capacity` is `0`
   or omitted with one or more disk files, `t4` runs a disk-only cache without
   a memory pool.

   ```rust
   let store = T4Caching::builder(gcs)
       .with_memory_capacity(64 << 30)
       .with_disk_file("/mnt/nvme0/t4.cache", 3 << 40)
       .with_disk_file("/mnt/nvme1/t4.cache", 3 << 40)
       .with_disk_file("/mnt/nvme2/t4.cache", 3 << 40)
       .build()?;
   ```

2. **One chunk space stripes across all cache files by chunk number.** Chunk
   `c` resides in file `c mod n` at byte offset
   `CacheFileOwner::PAGE + (c / n) MiB`. `DiskChunks` stays a single logical
   array of `1 MiB` chunks (`03-cache.md`, decision 2), so `BlockTable`,
   `PlacementPolicy`, eviction, and `ObjectCache::check_at_rest` do not depend
   on drive count.

   Each cache file has two contiguous regions:
   - A leading `4 KiB` owner page (`CacheFileOwner::PAGE`) holds the file owner
     stamp.
   - A chunk region of `chunks_per_file * 1 MiB` bytes stores cached blocks.

   The minimum file length is `CacheFileOwner::PAGE + chunks_per_file * 1 MiB`.
   After `flock`, `CacheFiles::open` checks that each path still names the
   locked inode. A path change during open causes `build` to fail.
   A short file or a different owner stamp causes a cold start.

   An external process can truncate the file after the owner page and then
   extend it to its original length. The sparse file can pass
   both checks even if holes replace cached blocks.
   Replay does not check block contents (`13-persistence.md`, decision 13).
   The cache requires exclusive access to its files while open.

   Because a chunk is one `1 MiB` block, a block never spans two drives.
   Adjacent chunk IDs map to different drives, and `FreeChunks` allocates
   adjacent clear bits from the current 64-chunk word. A multi-block fill
   therefore spreads across drives, and subsequent multi-block reads issue I/O
   to all drives in parallel.

3. **Uniform file sizing and device-scaled queue depth.** Each file must hold
   the same number of whole 1 MiB blocks. The configured capacity excludes the
   owner page. The builder rejects unequal block counts before it opens any
   file. Total capacity is `n * chunks_per_file` chunks.

   `DriveHeadroom` deduplicates opened cache files by storage device ID
   (`st_dev` on Unix, simulated device IDs under `Simulation`), excluding the
   persistence log file. It requires 64 MiB plus two blocks (66 MiB) free on
   the target device before each new allocation (`13-persistence.md`,
   decision 13). Multiple cache files on one physical `st_dev` drive share one
   device count and one headroom budget inside a cache instance. Separate
   unshared `t4` instances on the same filesystem evaluate the 66 MiB
   free-space headroom check independently (`CR-D-13`). A low estimate or a
   failed probe restricts only that device to writes that fit existing in-place
   extents. Other devices can still allocate space.

   The automatic default disk queue depth uses the same deduplicated device
   count: `(devices * 32).clamp(64, 256)`. Multiple cache files on one physical
   `st_dev` drive therefore count as one device and do not inflate queue depth.
   `CacheBuilder::with_disk_queue_depth(u32)` overrides this automatic default
   (`0` returns `Error::InvalidArgument`).

4. **One `IoWorker` drives all cache files.** A single thread (`t4-io-worker`,
   `src/io/io_worker.rs`) owns the I/O driver. `IoWorker::new` rejects empty
   file lists and inspects every supplied file to reject mixed OS and simulated
   descriptors (`Error::InvalidArgument`). In simulation mode,
   `SimCore::start_io_worker` also checks that every file belongs to one host
   and live process epoch.

   On Linux with the `io-uring` feature, `LinuxIoDriver` selects `UringDriver`
   if ring setup succeeds. If setup returns `EPERM` or `ENOSYS`, it selects
   `GenericIoDriver` and its blocking thread pool. `IoWorker::new` returns any
   other setup error to the caller. Every I/O request names its target file and
   offset via `FilePosition`. On Linux (`src/io/io_uring.rs`), `UringDriver`
   configures the ring for a single dedicated issuer:
   - **Ring flags and clamped queue depth:** `UringDriver` tries
     `SINGLE_ISSUER | DEFER_TASKRUN | TASKRUN_FLAG | NO_SQARRAY | SUBMIT_ALL`
     first. On `EINVAL`, it falls back to
     `SINGLE_ISSUER | DEFER_TASKRUN | TASKRUN_FLAG | SUBMIT_ALL`, then
     `COOP_TASKRUN | TASKRUN_FLAG | SUBMIT_ALL`, and finally `IoUring::new`.
     Because `t4-io-worker` builds, submits to, reaps from, and drops the ring
     on one thread, `SINGLE_ISSUER | DEFER_TASKRUN` fits without a dedicated
     polling core. In Linux NVMe benchmarks on an AWS `i7i.16xlarge` (PR #128,
     Dec 2026), those flags eliminated over 99.9% of cross-CPU `task_work`
     reschedule IPIs (inter-processor interrupts). `UringDriver` reserves 1
     SQE/CQE for the `eventfd` wake poll up to `MAX_IORING_ENTRIES = 32_768`.
     It clamps user depth to `min(requested, sq_capacity - 1)` (at most
     `32_767`) and reports it via `IoWorker::queue_depth()` to prevent
     ring-overcommit deadlocks.
   - **Independent write batches:** `UringDriver` submits batched writes as
     independent SQEs (submission queue entries) without `IOSQE_IO_LINK`. Up to
     16 `1 MiB` writes therefore stripe across drives at once. In the same Linux NVMe
     benchmarks (PR #128, Dec 2026), dropping `IOSQE_IO_LINK` raised 4-NVMe
     spillover throughput by 2.8× (`5.21` to `14.59 GB/s`).
   - **Submission, completion, and fatal-error latching.** At `QD = 1`,
     `UringDriver` can submit a fresh batch and wait for one completion in one
     `submit_and_wait(1)` call. This applies when direct I/O fills the queue or
     the worker arms the `eventfd` poll and finds no new requests. A separate
     completion wait uses `min_complete = 1` with `IORING_ENTER_GETEVENTS`. It
     can submit the wake poll but never submits leftover user operations after
     a failed submission.

     On any fatal submit or enter error, `UringDriver` latches `failed = true`
     and rejects later calls with `Error::worker_disconnected()`. It never
     pushes abandoned unsubmitted SQEs to the kernel. `GenericIoDriver`
     likewise returns `Error::worker_disconnected()` if its thread-pool
     completion channel closes while `inflight > 0`. In simulation mode,
     when an `IoWorker` drops during a live process epoch, it drains pending
     ops in configured order. Host crashes or reboots abort pending ops with
     `BrokenPipe`.
   - **Disk-read chunk holds, eviction pinning, and `IoReport` cleanup:**
     - `CacheFiles::lend_for_read` pairs the destination `AlignedBuf` with an
       `OwnedChunkHold<DiskChunks>` (`DiskChunkReader::hold_for_read(&self.chunks)`)
       inside `AlignedBuf::lent`. Both `read_into` (direct-to-output reads) and
       `read_chunk_start` (promotions) keep the disk chunk pinned across
       canceled read futures until the kernel CQE completes.
       `read_chunk_start` drops the hold before it hands the filled buffer to
       `Tiers::promote`.
     - When a multi-block `locate_run` fails on a later block after earlier
       blocks submit `page_reads`, `TierWork::locate` clears queued fetches,
       advances the cursor, and records `locate_error`. `TierWork::finish` then
       awaits `page_reads_done` so failed or short disk chunks evict and every
       `IoReport` finishes cleanly. For sparse multi-range reads (`ReadSpans`),
       unpromoted disk hits (`DiskHit::Stay` or no memory room) run through
       `TierWork::queue_page_read`. That path submits exact 4 KiB page-aligned
       reads per span window without gap DMA. A successful promotion into
       memory (`Tiers::promote`) reads the entire block, up to 1 MiB.
     - Before it calls `DriveHeadroom` (`headroom.can_write(...)`),
       `Tiers::evict_for_write` deduplicates `pick_disk_victims` and pins each
       candidate upfront via `pin_chunk_for_eviction`. This keeps in-place
       extent metadata and chunk ownership stable during headroom checks.
     - `IoReport::drop` catches foreign `ReadPolicy::on_io` panics to isolate
       unwinds. `queue_page_read` allocates the output buffer before
       `IoReport::start` and emits `IoPhase::Failed` on synchronous submission
       failures.
     - When a pending `FileReadTask` drops before completion, `cancel_pending`
       marks it `Cancelled` (already-ready results stay intact).
       `BackendLoop::submit_requests` skips canceled `WorkerRequest::Read`
       operations before driver submission and releases lent buffers and chunk
       holds immediately. Caller cancellation never cancels queued writes,
       which run unless fatal teardown fails queued requests.
   - **Idle waits and `WakerRelay`.** A dedicated `t4-io-waker` thread
     (`WakerRelay`) offloads external caller read-completion wakes off
     `t4-io-worker`, while inline-safe internal wakers run directly. When no
     request is pending or in flight, `BackendLoop` waits for the next request
     through `parked_messages`. `WakerRelay` uses the same helper for its first
     message in each batch.

     Each thread reuses its own Crossbeam `Select` and checks the channel once
     before it registers a waiter. This avoids the spin and yield loop in
     `Receiver::recv`. Shuttle uses channel iterators instead.
   - **Safe DMA drain and `flock` teardown:** On worker shutdown or unwind,
     `BackendLoop::drop` drains all kernel-submitted operations before it drops
     any `AlignedBuf` or `ReadOutput` pages. If a fatal drain error leaves
     kernel-submitted operations unreaped, `BackendLoop::fail_remaining_with`
     leaks (`std::mem::forget`) those unreaped buffers until process exit. For
     unreaped writes, it also leaks the `UnlockOnDrop` `flock` guard so the
     kernel never DMAs into freed memory or writes after `flock` release.
     After a clean drain and `t4-io-worker` join, the last `IoWorker` drop
     unlocks open-file-description `flock`s. A subsequent build on the same
     cache files can then acquire the lock right away.

## Measurements

The measurements below record the Oct–Nov 2026 multi-device bring-up on GCP Z3
and AWS `i7i`. For current bare-metal regression baselines (including Dec 2026
zero-copy single-block memory hits and `DEFER_TASKRUN` `io_uring` results), see
`bench/baselines/README.md`. Replay tables below report binary `MiB/s` and
`GiB/s`, while `cold_reads` and `fio` report decimal `GB/s`.

When building benchmark binaries with `cargo`, `replay_reads`, `run_queries`,
and `cold_reads` competitor comparisons (`foyer`, `foyer-tuned`, `kismet`)
require `--features query-bench` in `bench/Cargo.toml`.

### Three drives on GCP Z3

This test replayed ClickBench's single Parquet file from traced reads with no
query compute (`replay_reads`) on 22 Oct 2026. Every block sat on disk on a
`z3-highmem-22-highlssd` (three 3 TB SSDs, 3,000 MiB/s read each). The warm
pass read 45.7 GiB from the SSDs:

| Cache files | Warm pass | SSD throughput | Calls 64 KiB – 1 MiB, p50 / p99 / max | Calls ≥ 4 MiB, p50 / p99 / max |
|---|---|---|---|---|
| 1 | 15.21 s | 3,076 MiB/s | 4.45 / 42.4 / 78.5 ms | 41.6 / 316 / 431 ms |
| 3 | 5.28 s | 8,862 MiB/s | 0.81 / 6.4 / 13.7 ms | 12.6 / 153 / 274 ms |

Three drives deliver 2.9× the throughput of one drive (98% of their aggregate
cap) with a single `IoWorker` thread. Latency drops sharply because queue wait
dominates single-drive time. A range within one block still runs one I/O on one
drive, while multi-block reads stripe across drives.

Comparison against memory on the same machine and replay (all blocks in
memory):

| Block location | Warm pass | Throughput | Calls 64 KiB – 1 MiB, p50 / p99 | Calls ≥ 4 MiB, p50 / p99 |
|---|---|---|---|---|
| Linux page cache (local file copy) | 2.63 s | 17.1 GiB/s | 0.18 / 0.61 ms | 4.9 / 77 ms |
| `t4` memory tier (pre-zero-copy) | 2.59 s | 17.4 GiB/s | 0.09 / 0.52 ms | 3.5 / 101 ms |
| `t4` disk tier, three drives | 5.28 s | 8.5 GiB/s | 0.81 / 6.4 ms | 12.6 / 153 ms |

Three drives reach half the throughput of memory here. At roughly 3,000 MiB/s
per drive, six drives would match memory bandwidth. Small-read latency remains
bounded by NVMe access time regardless of drive count.

### Twelve drives on GCP Z3

The same replay ran on a `z3-highmem-88-highlssd` with twelve SSDs and 88 vCPUs
(`bench/clickbench/stripe_sweep.sh`). Blocks striped over the first `n` drives
with every block on disk, filled from a local file copy in the page cache. Warm
pass before direct-to-output reads:

| Read path | Drives | 14 streams | 56 streams |
|---|---|---|---|
| Linux page cache | — | 22.7 GiB/s | 41.1 GiB/s |
| `t4` | 1 | 3.0 GiB/s | |
| `t4` | 2 | 5.9 GiB/s | |
| `t4` | 3 | 8.7 GiB/s | |
| `t4` | 4 | 11.3 GiB/s | |
| `t4` | 6 | 12.6–13.1 GiB/s | |
| `t4` | 8 | 14.0–14.1 GiB/s | |
| `t4` | 12 | 12.5–13.3 GiB/s | 17.8 GiB/s |

Ranges cover queue depths 64 and 256, which did not change the result. `t4`
saturated up to four drives, then plateaued near 14 GiB/s (62% of the page
cache) despite 36 GiB/s of aggregate drive bandwidth. Profiling showed
`IoWorker` at roughly 3% of samples. Tokio workers spent a third of their time
zeroing buffers (`memset`), a fifth faulting fresh buffers, and over a quarter
copying read pages into output buffers (`memmove`). Removing those intermediate
copies required reading directly into the caller's output buffer.

### Reading straight into the output

`t4` reads disk hits directly into the caller's page-aligned `ReadOutput`
(`src/cache/read_output/mod.rs`). This eliminates the intermediate buffer
and its copy. Two factors govern performance on that path.

- **Where fresh pages fault in.** Direct I/O pins target pages on the
  `t4-io-worker` thread. With untouched pages, the single worker faults and
  zeroes every page alone, which saturates one core and caps throughput at
  8.5 GiB/s. Calling-task page pre-faults via `MADV_POPULATE_WRITE`
  (`OutputMemory::prepare_for_disk_read`, from
  `ReadOutput::lend_to_disk_read`) raise throughput to 10.4 GiB/s.
  `ReadOutput::lend_to_disk_read` calls `prepare_for_disk_read` only when
  `lent.len() > 64 * 1024` and skips the syscall for reads up to 64 KiB. It
  runs only on Linux `io-uring` builds outside Shuttle simulation, and acts
  as a no-op elsewhere.
- **The allocator.** glibc frequently returns unmapped pages that must fault
  again. `mimalloc` keeps freed pages mapped and reuses them. The benchmark
  binaries use `mimalloc` as `#[global_allocator]` by default
  (`bench/Cargo.toml`, feature `mimalloc`), while `--no-default-features` uses
  glibc. Reusing mapped pages speeds up both `t4` and the page-cache baseline.

Twelve drives, warm pass, 14 streams. Minor page faults come from
`/proc/self/stat`:

| Read path | glibc | Page faults | mimalloc | Page faults |
|---|---|---|---|---|
| Linux page cache | 24.2 GiB/s | 1,142,973 | 30.1 GiB/s | 47,177 |
| `t4` | 11.1 GiB/s | 4,078,340 | 34.6 GiB/s | 49,088 |

With `mimalloc`, `t4` incurs 83× fewer page faults and surpasses the page cache
at 34.6 GiB/s (98% of the twelve drives' cap). At 56 streams, the page cache
passes `t4` again ("At 56 streams").

#### Populating only disk-read pages

Initially, `t4` invoked `MADV_POPULATE_WRITE` on every `ReadOutput` allocation,
adding one syscall per read even on memory hits. Moving `MADV_POPULATE_WRITE`
into `ReadOutput::lend_to_disk_read` removed that syscall from memory hits. The
table below records the 17 Nov 2026 baseline on an `i7i.24xlarge` (Xeon 8559C,
Linux 7.0, glibc 2.42, `bench/benches/shared_reads.rs`, median of 100 reads).
It predates `CallerPins` zero-copy single-block memory hits:

| Hot read from memory (17 Nov 2026, pre-zero-copy) | Populated at allocation | Populated on disk loan |
|---|---|---|
| 4 KiB, unshared | 1.013 µs | 0.749 µs |
| 1 MiB, unshared | 38.9 µs | 28.1 µs |
| 4 KiB, shared-cache owner | 1.042 µs | 0.755 µs |
| 1 MiB, shared-cache owner | 39.1 µs | 29.3 µs |
| 4 KiB, shared-cache client | 7.94 µs | 8.09 µs |
| 1 MiB, shared-cache client (into span) | 48.2 µs | 37.5 µs |
| Syscalls per read, unshared | 1 | 0 |
| Page faults per read, unshared | 0 | 0 |

Zero-copy `CallerPins` single-block memory hits later removed output allocation
and copying for in-process and shared-owner hits. In paired same-host
benchmarks on `c8gd.metal-24xl`, 1 MiB hot shared-owner reads dropped from
29.43 µs to 291.7 ns. Unshared 1 MiB reads dropped from 27.37 µs to 285.4 ns
(`03-cache.md`, `bench/baselines/README.md`).

Disk read performance stayed the same in `cold_reads --cache t4` (decimal
`GB/s`). That run read 128 GiB of 1 MiB blocks with 128 concurrent reads on six
RAID0 SSDs across passes 1–4 of 5:

| Allocator | Populated | GB/s | Slowest read | CPU-s per GB |
|---|---|---|---|---|
| mimalloc | At allocation | 25.84 – 27.24 | 9.8 – 10.2 ms | 0.047 – 0.050 |
| mimalloc | On disk loan | 25.86 – 26.95 | 9.9 – 10.3 ms | 0.042 – 0.045 |
| glibc | At allocation | 25.34 – 25.51 | 8.4 – 16.2 ms | 0.104 – 0.125 |
| glibc | On disk loan | 26.01 – 26.14 | 8.0 – 11.5 ms | 0.102 – 0.108 |

At 56 streams on twelve Z3 drives, a flamegraph of `t4-io-worker` split its
time as follows:

| Activity | Share of samples | Breakdown |
|---|---:|---|
| `io_uring_enter` | ~50% | NVMe queueing 16%, page pinning (`gup`) 15%, block layer 11%, `iomap` direct I/O 5%, dirtying pages 2% |
| Idle spinning | ~33% | Waiting for completions while kernel I/O is active |
| Other kernel work | 8% | Kernel overhead outside `io_uring_enter` |
| Request channel and completions | 5% | Request channel 4%, task completions 1% |

### At 56 streams

Running `--copies 4` executes four concurrent copies of each query's tasks (56
streams, 180 GiB per warm pass) on twelve Z3 drives with `mimalloc`. Drive
bandwidth and utilization come from `/sys/block/*/stat`:

| Read path | 14 streams | 56 streams | Drives at 56 streams |
|---|---|---|---|
| Linux page cache | 25.2 GiB/s | 43.4 GiB/s | — |
| `t4`, queue depth 64 | 31.4 GiB/s | 32.0 GiB/s | 32,836 MiB/s, eleven 86–92% busy |
| `t4`, queue depth 256 | | 33.0 GiB/s | 33,925 MiB/s, eleven 92–95% busy |

At 56 streams, the twelve drives become the bottleneck at 94% of their
36,000 MiB/s aggregate cap (eleven drives at 2,860–2,940 MiB/s each). The page
cache serves from memory and scales with copying threads, overtaking twelve
drives at 56 streams. At 14 streams, `object_store::LocalFileSystem` copies
serially on 14 Tokio blocking threads, zeroing then calling `pread`. `t4` lets
the drives DMA directly into `ReadOutput` in parallel across drives. The
14-stream numbers in this run were lower than the earlier 30.1 and 34.6 GiB/s
runs due to instance variance on a freshly booted VM.

In that Oct 2026 run, drive 0 read less at 56 streams (~2,000 MiB/s, 70% busy),
extending the pass by ~3%. At the time of that run, concurrent cold reads did
not deduplicate remote fetches. The four copies raced to fill each block, and
drive 0 (which also hosted the local origin file) lost more races. Concurrent
remote fetches now deduplicate through `InFlight` (`06-read-modes.md`,
decision 2).

### Twelve faster drives on AWS

This run used an AWS `i7i.48xlarge` Spot instance in us-east-1
(`bench/devbox/aws-create.sh`) on 23 Oct 2026. The host had 192 vCPUs, 1.5 TiB
memory, and twelve 3.75 TB NVMe instance-store SSDs. Baseline `fio` (1 MiB
direct reads, queue depth 32 across all drives) reached 4.48 GB/s per drive.
Total sequential or random throughput was 53.8 GB/s (50.1 GiB/s). Replay warm
pass:

| Read path | 14 streams | 56 streams | 112 streams |
|---|---|---|---|
| Linux page cache | 30.8 GiB/s | 67.8 GiB/s | 78.2 GiB/s |
| `t4`, queue depth 256 | 40.1 GiB/s | 47.8 GiB/s | 47.5 GiB/s |
| Drives under `t4` | 39,004 MiB/s | 48,475 MiB/s | 48,417 MiB/s |

At 14 streams, `t4` beats the page cache by 30%. At 56 and 112 streams, `t4`
plateaus at 94% of the drives' `fio` ceiling while the page cache scales to
78 GiB/s across 192 vCPUs.

At 48 GiB/s, the single `t4-io-worker` thread saturates with ~1% spare spin
time. Inside `io_uring_enter`, it spends 93% of samples: 31% page pinning
(`gup`), 27% block layer, 21% NVMe driver, 10% `iomap` direct I/O, and 3%
dirtying pages. This 48 GiB/s single-worker ceiling is the threshold where
multiple I/O workers become worthwhile ("Later").

Raising queue depth to 512 reduced throughput to 45.3 GiB/s. Transparent huge
pages (`MIMALLOC_ALLOW_LARGE_OS_PAGES=1`) did not raise the limit (48.4 GiB/s
at 56 streams, 46.2 GiB/s at 112). The NVMe hardware caps commands at 128 KiB
without scatter-gather lists, so the kernel splits each `1 MiB` read into
eight 32-page commands regardless of page size.

End-to-end ClickBench (192 DataFusion partitions) ran its warm pass in 11.99 s
from the page cache and 12.19 s from `t4`'s disk tier.

### End-to-end ClickBench on GCP Z3

DataFusion ran ClickBench's 43 queries (`run_queries`, 88 partitions) over the
single Parquet file from a local origin copy. Each run dropped the page cache
first:

| Warm pass source | Warm pass | Cold pass |
|---|---|---|
| Linux page cache | 15.27 s | 17.48 s |
| `t4` memory tier | 15.31 s | 17.92 s |
| `t4` disk tier, one SSD | 21.95 s | 24.17 s |
| `t4` disk tier, twelve SSDs | 14.93 s | 18.10 s |

On twelve SSDs, query runtime matches memory. On one SSD, runtime increases by
44% due to wide column scans. Query 23 reads 13.8 GiB in 5.03 s on one drive
(2.7 GiB/s, drive-bound) versus 2.40 s on twelve drives (5.7 GiB/s,
decode-bound). Across the full warm pass, DataFusion averages 3 GiB/s, so drive
striping matters mainly for wide scans.

## Rejected

- **User-composed storage topologies (trees of stripes and mirrors).** Callers
  should supply file paths and capacities rather than manage layout geometry.
- **One I/O worker per drive upfront.** A single `IoWorker` saturates up to
  ~48 GiB/s of NVMe bandwidth before needing sharding.
- **Linux `md` RAID0 beneath one cache file.** `md` RAID0 loses the whole array
  when one drive fails, prevents mirrored reads, and requires root setup before
  running `t4`.
- **Variable stripe zones for unequal drive sizes.** Later zones span fewer
  drives, concentrating load on the largest drives.
- **`io_uring` `SQPOLL` mode.** Benchmarks in Dec 2026 tested `SQPOLL`
  (`idle = 2 ms`) on an AWS `i7i.16xlarge` (4× NVMe, Linux 7.0). `SQPOLL` used
  2.06× total machine cycles on 32 GiB `cold_reads` (8.5× CPU-s per GB) and
  1.80× cycles at 4 KiB queue depth 256. It also cut low and mid queue-depth
  4 KiB IOPS (I/O operations per second) by 8–25% and slowed multi-drive
  spillover writes.
- **`io_uring` `register_files` (fixed files).** Benchmarks on the same 4-NVMe
  host showed no throughput or IOPS gain over raw file descriptors alongside
  `DEFER_TASKRUN`. Fixed files also complicate `flock` release on `IoWorker`
  drop when `IORING_UNREGISTER_FILES` fails (`EINTR` or `ENOMEM`) or ring
  teardown runs via `io_ring_exit_work`.

## Later

- **Mirrored chunks:** `t4` could store a latency-critical block on two drives
  so reads can pick the less busy drive or race both (`06-read-modes.md`).
- **Multiple I/O workers or registered buffers:** Systems exceeding ~48 GiB/s
  of NVMe read bandwidth can shard beyond one `IoWorker`. Registering read
  buffers with `io_uring` would also remove `gup` page pinning (~31% of worker
  time).
- **Heterogeneous drives:** `t4` could weight chunk placement by drive capacity
  and speed at fill time.
- **Single-drive fault isolation:** `t4` could evict chunks on a failed drive
  and keep serving from the surviving drives.

## Code map

| Path | Responsibility | Decisions |
|---|---|---|
| `src/io/io_worker.rs` | `IoWorker`, `t4-io-worker` thread lifecycle, and synchronous `flock` unlock on final drop | 4 |
| `src/io/linux_driver.rs` | `LinuxIoDriver` selects `GenericIoDriver` if ring setup returns `EPERM` or `ENOSYS`. | 4 |
| `src/io/io_uring.rs` | `UringDriver`: `SINGLE_ISSUER \| DEFER_TASKRUN` ring setup, independent write batches, `IORING_ENTER_GETEVENTS` flushing | 4 |
| `src/io/backend_loop/` | `BackendLoop` (`mod.rs` and test submodules): submission/completion loop, canceled-read skip, idle channel parking, and DMA-safe teardown drain | 4 |
| `src/io/io_task.rs` | `FileReadTask`, `TaskCompletion`, `PendingCompletion`, and read cancellation | 4 |
| `src/io/waker_relay.rs` | `WakerRelay` (`t4-io-waker` thread for external read-completion wakes, with direct wakeups for inline-safe internal wakers) | 4 |
| `src/io/` | Fallback thread-pool driver, simulated driver, `FilePosition`, and `AlignedBuf` | 4 |
| `src/cache/io_report.rs` | `IoReport`: unwind-safe I/O lifecycle reporting | 4 |
| `src/cache/storage/cache_store/tier_work.rs` | `TierWork`: page-read submission, `IoReport` failures, and mid-batch `locate_run` cleanup | 4 |
| `src/cache/storage/disk/cache_files.rs` | `CacheFiles`: uniform file sizing, startup pathname/owner verification, `(devices * 32).clamp(64, 256)` default queue depth, and `IoWorker` ownership | 2, 3 |
| `src/cache/storage/disk/disk_chunks.rs` | `DiskChunks`: chunk striping (`c mod n`, offset `CacheFileOwner::PAGE + (c / n) MiB`) | 2 |
| `src/cache/storage/disk/headroom.rs` | `DriveHeadroom`: deduplicated per-filesystem `64 MiB + 2 MiB` best-effort free-space reserve with amortized probes and atomic batch reservations | 2, 3 |
| `src/cache/storage/cache_file_owner.rs` | `CacheFileOwner`: leading 4 KiB owner page | 2 |
| `src/cache/t4_caching/` | `CacheBuilder::with_disk_file` and `CacheBuilder::with_disk_queue_depth` | 1, 3 |
