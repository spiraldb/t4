# 05 — The network

Status: measured and optimized for streaming fills (23 Oct 2026). This document
measures the CPU and bandwidth cost of the `object_store` default HTTP
transport against a kernel-TLS (`kTLS`) transport on S3 ("Measurements"). Two
changes then brought `t4` within 7% of raw S3 throughput: transparent huge
pages for `MemoryPool` and streaming block fills via `FetchedBlocks` ("`t4`'s
remote reads"). On a 300 Gbit/s instance, S3 delivered 26.8 GiB/s to one host,
with most S3 endpoints using jumbo frames ("On a 300 Gbit/s instance").

The goal of this work is to saturate the NIC (network interface card) on remote
misses.

## How a fetched byte travels

A disk hit costs the CPU zero data copies because the NVMe drive DMAs directly
into `ReadOutput` (`04-multi-device.md`). A remote network byte always costs
CPU work. The NIC DMAs packets into pre-posted kernel buffers before the kernel
assigns socket ownership. TCP then reassembles packets on the socket, and TLS
decryption reads and writes every byte at least once.

In the unstreamed `object_store::GetResult::bytes()` baseline measured on 23
Oct 2026 (`reqwest` over `hyper` and `rustls`/`ring`, plus `t4`), the CPU
touched each fetched byte seven times:

```text
NIC --DMA--> kernel buffers                        (no CPU)
 1. recv(): kernel copies ciphertext into rustls's buffer
 2. rustls decrypts in place
 3. rustls copies plaintext into its internal queue
 4. rustls copies plaintext into hyper's buffer
 5. object_store's bytes() joins hyper's pieces into one contiguous buffer
 6. t4 copies the requested slice into the caller's ReadOutput
 7. t4 copies the block into the cache (a memory chunk or a disk-landing buffer)
```

`t4` later removed step 5 by streaming `hyper`'s response pieces through
`FetchedBlocks`. Each piece copies into `ReadOutput` and the target cache chunk
while still hot in CPU cache ("`t4`'s remote reads").

For comparison, a prototype `KtlsConnector` (subsequently removed after the
study showed no net gain through `t4`) ran the TLS handshake in `rustls` and
installed the session keys in the Linux kernel. It then read each HTTP body
into one buffer sized from `Content-Length`. The kernel decrypted directly into
that buffer, collapsing steps 1 through 5 into kernel decryption and leaving
`t4`'s two copies. `KtlsConnector` plugged into `object_store`'s builder via
`with_http_connector`, preserving signing and retries.

The cloud hardware baseline (`i7i.48xlarge`, us-east-1) has a 100 Gbit/s
Elastic Network Adapter (ENA) NIC with 16 receive queues and MTU (maximum
transmission unit) 9001. It lacks header split (so no `io_uring` zero-copy
receive `zcrx`) and NIC TLS offload. S3 speaks HTTP(S) over TCP only, so kernel
bypass is unavailable. AWS also caps individual TCP flows outside a cluster
placement group at 5 Gbit/s.

## Measurements (23 Oct 2026)

Benchmarks ran a concurrent range-fetch harness (`fetch_ranges`, since removed
after the kTLS experiment was retired) on an `i7i.48xlarge` Spot instance in
us-east-1. Each run fetched 64 GiB of unique 8 MiB ranges in a fixed shuffled
order. The ranges spanned eight copies of ClickBench's `hits.parquet` in S3
(118 GB total). CPU time counts busy time across all cores from `/proc/stat`,
including kernel packet processing on an otherwise idle host.

| Transport | In flight | GiB/s | Fetch p50 / p99 / max | CPU-s per GiB |
|---|---|---|---|---|
| `object_store` default, direct | 256 | 10.31 | 175 / 407 / 861 ms | 1.02 |
| `object_store` default, direct | 512 | 10.14 | 222 / 1,581 / 4,124 ms | 1.27 |
| `object_store` default, direct | 1,024 | 7.66 | 451 / 3,686 / 7,281 ms | 1.41 |
| kTLS, direct | 256 | 9.78 | 161 / 546 / 1,159 ms | 0.84 |
| kTLS, direct | 512 | 9.24 | 209 / 2,085 / 6,903 ms | 0.94 |
| kTLS, direct | 1,024 | 6.12 | 330 / 6,172 / 10,392 ms | 1.14 |
| `object_store` default, through `t4` | 256 | 5.77 | 206 / 1,107 / 1,496 ms | 1.70 |
| kTLS, through `t4` | 256 | 5.59 | 197 / 1,120 / 1,819 ms | 1.47 |

*(Through `t4`: `--cache-policy memory`, 32 GiB memory tier, every block
admitted and fetched remotely. Rows through `t4` come from the profiled runs
below, whose direct runs landed within 5% of the table's throughput and 10% of
its CPU.)*

- **Concurrency sets throughput.** An 8 MiB `GET` takes roughly 170 ms under
  load (~47 MiB/s per connection). Sixty-four requests in flight reached 2.65
  GiB/s. At 256 requests in flight, throughput reached 10.31 GiB/s (89% of the
  100 Gbit/s NIC's 11.6 GiB/s wire ceiling). Pushing past 256 reduced
  throughput on both transports and extended tail latency to seconds.
- **Transport choice changes CPU cost, not throughput.** Direct from S3, kTLS
  used 20% less CPU (0.77 vs 0.97 CPU-s per GiB in profiled runs). It removed
  nearly all user-space time (2.6 s vs 30.2 s) while increasing kernel time
  (35.9 s vs 19.3 s) for kernel decryption.
- **Unoptimized `t4` halved throughput and added 0.7 CPU-s per GiB** at 256 in
  flight on both transports. "`t4`'s remote reads" explains why and how `t4`
  fixed it.

CPU breakdown direct from S3 at 256 in flight (`perf` across all CPUs, CPU-s
per GiB):

| Subsystem | `object_store` default | kTLS |
|---|---|---|
| TLS decryption | 0.07 (`ring`, user space) | 0.11 (kernel AES-GCM, Vector AES (VAES), record handling) |
| User-space copies | 0.15 | 0.00 |
| Kernel-to-user copy | 0.09 | 0.10 |
| TCP/IP and ENA driver | 0.27 | 0.23 |
| Page allocation and zeroing | 0.06 | 0.07 |
| Scheduling, locks, wakeups | 0.07 | 0.09 |
| Other kernel | 0.16 | 0.14 |
| Other user space (HTTP, Tokio, `object_store`) | 0.10 | 0.02 |
| **Total** | **0.97** | **0.77** |

User-space copies accounted for only ~0.2 CPU-s per GiB. Two-thirds of the
remaining cost sits inside the kernel receive path under both transports. On
this kernel, kTLS still decrypted into an internal buffer before copying to
user space. Ubuntu's default `init_on_alloc` (`mem auto-init: heap alloc:on`)
also zeroes every newly allocated page, including NIC receive buffers.

## `t4`'s remote reads

The initial `t4` rows above combined three separate costs: remote fetches,
eviction, and first-touch page faults in `MemoryPool`. Once the 32 GiB memory
tier filled, victims spilled into a 1 GiB disk tier. Measured separately at 256
in flight (`object_store` default / kTLS):

| Through `t4` | GiB/s | Page faults | CPU-s per GiB |
|---|---|---|---|
| No eviction (96 GiB memory tier, fresh chunks) | 6.99 / 7.47 | 17.1 M / 16.9 M | 1.99 / 1.77 |
| Spilling (8 GiB memory over twelve 16 GiB SSDs, warm) | 9.05 / 9.59 | 2.4 M / 2.2 M | 1.69 / 1.28 |

**First-touch page faults dominated cold fills.** Seventeen million minor
faults correspond to 64 GiB of `4 KiB` pages faulted and zeroed as the memory
tier filled for the first time. `MemoryPool` now aligns its chunk range to a
`2 MiB` boundary and advises `MADV_HUGEPAGE` on Linux
(`src/cache/storage/memory/mod.rs`), faulting two `1 MiB` chunks per huge page.
When the kernel declines huge pages, chunks fall back to `4 KiB` pages.

**Streaming eliminated the intermediate buffer copy.** A quarter of `t4`'s busy
time was `memmove`. `GetResult::bytes()` joined `hyper`'s chunks into an 8 MiB
buffer. `t4` then read those 8 MiB back from memory twice to fill the output
and cache chunk.

`FetchedBlocks` (`src/cache/storage/cache_store/fill.rs`) now streams response
pieces as they arrive. While each piece stays hot in CPU cache, `t4` copies the
requested slice into lent `ReadOutput` pages. It also copies block bytes into a
lent cache chunk allocated on the block's first byte. `t4` settles complete
interior blocks (`block_end < self.range.end`) when their final byte lands. It
holds the final block (`block_end == self.range.end`) until
`FetchedBlocks::finish()` confirms EOF (`remaining_bytes() == 0`), so
incomplete blocks stay uncached (`13-persistence.md`, decision 9).

`FetchedBlocks::settle` defers `ProvisionalRead::commit()` until an admitted
block (`Memory`, `Disk`, or `Passing`) settles, so bypassed fetches commit no
empty `PathTable` entry. If an oversized trailing chunk arrives after earlier
blocks settle, `FetchedBlocks::abort_oversized` retires that settled prefix and
revokes any shared uncommitted provisional version. For sparse multi-range
reads (`ReadSpans`), cold remote blocks coalesce into shared GETs. On landed
cold blocks larger than 64 KiB, sub-slices up to 64 KiB copy into tight
page-aligned buffers when `zero_copy_min_bytes <= 64 KiB`. Two cache-hot copies
replace three cold memory copies.

**Direct range reads and `ReadIntent::Bypass` flow through `Network`.**

`T4Caching::get_range` and `T4Caching::get_ranges` without a cacheable strong
ETag (and `Ok(None)` fallbacks) route through `Network::fetch_direct`. They do
not bypass `Network` via `forward_bytes`. That path obeys
`CacheBuilder::with_network_bytes_in_flight(u64)` (default 200 MB), reports
`Io::Get` events, increments `CacheStats::{remote_gets, remote_bytes_read}`,
and returns 4 KiB page-offset-aligned buffers. For `ReadIntent::Bypass`, the
32 MiB GET maximum (with no footer or late straggler racing) applies only to
planned GETs. A cold bypass instead fetches the requested range directly
through `Network::fetch_direct`, even when that range exceeds 32 MiB. Untagged
`get_opts` forwards directly to the inner store without `GetQueue` or its
telemetry, along with `get_opts` `Ok(None)` and `Precondition` retries.
`get_range` forwards directly only on invalid ranges or `Precondition` retries.

| Through `t4` | Before | With huge pages | With huge pages + streaming |
|---|---|---|---|
| `object_store` default, no eviction | 6.99 GiB/s, 1.99 CPU-s/GiB | 8.33, 1.76 | 9.57, 1.29 |
| `object_store` default, spilling | 9.05, 1.69 | 9.77, 1.63 | 9.91, 1.14 |
| kTLS, no eviction | 7.47, 1.77 | 9.87, 1.44 | 9.55, 1.54 |
| kTLS, spilling | 9.59, 1.28 | 9.40, 1.16 | 9.62, 1.25 |

The `object_store` default transport gained most because `hyper` delivers 16 to
400 KiB pieces that stay cache-resident during copying. `KtlsConnector` still
buffers the full 8 MiB body before yielding it to `t4`, so its copies read from
memory. It showed no gain beyond 8% run-to-run noise, leaving kTLS slightly
costlier through `t4` than the `object_store` default transport.

## On a 300 Gbit/s instance

These measurements ran on 23 Oct 2026 on an `m8in.48xlarge` Spot instance in
us-east-1a using the `object_store` default transport. The host had a Xeon
6975P-C, 192 vCPUs, a 300 Gbit/s ENA NIC with 32 queues, MTU 9001, no header
split, and Linux 7.0. The `t4` runs used a fresh 96 GiB memory-only tier with
no local SSDs.

| Path | In flight | GiB/s | Fetch p50 / p99 / max | CPU-s per GiB |
|---|---|---|---|---|
| Direct from S3 | 256 | 9.70 | 183 / 432 / 1,382 ms | 1.01 |
| Direct from S3 | 768 | 26.76 | 178 / 427 / 936 ms | 0.94 |
| Through `t4` | 256 | 12.11 | 135 / 343 / 813 ms | 1.39 |
| Through `t4` | 768 | 25.79 | 161 / 507 / 1,493 ms | 1.37 |

- **S3 scales to a 300 Gbit/s NIC.** At 768 requests in flight, S3 delivered
  26.76 GiB/s with an 8 MiB `GET` still taking ~180 ms each. ENA reported
  0.48 M `bw_in_allowance_exceeded` packets, showing that the instance inbound
  allowance capped throughput rather than S3. That allowance likely capped
  `i7i` past 256 in flight as well.
- **Most S3 endpoints support jumbo frames.** Across 32 resolved S3 IPs, 26
  addresses in `16.15.0.0/16` sent 8,228-byte TCP segments. The other 6
  addresses (`52.216`, `52.217`, `54.231`, `16.182`) sent 1,432-byte segments
  and handled 9–36% of connections per run. None answered an 8,400-byte ICMP
  ping (Durner, Leis, and Neumann, PVLDB 2023).
- **Jumbo-frame CPU savings are modest.** Pinning `/etc/hosts` to one endpoint
  of each class (64 GiB, 256 in flight, 11.2 GiB/s) cost 0.95 versus 1.08
  CPU-s per GiB. The gap sat in TCP/IP and ENA (0.22 vs 0.31) and kernel copy
  (0.07 vs 0.12). Because GRO (Generic Receive Offload) coalesces packets
  before TCP, steering connections to jumbo hosts would save 0.01 to 0.05
  CPU-s per GiB on the measured endpoint mix.
- **Cold memory zeroing accounts for most of `t4`'s overhead.** At 256 in
  flight, `t4` added 0.38 CPU-s per GiB. One-time kernel page zeroing
  (`kernel_init_pages`) on first touch of the fresh 96 GiB pool took 0.17 CPU-s
  per GiB. `t4`'s copies took 0.09, and the rest came from a higher share of
  1,500-byte S3 hosts.

CPU breakdown direct from S3, pinned to one jumbo-frame host (CPU-s per GiB):

| Subsystem | CPU-s per GiB |
|---|---|
| TCP/IP and ENA driver | 0.22 |
| User-space copies (`rustls`, `hyper`, `bytes()`) | 0.15 |
| Other kernel (0.03 in hardened usercopy checks) | 0.15 |
| Scheduling, locks, wakeups | 0.10 |
| Other user space (HTTP, Tokio, `object_store`) | 0.10 |
| TLS decryption (`ring`) | 0.08 |
| Kernel-to-user copy | 0.07 |
| Page allocation and zeroing | 0.06 |
| Syscalls and `epoll` | 0.02 |
| **Total** | **0.95** |

User-space transport overhead (copies, Tokio, `hyper`, and wakeups) totals
~0.35 CPU-s per GiB. The kernel receive path accounts for ~0.45 CPU-s per GiB
and cannot be removed by a user-space transport.

## A custom transport tried and removed

On 23 Oct 2026, the benchmark harness evaluated a dedicated
`object_store::HttpService` over `io_uring` worker threads using `rustls`'s
unbuffered API. It yielded 256 KiB pieces without Tokio or `hyper`. The project
removed the transport because its small gain did not justify 3,400 lines of
code:

| Workload (300 Gbit/s instance) | `object_store` default | Custom `io_uring` transport |
|---|---|---|
| Direct, 256 in flight, one jumbo host | 11.6 GiB/s, 0.90 CPU-s/GiB | 10.9, 0.81 (8 threads) |
| Through `t4`, 256 in flight, one jumbo host | 10.2, 1.40 | 10.6, 1.25 (8 threads) |
| Direct, 768 in flight | 29.6, 1.08 | 28.1, 1.01 (24 threads) |
| Through `t4`, 768 in flight | 24.7, 1.70 | 20.3, 1.71 (24 threads) |

- **It saved ~0.1 CPU-s per GiB** in Tokio, `hyper`, HTTP, wakeups, and
  syscalls. User-space copies remained 0.15 CPU-s per GiB because `rustls` 0.23
  still copies decrypted plaintext out of its decryption buffer in its
  unbuffered API. `bytes()` also still joined bodies.
- **Per-thread receive bandwidth capped at 1.5–2 GiB/s.** Concentrating kernel
  copies and decryption onto 8–24 threads cost 1.5–2× more per thread than
  spreading work across 192 Tokio workers. At 768 in flight through `t4`, the
  24 threads saturated on kernel copies (40% of their time).
- **Two optimizations remain unrealized.** Decrypting directly into cache
  chunks would remove two memory passes per byte. A custom TLS record layer
  would remove one user-space copy.

## Later

`06-read-modes.md` ("Later") tracks request-queue sizing and network-rate
learning and cross-links the transport-level items below:

- **Direct-to-chunk transport landing:** A transport or kernel path could
  decrypt directly into cache chunks via request extensions. Only one copy of
  the requested slice into `ReadOutput` would remain.
- **Streaming `KtlsConnector` bodies:** `KtlsConnector` could yield pieces
  incrementally instead of buffering the full 8 MiB body so `FetchedBlocks`
  copies cache-hot slices.
- **Zero-copy TLS 1.3 kTLS receive:** Enabling `TLS_RX_EXPECT_NO_PAD` (not set
  by the `ktls` crate today) would let the kernel decrypt directly into the
  caller buffer.
- **Kernel receive tuning:** Benchmarks could evaluate operator-controlled
  settings such as `init_on_alloc=0`, `hardened_usercopy=off`, receive ring
  sizing, and busy polling.
- **Jumbo-frame endpoint selection:** `t4` could inspect `TCP_MAXSEG` on new
  connections and keep jumbo-capable S3 endpoints (`16.15.0.0/16`), saving
  0.01–0.05 CPU-s per GiB on the measured mix.
- **Plain HTTP inside a VPC (Virtual Private Cloud):** Operators can use plain
  HTTP inside a VPC to skip TLS decryption. That is the operator's security
  decision.

## Code map

| Path | Responsibility |
|---|---|
| `src/cache/network/mod.rs` | `Network` (`Network::stats`), `RangeReader`, and `RangeCollector::collect` (`PageAlign::down` rebase near `u64::MAX`). `BodyBounds`/`BodyError` check exact length, accept up to 64 consecutive empty pieces, and reject the 65th |
| `src/cache/network/get.rs` | `BodyLanding`: `BodyBounds` validation, parallel and late-raced `GET` execution, and post-commit `JoinedParts::hand_all()` handoff. Handles active `late` fallback on recoverable primary errors or short EOF with `Either::Right` duration resets |
| `src/cache/network/get_queue/mod.rs` | `GetQueue`: `with_network_bytes_in_flight` cap (200 MB default), waiting `GET` merging with deferred post-commit `JoinedParts` handoff, stall recovery (`06-read-modes.md`), and lock-free remote GET/byte telemetry (`NetworkStats`) |
| `src/cache/stats.rs` | `CacheStats`, `CacheMode`, and `NetworkStats` (`remote_gets()`, `remote_bytes_read()`) |
| `src/cache/io_report.rs` | `IoReport` lifecycle reporting (`Started`/`Answered`/`Finished`/`Landed`/`Failed`/`Cancelled`) with unwind-safe `Drop` |
| `src/cache/storage/cache_store/fill.rs` | `FetchedBlocks`: streams response pieces into `ReadOutput` and cache chunks as they arrive |
| `src/cache/storage/memory/mod.rs` | `MemoryPool` aligned to `2 MiB` with `MADV_HUGEPAGE` on Linux |
| `bench/src/table_store.rs` | `s3://` benchmark store wiring `--io-threads` and `--requests-in-flight` (`--features query-bench`) |
| `bench/src/host_counters.rs` | Process/host CPU counters, byte accounting, and ENA `ethtool -S` queue and allowance counters |
