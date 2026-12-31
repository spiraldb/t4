# 06 — Read modes: policy over mechanism

Status: built with default policies and bounded GET admission. Per-block drive
mirroring and drive-level racing remain future work (see [Later](#later)).

A read optimizes for one of three goals (`archive/99-brainstorm.md`):

- **Cost:** A cost-focused read minimizes the number of requests, such as when
  warming the cache. Within a region, cloud object stores charge per request
  rather than per byte.
- **Throughput:** A throughput-focused read maximizes bytes per second during
  bulk scans.
- **Latency:** A latency-focused read minimizes time to answer for metadata
  such as a Parquet footer, a Vortex footer, or a HEAD request.

Each goal requires different fetching, reading, and placement choices. `t4`
separates mechanism (what the cache guarantees) from policy (what a user can
replace). Eviction uses the same boundary (`03-cache.md`, decision 7).

## What shapes the design

Measurements on `i7i.48xlarge` against S3 (`05-network.md`) and Durner, Leis,
and Neumann ("Exploiting Cloud Object Storage for High-Performance Analytics",
PVLDB 16(11), 2023) establish five constraints:

- **One request is slow, and many concurrent requests are fast.** A single S3
  GET reads about 50 MiB/s. `t4` measured 47 MiB/s under load, while the
  paper reports a 55–60 MiB/s median and a 95 MiB/s ceiling. Request latency
  adds a ~30 ms base to ~20 ms per MiB at the median.

  High aggregate throughput needs enough concurrency
  (`in_flight = rate * single_get_time / get_size`). On a 100 Gbit/s NIC, 256
  concurrent 8 MiB GETs reach 10.3 GiB/s (89% of link capacity). Running 512
  or 1,024 GETs hurts throughput and pushes tail latency into seconds. On a
  300 Gbit/s NIC, 768 concurrent GETs reach 26.8 GiB/s without slowing
  individual GET latency.
- **Requests cost money. In-region bytes do not.** Both S3 and GCS charge
  $0.0004 per 1,000 GETs with free in-region transfer. That rate equals $0.42
  per TiB with 1 MiB GETs, $0.05 per TiB with 8 MiB GETs, and $0.007 per TiB
  with 64 MiB GETs. Both request cost and throughput flatten between 8 MiB and
  16 MiB (finding 3 of the paper).
- **Tail latency is long, and some requests stall.** Under load, `t4` measured
  8 MiB GETs at 170 ms p50, 400–550 ms p99, and 1–2 s max. The paper reports
  up to 5% of 16 MiB GETs exceeding 600 ms, with occasional requests never
  answering.
- **Drives stripe well.** Each block lives on one drive. Striping scales to
  98% of aggregate capacity on three drives and 94% on twelve drives. One I/O
  worker submits about 48 GiB/s (`04-multi-device.md`).
- **Racing requires independent copies.** Two reads to the same drive share
  one queue and one garbage-collection pause, so their delays correlate. A
  memory copy never races a drive copy because tiers are exclusive. The remote
  store holds an independent copy of every cached block, but at much higher
  latency.

| Mode | Remote store | Drives | Memory |
|---|---|---|---|
| Cost | Few large GETs, widened past the requested range | — | — |
| Throughput | Runs split into GETs of at most 32 MiB (`FetchRuns::BULK_GET_MOST`) while the NIC has headroom, then merge once saturated | Striped | Read waits for its slowest block |
| Latency | Multiple concurrent GETs, taking the first response | Copies on separate drives read concurrently (future) | Kept resident |

## Decisions

1. **Separate `PlacementPolicy` and `ReadPolicy`.** `PlacementPolicy`
   controls where blocks live: admission tier on remote reads and writes,
   memory spillover to disk, drive promotion, and eviction. `ReadPolicy`
   controls how a read fetches missing blocks: GET splitting, merging,
   widening, initial racing, and late straggler racing. Replacing one policy
   leaves the other unchanged.

2. **Mechanism enforces invariants, and policy makes all decisions.** The
   cache enforces six invariants:
   - Cached blocks align to fixed 1 MiB boundaries, except under
     `Admit::Bypass`.
   - Memory and disk tiers stay exclusive.
   - Chunk pins protect every active read until its bytes settle.
   - Every remote fetch checks `If-Match`.
   - `ReadPlan` validation rejects any plan that omits a remote block and
     falls back to `FetchRuns::default()`.
   - Every GET and drive read reports `IoEvent` notifications.

   The front end starts network GETs before awaiting drive I/O. Page reads,
   promotions, and evictions therefore overlap network latency.
   `ObjectCache::start_read` returns a `PartialRead` and `TierWork`, and the
   front end awaits `TierWork` alongside GETs.

   Each `TierWork` runs up to 16 promotions at once.
   It places each completed block into the read and releases the temporary pin.
   If memory has no space, it submits a page read immediately.

   `InFlight` (`src/cache/storage/in_flight/mod.rs`) ensures each absent block is
   fetched once:
   - **Single-flight claiming:** A read claims every remote block it will
     fetch before sending GETs. Concurrent readers that find a block already
     claimed wait on that fetch alongside their own GETs and consume the
     block once it lands.
   - **Racing in-flight blocks:** A racing read may join an existing claim
     when its planned `race` count exceeds the requests already in flight.
     Because `ReadPolicy::plan` inspects a snapshot of `requests`,
     `BlockFetch::try_join(in_flight, race)` uses `race` as a join threshold
     under `FetchState`'s mutex. If `state.requests >= u32::from(race.get())`
     or the block has landed or ended, `try_join` returns `None`. Otherwise it
     reserves the full planned count (`state.requests += u32::from(race.get())`),
     so one primary request plus one `race = 2` joiner runs three total
     requests. When `try_join` returns `None`, `TierWork` drops the claim
     (`FetchBlockPlan::dropped()`) and the caller waits via `WaitBatch`. The
     first completed fetch caches the block and discards the other copies.
   - **Failure recovery.** If all producers fail or cancel, readers receive
     `FetchEnd::Abandoned` and retry the block.
     If no tier can accept the block, the producer passes the bytes to the readers.
     The same rule applies if eviction closes the chunk before the producer checks the index entry.
   - **`Admit::Discard`:** Discarded blocks still claim an `InFlight` slot so
     concurrent readers share one remote GET. Rather than allocate a temporary
     1 MiB heap buffer upfront, `Landing::Passing` retains zero-copy `Bytes`
     slices (up to 256 pieces). It coalesces into a contiguous `Vec<u8>` only
     if a stream fragments past 256 pieces. Waiters copy their requested bytes
     from those slices when the block settles, and no tier stores the block.
   - **`Admit::Bypass`:** On a cold miss, `Admit::Bypass` fetches only the
     exact requested byte range. It skips block widening, `InFlight` claims,
     and caching. It still serves hits already resident in memory or on disk
     and coalesces with existing `InFlight` fetches. For blocks widened into
     another GET by `ReadPolicy`, `Admit::Bypass` drops their bytes without
     claiming a slot or caching them. `CacheBuilder::with_bypass_below(bytes)`
     (default `0`, disabled) configures the default `ClockPolicy` so cold asked
     reads strictly smaller than `bytes` (excluding `ReadIntent::Warm`,
     widened blocks where `!read.asked()`, and write-through `on_write`)
     return `Admit::Bypass`. Combining a nonzero `with_bypass_below` with a
     custom `CacheBuilder::with_placement_policy` fails `build()` with
     `Error::InvalidArgument`.
   - **Bounded waits:** `CacheBuilder::with_in_flight_wait_timeout` bounds
     how long a reader waits on stalled `InFlight` claims. `WaitBatch` awaits
     all of a read's in-flight blocks under a single timer and resets that
     timer whenever any awaited block completes.

   Deduplicating in-flight blocks avoids large read amplification when a
   reader issues unmerged ranges. In an October 2026 ClickBench cold pass (43
   queries on a `c6in.8xlarge`), unmerged Vortex reads issued 42.8 GB of GETs
   for 12.2 GB of distinct blocks before deduplication. With Vortex's own range
   merging on, amplification fell to 1.09× (Parquet was 1.00×). With all blocks
   discarded, `t4` fetched 144.8 GiB for 56.6 GiB of distinct blocks before
   discarded blocks shared in-flight fetches.

3. **Each run that needs remote work gets its own `ReadPlan`.**
   `TierWork` limits a run to 65,536 blocks. It starts a new run if two
   consecutive unresolved block indices differ by more than 256. These limits
   bound the source array in memory and in each shared-mode plan frame.

   `ReadPolicy::plan` receives a `LocatedRead` with the file path and size.
   It also receives the requested range within the run, the `ReadIntent`,
   and a `BlockSource` for each block. A valid plan covers each `Remote`
   block once with nonempty, disjoint GETs within the file. A GET can cover
   an `InFlight` block only if `race` exceeds `requests`.

   A policy can split a run or merge GETs across hits. The cache limits
   wider GETs so that one run cannot claim another run's blocks in the same
   round. The cache reports requested bypass blocks as `Memory` and reserves
   their exact byte ranges across retries. It splits each valid GET around
   those blocks and preserves the policy order, `race`, and `late_race`.
   `PartialRead::plan_get` resolves in-run blocks before outer widened blocks.
   Whenever a GET (split or unsplit) covered a target in the run
   (`run.has_target(part)`) and no in-run block remains `BlockFate::Asked(_)`
   (for example, a raced `InFlight` target settled or reached its join
   threshold), the cache skips the entire GET. It does so before claiming outer
   widened blocks or calling `PlacementPolicy::on_remote_read` for them.
   Standalone targetless policy GETs remain allowed.

   In both modes, one round can cover multiple runs. A shared owner can
   request successive plans from the client before it returns the GETs for
   that round. A round with only hits or bypasses needs no plan exchange.

4. **Immediate racing sends all requests together.** `PlannedGet::new(blocks,
   race)` sends `race` identical requests concurrently and takes the first
   response. Waiting to detect slowness before sending a second copy adds
   latency. On the network, the first response to return headers owns the
   landing buffers and the other racers drop before reading their bodies.
   Immediate racing multiplies request count by `race`, so it suits small,
   latency-sensitive reads. A GET can also specify a single late race
   (decision 8).

5. **Drive racing requires mirroring in `PlacementPolicy` (future).** Drive
   mirroring will let `PlacementPolicy` store `k` copies of a block on `k`
   distinct drives. Single-copy striping (`chunk c` on file `c mod n`)
   remains mechanism. A mirrored block's index entry will record all `k`
   chunks. The cache will write the block to all `k` drives and evict all `k`
   copies together. This mechanism is not yet built.

6. **Callers declare intent, and the default policy does not guess.** Callers
   attach a `ReadIntent` (`Latency`, `Throughput`, or `Warm`) through
   `GetOptions::extensions`, `FileHandle::read`, or `RemoteFile` read methods.
   Both `PlacementPolicy` and `ReadPolicy` receive `Option<ReadIntent>`.
   `FetchRuns::default()` performs no inference and no speculative footer
   racing. It splits `None` and `ReadIntent::Latency` runs into GETs of at
   most 4 MiB (`FetchRuns::NORMAL_GET_MOST`) and sends each GET once. Bulk
   intents (`ReadIntent::Throughput` and `ReadIntent::Warm`) split contiguous
   remote runs into GETs of at most 32 MiB (`FetchRuns::BULK_GET_MOST`, 32
   blocks). This chunking lets bulk scans share the default 200 MB (`~191 MiB`)
   `GetQueue` byte budget with concurrent `Latency` reads and sibling bulk
   GETs. Bulk intents still disable initial footer racing and `RaceStragglers`
   late racing.

   Callers that want speculative footer racing opt in with
   `FetchRuns::racing_footers(race)`, typically using
   `FetchRuns::FOOTER_RACE` (2 requests). It races only `.parquet` and
   `.vortex` paths for blocks in the last 2 MiB (`FetchRuns::FOOTER_BYTES`)
   when intent is `None` or `ReadIntent::Latency`. Application-specific
   heuristics belong in custom `ReadPolicy` implementations.

7. **`t4` has no built-in async runtime.** A read awaits its entire plan.
   Widening delays completion by the extra bytes, which the policy must weigh.
   Immediate racing requires no timer because the read future polls all
   racers and drops losers.

   Timer-driven features — late straggler racing and
   `CacheBuilder::with_in_flight_wait_timeout` — use a caller-supplied sleep
   closure via `CacheBuilder::with_sleep` (`T4CachingBuilder` or
   `RemoteCacheBuilder`), or the virtual timer installed by
   `CacheBuilder::with_simulation` when `with_sleep` is unset. Without either
   `with_sleep` or `with_simulation`, late races never fire and
   `with_in_flight_wait_timeout` fails at build time. Setting `with_simulation`
   alone supplies the virtual timer for timeouts and explicit
   `with_read_policy` late races while keeping `FetchRuns::default()` as the
   default read policy; setting `with_sleep` overrides the simulation timer and
   selects `RaceStragglers::default()`. If asynchronous background widening is
   added later, `t4` will accept a caller-supplied spawner rather than own an
   executor.

8. **A slow GET can trigger one late race.** The delay in
   `PlannedGet::with_late_race(after)` starts at dispatch. The first poll
   can consume part or all of the delay. At the deadline, the late request
   asks only for bytes that the first request still owes. The first request
   to deliver those bytes wins. Each request measures time to first byte
   from its own dispatch. A late winner excludes the delay before dispatch.

   `BodyBounds` (`src/cache/network/mod.rs`) enforces exact expected byte
   length on every stream and rejects more than 64 consecutive empty chunks
   (`BodyError::Stalled`), excess bytes (`BodyError::Oversized`, calling
   `blocks.abort_oversized`), and truncated EOF (`BodyError::Short`). In
   `BodyLanding::race`, if the primary hits `PrimaryFailure::Recoverable`
   (headers or stream transport error, or short EOF) after `late` has already
   dispatched, the GET awaits `late` to complete the suffix instead of failing
   immediately. `PrimaryFailure::Fatal` (oversized chunk, stalled empty pieces,
   or cache landing error) fails immediately. When `Either::Right` (`late`)
   wins, `BodyLanding::race` resets `landing` and `waited` to `Duration::ZERO`
   before landing the suffix and reporting `IoPhase::Landed`, excluding primary
   queue wait and primary chunk-landing time.

   `RaceStragglers` adds a deadline to each normal or `Latency` GET from
   `FetchRuns`. Bulk GETs supply samples but never race. For each planned
   GET, the policy counts the exact bytes up to the end of the file.

   The delay equals a base latency estimate plus a transfer allowance
   (`size_in_MiB` times the transfer time per MiB). The policy takes the p90 of
   two 64-sample sliding windows (`RaceStragglers::HEARD`): a base window and a
   transfer-rate window. Until the transfer-rate window fills, the transfer
   allowance uses a fallback rate of 125 ms per MiB (`START / NORMAL_GET_MOST`).

   - GETs of at least 256 KiB supply `answered` (time to first byte) to the
     base window and `(received - answered) / size_in_MiB` to the transfer-rate
     window. This includes merged GETs and bulk GETs above 4 MiB.
   - GETs below 256 KiB leave the transfer-rate window untouched and supply
     `max(answered, received - allowance)` to the base window, where `allowance`
     is that GET's transfer allowance. Body or landing delays on small requests
     therefore raise deadlines without skewing the per-MiB rate and age out
     naturally as later GETs of any size complete.

   The initial delay is 500 ms (`RaceStragglers::START`). Once the base window
   fills (64 GETs), the deadline is the base estimate plus the transfer
   allowance (floored by 500 ms for requests of at least 256 KiB until the
   transfer-rate window also fills). When `GetQueue` merges waiting GETs, the
   merged dispatch keeps the earliest member deadline (item 11).

   For example, 64 small footers cannot set a 30 ms deadline for a 4 MiB GET.
   With a 30 ms first-byte estimate and 20 ms per MiB, the deadline is 110 ms.

   Earlier tests used a 4,096-sample window with a 256-sample
   warmup. That setup left early 1.1 s footer GETs and a 6.3 s stalled body
   unraced. Offline modeling on October 2026 ClickBench traces estimated that
   uncapped p90 late racing adds ~10% more GETs and 8–10% more bytes. In
   return, it cuts p99 from 633 ms to 495 ms and max from 3.3 s to 1.0 s.

9. **Policies learn from `IoEvent`.** Every network GET and drive read reports
   lifecycle phases (`Started`, `Answered`, `Finished`, `Landed`, `Failed`,
   and `Cancelled`) to `ReadPolicy::on_io`. `Io::Get` reports
   `{ path, bytes, racer }`, and `Io::DiskRead` reports `{ drive, bytes }`.
   `IoPhase::Landed` breaks down time to first byte (`answered`), body
   transfer (`received`), chunk landing time (`landing`), total elapsed time
   (`after`), and queue wait time (`waited`). Policies maintain their own
   internal state over these events.

   Both winners follow the same rule. The cache reports `Finished` and
   `Landed` only after the block writes succeed. A failure or cancellation
   during a block write produces `Failed` or `Cancelled`, respectively.
   `IoReport::drop` catches foreign `ReadPolicy::on_io` panics via
   `catch_foreign_unwind` so a panicking policy callback during drop (such as
   dropping losing racers or unwinding after `answered()`) cannot double-panic.
   On disk reads, `TierWork::queue_page_read` acquires the output buffer before
   `IoReport::start` and reports synchronous `read_pages` errors via
   `IoPhase::Failed` rather than `IoPhase::Cancelled`.

10. **`with_sleep` selects the default straggler policy.** `CacheBuilder::build`
    picks the default `ReadPolicy` before installing the simulation timer:
    without `with_sleep`, the cache uses `FetchRuns::default()` and collects no
    latency samples (including when `with_simulation` supplies a virtual timer).
    With `with_sleep`, it uses `RaceStragglers::default()` over
    `FetchRuns::default()`. An explicit `with_read_policy` takes precedence in
    all cases.

    - Normal and `ReadIntent::Latency` reads split runs at 4 MiB, send each
      GET once initially, and race stragglers late at p90 when `with_sleep`
      is configured (or when `RaceStragglers` is set explicitly with
      `with_simulation`).
    - `ReadIntent::Throughput` and `ReadIntent::Warm` reads split runs into
      GETs of at most 32 MiB (`FetchRuns::BULK_GET_MOST`) with no racing.
    - Footer racing stays opt-in (`FetchRuns::racing_footers`) so workloads
      that already cache footers or read small files avoid duplicate GETs and
      extra request cost.

    *Historical footer-race measurement (27 Oct 2026,
    `bench/end_to_end/footer_race.sh`).* Ten interleaved runs of ClickBench
    query 24 on a `c6in.8xlarge` in `us-east-1` each read 100 cold footers
    (memory tier only). Against S3, 2-way racing cut the slowest footer GET
    from 538 ms to 273 ms on Parquet, and from 273 ms to 89 ms on Vortex.
    Footer GETs over 100 ms dropped from 18 to 4 (Parquet) and 8 to 0 (Vortex)
    out of ~1,000.

    Against cross-cloud GCS, 2-way racing reduced first-byte stragglers but
    slowed body transfers 2–3× at the median. Parquet footer GETs over 100 ms
    rose from 53 to 211. Four-way racing gave no gain over two-way racing.

11. **A byte-in-flight cap bounds concurrency, merges queued GETs, and
    freezes stalls.**
    `CacheBuilder::with_network_rate(bytes_per_second, unloaded_get_time)`
    sets the in-flight byte budget to their product
    (`src/cache/network/get_queue/`). By default, `t4` assumes 50 Gbit/s
    (`CacheBuilder::DEFAULT_NETWORK_RATE`) and 32 ms
    (`CacheBuilder::DEFAULT_UNLOADED_GET_TIME`). That product sets a cap of
    200,000,000 bytes (~191 MiB). Faster NICs should configure their actual
    link rate.

    `GetQueue` counts each racer's bytes against the cap. Requests beyond the
    cap wait in FIFO order until in-flight GETs finish and report queue delay
    in `IoPhase::Landed::waited`. A single GET larger than the cap starts
    once no other GET is in flight. Late racers bypass the cap so queuing
    does not delay straggler recovery.

    `CacheBuilder::with_waiting_gets_merged(up_to)` defaults to 4 MiB
    (`CacheBuilder::DEFAULT_MERGED_UP_TO`). This limit equals
    `FetchRuns::NORMAL_GET_MOST`. The queue can merge adjacent single-request
    GETs for the same file version up to `min(up_to, cap)`. The queue keeps
    GETs with a late race separate from GETs without one. Without
    `with_sleep` or `with_simulation`, the queue treats every `late_race` as
    `None`.

    The queue waits until the full span fits. The merged GET uses the
    shortest late race delay, even if `RaceStragglers` changes its trigger
    between plans. The waiter with the highest byte range sends the GET while
    `JoinedParts` buffers each peer's slices (up to 256 zero-copy `Bytes`
    slices before coalescing) and defers handoff (`JoinedParts::hand_all()`)
    until the full merged stream passes `BodyBounds` validation and
    `blocks.finish().await` succeeds. On any error, short EOF, oversize, or
    cancel before commit, `JoinedPart::drop` delivers `Handed::Never`
    (`JoinedOutcome::Abandoned`) so joined peers never receive unvalidated
    partial slices and instead re-enter the queue.
    `with_waiting_gets_merged(0)` disables merges.

    **Direct-read rebasing, `get_ranges` coalescing, and telemetry:**
    - **Direct `ReadOutput` rebasing near `u64::MAX`:** `RangeCollector::collect`
      (`src/cache/network/mod.rs`) rebases `ReadOutput` by
      `base = PageAlign::down(range.start)`, allocating
      `ReadOutput::new((range.start - base)..(range.end - base))` so direct,
      bypass, and late reads ending near or at `u64::MAX` preserve
      `ptr % 4096 == range.start % 4096` without overflowing `u64` page-end
      rounding.
    - **Tagged `T4Caching::get_ranges` (`coalesce = 0`):** On objects with a
      strong ETag, `T4Caching::get_ranges` calls `coalesce_ranges(..., 0)` so
      only overlapping or adjacent spans merge above `ObjectCache`, avoiding
      1 MiB gap pre-coalescing that would fetch already-cached blocks or bypass
      `ReadPolicy`/`GetQueue` merging. Untagged objects still use
      `OBJECT_STORE_COALESCE_DEFAULT` (1 MiB).
    - **Remote network telemetry (`CacheStats`):** `GetQueue` maintains
      lock-free atomic counters (`active_bytes`, `queued`, `remote_gets`
      incremented per started racer, and `remote_bytes` flushed once per
      response on `ReceivedBytes::drop` across completion, cancellation, or
      error), exposed on `RemoteCache::stats()` and `T4Caching::stats()` as
      `CacheStats::{network_bytes_in_flight, network_gets_waiting, remote_gets,
      remote_bytes_read}`. `network_bytes_in_flight` excludes stalled permits
      and late racers; `remote_gets` and `remote_bytes_read` include racers and
      exclude direct uncached adapter forwards.

    **Stall recovery (`CacheBuilder::with_in_flight_wait_timeout`):**
    - `GetQueue` tracks per-`ActiveGet` progress counters. `note_progress`
      increments a GET's counter whenever body bytes land after time to first
      byte (TTFB).
    - The queue samples each active GET once per stall interval. Each waiter
      has its own timer. The first waiter to observe a full `timeout` for
      the current interval ends that interval.
      The queue freezes only GETs whose counters stayed constant for the
      full interval. A GET that starts mid-interval gets its first sample
      at the next interval.
    - If one waiter stays queued and polls its timer on time, the queue
      freezes a stalled GET in less than `3 × timeout`. The stall can start
      just after a sample. The waiter that ends that interval can leave.
      Its peer then waits for its stale timer to expire before it starts a
      full `timeout` for the next interval.
    - A frozen GET keeps its HTTP stream open, but admission stops counting
      its bytes. When a frozen GET resumes streaming, it re-adds its byte
      cost to the active total. The cap therefore acts as a soft admission
      limit: if frozen waves resume while another wave is active, `K` total
      waves can stream together for up to `K * cap` bytes in flight.
      `GetQueue` admits no further GETs until unfrozen in-flight bytes drain
      below the cap.
    - A merged peer watches the progress counter of its sending GET. If that
      sender makes no progress for a full `timeout`, the peer re-enters
      `GetQueue` with merging disabled so its retry still obeys the cap.
    - `InFlight` applies the same `timeout` through `WaitBatch`. One shared
      timer governs all in-flight blocks awaited by a read, and every
      completed block resets that timer. A healthy multi-block GET therefore
      receives a full `timeout` per block rather than for its entire body.
      `WaitBatch` abandons stalled claims and triggers retries only when a
      full `timeout` elapses with zero awaited blocks completing.
    - **Sizing `timeout`:** A reader claims `InFlight` blocks before
      `GetQueue` admits its GET, and `note_progress` fires only after TTFB.
      Set `timeout` to several seconds—longer than normal queue wait plus
      remote TTFB plus a 1 MiB transfer—to bound dead-owner stalls. Use
      `RaceStragglers` for sub-second tail latency.

    *Historical queue and merging measurements (26 Oct 2026):*
    - A `c6in.8xlarge` run (50 Gbit/s, Vortex ClickBench with 2 MiB
      dictionaries, no caching) capped concurrency near 192 1 MiB GETs
      (~192 MiB). That cap cut GET p99 from 448 ms to 281 ms, max GET from
      3.4 s to 0.93 s, and query time by 4%. Capping at 96 underused the NIC
      (8% slower). Capping at 384 raised max latency to 1.65 s.

      Merging waiting GETs up to 4 MiB cut GET count by 28% and query time by
      6.5%. With p90 late racing, it cut GETs by 22% and query time by 7%.
      Byte-based capping at 200 MB cut p99 by 32% and query time by 3%.
    - An `i7i.48xlarge` run (100 Gbit/s, 400 MB cap, ClickBench queries
      20–34, memory tier) combined the cap, merging, and p90 late racing.
      Vortex raw reads dropped max GET latency from 3.3 s (166 GETs > 1 s) to
      0.82 s (0 GETs > 1 s). Vortex merged reads peaked at 1.13 s (23 GETs >
      1 s). Parquet degraded to 3.9 s max (12,963 GETs > 1 s). Its 4 MiB GETs
      hold connections longer than the 32 ms unloaded block time, which
      limits concurrency to ~100 GETs. Connection-time admission sizing
      remains open work (see [Later](#later)).

## The interfaces

Shipped policy and plan interfaces (`src/cache/policy/mod.rs` and
`src/cache/policy/read.rs`):

```rust
pub trait PlacementPolicy: Send + Sync {
    fn on_memory_hit(&self, chunk: ChunkId, read: &BlockRead<'_>);
    fn on_disk_hit(&self, chunk: ChunkId, read: &BlockRead<'_>) -> DiskHit;
    fn on_remote_read(&self, read: &BlockRead<'_>) -> Admit;
    fn on_write(&self, write: &BlockWrite<'_>) -> Admit {
        let _ = write;
        Admit::Memory
    }
    fn on_admit(&self, tier: Tier, chunk: ChunkId, block: BlockKey);
    fn pick_memory_victims(&self, count: usize) -> Vec<MemoryVictim>;
    fn pick_disk_victims(&self, count: usize) -> Vec<ChunkId>;
    fn spill_to_disk_when_memory_full(&self) -> bool {
        false
    }
}

pub enum Admit {
    Memory,
    Disk,
    Discard,
    Bypass,
}

pub trait ReadPolicy: Send + Sync {
    fn plan(&self, read: &LocatedRead<'_>) -> ReadPlan;
    fn on_io(&self, event: &IoEvent<'_>);
}

pub struct LocatedRead<'r> {
    path: &'r [u8],
    file_size: u64,
    asked: Range<u64>,
    intent: Option<ReadIntent>,
    first: u32,
    sources: &'r [BlockSource],
}

pub enum BlockSource {
    Memory,
    Disk,
    Remote,
    InFlight { requests: u32 },
}

pub struct ReadPlan {
    gets: Vec<PlannedGet>,
}

pub struct PlannedGet {
    blocks: Range<u32>,
    race: NonZeroU8,
    late: Option<Duration>,
}

pub enum ReadIntent {
    Latency,
    Throughput,
    Warm,
}
```

`BlockRead` exposes `intent()`, `asked()` (`false` for blocks fetched by a
widened GET), `block()`, `file_size()`, `read()`, and `path()`. `LocatedRead`
exposes `path()`, `file_size()`, `asked()`, `intent()`, `blocks()`,
`source(block)`, `file_blocks()`, `block_bytes(block)`, and `remote_runs()`.

## Open questions

- **Promotion ownership:** Disk-to-memory promotion lives in
  `PlacementPolicy::on_disk_hit`. Should it stay there, or should `ReadPolicy`
  expose drive-load hints?

## Later

- **Connection-time-weighted admission cap:** `GetQueue` sizes its byte cap
  from `link_rate * unloaded_block_time`. Large GETs (such as 4 MiB Parquet
  requests) hold connections longer than 1 MiB GETs. A pure byte cap can
  therefore under-fill the NIC and queue large GETs unnecessarily.
- **Online network estimation:** `GetQueue` currently takes link rate and
  unloaded GET latency from `CacheBuilder::with_network_rate` (defaulting to
  50 Gbit/s and 32 ms). An adaptive estimator could learn both from `IoEvent`
  observations (similar to BBR) without burst amplification during
  compute-bound gaps. Host ENA bandwidth-allowance counters
  (`bench/src/host_counters.rs`) can validate cap tuning.
- **Drive mirroring and drive racing:** `PlacementPolicy` could choose a
  mirror count `k` per block and store `k` chunk locations in the index.
  `ReadPlan` would then carry per-block drive choices for least-loaded reads
  or concurrent multi-drive races.
- **Small-GET vs. full-block latency tradeoff:** Benchmarks should compare
  64 KiB and 1 MiB median and tail GET latency on target hardware. Those
  measurements will show whether latency reads should fetch sub-block ranges
  beyond `Admit::Bypass`.
- **Transport-layer optimizations:** `05-network.md` tracks zero-copy receive
  into chunks, S3 jumbo-frame endpoint selection, and plain HTTP inside VPCs.

## Code map

| Path | Responsibility | Built |
|---|---|---|
| `src/cache/policy/mod.rs` | `PlacementPolicy`, `BlockRead`, `BlockWrite`, `Admit`, `TierSizes` | yes |
| `src/cache/policy/read.rs` | `ReadPolicy`, `LocatedRead`, `ValidatedReadPlan`, `ReadPlan`, `PlannedGet`, `ReadIntent`, `IoEvent`, `FetchRuns` (`NORMAL_GET_MOST = 4 MiB`, `BULK_GET_MOST = 32 MiB`) | yes |
| `src/cache/policy/stragglers.rs` | `RaceStragglers` adaptive quantile late-race policy | yes |
| `src/cache/io_report.rs` | `IoReport` lifecycle reporting to `ReadPolicy::on_io` with unwind-safe `Drop` | yes |
| `src/cache/network/mod.rs` | `Network`, `BodyBounds`, `RangeCollector::collect` (`u64::MAX` rebasing) | yes |
| `src/cache/network/get.rs` | `BodyLanding`, `BodyBounds` validation, immediate racing (`first_answer`), late straggler racing (`late_answer`), active `late` fallback, and `Either::Right` duration reset | yes |
| `src/cache/network/get_queue/` | `GetQueue` byte-in-flight cap, FIFO admission, adjacent GET merging with post-commit `JoinedParts` handoff, per-`ActiveGet` stall freezing, and `remote_gets`/`remote_bytes` counters | yes |
| `src/cache/stats.rs` | `CacheStats` lock-free network telemetry (`network_bytes_in_flight`, `network_gets_waiting`, `remote_gets`, `remote_bytes_read`) | yes |
| `src/cache/t4_caching/` | `CacheBuilder` (`with_bypass_below`, `with_simulation` policy default), `T4Caching` (`GetOptions::extensions` intent, tagged `get_ranges` `coalesce = 0`), `FileHandle::read` intent, `RemoteCache`, read orchestration | yes |
| `src/cache/storage/cache_store/` | `LocatedRead` construction, `TierWork` overlap, skipping stale widened race-join GETs, `Admit::Bypass` exact-range runs, `Admit::Discard` zero-copy passing, `retry` | yes |
| `src/cache/storage/in_flight/mod.rs` | `InFlight`, `FetchClaim`, `BlockFetch::try_join` join-threshold guard, and `WaitBatch` timeout recovery | yes |
| `src/cache/storage/index/` | Multi-chunk index entries for mirrored disk blocks | future |
