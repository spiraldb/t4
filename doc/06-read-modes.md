# 06 — Read modes: policy over mechanism

Status: built with default policies and bounded GET admission. Per-block drive
mirroring and drive-level racing remain future work (see [Later](#later)).

A read declares one of four intents via crate-root `t4::ReadIntent` (`#[non_exhaustive]`):

- **Cost (`ReadIntent::Warm`):** Populates the cache with 32 MiB planned GETs
  to minimize request count and ignores `with_bypass_below`. Within a region,
  cloud object stores charge per request rather than per byte.
- **Throughput (`ReadIntent::Throughput`):** Maximizes bytes per second during
  bulk scans with 32 MiB planned GETs and no backup requests.
- **Latency (`ReadIntent::Latency`):** Minimizes time to answer for metadata
  such as Parquet footers, Vortex footers, or HEAD requests. Planned GETs use a
  4 MiB limit with configured racing.
- **Bypass (`ReadIntent::Bypass`):** Reuses resident memory hits, disk hits,
  log-restored disk versions, and in-flight fills, and uses bulk 32 MiB
  planning with no backup requests. Default `ClockPolicy` leaves CLOCK
  reference bits unchanged, keeps warm disk hits unpromoted, and bypasses cold
  blocks regardless of `with_bypass_below`. A custom `PlacementPolicy`
  (`unstable-placement-policy`) receives `ReadIntent::Bypass` and chooses
  admission and promotion.

Each goal requires different fetching, reading, and placement choices. `t4`
separates mechanism (what the cache guarantees) from policy. Public callers
configure tail latency declaratively on `CacheBuilder<T>` via
`with_straggler_quantile(Option<f64>)` and `with_footer_racing(bool)`. Custom
`PlacementPolicy` implementations sit behind `unstable-placement-policy`
(`03-cache.md`, decision 7), while `ReadPolicy` is workspace-internal behind
`__internal`.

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
| Cost (`Warm`) | Planned GETs up to 32 MiB, no backup requests, ignores `with_bypass_below` | Striped | Admits cold blocks |
| Throughput (`Throughput`) | Planned GETs up to 32 MiB (`FetchRuns::BULK_GET_MOST`), no backup requests. Queued GETs merge up to 4 MiB by default (internal `__internal` `with_waiting_gets_merged`) | Striped | Read waits for its slowest block |
| Latency (`Latency` / `None`) | Planned GETs up to 4 MiB, with configured `with_straggler_quantile` and `with_footer_racing` | Copies on separate drives read concurrently (future) | Kept resident |
| Bypass (`Bypass`) | Bulk 32 MiB planning, no backup requests. Default `ClockPolicy` fetches cold misses via `fetch_direct` | Default `ClockPolicy` returns `DiskHit::Stay` without promotion, reference bits untouched | The cache serves warm hits. Default `ClockPolicy` leaves reference bits untouched |

## Decisions

1. **Separate placement and read scheduling.** `PlacementPolicy` (behind
   `unstable-placement-policy`) controls where blocks live: admission tier,
   memory spillover, drive promotion, and eviction. `ReadPolicy`
   (workspace-internal behind `__internal`) controls how a read fetches missing
   blocks: GET splitting, merging, widening, initial racing, and late straggler
   racing. On the public API, `CacheBuilder<T>` exposes declarative controls
   (`with_straggler_quantile`, `with_footer_racing`,
   `with_network_bytes_in_flight`, and `with_bypass_below`). It hides internal
   read-policy types.

2. **Mechanism enforces invariants, and policy makes all decisions.** The
   cache enforces six invariants:
   - Cached blocks align to fixed 1 MiB boundaries, except under
     `Admit::Bypass`.
   - Memory and disk tiers stay exclusive.
   - Chunk pins protect every active read until its bytes settle.
   - Tagged `T4Caching` fetches attach `If-Match` (untagged handles send
     unconditional GETs). `RemoteCache` passes `version: Option<&str>`
     (`Some(tag)` for `Tag`, `None` otherwise) to `RemoteStorage::get`.
   - `ReadPlan` validation rejects any plan that omits a remote block and
     falls back to `FetchRuns::default()`.
   - Cache-scheduled GETs and drive reads report `IoEvent` notifications, while
     requests forwarded directly to the inner `ObjectStore` bypass `IoReport`.

   `StoreRound::drive` (`src/cache/cache_stores/mod.rs`) polls active network
   GETs before it awaits drive I/O (`StoreRound::wait_for_fetches`). Page reads,
   promotions, and evictions therefore overlap network latency.
   `ObjectCache::start_read_ranges` (and `start_read`) returns a `PartialRead`
   and `TierWork`, and the round awaits `TierWork` alongside GETs.

   Each `TierWork` runs up to 16 promotions at once.
   It places each completed block into the read and releases the temporary pin.
   If memory has no space, it submits a page read immediately.

   `InFlight` (`src/cache/storage/in_flight/mod.rs`) ensures each absent block is
   fetched once:
   - **Single-flight claiming:** A read claims every remote block it will
     fetch before sending GETs. Concurrent readers that find a block already
     claimed wait on that fetch alongside their own GETs and consume the
     block once it lands.
   - **Racing in-flight blocks:** A racing read can join an existing claim
     when its planned `race` count exceeds the requests already in flight.
     Because `ReadPolicy::plan` inspects a snapshot of `requests`,
     `BlockFetch::try_join(in_flight, race)` uses `race` as a join threshold
     under `FetchState`'s mutex. If `state.requests >= u32::from(race.get())`
     or `state.landed` or `state.ended` is `Some`, `try_join` returns `None`. Otherwise it
     reserves the full planned count (`state.requests += u32::from(race.get())`),
     so one primary request plus one `race = 2` joiner runs three total
     requests. When `try_join` returns `None`, `TierWork` skips the joiner's
     extra request (`FetchBlockPlan::dropped()`), leaves the active fetch in
     place, and waits via `WaitBatch`. The first fetch to finish settles the
     claim (it stores the block or passes bytes to waiters) and discards later
     copies.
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
   - **`Admit::Bypass` and `ReadIntent::Bypass`:** On a cold miss,
     `Admit::Bypass` fetches only the exact requested byte range. It skips
     block widening, `InFlight` claims, and caching. It still serves hits
     already resident in memory or on disk, restores logged disk versions, and
     coalesces with existing `InFlight` fetches.

     Under default `ClockPolicy`, `ReadIntent::Bypass` bypasses cold misses of
     any size regardless of `with_bypass_below`. Memory and disk hits leave
     CLOCK reference bits unchanged, and warm disk hits return `DiskHit::Stay`
     without promotion. A custom `PlacementPolicy`
     (`unstable-placement-policy`) receives `ReadIntent::Bypass` and chooses
     admission and promotion. Planned GETs under `ReadIntent::Bypass` use bulk
     limits (32 MiB max GET, no footer or late straggler racing).

     `ClockPolicy` and `FixedPlacementPolicy` implement
     `PlacementPolicy::bypasses_cold_read` (default `false`) to signal when a
     whole cold read bypasses admission. When it returns `true`,
     `ObjectCache::resolve_for_ranges` skips `PersistenceLog::changes` before
     any path eviction (`!has_evicted()`). After a path eviction, it still
     restores an evicted persisted version from the log via `adopt_matching`
     before it bypasses. If no live, persisted, or active fill matches, it skips
     `PathTable::provisional` staging and mints zero `FileVersionId`s.
     `PathTable::join_provisional` (`ProvisionalGuard` and `provisional_paths`)
     still joins any matching active fill.

     In-process caches and shared clients route `ReadFallback::Bypass(spans)`
     through `Cache::fetch_direct`. That path preserves version checks
     (`T4Caching` `If-Match` and `Precondition` retries, or
     `RemoteStorage::get` `version: Option<&str>`), metadata capture, and 4 KiB
     page-offset alignment.
     `FetchedBlocks::settle` commits a staged `ProvisionalRead` only when an
     admitted block (`Memory`, `Disk`, or `Passing`) settles, so bypassed reads
     never commit 0-block `PathTable` entries. For blocks widened into another
     GET by `ReadPolicy`, `Admit::Bypass` drops their bytes, claims no slot,
     and caches nothing.

     `CacheBuilder::with_bypass_below(bytes)` (default
     `0`, off) configures the default `ClockPolicy` so cold asked reads smaller
     than `bytes` (except `ReadIntent::Warm`, widened blocks, and write-through
     `on_write`) return `Admit::Bypass`. Under `ClockPolicy`,
     `ReadIntent::Bypass` bypasses cold reads even when `with_bypass_below` is
     `0`. If a caller combines a nonzero `with_bypass_below` with a custom
     `CacheBuilder::with_placement_policy` (`unstable-placement-policy`),
     `build()` fails with `Error::InvalidArgument`.
   - **Sparse multi-range reads (`ReadSpans`):** `RemoteFile::read_ranges`,
     `FileHandle::read_ranges`, and strong-ETag `T4Caching::get_ranges` merge
     ranges whose 4 KiB page windows overlap or touch in `ReadSpans`. Each
     merged span keeps its exact outer caller byte boundaries (`start..end`).
     `ReadPlan::sparse` plans each touched block once in `O(touched blocks)`
     time. Unpromoted disk hits (`DiskHit::Stay` or no memory room) round their
     I/O windows to 4 KiB page boundaries and read without gap DMA. A
     successful promotion into memory
     reads the entire block, up to 1 MiB, and cold misses coalesce into shared
     GETs. Every returned slice preserves `ptr % 4096 == start % 4096`. For
     cold-landed blocks larger than 64 KiB, sub-slices up to 64 KiB copy into
     tight page-aligned buffers when `zero_copy_min_bytes <= 64 KiB`.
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
   Unrequested sparse gaps inside a `LocatedRun` also appear as
   `BlockSource::Memory`.

   `PartialRead::plan_get` resolves requested in-run blocks before widened
   blocks. Widened blocks include both outer blocks and unrequested interior
   gap blocks. A targeted GET covers a run target (`run.has_target(part)`) or
   comes from a split or clamped GET (`part != blocks`). When no requested
   block remains `BlockFate::Asked(_)`, the cache skips that targeted GET
   before it claims widened blocks or calls `PlacementPolicy::on_remote_read`
   for them. For example, a raced `InFlight` target can settle or reach its
   join threshold. The cache still permits standalone targetless policy GETs.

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
   pass crate-root `t4::ReadIntent` (`Latency`, `Throughput`, `Warm`, or
   `Bypass`) to `RemoteFile::{read, read_ranges}` and
   `FileHandle::{read, read_ranges}`. `<T4Caching as ObjectStore>::get_opts`
   reads the intent from `GetOptions::extensions` across every 32 MiB stream
   window. Both `PlacementPolicy` and `ReadPolicy` receive
   `Option<ReadIntent>`. `FetchRuns::default()` performs no inference and no
   speculative footer racing.

   It splits `None` and `ReadIntent::Latency` runs into GETs of at most 4 MiB
   (`FetchRuns::NORMAL_GET_MOST`) and sends each GET once. Bulk intents
   (`ReadIntent::Throughput`, `ReadIntent::Warm`, and `ReadIntent::Bypass`)
   split contiguous remote runs into GETs of at most 32 MiB
   (`FetchRuns::BULK_GET_MOST`, 32 blocks). This chunking lets bulk scans share
   the default 200 MB (`~191 MiB`) `GetQueue` byte budget with concurrent
   `Latency` reads and sibling bulk GETs. Bulk intents disable initial footer
   racing and `RaceStragglers` late racing.

   Callers that want speculative footer racing opt in on `CacheBuilder<T>` via
   `with_footer_racing(true)` (internally
   `FetchRuns::racing_footers(FetchRuns::FOOTER_RACE)` with 2 requests). It
   races only `.parquet` and `.vortex` paths for blocks in the last 2 MiB
   (`FetchRuns::FOOTER_BYTES`) when intent is `None` or `ReadIntent::Latency`.

7. **`t4` has no built-in async runtime.** A read awaits its entire plan.
   Widening delays completion by the extra bytes, which the policy must weigh.
   Immediate racing requires no timer because the read future polls all
   racers and drops losers.

   Timer-driven features—late straggler racing and
   `CacheBuilder::with_in_flight_wait_timeout`—need a timer source. Callers
   supply a sleep closure via `CacheBuilder::with_sleep`, or use the virtual
   timer from `CacheBuilder::with_simulation`. `with_straggler_quantile(Some(q))`
   and `with_in_flight_wait_timeout` fail at build time without `with_sleep` or
   `with_simulation`. `with_simulation` alone supplies the virtual timer for
   timeouts and explicit `with_straggler_quantile(Some(q))` late races, and
   leaves late racing off by default. `with_sleep` overrides the simulation
   timer and defaults to `with_straggler_quantile(Some(0.9))`.
   `with_straggler_quantile(None)` requires no timer, disables late races, and
   keeps any configured timer for timeouts. If future work
   adds asynchronous background widening, `t4` accepts a caller-supplied
   spawner and owns no executor.

8. **A slow GET can trigger one late race.** The delay in
   `PlannedGet::with_late_race(after)` starts at dispatch. The first poll
   can consume part or all of the delay. At the deadline, the late request
   asks only for bytes that the first request still owes. The first request
   to deliver those bytes wins. Each request measures time to first byte
   from its own dispatch. A late winner excludes the delay before dispatch.

   `BodyBounds` (`src/cache/network/mod.rs`) enforces exact byte length on
   every stream and rejects truncated EOF (`BodyError::Short`). It also rejects
   more than 64 consecutive empty chunks (`BodyError::Stalled`) and excess
   bytes (`BodyError::Oversized`). On `BodyError::Oversized`, the primary fetch
   calls `blocks.abort_oversized`. A late straggler request
   (`RangeCollector::collect`) instead records `IoPhase::Failed`
   (`report.failed()`) and returns `None`.

   In `BodyLanding::race`, suppose the primary hits
   `PrimaryFailure::Recoverable` (a transport error or short EOF) while `late`
   runs in flight. The GET then awaits `late` to complete the suffix and does
   not fail immediately. `PrimaryFailure::Fatal` (oversized chunk, stalled empty
   pieces, or cache landing error) fails immediately. When `Either::Right`
   (`late`) wins, `BodyLanding::race` resets `landing` and `waited` to
   `Duration::ZERO` before it lands the suffix and reports `IoPhase::Landed`.
   That reset excludes primary queue wait and primary chunk-landing time.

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

9. **Policies learn from `IoEvent`.** Cache-scheduled network GETs and drive
   reads report lifecycle events to `ReadPolicy::on_io`, while direct
   `ObjectStore` forwards bypass `IoReport`. `Io::DiskRead`
   (`{ drive, bytes }`) emits `Started` and then `Finished`, `Failed`, or
   `Cancelled`. `Io::Get` (`{ path, bytes, racer }`) emits `Started`,
   `Answered` (when the store returns the stream, before body polls), and
   `Finished` plus `Landed` (or `Failed` / `Cancelled`). On shared clients, if
   a caller cancels a read early, the client discards queued `DiskRead` events
   without a terminal event.

   In `IoPhase::Landed`, `answered` and `received` measure elapsed time from
   dispatch to stream return and body completion (`received - answered`
   estimates body transfer). The phase also reports chunk-landing time
   (`landing`), total elapsed time (`after`), and queue wait time (`waited`).
   Policies maintain their own internal state over these events.

   Both winners follow the same rule. The cache reports `Finished` and
   `Landed` only after `blocks.finish().await` returns `Ok(())`. On a local
   cache or shared owner, that happens once `FetchedBlocks` commits the blocks
   (for disk blocks, once `DiskWriter` accepts them). On a shared client,
   `ClientFetch::finish` also returns `Ok(())` when a byte-complete fetch loses
   the owner connection during `Commit`. Any failure or cancellation during
   block landing or `blocks.finish()` produces `Failed` or `Cancelled`.

   `IoReport::drop` catches foreign `ReadPolicy::on_io` panics via
   `catch_foreign_unwind`. A policy panic during drop (when losing racers drop
   or on unwind after `answered()`) therefore cannot double-panic.
   On disk reads, `TierWork::queue_page_read` acquires the output buffer before
   `IoReport::start` and reports synchronous `read_pages` errors via
   `IoPhase::Failed` rather than `IoPhase::Cancelled`.

10. **`CacheBuilder<T>` exposes declarative straggler and footer-racing
    controls.** `CacheBuilder::build` checks whether the caller supplied a
    `with_sleep` timer, installs the simulation timer otherwise, and resolves
    the read policy. Without `with_sleep`, late racing defaults to
    `None` (`FetchRuns::default()`), even when `with_simulation` supplies a
    virtual timer. With `with_sleep`, late racing defaults to `Some(0.9)`
    (`RaceStragglers::at(0.9)`). `with_straggler_quantile(None)` requires no
    timer, disables late racing, and keeps any configured timer for timeouts.
    Workspace-internal tests can override the policy via `__internal`
    `with_read_policy`, which cannot combine with an explicit quantile or
    enabled footer racing.

    - Normal and `ReadIntent::Latency` reads split runs at 4 MiB and send each
      GET once initially. `with_straggler_quantile(Some(q))` (strictly between
      `0.0` and `1.0`) requires `with_sleep` or `with_simulation` and races
      stragglers late at quantile `q`.
    - `ReadIntent::Throughput`, `ReadIntent::Warm`, and `ReadIntent::Bypass`
      reads split planned runs into GETs of at most 32 MiB
      (`FetchRuns::BULK_GET_MOST`) with no racing.
    - Footer racing stays opt-in (`with_footer_racing(true)`) so workloads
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
    `CacheBuilder::with_network_bytes_in_flight(u64)` sets the positive soft
    in-flight GET byte cap (`src/cache/network/get_queue/`). It defaults to
    200,000,000 bytes (200 MB, matching 50 Gbit/s for 32 ms). Faster NICs
    require a higher byte budget.

    `GetQueue` counts each primary and parallel racer's bytes against the cap
    from `with_network_bytes_in_flight`. Requests beyond the cap wait in FIFO
    order and report queue delay in `IoPhase::Landed::waited`.
    `QueueState::has_room` admits an oversized GET whenever unfrozen in-flight
    bytes are zero, even if frozen GETs stay open. Late racers bypass the cap
    so queuing does not delay straggler recovery.

    Queued single-request GETs for adjacent bytes of the same file version
    merge up to `min(4 MiB, cap)` by default. Workspace-internal `__internal`
    `with_waiting_gets_merged(up_to)` overrides this limit, and `0` disables
    merges. The queue keeps GETs with a late race separate from GETs without
    one. Without `with_sleep` or `with_simulation`, the queue treats every
    `late_race` as `None`.

    The queue waits until the full span fits. For merged GETs,
    `ReadPolicy::merged_late_race` lets `RaceStragglers` recompute the delay
    for the merged byte span, while the default keeps the earliest member
    delay. The waiter with the highest byte range sends the GET, while
    `JoinedParts` buffers up to 256 zero-copy `Bytes` slices per peer before it
    coalesces. `JoinedParts::hand_all()` defers handoff until the merged fetch
    completes (with active `late` suffix recovery), passes `BodyBounds`, and
    finishes `blocks.finish().await`. If the merged fetch fails or cancels
    before commit, `JoinedPart::drop` delivers `Handed::Never`
    (`JoinedOutcome::Abandoned`). Joined peers therefore never receive
    unvalidated partial slices and instead re-enter the queue.

    **Direct-read rebasing, multi-range coalescing, and telemetry:**
    - **Direct `ReadOutput` rebasing near `u64::MAX`:** `RangeCollector::collect`
      (`src/cache/network/mod.rs`) rebases `ReadOutput` by
      `base = PageAlign::down(range.start)` and allocates
      `ReadOutput::new((range.start - base)..(range.end - base))`. Direct,
      bypass, and late reads near `u64::MAX` therefore preserve
      `ptr % 4096 == range.start % 4096` and never overflow `u64` page-end
      alignment.
    - **Multi-range coalescing and copy-out:** `RemoteFile::read_ranges`,
      `FileHandle::read_ranges`, and strong-ETag `T4Caching::get_ranges` use
      engine-native `ReadSpans` batches and `O(touched blocks)` planning.
      `ReadSpans` merges ranges whose 4 KiB page windows overlap or touch and
      keeps exact outer caller byte boundaries. Untagged and weak-ETag
      `T4Caching::get_ranges` (`UntaggedSpans`) coalesce gaps up to
      `OBJECT_STORE_COALESCE_DEFAULT` (`1 MiB`) and route through
      `Network::fetch_direct`. `T4Caching::get_range` without a cacheable strong
      ETag (and `Ok(None)` fallbacks) also routes through
      `Network::fetch_direct`. Untagged `get_opts` forwards directly to the
      inner store without `GetQueue` or its telemetry, along with `get_opts`
      `Ok(None)` and `Precondition` retries. `get_range` forwards directly only
      on invalid ranges or `Precondition` retries. When
      `with_zero_copy_min_bytes` is nonzero, `read_ranges` and `get_ranges` copy
      split sub-slices shorter than `zero_copy_min_bytes` via
      `ReadOutput::copy_slice` into compact 4 KiB page-offset-aligned buffers.
      For cold-landed blocks larger than 64 KiB, sub-slices up to 64 KiB always
      copy out when `zero_copy_min_bytes <= 64 KiB`. Uncoalesced single ranges
      and exact-span duplicates avoid a second copy. If allocation fails, the
      cache keeps the original slice.
    - **Remote network telemetry (`CacheStats`):** `GetQueue` maintains
      lock-free atomic counters (`remote_gets` per started racer, and
      `remote_bytes` flushed once on `ReceivedBytes::drop`).
      `RemoteCache::stats()` and `T4Caching::stats()` expose them as
      `remote_gets()` and `remote_bytes_read()`. Both counters include bypass
      reads, racers, and untagged or uncacheable `get_range`/`get_ranges`
      fetches routed through `Network::fetch_direct`. They exclude requests
      that `T4Caching` forwards directly to the inner store.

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
    - A frozen GET keeps its HTTP stream open, while admission omits its byte
      cost from `unfrozen`. When a frozen GET resumes progress, it adds its
      byte cost back to `unfrozen`. The cap therefore acts as a soft admission
      limit. If frozen waves resume alongside an active wave and each wave fits
      `cap`, `K` waves stream up to `K * cap` bytes together.
      `QueueState::has_room` admits a waiting GET when `unfrozen + bytes <= cap`.
      It also admits a single GET larger than `cap` whenever `unfrozen` charge
      is zero, even if another oversized GET stays frozen.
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

Crate-root `t4::ReadIntent` (`#[non_exhaustive]`) is stable public API.
The `unstable-placement-policy` feature exposes `t4::policy`
(`PlacementPolicy`, `Admit`, and 11 supporting types). `ReadPolicy`,
`LocatedRead`, `BlockSource`, `ReadPlan`, and `PlannedGet` are
workspace-internal behind `__internal` (`src/cache/policy/mod.rs` and
`src/cache/policy/read.rs`):

```rust
// Public at crate root (`t4::ReadIntent`):
#[non_exhaustive]
pub enum ReadIntent {
    Latency,
    Throughput,
    Warm,
    Bypass,
}

// Public behind `unstable-placement-policy` (`t4::policy`):
pub trait PlacementPolicy: Send + Sync {
    fn on_memory_hit(&self, chunk: ChunkId, read: &BlockRead<'_>);
    fn on_disk_hit(&self, chunk: ChunkId, read: &BlockRead<'_>) -> DiskHit;
    fn bypasses_cold_read(&self, read: Range<u64>, intent: Option<ReadIntent>) -> bool {
        let _ = (read, intent);
        false
    }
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

// Workspace-internal (`__internal`):
pub trait ReadPolicy: Send + Sync {
    fn plan(&self, read: &LocatedRead<'_>) -> ReadPlan;
    fn merged_late_race(&self, merged_bytes: u64, earliest: Duration) -> Duration {
        let _ = merged_bytes;
        earliest
    }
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
  from a fixed in-flight byte budget (`with_network_bytes_in_flight`, 200 MB
  default). Large GETs (such as 4 MiB Parquet requests) hold connections longer
  than 1 MiB GETs. A pure byte cap can therefore under-fill the NIC and queue
  large GETs unnecessarily.
- **Online network estimation:** `GetQueue` currently takes a static byte cap
  from `CacheBuilder::with_network_bytes_in_flight` (200 MB default). An
  adaptive estimator can learn link rate and unloaded latency from `IoEvent`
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
| `src/cache/policy/mod.rs` | `PlacementPolicy` (`bypasses_cold_read`), `BlockRead`, `BlockWrite`, `Admit`, `TierSizes` (`unstable-placement-policy`), and internal `FixedPlacementPolicy` | yes |
| `src/cache/policy/read.rs` | Public crate-root `ReadIntent` (`Latency`, `Throughput`, `Warm`, `Bypass`), plus internal `ReadPolicy`, `LocatedRead`, `ValidatedReadPlan`, `ReadPlan`, `PlannedGet`, `IoEvent`, `FetchRuns` (`NORMAL_GET_MOST = 4 MiB`, `BULK_GET_MOST = 32 MiB`) | yes |
| `src/cache/policy/stragglers.rs` | Internal `RaceStragglers` adaptive quantile late-race policy | yes |
| `src/cache/io_report.rs` | `IoReport` lifecycle reporting to `ReadPolicy::on_io` with unwind-safe `Drop` | yes |
| `src/cache/network/mod.rs` | `Network`, `BodyBounds`, `RangeCollector::collect` (`u64::MAX` rebasing) | yes |
| `src/cache/network/get.rs` | `BodyLanding`, `BodyBounds` validation, immediate racing (`first_answer`), late straggler racing (`late_answer`), active `late` fallback, and `Either::Right` duration reset | yes |
| `src/cache/network/get_queue/` | `GetQueue` byte-in-flight cap, FIFO admission, adjacent GET merging with post-commit `JoinedParts` handoff, per-`ActiveGet` stall freezing, and `remote_gets`/`remote_bytes` counters | yes |
| `src/cache/stats.rs` | `CacheStats` lock-free network telemetry (`remote_gets`, `remote_bytes_read`) | yes |
| `src/cache/t4_caching/` | `CacheBuilder` (`with_straggler_quantile`, `with_footer_racing`, `with_network_bytes_in_flight`, `with_bypass_below`), `T4Caching` (`GetOptions::extensions` intent, strong-ETag `get_ranges`, `Cache::fetch_direct`), `FileHandle::{read, read_ranges}`, `RemoteCache`, `RemoteFile::{read, read_ranges}` | yes |
| `src/cache/cache_stores/mod.rs` | `CacheStore::start_read_ranges`, `StoreRound::drive`, `StoreRound::plan_gets`, and `StoreRound::wait_for_fetches` fetch-round coordination | yes |
| `src/cache/storage/cache_store/` | `LocatedRead` construction, `TierWork` overlap, stale widened race-join GET skips, `Admit::Bypass` exact-range runs, `Admit::Discard` zero-copy pass-through, `retry` | yes |
| `src/cache/storage/in_flight/mod.rs` | `InFlight`, `FetchClaim`, `BlockFetch::try_join` join-threshold guard, and `WaitBatch` timeout recovery | yes |
| `src/cache/storage/index/` | `ReadSpans` (`spans.rs`) and `ReadPlan::sparse` (`O(touched blocks)` planning). Multi-chunk index entries for mirrored disk blocks remain future work | partial |
