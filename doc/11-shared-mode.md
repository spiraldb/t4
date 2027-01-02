# 11 — Shared mode: one cache, several processes

Status: built on Linux, macOS, and FreeBSD (with `getpeereid` coordination on NetBSD and other BSD targets).

Several processes on one machine can share a single cache—for example,
Spiral's desktop Studio host and `spiral connect`
(`archive/10-spiral-integration.md`, decision 8). The process that acquires
the exclusive `flock` on the cache files owns the cache and serves other
processes. Other processes connect as clients: they read cached blocks from
the owner and fetch missing blocks themselves using their own credentials.

```text
 owner process                                    client process
 +--------------------------------+   socket     +--------------------------+
 | fetch half (T4Caching /        |  (control)   | fetch half (T4Caching /  |
 |   RemoteCache)                 |<------------>|   RemoteCache)           |
 |   | direct calls               |              |   | calls over socket    |
 |   v                            |              |   v                      |
 | storage half (ObjectCache):    |   region     | region: read outputs,    |
 |  index, tiers, policy,         |<============>|  staged fetched blocks   |
 |  eviction, blocks in flight    | (value bytes)|                          |
 +---------------+----------------+              +-------------+------------+
                 |                                              |
      cache files, flock                         GETs with its own credentials
```

**Prerequisites:** Shared mode (`CacheBuilder::with_multiprocess_sharing`)
runs on Unix only and requires at least one disk file. `CacheBuilder::build`
rejects memory-only shared mode and rejects shared mode with
`CacheBuilder::with_simulation`, both with `Error::InvalidArgument`.

An earlier key-value prototype (`doc/02-multi-process.md`, removed in
`45a0009`) used a separate `t4-server` daemon. Shared mode keeps its file
lock, addressing scheme, handshake, and shared-memory region, but drops the
separate daemon. A daemon cannot hold per-process remote credentials (such as
Spiral's `ManagedStore`), and an idle-exiting daemon drops warm cache state
(`03-cache.md`, decision 9).

## Terms

| Term | Definition |
|---|---|
| **Owner** | The process holding the exclusive `flock` on the cache files. It runs both storage and fetch halves and serves clients. |
| **Client** | A process whose open finds the cache files locked. It runs the fetch half and communicates with the owner. |
| **Storage half** | Owner-only components: `ObjectCache`, index, memory and disk tiers, chunk tables, `PlacementPolicy`, eviction, and `InFlight` |
| **Fetch half** | Per-process components: `T4Caching` / `RemoteCache`, `ReadPolicy`, `GetQueue`, and GET racing |
| **Region** | A 1 GiB client-allocated shared memory mapping shared with the owner for read outputs and staged fetch bytes |
| **Claim** | Ownership of an `InFlight` slot for an absent block so one process coordinates its primary fill |
| **Landing** | Temporary storage where fetched bytes accumulate before the storage half commits them |

## Decisions

1. **The lock holder owns and serves the cache.** Building a cache acquires
   an exclusive `flock` on every cache file for the lifetime of the cache.
   Without sharing, a second process fails with `Error::Busy`. With
   `CacheBuilder::with_multiprocess_sharing`, the lock holder listens on a
   dedicated `"t4-owner"` thread and serves its own reads in-process without
   crossing a socket. Later processes that encounter `Error::Busy` connect to
   the owner as clients. There is no separate server binary, no `fork`, and
   no idle timeout.

2. **Storage and fetch halves split behind `CacheStore`.** The owner runs
   both halves, while a client runs only the fetch half. Both reach the
   storage half through `CacheStore` (`src/cache/cache_stores/mod.rs`).
   `InProcessCacheStore` makes direct calls, whereas `SharedCacheStore` uses
   direct calls when it owns the cache or socket RPC while acting as a client.

   Core `CacheStore` read flow:
   - **Start read (`start_read_ranges`):** Resolves the file
     version (minted once by the owner so `GetQueue` merge keys agree across
     processes). One `StartRead` carries `ReadSpans` `spans` for single-range
     reads and sparse multi-range batches (`RemoteFile::read_ranges`,
     `FileHandle::read_ranges`, strong-ETag `get_ranges`). `ReadSpans` merges
     ranges whose 4 KiB page windows overlap or touch and keeps exact outer
     caller byte boundaries. It serves resident memory and disk hits (zero-copy for
     owner single-block memory hits, packed into one output `RegionSpan` for
     clients) and returns a `StoreRound`. `StoreRound::drive` then runs each
     round (`plan_gets`), polls active fetches alongside `ended` via
     `wait_for_fetches`, and loops on `RoundEnd::Retry`. When a client lacks a
     shared region (`!owner.has_region()`), `ClientRead::start` short-circuits
     locally without socket read IPC. `KnownSize` and retirement barriers stay
     active.
   - **Plan and claim (`plan_gets`).** `TierWork::locate` gathers block
     sources into a `LocatedRun` that holds claims in `HeldRun`. The caller's
     fetch half runs `ReadPolicy::plan` locally (`LocatedRun::planned_by`)
     and passes the plan to `TierWork::take_gets`. Before it sends `TakeGets`,
     the client checks `ClientFrame::plan_fits(&plan) && read.accepts(&plan)`.
     If a custom policy returns an invalid or `> 4 MiB` plan, the client falls
     back locally to `FetchRuns::default()` and keeps its session.

     On the wire, `FrameReceiver` rejects client frames above
     `ClientFrame::MAX_BODY_BYTES` (`4 MiB`) with `InvalidData` and closes
     the session. For decoded
     `TakeGets` plans, the owner checks `LocatedRead::accepts`
     (`ValidatedReadPlan::validate`) in `O(gets log gets + sources)` time
     before it touches block ranges. Invalid or out-of-bounds decoded plans
     fall back to `FetchRuns::default()`.
   - **Land, commit, and abandon (`CacheStoreFetch`).** As the last byte of
     each interior block arrives during `Land` or `LandStaged`,
     `FetchedBlocks::land` settles that block. A memory hit or a disk write can
     therefore occur before the GET ends. The final block settles only in
     `Commit` (`FetchedBlocks::finish`) after length validation.

     On clients, `ClientFetch::finish` checks
     `self.landed == range.end - range.start` before it sends `Commit`. It
     returns `Err(InvalidData)` on a truncated fetch even if the session sees
     `owner_gone` or the owner disconnects. A failed `Commit` RPC returns
     `Ok(())` only when the fetch is byte-complete. A failed or abandoned GET
     leaves incomplete blocks uncached. On retries, the owner sends
     `OwnerFrame::Retry` with `NextStep` (`Plan` or `Fetch`) to the client
     fetch half.
   - **Disk events.** The owner sends the read number with each
     `OwnerFrame::DiskRead`. The client reader queues up to 4096 events per
     active read and wakes its task through `WakerRelay`. The task calls
     `ReadPolicy::on_io` in wire order as it polls each read RPC. It delivers
     all events before the corresponding reply reaches the caller. A blocked
     callback leaves the socket reader free to process other replies and
     release spans. The client discards late events after `EndRead`.
   - **Placement policy:** `PlacementPolicy` executes exclusively inside the
     owner. Each read's `ReadIntent` travels with `StartRead`.

   Other `CacheStore` operations in shared mode:
   - **`shutdown().await`** drains the disk tier on the owner. A client
     unconditionally calls `sync_forgets().await` on all Unix builds, even
     without `object-store`, for a best-effort retirement flush. If an owner is
     unreachable, `sync_forgets()` stops after one reconnect probe and
     `shutdown()` can still return `Ok(())`. If the client takes ownership
     during that flush, it also drains the disk tier. Otherwise, the client
     disconnects and stops regular read sessions.

     After shutdown, a barrier for unconfirmed retirements can still call
     `deliver_once`. The worker opens a temporary connection without a shared
     region to the owner, waits for the barrier reply, and disconnects. It
     never publishes a session or attempts to take the file lock.
   - **`try_read_memory` and `try_read_resident_block`:** Both methods return
     `None` on clients because clients have no shared memory pool access. On
     the owner, single-block memory hits return zero-copy `Bytes` under
     `CallerPins` when `len >= zero_copy_min_bytes`
     (`CacheBuilder::with_zero_copy_min_bytes`, default `0`) and pin reserve
     permits. Shorter slices copy into a page-aligned `ReadOutput`.
   - **`admit_written` (write-through):** The owner admits written bytes
     locally. `ObjectCache::admit_written` runs only on an in-process cache or
     the shared owner. On `RemoteCache::admit_committed`, shared clients skip
     block admission, sum piece lengths, and queue retirement of superseded
     keys on the owner. They run best-effort `sync_forgets()` confirmation when
     an owner is reachable.

     Cacheable `ObjectVersion::Tag` writes send `ExceptVersion { e_tag, size }`
     for `path`. When `path.len() <= 1,023`, they also send `All` for the
     immutable key. `ObjectVersion::Immutable`, `ObjectVersion::Uncached`, and
     over-limit writes send `All` for each cacheable key (tagged only at 1,024
     bytes, none above 1,024 bytes). In `T4Caching` (`put_opts` and
     `put_multipart_opts`), connected clients skip payload staging and block
     admission but still queue `ForgetPath` retirement on the owner.
   - **`forget_path` and `forget_all_paths`:** The owner retires matching
     entries from its local `PathTable` directly. Connected clients send
     `ClientFrame::ForgetPath` (`All`, `OnlyETag`, `ExceptETag`, or
     `ExceptVersion`) and `ClientFrame::ForgetAllPaths`. Writes, deletes,
     conditional invalidations, and `invalidate` / `invalidate_all` on both
     front ends therefore retire owner mappings in wire order before later
     reads. Both `forget_path` and `sync_forgets` work across all Unix builds
     (even `--no-default-features`) and unify `RemoteCache` and `T4Caching`
     retirement flushes.
   - **`Admit::Bypass` and `ReadIntent::Bypass`:** Shared mode supports both
     `Admit::Bypass` and `ReadIntent::Bypass` (wire tag `4` in protocol
     version 13). Under `ReadIntent::Bypass`, the owner serves resident memory
     hits, disk hits, log-restored disk versions, and active fills. Default
     `ClockPolicy` leaves CLOCK reference bits unchanged, keeps warm disk hits
     unpromoted (`DiskHit::Stay`), and bypasses cold blocks. A custom
     `PlacementPolicy` (`unstable-placement-policy`) receives
     `ReadIntent::Bypass` on the owner and chooses admission and promotion.
     When
     `PlacementPolicy::bypasses_cold_read` returns `true`, the owner skips
     `PersistenceLog::changes` before any path eviction (`!has_evicted()`).
     After a path eviction, it still restores any matching persisted version
     from the log first. If no live, persisted, or active fill matches, the
     owner skips `PathTable::provisional` staging, mints zero
     `FileVersionId`s, and replies `OwnerFrame::Bypass`.

     The client routes `ReadFallback::Bypass(spans)` through
     `Cache::fetch_direct`. That path preserves version checks (`T4Caching`
     `If-Match` and `Precondition` retries, or `RemoteStorage::get`
     `version: Option<&str>`), metadata capture, and 4 KiB page-offset
     alignment. Other cold asked blocks with `Admit::Bypass` also issue
     exact-range GETs and claim no shared `InFlight` slots.
   - **`with_in_flight_wait_timeout`:** The active owner's configured timeout
     governs shared `InFlight` block waits. A client's timeout applies to
     shared waits only after it takes over ownership. Each process's own
     timeout always governs its local `GetQueue` stall recovery.

3. **Each process fetches with its own credentials.** A claim records the
   placement decision (`Admit::Memory`, `Admit::Disk`, or `Admit::Discard`).
   `Admit::Bypass` takes no claim. Every claimed block—including
   `Admit::Discard`—commits to the owner so waiting readers across processes
   receive its bytes without refetching. Credentials never leave the client
   process.

4. **One shared claim coordinates each absent block across processes.**
   `InFlight` lives in the owner. The first reader across any process claims an
   absent block, and other readers under default policies wait on that claim.
   The claimant issues the primary GET, plus at most one late backup GET under
   `RaceStragglers`. A custom `ReadPolicy` in any process can also join an
   active claim with extra racers (`race > requests`). If a client disconnects,
   the owner drops its read tasks and abandons its uncommitted claims so other
   readers retry.

5. **Control runs over a Unix socket, and bulk bytes move in a shared
   region.**
   - **Framing, inbox caps, open reads, and timeouts:** Each frame carries an
     8-byte little-endian length prefix before the payload
     (`shared/protocol/frames/`). `FrameSocket::MOST_BYTES` bounds incoming
     owner frames at 2 GiB (for fallback inline read outputs). The owner caps
     incoming client frames in `ClientSession::serve_reads` at `4 MiB`
     (`MOST_CLIENT_FRAME_BYTES`). Per-session queued read-inbox hard caps are
     `ClientReads::MAX_QUEUED_INBOX_FRAMES = 4,096` and
     `ClientReads::MAX_QUEUED_INBOX_BYTES = 32 MiB`.
     `ClientReads::is_inbox_backpressured()` trips at half those caps
     (`2,048` frames or `16 MiB`).

     Once `ServedRead::land` finishes a round (`Finish` plus all open fetches
     settled), `ReadFrames::close_round()` sets `round_closed = true` (reopened
     only on `RoundEnd::Retry`). It fails immediately with
     `ReadFrames::AFTER_ROUND` if extra frames already sit in the queue.
     `ReadInbox::deliver` checks `frames.round_closed` before
     `QueuedFrameCharge::reserve` and rejects unsolicited post-round frames
     immediately before they accumulate or trip session-wide backpressure.

     `MAX_OPEN_READS = 256` bounds concurrent open reads. Clients enforce `256`
     as a soft limit and fall back to remote. The owner enforces it as a hard
     per-session limit and closes the session if a client exceeds it. Requests
     carry monotonic call numbers and complete out of order. `FrameReceiver`
     allocates `64 KiB` (`READ_AHEAD`) initially and grows incrementally as
     bytes arrive. It never pre-allocates declared lengths.

     `CallTable::check_progress` separates armed calls (`StartRead`,
     `TakeGets`, `Commit`, `KnownSize`, `Oversized`) from unarmed `Finish`
     calls. After `30 s` of socket silence while only unarmed calls wait, it
     sends an armed empty-path `KnownSize` probe. `FrameSocket::IO_TIMEOUT`
     (`30 s`) also bounds stalled writes and incomplete frames
     (`check_incomplete_frame`). `OwnerFramesShutdown` runs on drop after a
     client disconnect, a reader-thread panic, or `OwnerConnection::CALL_TIMEOUT`
     (`30 s` of silence during an armed call). Its drop handler calls
     `calls.fail_all()` and `frames.shut_down()` unwind-safely.
   - **Read protocol:**
     - `StartRead` carries the path, tag, size, canonical
       `spans: Vec<Range<u64>>`, intent, and optional output span. Intent tags
       map `None = 0`, `Latency = 1`, `Throughput = 2`, `Warm = 3`, and
       `Bypass = 4`. `ReadSpans` merges ranges whose 4 KiB page windows overlap
       or touch, and each merged span keeps its exact outer caller byte
       boundaries. Both peers validate that strict 4 KiB page-window gap via
       `ClientFrame::output_len` (non-empty, sorted,
       `PageAlign::up(prev.end) < PageAlign::down(next.start)`). Total padded
       output stays within `MOST_READ_BYTES` (`1 GiB`), and the frame body
       stays within `4 MiB`. The owner returns one of four replies.
       - `Started` supplies a file version and either `NextStep::Plan(LocatedRun)` or `NextStep::Fetch`. `ClientRead::start` verifies `version.size() == size`, and `ClientOutput::extract` checks exact byte extents across all spans. On a truncated reply or failed owner round, `Cache::read_through_slow` or `Cache::read_ranges_miss` falls back cleanly. `RemoteFile`, `FileHandle`, `T4Caching::get_range`, and `T4Caching::get_ranges` route `Ok(None)` fallbacks (and uncacheable or untagged range reads) through `Network::fetch_direct`. Untagged `get_opts` forwards directly to the inner store without `GetQueue` or its telemetry, along with `get_opts` `Ok(None)` and `Precondition` retries. `get_range` forwards directly only on invalid ranges or `Precondition` retries.
       - `Bypass` requests direct GETs for the exact spans. The client routes them through `Cache::fetch_direct` and retains the version condition and page offset.
       - `Uncacheable` leaves the fallback to the adapter.
       - `Failed` reports a read error.
     - `TakeGets` sends the client's `ReadPlan` for one run. The owner
       returns `Next` with another run or all fetches for the round.
     - `Land` and `LandStaged` stream fetched bytes, and `Abandon` reports a
       failed GET (none expect a reply). `ClientFetch::land` emits `LandStaged`
       at complete `1 MiB` (`BLOCK_SIZE`) boundaries plus one final tail frame
       when `self.landed == expected` to bound frame count per fetch. When the
       region lacks space, `ClientFetch::land` splits inline `Land` payloads
       into pieces of at most `1 MiB` (`BLOCK_SIZE`).

       `FrameSender` hard caps are `MAX_QUEUED_FRAMES = 4,096` and
       `MAX_QUEUED_BYTES = 32 MiB`. Bulk `Land` and `LandStaged` traffic
       backpressures at half (`2,048` frames or `16 MiB` via `has_bulk_room`)
       and reserves the upper half for control frames. The owner settles
       complete interior blocks before `Commit`. `Commit` checks the GET
       length, settles the final block, and returns the result in `Committed`.
     - `ReadNumber::abort_oversized` sends `Oversized` when an oversized remote
       response arrives on a merged GET or after the first block settles. The
       owner aborts the read task, retires the version
       (`retire_oversized_fetch`), and replies `OwnerFrame::Failed`. Before it
       awaits the RPC, `ReadNumber::abort_oversized` arms a `PendingAbort`
       drop guard. If the future drops at `.await` on owner disconnect, sibling
       error, or caller cancellation, or receives anything other than
       `OwnerFrame::Failed`, `PendingAbort::drop` calls
       `owner.retire_unacknowledged(path)`. That guard retires directly on a
       local takeover or records `OwnedPathRetirement::All` in
       `ClientRetirements` across all Unix builds.

       When `ClientSession::serve_reads` exits on `self.stopping`, send error,
       or backpressured peer close (`!poll_incoming`), it calls
       `frames.fill_queued(MOST_CLIENT_FRAME_BYTES)` before
       `drain_closing_retirements`. On clean EOF or a socket read error from
       `frames.fill()`, it calls `drain_closing_retirements` directly. Those
       drains apply buffered `ForgetPath`, `ForgetAllPaths`, and `Oversized`
       frames in wire order before session exit or log persistence.
     - `Finish` pipelines with `StartRead` (or follows `Retry`). Once tier work
       and fetches settle, the owner replies with `Retry`,
       `Served { call, bytes }`, `ServedInSpan { call }`, or `Failed`.
     - `EndRead` synchronously drops any still-live read task and its claims on
       the owner in wire order. Each session caps unshared heap outputs
       (`output: None`) at `ClientReads::MAX_HEAP_OUTPUT_BYTES = 32 MiB`.
       `HeapOutputGuard` reserves the page-rounded total across all spans from
       `ClientFrame::output_len` and shares that reservation across every
       `ReadOutput` and outbound frame. For multi-span heap replies,
       `PartialRead::into_span_bytes` extracts the canonical span `Bytes` slices
       with zero second packing allocation. `OwnerFrame::served_spans` builds
       one `Outbound` `SERVED` wire frame (`Outbound::with_spans`) for
       scatter-gather `IoSlice` writes. `ClientSession` drains outbound frames
       with `ClientReads::take_outbound` and sends them through
       `FrameSocket::send_parts`. That `Outbound` frame holds `HeapOutputGuard`
       until `ClientSession` drops the sent batch. An in-flight disk read or
       queued reply can hold its reservation past `Ended` until the last
       `Arc<HeapOutputGuard>` drops.
       The owner returns `Ended` once all buffers that reference the read's
       shared-region spans drop.
     - `KnownSize` queries the owner's cached file size for a path with an
       optional `e_tag` (protocol version 10). When `e_tag` is present
       (`RemoteCache::known_size`), the owner returns a size only if the cached
       tag matches. When `e_tag` is `None` (`T4Caching::known_size` or an
       empty-path barrier), the owner matches by path alone.
     - `ForgetPath` and `ForgetAllPaths` retire entries in the owner's
       `PathTable` and persistence log in wire order. The owner resolves
       versions after it processes the control frames in a batch. A retirement
       also blocks publication of the retired version by an earlier read
       in that batch.

       The client combines retirements by path up to `with_max_tracked_paths`.
       Path-count overflow clears the per-path map and collapses it to
       `ForgetAllPaths` for both wire replay and local takeover. A new
       connection replays unconfirmed retirements before the first request. If
       the wire replay exceeds `ClientRetirements::MAX_COALESCED_REPLAY_BYTES`
       (`8 MiB`), the client sends `ForgetAllPaths` on the wire only. It keeps
       the per-path map intact so local takeover (`flush_to_local`) still
       applies per-path retirements selectively before it serves reads.

       After local admission, the client attaches the connection number and
       retirement generation to the call. A valid `StartRead` (`Started`,
       `Bypass`, `Uncacheable`, or `Failed`) or `KnownSize` reply confirms that
       generation on that connection. A size reply with no match also counts.
       A local refusal or disconnect confirms nothing.

       After a replacement connection replays the outbox, replies on the
       previous connection cannot confirm that replay. A barrier follows
       the replacement until the owner confirms the target generation or
       the client takes ownership. If no owner answers, the next barrier
       can retry immediately.

       Both `list` and `list_with_offset` synchronize retirements once per
       ready batch before they yield its items. The client synchronizes once per
       `list_with_delimiter` result. `T4Caching::{invalidate, invalidate_all}`,
       `RemoteCache::{invalidate, invalidate_all}`, and `delete_stream`
       synchronize via `sync_forgets().await`. Whenever `FileHandle::read` or
       `FileHandle::read_ranges` misses the local resident fast path, it awaits
       `self.store.sync_retirement(&self.file)` first. That flush always runs
       on shared clients and completes before the handle validates ranges or
       returns an empty batch. Empty, invalid
       (`start >= end`), or past-EOF (`start >= size`) reads therefore
       synchronize cross-process retirements on that file before they return
       the error. If retirements remain, an empty-path `KnownSize` request acts
       as a barrier. Otherwise, the client sends no request.
     - `OwnerFrame::Failed` depends on the RPC. On `StartRead`, `TakeGets`, or
       read-round `Finish`, it fails the shared read round so the client falls
       back to a direct remote read. On `Commit`, it returns a wrong-length
       `InvalidData` error with no remote fallback. On `Oversized`, it
       acknowledges owner path retirement and clears `PendingAbort`.
     - Reads over 1 GiB (`MOST_READ_BYTES`) bypass shared mode on the client,
       and the owner rejects them before plan dispatch. `FrameReader::next_step`
       also rejects empty `FetchSpec` ranges and `bytes.end > FileVersion::MAX_SIZE`.
       If a read task ends while its round stays open, `ReadInbox::deliver`
       drops late round frames cleanly. Any malformed frame, post-round frame,
       or other out-of-state frame closes the connection without panics
       (`shared_owner` fuzzes this path).
   - **Shared region (1 GiB, `ClientRegion::BYTES`)**
     For reads, the client creates a shared memory object that cannot shrink.
     It passes the descriptor alongside the descriptor for the cache file.
     - **Linux and FreeBSD:** `memfd_create("t4-region", CLOEXEC | ALLOW_SEALING)`
       seals the mapping with `F_SEAL_SHRINK`, `F_SEAL_GROW`, and
       `F_SEAL_SEAL`. Before it reads the size, the owner checks `F_SEAL_SHRINK`
       on both Linux and FreeBSD. On Linux, it also requires `fstatfs` to report
       `TMPFS_MAGIC`. This excludes `MFD_HUGETLB` descriptors, where an
       unreserved huge-page fault can raise `SIGBUS`.
     - **macOS:** Unlinked POSIX shared memory (`shm_open` + `shm_unlink` +
       `ftruncate`) fixes the size once, and XNU returns `EINVAL` on any
       later `ftruncate`. The owner probes `ftruncate` to the current size
       and rejects any descriptor that accepts it (such as a regular file).
     - **Regionless clients (such as NetBSD and OpenBSD):** A region that
       cannot shrink cannot raise `SIGBUS` in the owner. Where `shm_open`
       accepts same-size `ftruncate`, the owner declines the region
       (`Welcome { region: false }`). Regionless clients skip socket read IPC
       locally (`!owner.has_region()`) and fetch directly. They still coordinate
       `KnownSize` and path retirements over the socket. The owner still
       refuses any unexpected `StartRead` without a region (`Uncacheable`) and
       closes the session if a span arrives without a region.
   - **Span management and active-span exclusivity:** The client allocates
     page-aligned spans first-fit (`FreeSpans`) and merges adjacent freed
     spans. On Linux, the client leaves the first 8 MiB intact
     (`ClientRegion::HOT_BYTES`) for reuse. For a freed span of at least
     2 MiB, `fallocate(PUNCH_HOLE)` releases only the part beyond that prefix.
     On the owner side, `OwnerRegion` tracks every
     in-use span in a `BTreeMap<u64, u64>` (`ActiveOwnerSpan` for read
     outputs, `BorrowedOwnerSpan` for staging copies). It rejects any
     overlapping span via `enter_span`.
   - **Read outputs in spans:** `StartRead` names one packed page-aligned
     output `RegionSpan` that covers the sum of `ReadOutput::padded_len` across
     all canonical spans. The owner carves sequential sub-spans with
     `SpanName::take_output`, fills each via `OwnerRegion::output`, and replies
     `OwnerFrame::ServedInSpan { call }`. In `ClientOutput::extract`,
     `RegionSpan::copy_below()` returns `zero_copy_min_bytes` when
     `free_pages >= max(1, total_pages / 8)`, or `usize::MAX` under SHM reserve
     pressure. `RegionSpan::output_bytes` returns zero-copy `Bytes` that own
     `Arc<RegionSpan>` when `len >= copy_below`.

     Otherwise, `RegionSpan::output_bytes` copies each canonical span directly
     into one page-aligned `ReadOutput` with volatile reads and zero
     double-copy. `ReadSpans::into_ranges` then splits caller ranges and
     applies `zero_copy_min_bytes` per caller slice. Each copy preserves the
     file offset modulo `4 KiB` and releases the caller's span reference
     immediately. If allocation fails, the client returns the shared span
     instead.

     On drop, `ReadNumber` transfers its reference to `LentSpans`.
     `LentSpans` holds that reference until `OwnerFrame::Ended`.
     The last reference returns the span to `FreeSpans` on drop.
   - **Staged fetches in spans:** The client copies incoming GET chunks into
     a staging span and sends `LandStaged`. The owner validates the span and
     remaining byte length. `BorrowedOwnerSpan::copy_staged_into` uses volatile
     reads to copy up to 16 KiB at a time into one reusable buffer.
     Only this private buffer supplies a slice to `FetchedBlocks`. Both
     the output and the cache tier receive the same bytes. An overlap
     with an active span closes the connection.
   - **Inline data:** The sender passes the header and the original
     `Bytes` to the socket as separate slices. A partial write leaves
     an offset in the first frame. The queue counts both parts as one
     frame and charges only the bytes that remain.
   - **Unended spans on disconnect:** A client releases lent spans only upon
     receiving `Ended`. If the connection closes before `Ended`, the owner
     may still read or write those spans. `LentSpans` therefore marks them
     `leave_to_owner` atomically instead of reusing or hole-punching them
     (even if a caller still holds `Bytes` over an output span and drops it
     later). Their memory reclaims once both processes unmap the region.
   - **The owner reads no metadata from shared memory.** All protocol
     metadata travels in socket frames. A client mutating its own mapping can
     corrupt only its own read outputs or blocks it stages, matching the
     same-user trust boundary in decision 8. The owner retains its mapping
     until every drive I/O targeting that region completes.

6. **Addressing and handshake use the first cache file identity.**
   - **Linux:** The owner binds an abstract Unix socket `\0t4/<dev>/<ino>`
     (hex) derived from `fstat` of the first cache file. It needs no cleanup
     and vanishes when the owner closes the socket. Because abstract sockets
     are scoped to a network namespace, clients in another namespace receive
     `Error::Busy`. If another process already holds that abstract name, the
     owner still opens and serves its cache unshared. For any other listener
     error, the owner releases its file locks and reports the error.
   - **macOS (and other non-Linux Unix):** On macOS, the owner binds
     `t4-<dev>-<ino>.sock` inside the user temporary directory from
     `confstr(_CS_DARWIN_USER_TEMP_DIR)`. That `confstr` path ensures desktop
     apps and shells such as `nix` or `sudo` agree even when `$TMPDIR` differs.
     Only the user can write in this directory, and the path stays within the
     104-byte Unix socket limit. Other non-Linux Unix targets (FreeBSD, NetBSD,
     OpenBSD, DragonFly) create a private `t4-<uid>` directory under
     `std::env::temp_dir()` (for example `/tmp/t4-<uid>`) with mode `0o700`.
     `OwnerAddress::ensure_private_dir` checks `symlink_metadata` to confirm
     that the current effective UID owns the directory with zero group or
     other permission bits. If the socket
     directory or address is unavailable, the owner opens unshared local mode.
     Because the owner already holds the file lock, it safely unlinks any stale
     socket file before it binds.
   - **Connection retry loop:** A client that fails `flock` connects to the
     owner. On transient refusal (while an owner starts or shuts down), it
     retries `flock` and `connect` every `10 ms` up to `10 s`. It then returns
     `Error::Busy`.
   - **Handshake (`PROTOCOL_VERSION = 13`):** Both sides apply a 5-second read
     timeout (`Hello::WAIT`) during the handshake. The client sends a
     fixed-size `Hello` frame (`Hello::FRAME_BYTES`) plus `SCM_RIGHTS`
     descriptors for its open read-write handle on the first cache file and
     (optionally) its region. On Linux, the owner receives `SCM_RIGHTS`
     descriptors atomically with `MSG_CMSG_CLOEXEC`. macOS (Darwin XNU) lacks
     `MSG_CMSG_CLOEXEC` on `recvmsg`, so the owner applies `FD_CLOEXEC` via
     `fcntl` immediately after `recvmsg`. On macOS, Rust's
     `std::process::Command` does not set `POSIX_SPAWN_CLOEXEC_DEFAULT`.
     For concurrent handshakes, embedders can use `posix_spawn` with
     `POSIX_SPAWN_CLOEXEC_DEFAULT` or close unneeded descriptors `>= 3` in
     `CommandExt::pre_exec`.

     Because XNU installs every in-flight descriptor before it truncates
     `msg_controllen`, Darwin `FrameSocket` receives reserve room for XNU's
     254-descriptor `AF_UNIX` limit, drain any excess descriptors during
     `Hello`, and reject unexpected descriptors after `Hello`. The owner then
     checks the cache file identity (`fstat`) and write access (`F_GETFL`), and
     replies with `Welcome { version, region }`.

     The `Hello` and `Welcome` formats stay stable across protocol versions.
     Peers with different versions fail with `Error::Busy` at the handshake.

     Version 13 adds `ReadIntent::Bypass` (wire tag `4`).

     Version 12 adds single-RTT multi-range `StartRead` with
     `spans: Vec<Range<u64>>`. `ReadSpans` merges ranges whose 4 KiB page
     windows overlap or touch and keeps exact outer caller byte boundaries.
     Multi-span heap `SERVED` replies stream canonical span `Bytes` slices
     directly via `Outbound` scatter-gather `IoSlice` writes
     (`PartialRead::into_span_bytes`) with zero second packing allocation. Version 12 also packs SHM outputs into
     one `RegionSpan` and drops `asked` from `OwnerFrame::ServedInSpan { call }`.

     Version 11 adds the `Bypass` reply. The owner sends it when
     `PlacementPolicy::bypasses_cold_read` returns `true` and no fill matches
     the cold read. The client fetches the bytes directly.

     Version 10 adds an optional ETag to `KnownSize` queries.
     If the ETag differs, the `KnownSize` reply omits the cached object size.

     Version 9 adds `Oversized` so the owner discards queued read frames before
     it retires a partially settled fetch prefix.
     Version 8 adds the read number to `DiskRead`, allows `TakeGets` to request
     another client `Next(Plan)` step within one round, and rejects earlier peers.
     Version 7 introduced `ForgetPath` and `ForgetAllPaths`. Version 6 refined
     read limits. Version 5 fixed premature span release on disconnect.

     The owner's storage-half tier capacities, disk queue depth, and placement
     policy govern the shared tiers while it lives. A client's storage-tier
     capacities, disk queue depth, and placement policy apply only if it later
     takes over ownership. Client `with_zero_copy_min_bytes`,
     `with_max_tracked_paths` (local `KnownFiles` and `ClientRetirements`
     bounds), and fetch-half settings (`with_straggler_quantile`,
     `with_footer_racing`, `with_network_bytes_in_flight`, and local stall
     timeouts) apply immediately on connected clients.

7. **Owner and session failures fall back to the remote store (except wrong-length `Commit` errors).**
   - **Owner exits or crashes:** In-flight client calls fail and their reads
     fall back to the client's remote store. A later read starts one
     `t4-handoff` worker and awaits the local takeover result. If the lock
     is busy, the read falls back before the worker starts the socket
     handshake. Concurrent reads fall back immediately.

     After a failure, reads defer retries for
     `10 ms`, or `5 s` after a handshake timeout. A retirement barrier
     bypasses this delay and awaits the worker. The client that wins the
     lock becomes the new owner.
     It restores the disk tier from the persistence log within the same boot
     (`13-persistence.md`, decision 5), and other clients reconnect to it.

     Waiting GETs in `GetQueue` tag version IDs with `FileVersionKey`
     (combining the version ID and its connection or local cache source). A
     GET queued under a dead owner therefore never merges with a GET from the
     next owner. A cache transitions from client to owner at most once, so
     the `PlacementPolicy` builder closure runs at most once.
   - **Client exits or crashes:** The owner observes EOF, drops the client's
     read tasks, abandons uncommitted claims, and unmaps the region after all
     in-flight I/O finishes.
   - **Protocol error:** A protocol error closes the connection and triggers
     the same fallback path as owner exit.
   - **macOS lost `shutdown` wakeup and immediate shutdown bells:** On macOS,
     `shutdown(2)` can race with a concurrent socket read on another thread. If
     another descriptor keeps the peer open, the reader can fail to wake. To
     prevent hangs, `OwnerListener` holds only a `Weak<FrameSocket>` per
     session so exiting sessions close the socket, and socket waits re-check
     every second (`FrameSocket::RECHECK`). Owner sessions and client socket
     threads also poll `ShutdownWake` / `ShutdownBell` (`shutdown_wake.rs`)
     alongside the socket (`poll_with_wake` / `wait_to_retry`) to wake
     immediately on shutdown.

8. **Processes share a same-user trust boundary and bounded sessions.**
   Processes running under the same user account trust each other, matching
   existing single-user cache file permissions. Both sides verify peer
   effective UID (`SO_PEERCRED` on Linux, `getpeereid` on macOS, FreeBSD,
   NetBSD, OpenBSD, and DragonFly):
   - Clients verify the owner's UID in `OwnerAddress::connect` and return
     `Error::Busy` on mismatch. A client therefore never sends its cache file
     descriptor to another user's abstract socket on Linux.
   - The owner verifies every incoming peer's effective UID in
     `OwnerAddress::admit_peer` before spawning a `"t4-session"` thread.
   - The owner reaps finished sessions, enforces a cap of
     `MAX_LIVE_SESSIONS = 256`, and backs off `10 ms`
     (`ACCEPT_ERROR_BACKOFF`) on accept errors.
   - The owner validates all structural invariants needed for memory safety
     and cache integrity: frame lengths, active-span exclusivity, bounds
     checks, claim ownership, and commit byte lengths.

9. **`KnownFiles` sizing and lock-free `CacheStats` reflect each process's
   role.**
   - **`KnownFiles` default capacity:** At `CacheBuilder::build`, `t4` computes
     default `KnownFiles` capacity from configured `memory_capacity` and
     `disk_files` (`CacheFiles::disk_chunks`) via
     `ObjectCache::default_tracked_paths`. Every role—in-process, shared owner,
     and connected shared client—therefore defaults to
     `max(65_536, 4 * (memory_chunks + disk_chunks))` and keeps that capacity
     across failover takeover. An explicit `with_max_tracked_paths` fixes the
     limit across all roles.
   - **Lock-free `CacheStats` and `CacheMode`:** Both `RemoteCache::stats()`
     and `T4Caching::stats()` return a 64-byte lock-free `CacheStats` snapshot
     with 12 public getters and no I/O or IPC. `SharedCacheStore::connected()`
     tracks connection state lock-free for `CacheStats::mode()`, which returns
     `CacheMode::{InProcess, SharedOwner, SharedClient, SharedDisconnected}`.
     On `SharedClient` and `SharedDisconnected`, local tier sizes
     (`memory_*`, `disk_*`), `tracked_paths()`, and `evicted_blocks()` report
     `0`. Health flags report `disk_healthy() == true` and
     `persistence_healthy() == true`. Network counters (`remote_gets()` and
     `remote_bytes_read()`) report that process's own remote activity. On
     `SharedOwner`, `stats()` reports local tiers, `tracked_paths()`,
     `evicted_blocks()`, health flags, and the owner's own `remote_gets()` and
     `remote_bytes_read()`.

## Measurements

A shared-mode client adds one IPC round trip per cache-hit read (and batched
commits on cold fetches, where network latency dominates). The owner pays no
IPC overhead for its own reads.

| Client read type | Overhead relative to owner |
|---|---|
| Resident hits or `Admit::Bypass`-only reads | One socket round trip |
| Cold non-bypass reads (widened or not) | Two control round trips (`StartRead` and `TakeGets`) plus batched commits per GET (negligible next to network RTT) |

### Shipped round-trip optimizations

1. **Pipelined `Finish` with `StartRead`:** Pipelining cut hit reads from two
   round trips to one.
2. **Batched socket I/O (`FrameSocket::send_parts`, `FrameReceiver`):** Each
   scatter-gather `sendmsg` call sends up to 1,024 `IoSlice`s (`MOST_SLICES`),
   and `send_all_slices` loops across partial sends. `FrameReceiver` reads up
   to 64 KiB per `read` and wakes the session once per batch.
3. **Direct send and single-thread session loop (`FrameSender`,
   `SessionWaker`):** Callers write to the socket when it has room and fall
   back to `"t4-client-writer"` on backpressure. On macOS, the client sets
   `O_NONBLOCK` after the handshake because XNU ignores `MSG_DONTWAIT` on
   Unix socket sends. The client reader and writer poll the socket and the
   shutdown bell. Each session thread retains incomplete frames in
   `FrameReceiver` until the rest arrive.
4. **Short spin before sleep (`SpinWait::BEFORE_SLEEP = 100 µs`):** A short
   spin avoids deep CPU idle exit latency (such as C6 ~190 µs on Linux VMs)
   during active reads. Idle processes do not spin. `WaitingCall` spins for
   at most `100 µs` only on its first `Pending` poll, so later re-polls do
   not spin again. Spinning is disabled under Shuttle so simulated time
   advances normally.

### Latency progression and bare-metal baseline

*Historical optimization checkpoints (Oct–Nov 2026, `bench/benches/shared_reads.rs`):*

| Platform / Checkpoint | Owner 4 KiB | Owner 1 MiB | Client 4 KiB | Client 1 MiB |
|---|---|---|---|---|
| Apple silicon, initial 2-RTT (30 Oct 2026) | 406 ns | 12.7 µs | 43.0 µs | 56.0 µs |
| Apple silicon, pipelined 1-RTT (30 Oct 2026) | 406 ns | 12.6 µs | 25.1 µs | 35.7 µs |
| Apple silicon, batched + direct send/recv (2 Nov 2026) | ~420 ns | — | 13.9–14.6 µs | — |
| Linux `c7i.8xlarge`, sleep on block (17 Nov 2026) | 1.18–1.26 µs | 42.2–44.6 µs | 21.5–21.9 µs | 363–462 µs |
| Linux `c7i.8xlarge`, `SpinWait` 100 µs (17 Nov 2026) | 1.18–1.26 µs | 42.2–44.6 µs | 8.6–8.8 µs | 53.3–54.7 µs |

*Historical measurements on `c8gd.metal-24xl` (Graviton4).* The `v0.3.2`
snapshot predates zero-copy `CallerPins` (`bench/baselines/c781563-v0.3.2.json`).
Hot owner reads took 1.21 µs at 4 KiB and 29.43 µs at 1 MiB.
Hot client reads took 8.90 µs at 4 KiB and 31.99 µs at 1 MiB.
With zero-copy `CallerPins`, hot owner reads took about 235–290 ns at both sizes.

CI compares the base and head commits on the same host.
For cumulative drift, CI resolves `anchor_ref=latest-release` to the nearest
reachable stable release tag. If no stable tag exists, CI uses the nearest
reachable `v*` tag (`bench/ci/workflow_policy.py`).


## Rejected

- **Separate `t4-server` daemon:** A separate daemon cannot hold per-process
  credentials, loses memory cache on idle exit, and adds a background binary
  to package and sign.
- **Forking the host application:** Forking is unsafe in multithreaded
  processes because held locks stay locked and macOS frameworks fail without
  `exec`. It also duplicates `io_uring` rings and `flock` descriptors.
- **Re-executing the host binary as a server:** Re-execution forces every
  host binary's `main` to hand off startup to `t4`.
- **Owner fetching on behalf of clients:** Remote credentials, pins, and
  retry state live inside client processes, so the owner cannot fetch for
  them.
- **Direct client reads from cache files:** Direct reads require cross-process
  chunk pinning and expose owner file handles to clients.
- **Shared memory pool:** A shared pool lets any client overwrite arbitrary
  cached chunks.
- **Shared-memory index with multi-process file access:** `t4` rejected this
  design because coordinating lock-free index updates and crash-safe eviction
  across independent processes risks index corruption and complicates crash
  recovery (`archive/10-spiral-integration.md`).

## Later

- **Multiple regions:** A client could add secondary sealed regions if
  concurrent reads exceed 1 GiB and spill onto socket frames.
- **Zero-copy Vortex `ObjectStoreReadAt`:** Returning page-aligned `Bytes`
  avoids an extra copy in Vortex (`archive/09-vortex-integration.md`,
  decision 3). Client-held Vortex arrays would retain region spans for their
  lifetime.
- **Owner socket I/O on `io_uring`:** The owner could move socket I/O to
  `io_uring` if future workloads show the current `SessionWaker` + `SpinWait`
  path is a bottleneck.
- **Direct commit from client region:** The owner could commit client fetches
  from the region without staging and snapshot copies. That optimization
  matters only if client GET throughput becomes copy-bound.

## Code map

| Module | Responsibility |
|---|---|
| `src/cache/storage/disk/cache_files.rs` | Exclusive cache file lock (`flock`) |
| `src/cache/storage/` | Storage half: `ObjectCache`, index, `InFlight`, memory and disk tiers |
| `src/cache/network/` | Fetch half: GET execution, `GetQueue`, racing, `ReadPolicy` |
| `src/cache/t4_caching/` | `CacheBuilder::with_multiprocess_sharing`, `T4Caching`, `RemoteCache` |
| `src/cache/cache_stores/mod.rs` | `CacheStore` (`start_read_ranges`), `StoreRound` (`drive`, `plan_gets`, `wait_for_fetches`), `StoreFetch`, `CacheStoreFetch`, `FileVersionKey` |
| `src/cache/cache_stores/in_process.rs` | Unshared `InProcessCacheStore` |
| `src/cache/cache_stores/shared/mod.rs` | `SharedCacheStore` ownership, client delegation, failover |
| `src/cache/cache_stores/shared/spin_wait.rs` | `SpinWait::BEFORE_SLEEP` (100 µs spin before sleep) |
| `src/cache/cache_stores/shared/owner/` | `OwnerListener`, `Acceptor` (peer UID check, `MAX_LIVE_SESSIONS`), `ClientSession`, `client_reads/` (`ClientReads::take_outbound`, `mod.rs`, `tests.rs`), `session_waker.rs`, `simulated_waker.rs` |
| `src/cache/cache_stores/shared/client/` | `connection/` (`OwnerConnection`, `WaitingCall`, `LentSpans`, `OwnerFramesShutdown`), `read_number.rs` (`ReadNumber`), `read.rs`, `fetch.rs` |
| `src/cache/cache_stores/shared/protocol/frames/` | Wire framing (`PROTOCOL_VERSION = 13`, `OwnerFrame::served_spans`) and validation |
| `src/cache/cache_stores/shared/protocol/frame_socket/` | `FrameSocket` (`send_parts`, Unix and simulated), `Outbound`, `FrameReceiver`, `FrameSender` |
| `src/cache/cache_stores/shared/protocol/shutdown_wake.rs` | `ShutdownWake` and `ShutdownBell` immediate shutdown wakeup alongside `poll` |
| `src/cache/cache_stores/shared/protocol/address.rs`, `simulated_address.rs` | Owner socket addressing (private `t4-<uid>` dir in `std::env::temp_dir()` on BSDs) and peer UID verification (`SO_PEERCRED` / `getpeereid`) |
| `src/cache/cache_stores/shared/protocol/handshake.rs` | `Hello`, `SCM_RIGHTS` descriptor passing, `CLOEXEC`, and admission checks |
| `src/cache/cache_stores/shared/protocol/region/` | `ClientRegion`, `OwnerRegion`, Linux/FreeBSD `memfd` seals, `FreeSpans`, active-span exclusivity, volatile staging copy |
| `src/cache/stats.rs` | `CacheStats` and `CacheMode::{SharedOwner, SharedClient, SharedDisconnected}` |
| `src/cache/cache_stores/shared/fuzzing/`, `src/cache/t4_caching/shared_fuzzing/` | `shared_owner` fuzz client/frame script (`u16` read IDs, `255–257` open-read batches, `~2,048`-frame post-round `Burst` floods) and end-to-end session runner |
| `src/cache/t4_caching/tests/version_coherence/sharing.rs`, `src/cache/t4_caching/tests/sharing/`, `src/cache/t4_caching/tests/processes.rs` | Shared version coherence, in-process Shuttle tests, and OS tests across processes |
| `src/cache/t4_caching/shared_scenario/` | Scripted multi-process Shuttle scenario runner (`shared_mode` fuzz target and fixed scripts) |

For the seeded concurrency test corpus, replay instructions, and retained
OS-level tests, see [doc/12](12-seeded-concurrency-tests.md).
