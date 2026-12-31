# 11 — Shared mode: one cache, several processes

Status: built on Linux and macOS.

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
rejects both memory-only shared mode and shared mode under
`--features simulation` with `Error::InvalidArgument`.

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
| **Client** | A process whose open found the cache files locked. It runs the fetch half and communicates with the owner. |
| **Storage half** | Owner-only components: `ObjectCache`, index, memory and disk tiers, chunk tables, `PlacementPolicy`, eviction, and `InFlight` |
| **Fetch half** | Per-process components: `T4Caching` / `RemoteCache`, `ReadPolicy`, `GetQueue`, and GET racing |
| **Region** | A 1 GiB client-allocated shared memory mapping shared with the owner for read outputs and staged fetch bytes |
| **Claim** | Ownership of an `InFlight` slot for an absent block so only one process fetches it |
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
   - **Start read (`start_read`):** Resolves the file version (minted once by
     the owner so `GetQueue` merge keys agree across processes). It serves
     resident memory and disk hits (zero-copy for owner single-block memory
     hits, copied into the output span for clients) and returns a `StoreRound`.
   - **Plan and claim (`plan_gets`):** `TierWork::locate` gathers block
     sources into a `LocatedRun` holding claims in `HeldRun`. The caller's
     fetch half runs `ReadPolicy::plan` locally (`LocatedRun::planned_by`)
     and passes the plan to `TierWork::take_gets`. The owner checks every
     plan with `LocatedRead::validate` in `O(gets log gets + sources)` time
     before touching block ranges. Any invalid, out-of-bounds, or oversized
     plan falls back to `FetchRuns::default()`.
   - **Land, commit, and abandon (`CacheStoreFetch`).** As the last byte of
     each block arrives, `FetchedBlocks::land` calls `settle` for that block.
     A memory hit or a disk write can occur before the GET ends.
     `finish` checks the total length. A failed or abandoned GET leaves
     incomplete blocks uncached. The fetch half sees only `BlocksToFetch`
     on retries.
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
     attempts to flush pending retirements. If the client takes ownership
     during that flush, it also drains the disk tier. Otherwise, the client
     disconnects and stops regular read sessions.

     After shutdown, a barrier for unconfirmed retirements can still call
     `deliver_once`. The worker opens a temporary connection without a shared
     region to the owner, waits for the barrier reply, and disconnects. It
     never publishes a session or attempts to take the file lock.
   - **`try_read_memory` and `try_read_resident_block`:** Both methods return
     `None` on clients because clients have no shared memory pool access. On
     the owner, single-block memory hits return zero-copy `Bytes` backed by
     `CallerPins`.
   - **`admit_written` (write-through):** The owner admits written bytes
     locally. Clients treat `admit_written` as a best-effort no-op.
   - **`forget_path` and `forget_all_paths`:** The owner retires matching
     entries from its local `PathTable` directly. Connected clients send
     `ClientFrame::ForgetPath` (with `All`, `OnlyETag`, `ExceptETag`, or
     `ExceptVersion` retirement scopes) and `ClientFrame::ForgetAllPaths` so
     client-side writes, deletes, and conditional-read invalidations retire
     stale mappings on the owner in wire order ahead of subsequent `KnownSize`
     or `StartRead` calls.
   - **`Admit::Bypass`:** Shared mode supports `Admit::Bypass`. Cold asked
     blocks with `Admit::Bypass` issue exact-range GETs without claiming
     shared `InFlight` slots.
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

4. **One fetch runs per absent block across all processes.** `InFlight` lives
   in the owner. The first reader across any process claims an absent block.
   All other readers wait on that claim and receive the result at commit. If
   a client disconnects, the owner drops its read tasks and abandons all of
   its uncommitted claims so waiting readers retry.

5. **Control runs over a Unix socket, and bulk bytes move in a shared
   region.**
   - **Framing and incremental buffering:** Each frame carries an 8-byte
     little-endian length prefix followed by the payload
     (`shared/protocol/frames/`). Incoming owner frames are bounded by
     `FrameSocket::MOST_BYTES` (2 GiB, for fallback inline read outputs), while
     the owner caps incoming client frames in `ClientSession::serve_reads` at
     `4 MiB` (`MOST_CLIENT_FRAME_BYTES`) and per-session queued read-inbox
     frames at `4,096` frames / `32 MiB` (`MAX_QUEUED_INBOX_BYTES`).
     Requests carry monotonic call numbers and complete out of order.
     `FrameReceiver` allocates `64 KiB` (`READ_AHEAD`) initially and grows
     incrementally as bytes arrive rather than pre-allocating declared lengths.
     On client disconnect, RPC silence past `OwnerConnection::CALL_TIMEOUT`
     (`30 s` with zero owner socket byte progress while a call awaits the
     owner), or a reader-thread panic, `OwnerFramesShutdown` runs on drop to
     call `calls.fail_all()` and `frames.shut_down()` unwind-safely.
   - **Read protocol:**
     - `StartRead` names the path, tag, size, range, intent, and optional output span.
       The owner returns one of four replies.
       - `Started` supplies a file version and either `NextStep::Plan(LocatedRun)` or `NextStep::Fetch`.
       - `Bypass` requests a direct GET for the exact range. The client retains the version condition and page offset.
       - `Uncacheable` leaves the fallback to the adapter.
       - `Failed` reports a read error.
     - `TakeGets` sends the client's `ReadPlan` for one run. The owner
       returns `Next` with another run or all fetches for the round.
     - `Land` and `LandStaged` stream fetched bytes, and `Abandon` reports a
       failed GET (none expect a reply). When the region lacks space,
       `ClientFetch::land` splits inline `Land` payloads into pieces of at most
       `1 MiB` (`BLOCK_SIZE`). Backpressure keeps the sender queue within
       `FrameSender::MAX_QUEUED_BYTES` (`32 MiB`). The owner settles complete
       blocks before `Commit`. `Commit` checks the GET length and returns the
       result in `Committed`.
     - `Finish` pipelines with `StartRead` (or follows `Retry`) and returns
       once tier work and fetches settle: either `Retry` for the next round
       or `Served` / `ServedInSpan`.
     - `EndRead` synchronously drops any still-live read task on the owner
       (releasing unshared heap output reservations and claims immediately in
       wire order before later frames in the same batch) and returns `Ended`
       once all buffers referencing the read's spans drop.
     - `KnownSize` queries the owner's cached file size for a path.
     - `ForgetPath` and `ForgetAllPaths` retire entries in the owner's
       `PathTable` and persistence log in wire order. The owner resolves
       versions after it processes the control frames in a batch. A retirement
       also blocks publication of the retired version by an earlier read
       in that batch.
       The client combines retirements by path up to `with_max_tracked_paths`.
       On overflow, it records `ForgetAllPaths`. A new connection replays
       unconfirmed retirements before the first request. If the client takes
       ownership, it applies those retirements before it serves reads.

       After local admission, the client attaches the connection number and
       retirement generation to the call. A valid `StartRead` or `KnownSize`
       reply confirms that generation on that connection. Both `Bypass` and
       `Uncacheable` count. A size reply with no match also counts.
       A local refusal or disconnect confirms nothing.

       After a replacement connection replays the outbox, replies on the
       previous connection cannot confirm that replay. A barrier follows
       the replacement until the owner confirms the target generation or
       the client takes ownership. If no owner answers, the next barrier
       can retry immediately.

       Both `list` and `list_with_offset` synchronize retirements once per
       ready batch before yielding its items. The client synchronizes once per
       `list_with_delimiter` result. If retirements remain, an empty-path
       `KnownSize` request acts as a barrier. Otherwise, the client sends no
       request.
     - `Failed` reports a cache error, so the client reads from the remote
       store instead.
     - Reads over 1 GiB (`MOST_READ_BYTES`) bypass shared mode on the client,
       and the owner rejects them before planning. Any malformed or
       out-of-state frame closes the connection without panicking the owner
       (fuzzed by `shared_owner`).
   - **Shared region (1 GiB, `ClientRegion::BYTES`)**
     For reads, the client creates a shared memory object that cannot shrink.
     It passes the descriptor alongside the descriptor for the cache file.
     - **Linux:** `memfd_create` seals the mapping with `F_SEAL_SHRINK`,
       `F_SEAL_GROW`, and `F_SEAL_SEAL`. Before it reads the size, the owner
       checks `F_SEAL_SHRINK` and requires `fstatfs` to report `TMPFS_MAGIC`.
       This excludes `MFD_HUGETLB` descriptors. A page fault on hugetlbfs
       without a reserved huge page can cause `SIGBUS`.
     - **macOS:** Unlinked POSIX shared memory (`shm_open` + `shm_unlink` +
       `ftruncate`) fixes the size once, and XNU returns `EINVAL` on any
       later `ftruncate`. The owner probes `ftruncate` to the current size
       and rejects any descriptor that accepts it (such as a regular file).
     - A region that cannot shrink cannot raise `SIGBUS` in the owner.
       A session without a region accepts retirements and `KnownSize`.
       The owner refuses `StartRead` with `Uncacheable` so the client can
       read from the remote store. A span without a region closes the session.
   - **Span management and active-span exclusivity:** The client allocates
     page-aligned spans first-fit (`FreeSpans`) and merges adjacent freed
     spans. On Linux, the client leaves the first 8 MiB intact
     (`ClientRegion::HOT_BYTES`) for reuse. For a freed span of at least
     2 MiB, `fallocate(PUNCH_HOLE)` releases only the part beyond that prefix.
     On the owner side, `OwnerRegion` tracks every
     in-use span in a `BTreeMap<u64, u64>` (`ActiveOwnerSpan` for read
     outputs, `BorrowedOwnerSpan` for staging copies). It rejects any
     overlapping span via `enter_span`.
   - **Read outputs in spans:** `StartRead` names a page-aligned output span.
     The owner fills the span via `OwnerRegion::output` and replies
     `ServedInSpan`. The client normally returns zero-copy `Bytes` that hold
     an `Arc<RegionSpan>`.

     The threshold for the transport reserve is `max(1, total_pages / 8)` pages.
     If the free page count falls below this threshold, the client copies
     the result into a heap `ReadOutput` with volatile reads. The copy
     preserves the file offset modulo `4 KiB` and releases the caller's
     span reference. If allocation fails, the client returns the shared bytes.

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
   - **macOS:** The owner binds `t4-<dev>-<ino>.sock` inside the user
     temporary directory returned by `confstr(_CS_DARWIN_USER_TEMP_DIR)`.
     Using `confstr` rather than `$TMPDIR` ensures desktop apps and shells
     such as `nix` or `sudo` agree on the path. Only the user can write in
     this directory, and the path stays within the 104-byte Unix socket
     limit. Because the owner already holds the file lock, unlinking a stale
     socket file before binding is safe.
   - **Connection retry loop:** A client that fails `flock` connects to the
     owner. On transient refusal (owner starting or shutting down), it
     retries `flock` and `connect` every `10 ms` up to `CacheBuilder::OWNER_WAIT`
     (`10 s`) before returning `Error::Busy`.
   - **Handshake (`PROTOCOL_VERSION = 11`):** Both sides apply a 5-second read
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

     Version 11 adds `Bypass` for cold reads below the bypass threshold.
     If no fill matches, the client fetches the bytes directly and the owner
     skips provisional admission. Warm reads still request admission.

     Version 10 adds an optional ETag to `KnownSize` queries.
     If the ETag differs, the `KnownSize` reply omits the cached object size.

     Version 9 adds `Oversized` so the owner discards queued read frames before
     it retires a partially settled fetch prefix.
     Version 8 adds the read number to `DiskRead`, allows `TakeGets` to request
     another client `Next(Plan)` step within one round, and rejects earlier peers.
     Version 7 introduced `ForgetPath` and `ForgetAllPaths`. Version 6 refined
     read limits. Version 5 fixed premature span release on disconnect.

     The owner's tier settings and placement policy govern the cache while it
     lives. A client's tier settings apply only if it later takes over
     ownership.

7. **Every failure falls back to the remote store.**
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
   - **macOS lost `shutdown` wakeup:** On macOS, `shutdown(2)` can race with
     a concurrent socket read on another thread. If another descriptor keeps
     the peer open, the reader may fail to wake. To prevent hangs,
     `OwnerListener` holds only a `Weak<FrameSocket>` per session so exiting
     sessions close the socket. Socket waits also re-check every second
     (`FrameSocket::RECHECK`).

8. **Processes share a same-user trust boundary and bounded sessions.**
   Processes running under the same user account trust each other, matching
   existing single-user cache file permissions. Both sides verify peer
   effective UID (`SO_PEERCRED` on Linux, `getpeereid` on macOS):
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
2. **Batched socket I/O (`FrameSocket::send_all`, `FrameReceiver`):** The
   transport sends queued frames in one syscall and reads up to 64 KiB per
   `read`. That batching wakes the session once per batch.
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
| `src/cache/cache_stores/mod.rs` | `CacheStore`, `StoreRound`, `CacheStoreFetch`, `FileVersionKey` |
| `src/cache/cache_stores/in_process.rs` | Unshared `InProcessCacheStore` |
| `src/cache/cache_stores/shared/mod.rs` | `SharedCacheStore` ownership, client delegation, failover |
| `src/cache/cache_stores/shared/spin_wait.rs` | `SpinWait::BEFORE_SLEEP` (100 µs spin before sleep) |
| `src/cache/cache_stores/shared/owner/` | `OwnerListener`, `Acceptor` (peer UID check, `MAX_LIVE_SESSIONS`), `ClientSession`, `client_reads.rs`, `session_waker.rs`, `simulated_waker.rs` |
| `src/cache/cache_stores/shared/client/` | `OwnerConnection`, `WaitingCall`, `LentSpans`, `OwnerFramesShutdown`, `read.rs`, `fetch.rs` |
| `src/cache/cache_stores/shared/protocol/frames/` | Wire framing (`PROTOCOL_VERSION = 11`) and validation |
| `src/cache/cache_stores/shared/protocol/frame_socket/` | `FrameSocket` (Unix and simulated), `FrameReceiver`, `FrameSender` |
| `src/cache/cache_stores/shared/protocol/address.rs`, `simulated_address.rs` | Owner socket addressing and peer UID verification (`admit_peer`) |
| `src/cache/cache_stores/shared/protocol/handshake.rs` | `Hello`, `SCM_RIGHTS` descriptor passing, `CLOEXEC`, and admission checks |
| `src/cache/cache_stores/shared/protocol/region/` | `ClientRegion`, `OwnerRegion`, `FreeSpans`, active-span exclusivity, volatile staging copy |
| `src/cache/cache_stores/shared/fuzzing/`, `src/cache/t4_caching/shared_fuzzing/` | `shared_owner` fuzz client/frame script and end-to-end session runner |
| `src/cache/t4_caching/tests/version_coherence/sharing.rs`, `src/cache/t4_caching/tests/sharing/`, `src/cache/t4_caching/tests/processes.rs` | Shared version coherence, in-process Shuttle tests, and OS tests across processes |
| `src/cache/t4_caching/shared_scenario/` | Scripted multi-process Shuttle scenario runner (`shared_mode` fuzz target and fixed scripts) |

For the seeded concurrency test corpus, replay instructions, and retained
OS-level tests, see [doc/12](12-seeded-concurrency-tests.md).
