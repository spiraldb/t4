# 03 — Object store cache

Status: built as `t4::T4Caching` (default `object-store` feature) and
`t4::RemoteCache` (also available with `default-features = false`). Every
decision below exists in code except the items under "Later". See "Code map"
for module locations, `00-meta.md` for the project overview, and
`archive/99-brainstorm.md` for early notes.

`t4` caches object bytes in a fixed-size memory tier and an optional fixed-size
disk tier. The remote store holds the authoritative data. The cache may drop
any cached block, but it never returns wrong bytes. Within one OS boot, a
restarted process can keep the disk tier across a clean shutdown or a kill. A
machine crash or reboot starts the cache cold (decision 9, `13-persistence.md`).

```text
 T4Caching (ObjectStore, FileHandle)    RemoteCache (RemoteStorage, RemoteFile)
                \                                     /
                 v                                   v
 paths:   path -> (file_version_id, e_tag, size)                 BoundedPathMap (BBTreeMap)
 blocks:  (file_version_id, block) -> Memory(chunk) | Disk(chunk)  BBTreeMap
                |                    |                    |
                v                    v                    v
          memory pool         optional cache files   remote store
          1 MiB chunks        1 MiB chunks (Unix)    GET (If-Match), then cache
```

## Terms

| Term | Meaning | Size | Key | In code |
|---|---|---|---|---|
| **File** | An object stored at a remote path | Any | Path | — |
| **File version** | A file at one `e_tag` (or immutable path) and size | Any up to 16 TiB minus 1 MiB | `FileVersionId` | `FileVersion`, `PathTable` |
| **Block** | Aligned slice of a file version: block `k` is `[k MiB, (k+1) MiB)` | 1 MiB (last block may be shorter) | `(FileVersionId, block_index)` | `BlockKey`, `BlockTable` |
| **Chunk** | Storage slot that holds one block | 1 MiB | `(Tier, ChunkId)` | `ChunkId`, `Location` |
| **Page** | Alignment unit for `O_DIRECT` reads and writes | 4 KiB | Offset | `PAGE_SIZE`, `PageWindow`, `BlockWindow` |
| **Tier** | Fixed-size array of chunks in memory or on disk | Configured budget | — | `MemoryPool`, `DiskChunks` |
| **Cache file** | Optional Unix file that stores disk chunks | Disk budget | File path | `CacheFiles`, `DiskChunks` |

A block is the cached data unit, and a chunk is the physical slot that holds
it. A block moves between chunks, and a chunk holds different blocks over time.
In virtual-memory terms, a block is a virtual page and a chunk is a physical
frame. `BlockTable` acts as the page table, and `ChunkTable` acts as the frame
table.

## Decisions

### Blocks and chunks

1. **The cache unit is a fixed, aligned 1 MiB block (`BLOCK_SIZE`).** Block `k`
   covers bytes `[k MiB, (k+1) MiB)` of an object. Both runtime code and Verus
   proofs fix `BLOCK_SIZE` at 1 MiB. A cached remote read fetches whole blocks,
   so a 100 KiB read admitted to a tier fetches 1 MiB. Time to first byte
   dominates cloud object-store latency, so a 1 MiB `GET` costs nearly the same
   as a small `GET`.

   For sparse cold point reads where widening hurts latency or bandwidth, a
   `PlacementPolicy` can return `Admit::Bypass`. That option fetches only the
   requested bytes without caching them. Blocks never overlap, so the cache
   never merges cached byte ranges.

2. **Memory and disk are both fixed arrays of 1 MiB chunks.** Each block fills
   one chunk. A 1 MiB I/O already saturates local NVMe bandwidth, so contiguity
   beyond one chunk adds no benefit. A bitmap tracks free chunks. Any free
   chunk can hold any block, which avoids fragmentation and extent coalescing.
   A file shorter than 1 MiB, or a file's short trailing block, still occupies
   one chunk.

   `t4` maps the memory pool once at startup and keeps it until drop. For the
   optional Unix disk tier, `CacheFiles` requires the same number of whole
   1 MiB blocks in each file. The cache stripes chunks across drives
   (`04-multi-device.md`). The OS allocates disk blocks on demand as
   `t4` writes chunks
   (`archive/10-spiral-integration.md`, decision 9).

3. **Reads can be partial, and single-block memory hits are zero-copy.** A read
   within a block touches only the required bytes or `4 KiB` pages.
   - **In-process memory hits:** A single-block hit returns a zero-copy
     `Bytes::from_owner(PinnedMemorySlice)` slice into `MemoryPool`, aligned to
     the file offset modulo `4 KiB`. `CallerPins` caps distinct caller-pinned
     chunks at `chunk_count - max(1, chunk_count / 8)` so at least one chunk
     (and one-eighth of larger pools) stays evictable. When the pin budget is
     full, or when a read spans multiple blocks, `t4` copies the needed bytes
     into a page-aligned `ReadOutput`.
   - **Synchronous memory probe:** `FileHandle::try_read_memory` and
     `RemoteFile::try_read_memory` check local memory synchronously with zero
     disk or network I/O. They return zero-copy `Bytes` for single-block memory
     hits (subject to `CallerPins`) and assembled `Bytes` for multi-block
     memory hits. They return `None` on any cache miss, disk-only block,
     invalid or empty range, or shared-mode client without local memory.
   - **Disk hits:** A disk hit reads only the aligned `4 KiB` pages covering
     the requested range into `ReadOutput` via `O_DIRECT`.

### Index

4. **Two `BBTreeMap` tables form the index, not `bbtree-store`.**
   - `PathTable` (`paths`) maps `path -> (FileVersionId, e_tag, size)` inside a
     `BoundedPathMap` backed by `BBTreeMap`.
   - `BlockTable` (`blocks`) maps `(FileVersionId, block_index) ->
     Location::Memory(ChunkId) | Location::Disk(ChunkId)` in a `BBTreeMap`. A
     block under fetch has no `BlockTable` entry until its bytes finish
     landing. `InFlight` tracks active fetches separately (`06-read-modes.md`,
     decision 2).

   A read resolves the path in `PathTable`, then scans `BlockTable` across the
   target block range in order. `BlockTable` stores fixed-size keys and values
   inline in leaves, so sparse and dense files cost the same per cached block.

   A `BlockKey` packs into one `u64`: 40 bits of `FileVersionId` followed by 24
   bits of block index. `BlockTable` therefore stores plain `u64` keys, and a
   chunk's owner fits in one atomic word. The largest cacheable file is
   `16 TiB` minus `1 MiB` (`FileVersion::MAX_SIZE`). Larger objects bypass the
   cache (`UncacheableObject::TooLarge`).

   `PathTable` enforces `PathTable::MAX_PATH_LEN = 1024` bytes
   (`UncacheableObject::PathTooLong`) and `PathTable::MAX_ETAG_LEN = 1024`
   bytes (`UncacheableObject::ETagTooLong`). For `RemoteCache` handles opened
   with `version: None`, `t4` reserves 1 leading byte (`0xff`) for the
   immutable key prefix. The path limit is 1,023 bytes.

   Each leaf in `PathTable` stores a pointer-sized `Arc<FileEntry>`.
   The shared `FileEntry` holds the version ID and size.

   `PathTable` uses second-chance FIFO. The path and ID indexes share one
   buffer for the path and ETag and one `referenced` bit per entry.
   A read through either index can set that bit. Eviction clears the bit
   and moves a referenced entry to the tail. After one full pass, eviction
   removes the oldest live entry even if readers set its bit again.

   `KnownFiles` uses strict FIFO order for its observation fence.
   `CacheBuilder::with_max_tracked_paths` sets both limits.
   The default is `max(65_536, 4 * total_chunks)` for `PathTable` and
   `65_536` for `KnownFiles`.

   Path eviction retires blocks that lack a version in the persistence log.
   The cache can recover a logged version ID and reuse its resident blocks.

5. **A new `e_tag` or size creates a new `FileVersionId`.** The cache retires
   superseded versions. It never assigns the same ID to different versions.
   An old reader cannot use that ID to read another file's bytes.
   A 40-bit counter lasts over three years at 10,000 new versions per second.

   Without a strong ETag, `T4Caching` retains verified metadata and attributes
   in `KnownFiles` but never caches data blocks. A weak ETag cannot identify
   exact bytes. The adapter preserves it in the metadata and retires the old
   `PathTable` entry.

   In `RemoteCache`, `RemoteCache::open(path, None, size)` caches
   immutable unversioned objects under a `0xff`-prefixed key because the caller
   promises the path always maps to identical bytes.

6. **Index memory sits outside the chunk budget.** Index nodes come from the
   global allocator. Their size stays bounded. `BlockTable` holds at most one
   entry per chunk across both tiers, and `BoundedPathMap` bounds tracked paths
   in both `PathTable` and `KnownFiles`
   (`CacheBuilder::with_max_tracked_paths`).

### Eviction

7. **A user-supplied `PlacementPolicy` controls both tiers**
   (`src/cache/policy/`). Every hook takes `&self` and keeps whatever
   concurrency-safe state the policy needs. `TierSizes` reports
   `memory_chunks() -> NonZeroU32` and `disk_chunks() -> Option<NonZeroU32>`.
   The trait hooks are:
   - `on_memory_hit(chunk, read)` records a memory hit.
   - `on_disk_hit(chunk, read) -> DiskHit` chooses `Stay` or `Promote`. The
     cache asks before issuing the disk read so a promotion reads the block
     into a memory chunk in one I/O.
   - `on_remote_read(read) -> Admit` chooses `Memory`, `Disk`, `Discard`, or
     `Bypass` while planning fetches. The policy observes every remote block
     read, including widened blocks (`BlockRead::asked() == false`).
   - `on_write(write: &BlockWrite<'_>) -> Admit` chooses where a newly written
     write-through block lands. It defaults to `Admit::Memory`.
   - `on_admit(tier, chunk, block)` notifies the policy that a chunk now holds
     a block.
   - `pick_memory_victims(count) -> Vec<MemoryVictim>` selects memory chunks
     with `VictimAction::ToDisk` or `VictimAction::Drop`.
   - `pick_disk_victims(count) -> Vec<ChunkId>` selects disk chunks to drop.
   - `spill_to_disk_when_memory_full() -> bool` controls whether a
     memory-admitted fill falls back to disk when memory stays full after
     eviction. It defaults to `false`. `ClockPolicy` returns `true` when a disk
     tier exists so scans larger than memory land on disk instead of dropping.

   Every read hook receives the `BlockKey`, file size, path, requested range,
   optional `ReadIntent`, and `asked` flag.

   CLOCK clears the occupancy bit when it selects a memory victim. The queue
   stores the chunk and its `BlockKey` without a pin. A return to CLOCK calls
   `on_admit` only if the same block still owns the published memory chunk.

   - If the queue is full and the disk can accept a block, `t4` returns the victim.
   - If no disk chunk is available but a device remains eligible, the victim waits for the batch result.
     A successful batch returns the victim to CLOCK (`13-persistence.md`, decision 13).
   - If no disk chunk is available and no device remains eligible, `t4` evicts the victim from memory.
     A closed queue or disk also causes eviction.
     If a write or log flush fails, `t4` unpublishes and evicts all memory
     victims in the batch, even those without a disk chunk.
     This frees memory for new blocks.
   - If the writer panics, `t4` evicts victims still in the queue. If an active
     batch unwinds or is canceled, `t4` returns its unresolved victims under
     `catch_foreign_unwind`. If the policy panics, `t4` evicts the block
     with `drop_memory_block`.

   In memory-only mode (`disk_chunks() == None`), `Admit::Disk` degrades to
   `Admit::Discard` and `VictimAction::ToDisk` degrades to `VictimAction::Drop`.
   A memory-admitted fill that finds memory full falls back to
   `Landing::Passing`, delivering bytes to waiting reads without caching.

   The default policy is `ClockPolicy`, a lock-free CLOCK per tier. Remote
   blocks go to memory, and memory victims move to disk (or drop in memory-only
   mode). A disk block promotes to memory on its second hit since the hand
   passed. Calling `ClockPolicy::with_bypass_below(bytes)` returns
   `Admit::Bypass` for asked cold misses below `bytes`, excluding
   `ReadIntent::Warm`.

8. **Tiers are exclusive, eviction runs at insertion, and disk writes run
   asynchronously.** A block resides in at most one tier, recorded in
   `BlockTable`. When a fill, move, or promotion finds its target tier full, it
   evicts a batch of victims first. Each batch evicts up to 8 chunks, never
   more than one-sixteenth of the tier. Eviction retries for up to 4 rounds
   because a victim chunk frees only after active holders release it. If memory
   still has no room, the block stays uncached unless
   `spill_to_disk_when_memory_full()` is `true` and disk can accept it.

   Blocks bound for disk (`Admit::Disk` fills or memory spillover) land in
   page-aligned `ReadOutput` buffers rather than memory chunks. Memory victims
   marked `VictimAction::ToDisk` enqueue in `PendingDisk` and stay readable in
   memory until the background `t4-disk-writer` thread flushes them in batches.
   Disk victims drop without waiting for a flush. See `13-persistence.md`
   (decisions 3 and 9) for batch sizing, `PendingDisk` queuing, and the
   `t4-disk-waker` helper thread.

   Each tier has a `ChunkTable` indexed by `ChunkId` that stores each chunk's
   owner (`BlockKey`) and active holder count. Holders include zero-copy
   `PinnedMemorySlice` references, readers, writers, and in-flight I/O. A chunk
   returns to the free bitmap only when its holder count reaches zero.

   A fill inserts a block only if the key is absent. A move replaces only the
   pinned source. If the index rejects the destination, `t4` unpublishes it.
   Otherwise, `t4` unpublishes the displaced source and checks the destination
   before it releases the pin. If eviction already closed the destination,
   `t4` removes the entry only if it still names that chunk. If the cache uses
   a log, `t4` releases the log lock before it calls the policy.

### Persistence

9. **The disk tier survives process restarts within one OS boot.** The index
   lives in memory. When `CacheBuilder::with_log_file` is set, a persistence
   log records the disk tier's base snapshot. It then appends version, add, and
   free records per disk-writer batch without `fsync` or `O_DSYNC`. The next
   process opening the same files replays the log if it belongs to the same OS
   boot (`13-persistence.md`). After a machine crash or reboot, the cache
   starts cold and refills from the remote store.

   Callers can invoke `T4Caching::shutdown().await` or
   `RemoteCache::shutdown().await` to drain pending `DiskWriter` batches, close
   disk allocation, and seal the log within the boot. While running,
   `DiskWriter` compacts the log online between batches once appended records
   reach `with_max_log_bytes` (64 MiB default) or metadata bounds trigger
   (`13-persistence.md`, decision 8). At open, `CacheFiles` checks each locked
   file's pathname identity (failing `build` if replaced during open), checks
   that its length is at least `CacheFiles::expected_file_len`, and verifies
   its leading `4 KiB` owner page, starting cold if any file was shortened or
   replaced between runs (`13-persistence.md`, decision 13).
   The cache requires exclusive access to its files while open.
   Before each new allocation, `DriveHeadroom` requires at least 66 MiB free
   on the target device. Other devices keep their own budgets.

### Front end

10. **Two front ends fetch from the remote store.**
    - **`T4Caching`** (`src/cache/t4_caching/object_store_integration.rs`,
      behind the default `object-store` feature) wraps an
      `object_store::ObjectStore` (0.14, matching DataFusion 56) and exposes
      `FileHandle` via `open` and `open_listed`.
    - **`RemoteCache`** (`src/cache/t4_caching/remote.rs`, also available with
      `default-features = false`) wraps a user-supplied `RemoteStorage` trait
      and returns `RemoteFile` handles via `open(path, version, size)` with no
      `HEAD` requests.

    `CacheBuilder::with_memory_capacity` requires at least 1 MiB.
    Each optional Unix disk file also requires at least 1 MiB.
    The cache stripes blocks equally across files, and every file must
    configure the same number of whole 1 MiB blocks. The cache can use memory alone
    on Linux, macOS, and Windows. Queue depth,
    direct I/O, log file, tracked-path limit, `PlacementPolicy`, and
    `ReadPolicy` are all optional.

    `t4` plans and issues remote `GET` requests itself. Doing so lets `t4`
    split, merge, coalesce, and race requests to saturate the NIC (network
    interface card) (`06-read-modes.md`). `InFlight` deduplicates cached and
    discarded blocks: concurrent readers of an active fetch wait on it unless
    `ReadPolicy` adds a racer. Cold misses returning `Admit::Bypass` still hit
    resident tiers and join any active fetch. Otherwise they issue an
    exact-range `GET` without claiming an in-flight block slot.

    **Writes and mutations.** Copies, renames, deletes, and listings forward to
    the inner store. By default, mutating operations retire cached `KnownFiles`
    metadata and `PathTable` mappings for affected paths without caching newly
    written bytes:
    - Failed conditional writes, copies, or renames returning `AlreadyExists`
      still drop `KnownFiles` metadata while preserving `PathTable` mappings.
    - In-process or on the shared-mode owner, a single-ETag `PutMode::Update`
      (without a named `version`) that fails with `Precondition` retires only
      that rejected ETag from `PathTable` (`PathRetirement::OnlyETag`); shared
      clients retire all `PathTable` mappings for the path.
    - All other `Precondition` or write errors retire all `PathTable` mappings
      for the affected path(s) (`PathRetirement::All`) alongside `KnownFiles`
      metadata.

    Opt-in write-through (`T4CachingBuilder::with_write_through` for the 64 MiB
    default budget, or `with_write_through_limit(bytes)`) stages `put`,
    `put_opts`, `put_multipart`, and `put_multipart_opts` payloads. Clones
    share both the byte staging budget and a 16,384-piece staging cap.
    `T4Caching` admits committed blocks best-effort into the cache and never
    fails a committed remote write. Because `PutResult` carries no
    `last_modified`, writes still invalidate `KnownFiles`. The first subsequent
    read sends at most one `HEAD` and zero body `GET`s while blocks stay
    resident.

    On `RemoteCache`, `RemoteCache::admit_committed(path, version, pieces)`
    admits caller-committed vectored `Bytes` pieces, capped at 16,384 non-empty
    pieces. It returns a `RemoteFile` with zero remote requests.

    **`ObjectStore` edge semantics.** Each response to a byte request must
    cover the requested range. A full GET must cover `0..meta.size`.
    For a non-`HEAD` `GET` with `If-Match`, `T4Caching` skips the initial
    `HEAD` and serves cached bytes when the strong ETag matches.
    It requests attributes only if the cache lacks them (decision 11).

    The adapter forwards these requests to the inner store.

    - A GET with a different `If-Match` tag or an `If-None-Match` condition
    - A GET with an `If-Modified-Since` or `If-Unmodified-Since` condition
    - A conditional or ranged `HEAD`
    - A request for a named `version`

    Plain `HEAD` requests report `range = 0..size`. `get_ranges` checks empty
    and out-of-bounds ranges rather than silently slicing or panicking.
    `delete_stream` caps in-flight path tracking at
    `InFlightDeletes::MAX_IN_FLIGHT = 32_768`. On mid-stream errors or early
    stream drop, it invalidates in-flight paths or clears all cached metadata
    if tracking overflowed. The cache groups up to 1,024 ready results
    from work that the store already accepted. Each batch requests one
    retirement confirmation and needs at most one pass over pending paths.

11. **`T4Caching` caches object metadata in `KnownFiles` and guards against
    stale updates.** `KnownFiles` caches `ObjectMeta` and `Attributes` per path
    inside a `BoundedPathMap` with FIFO eviction. `with_max_tracked_paths`
    configures its size (default `65_536`). Entries have two states: `Verified`
    (from store `LIST`, `HEAD`, or `GET` responses) and `Listed`
    (caller-supplied metadata from `open_listed`).

    **By default, `T4Caching` assumes immutable objects.** A cache hit can
    return old bytes or metadata after an external overwrite. The cache
    does not poll the store for changes. Remote block reads send `If-Match`
    with the cached ETag. A failed precondition can invalidate that version.

    Store listings supply verified metadata without attributes. The same
    rules apply to all three methods.

    - `list`
    - `list_with_offset`
    - `list_with_delimiter`

    A `LIST` result cannot replace an entry that changed after the request
    started. For each path, the cache compares the ETag and size.
    It also compares `last_modified` and any version that the store supplies.
    If these fields match, the cache keeps the verified attributes and
    version, even if `LIST` omits the version.
    Otherwise, the cache replaces the metadata and drops the old attributes.
    A different ETag or size also retires superseded versions in `PathTable`.

    Each path hashes to one of 1,024 stripes. Each stripe owns a lock
    and an epoch. A local mutation or removal advances that epoch.
    A full clear locks all stripes in index order and advances all epochs.
    A compatible `open_listed` hit bypasses the lock.
    Duplicate store responses bypass the lock only if the stripe has
    no active write admissions.

    FIFO eviction records the observation under the leaf latch for the
    evicted path. A reader that sees an absent path also sees that record.
    A compatible conditional error advances the observation of a verified slot.
    If FIFO eviction removes the slot before that update, the error advances
    the stripe epoch instead.

    A single-path request reads one epoch. Each `LIST` takes one 8 KiB
    snapshot of all epochs and uses the stripe for each result.

    A `HEAD` or `GET` without an explicit version can refresh an existing
    entry only if its observation still matches. A cold probe cannot
    replace a verified entry. Cold probes and `LIST` results for absent
    paths require an unchanged stripe epoch. They also require that FIFO
    eviction did not remove an observation newer than the request.
    This last rule limits how many entries a single `LIST` can install.

    A conditional error can invalidate metadata and retire blocks.
    Shared clients send retirements to the owner through `ForgetPath`.
    They replay unconfirmed retirements after a reconnect or takeover.

    - `NotFound` for the current object retires all versions, even on an attribute refresh.
    - A failed `If-Match` with one strong ETag retires the rejected ETag.
      Extra whitespace around the tag forces retirement of all versions.
    - `NotModified` with `If-None-Match` preserves a compatible verified entry,
      while a single `If-None-Match` ETag retires all other versions.
    - Without `If-None-Match`, a timestamp-only `304` removes even verified
      metadata and retires every version: a timestamp cutoff can also match an
      older replacement.

    Without a strong ETag, `get_ranges` pins each span to the snapshot version
    if the store supplied one. A `NotFound` response to an unversioned request
    retires all versions of the path. Any other span failure removes only the
    original snapshot if it is still current.

    If a condition fails or the pinned version disappears, the adapter
    requests current metadata before it retries the entire read.
    A caller that names a historical version in `get_opts` leaves current
    metadata and blocks intact.

    `Attributes` include the content type and user metadata. They live in
    memory only. A `HEAD` or `GET` response supplies them.
    If a verified entry lacks attributes, `head` sends a `HEAD`.
    A `get_opts` call that finds cached bytes but lacks attributes also
    sends a `HEAD`. Concurrent reads can each send a `HEAD`.
    An attribute update for the same verified bytes needs no new retirement.

    A shared client confirms pending retirements before it returns a successful
    `HEAD` or forwarded read. A warm `HEAD` confirms any unconfirmed retirement
    queued for that entry and otherwise needs no IPC.
    For cached body reads, `StartRead` confirms earlier retirements.

    For a full read of a verified tagged object above 32 MiB, the cache resolves
    attributes before it returns the headers. The stream reads up to 32 MiB
    per window. Each window uses the same ETag and size.

    `open_listed` reuses a verified entry only when the caller supplies
    a matching ETag and size. A conflicting hint stays on the handle
    and leaves the verified entry intact. A successful conditional read
    can then verify the new version. If no verified entry exists, the
    cache records the hint as `Listed`. A hint alone cannot answer `head`
    or an unconditional `get`.

    For a `Listed` entry, a matching `If-Match` request can skip the
    `HEAD` for attributes. It returns empty attributes if no store
    response supplied them.
    `FileHandle::read`, `FileHandle::try_read_memory`, and `get_ranges` return
    bytes only and never issue a `HEAD` for attributes.

## Rejected

- **`bbtree-store` for cached bytes.** After page splits, a heap page holds
  records from unrelated leaves and cannot be evicted alone. Long values span
  overflow chains with dependent reads and unaligned 8-byte links incompatible
  with `O_DIRECT`. Reads also copy the whole value.
- **Variable-size extents with a free-space allocator.** Extent trees (XFS) or
  grouped bitmaps (ext4) handle variable sizes, but a cache stays full—the
  worst case for fragmentation. Eviction would then have to trade coldness
  against contiguity. Fixed 1 MiB chunks avoid both problems.
- **One key per path holding a list of cached ranges.** Arbitrary ranges
  overlap and require range merging on every insert.
- **Per-file header holding a block bitmap and chunk array.** Every admission
  or eviction shifts the array, and lookups scan bitmaps. Storing the header in
  a file's first chunk wastes a chunk per file, adds a disk read per lookup,
  and caps file size.
- **32-bit file IDs (`(u32, u32)` block keys).** Never-reused 32-bit IDs
  exhaust in 50 days at 1,000 new versions per second. Packing 40 bits of
  version ID and 24 bits of block index fits in one `u64`.
- **Per-chunk block lengths to trim short writes to disk.** Only a file's final
  block is short. For files of 100 MiB or more, trimming saves a fraction of a
  percent of disk write volume.
- **Access bits owned by `ChunkTable`.** A single access bit fits CLOCK, but
  frequency-based or queue-based policies need their own state anyway.
  Forwarding every hit to `PlacementPolicy` keeps the cache policy-agnostic.
- **Inclusive tiers (a block stored in memory and on disk simultaneously).**
  Inclusive tiers complicate index entries, partial updates, and coherence
  between tiers. Exclusive tiers keep one authoritative `Location` per block.
- **A durable write-ahead log (WAL) with `O_DSYNC`.** Synchronous WAL logging
  adds sync latency to every eviction batch and requires tombstone tracking
  before chunk reuse. That cost buys only one fewer refill after a machine
  crash. `13-persistence.md` keeps the write ordering and drops the sync.

## Later

- **Zero-copy network landing:** A custom transport that decrypts a fetched
  block into its cache chunk would save one more copy (`05-network.md`).
  Registering the memory pool with `io_uring` would avoid per-I/O page pinning
  (`archive/99-brainstorm.md`).
- **Watermark-driven background eviction:** A background task could maintain
  free chunks between watermarks if insertion-time eviction ever becomes a
  bottleneck. The batched `DiskWriter` already moves disk writes off the read
  path (`13-persistence.md`).
- **SSD garbage-collection headroom:** Keeping cache files permanently full
  leaves SSD firmware less spare over-provisioning. Leaving part of the drive
  unwritten or discarding freed chunks could reduce write amplification.

## Code map

| Module | Responsibility | Decisions |
|---|---|---|
| `src/cache/t4_caching/` | `T4Caching`, `FileHandle`, `CacheBuilder`, `remote.rs` (`RemoteCache`, `RemoteStorage`, `RemoteFile`), `known_files/` (`KnownFiles`), `write_staging.rs` | 10, 11 |
| `src/cache/cache_stores/` | `CacheStore` enum, `CacheStoreFetch` trait, `InProcessCacheStore`, and multiprocess `SharedCacheStore` (`11-shared-mode.md`) | 3, 10 |
| `src/cache/network/` | `Network`, `RangeReader`, racing and streaming `GET` execution (`get.rs`), and `GetQueue` (`get_queue/`) | 10 |
| `src/cache/storage/cache_store/` | `ObjectCache` reads, fills (`FetchedBlocks`), promotions, evictions (`publication.rs`), `write_through.rs`, and `disk_writer/` (`DiskWriter`, `PendingDisk`, `batch.rs`) | 3, 7, 8, 9 |
| `src/cache/storage/in_flight.rs` | `InFlight` fetch deduplication and wait timeouts | 4, 10 |
| `src/cache/storage/persistence/` | Disk-tier persistence log, strict replay, and online compaction | 9 |
| `src/cache/policy/` | `PlacementPolicy`, `ClockPolicy`, `ReadPolicy`, `FetchRuns`, and `RaceStragglers` | 7 |
| `src/cache/storage/index/` | `PathTable`, `BlockTable`, `FileVersion`, `PageWindow`, and `ReadPlan` | 1, 4, 5, 6 |
| `src/cache/bounded_path_map.rs` | Bounded path map shared by `PathTable` and `KnownFiles` | 4, 11 |
| `src/cache/read_output.rs`, `src/cache/page_align.rs` | Page-aligned output buffers and Verus-verified alignment/layout arithmetic | 3 |
| `src/cache/storage/{chunks,memory,disk}/`, `src/cache/storage/{cache_file_owner,write_admission}.rs` | Free-chunk bitmap, `ChunkTable`, `MemoryPool` + `caller_pins/`, `DiskChunks`, `CacheFiles`, `DriveHeadroom`, `CacheFileOwner`, and `AdmissionGate` | 2, 3, 8, 9, 11 |
| `src/io/` | `IoWorker`, Linux `io_uring`, fallback thread pool, simulated driver, and `AlignedBuf` | 2 |
| `src/sim/` | Deterministic simulation engine (`Simulation`), virtual clock, and fault-injecting in-memory disk (`simulation` feature) | 9 |

Unit tests sit beside each module. Seeded concurrency tests
(`cargo test --locked --features shuttle`) exercise `ChunkTable`, `ClockPolicy`,
`ObjectCache`, `KnownFiles`, and shared mode under arbitrary thread and I/O
interleavings (`12-seeded-concurrency-tests.md`). Deterministic simulation
tests, Verus proofs, and fuzz targets (`fuzz/README.md`) check invariants
across crash, fault, and concurrent-mutation scenarios
(`14-simulation-and-verification.md`). Unit, Shuttle, and fuzz suites share
`ObjectCache::check_at_rest`, which asserts that `BlockTable` and both tiers
agree and no chunk leaks.
