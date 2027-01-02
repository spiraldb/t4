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
| **Page** | Alignment unit for `O_DIRECT` reads and writes | 4 KiB | Offset | `PageWindow`, `BlockWindow` (`__internal::PAGE_SIZE`) |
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

   For sparse cold point reads where widening hurts latency or bandwidth, callers
   can pass `ReadIntent::Bypass` or configure `CacheBuilder::with_bypass_below`.
   A custom `PlacementPolicy` (`unstable-placement-policy`) can also return
   `Admit::Bypass`. Bypass fetches only the requested bytes and caches no blocks.
   Blocks never overlap, so the cache never merges cached byte ranges.

2. **Memory and disk are both fixed arrays of 1 MiB chunks.** Each block occupies
   one chunk. A 1 MiB I/O already saturates local NVMe bandwidth, so contiguity
   beyond one chunk adds no benefit. A bitmap tracks free chunks. Any free
   chunk can hold any block, which avoids fragmentation and extent coalescing.

   A short final block still occupies one chunk.
   `ChunkSlot::initialized_bytes` records the initialized length in whole pages.
   The disk writer writes only that prefix. Zeroes fill the unused bytes
   on the last 4 KiB page.

   When `memory_capacity` is positive, `t4` maps the memory pool once at startup
   and keeps it until drop. When `memory_capacity` is `0` or omitted with at
   least one disk file, `t4` creates a disk-only cache with no memory pool. For
   the
   optional Unix disk tier, `CacheFiles` requires the same number of whole
   1 MiB blocks in each file. The cache stripes chunks across drives
   (`04-multi-device.md`). The OS allocates disk blocks on demand as
   `t4` writes chunks
   (`archive/10-spiral-integration.md`, decision 9).

3. **Reads can be partial, sparse multi-range, and zero-copy on single-block
   memory hits.** A read touches only the required bytes or `4 KiB` pages.
   - **In-process memory hits:** A single-block hit returns a zero-copy
     `Bytes::from_owner(PinnedMemorySlice)` slice into `MemoryPool`, aligned to
     the file offset modulo `4 KiB`. That path applies when
     `range.len() >= zero_copy_min_bytes` and either the chunk already holds a
     pin or `CallerPins` has budget room. `CallerPins` caps distinct caller-pinned
     chunks at `chunk_count - max(1, chunk_count / 8)` so at least one chunk
     (and one-eighth of larger pools) stays evictable. A second slice of an
     already-pinned chunk reuses that chunk's existing pin zero-copy. Otherwise,
     `t4` copies the bytes when a new chunk hits a full pin budget,
     `range.len() < zero_copy_min_bytes`, or a read spans multiple blocks. It
     writes them into a tight page-aligned `ReadOutput`
     (`ptr % 4096 == offset % 4096`) and releases the chunk pin immediately.
   - **Zero-copy copy-out threshold (`CacheBuilder::with_zero_copy_min_bytes`):**
     This setting defaults to `0` and keeps single-block hits zero-copy while
     the pin reserve permits. Thresholds such as `16 KiB` or `32 KiB` copy
     small slices (like Parquet or Vortex footers), while `usize::MAX` copies
     every hit. Short-slice copy-out does not pin seven-eighths of `MemoryPool`
     or fragment the 1 GiB shared-client region. It also does not hold the
     `MemoryPool` `mmap` alive past cache `Drop`.

     The threshold applies to memory hits and shared client spans across
     `try_read_memory`, `FileHandle::{read, read_ranges}`,
     `RemoteFile::{read, read_ranges}`, `T4Caching::get_range`,
     `ObjectStore::get_opts`, and `ObjectStore::get_ranges`. For cold-landed
     blocks larger than 64 KiB (`PartialRead::SMALL_COLD_COPY_MAX`), sub-slices
     up to 64 KiB always copy into tight page-aligned buffers even when
     `zero_copy_min_bytes <= 64 KiB`. That floor ensures a small slice does not
     pin a full landed block. After `ReadSpans` merges ranges, the threshold
     applies to each returned slice via `ReadOutput::copy_slice`. On shared
     clients, the threshold applies to `ServedInSpan` spans via
     `RegionSpan::output_bytes` and `RegionSpan::copy_below`. Both copy-out
     paths keep the original buffer if allocation fails.
   - **Engine-native sparse multi-range reads:** `RemoteFile::read_ranges`,
     `FileHandle::read_ranges`, and strong-ETag `ObjectStore::get_ranges` build
     a `ReadSpans` batch. `ReadSpans` sorts non-empty clamped ranges and merges
     ranges whose 4 KiB page windows overlap or touch
     (`PageAlign::up(prev.end) >= PageAlign::down(next.start)`). Each merged
     span keeps its exact outer caller byte boundaries (`start..end`).
     `ReadPlan::sparse` scans `BlockTable` in `O(touched blocks)` time across
     only the blocks those spans intersect. Resident memory hits serve in one
     pass. Unpromoted disk hits (`DiskHit::Stay` or no memory room) round each
     span's I/O window to 4 KiB page boundaries and read without gap DMA. A
     successful promotion into memory reads the entire block, up to 1 MiB. Cold
     misses coalesce into shared GETs across spans.
     `ReadSpans::into_ranges` slices each caller range in original order with
     4 KiB page-offset alignment (`ptr % 4096 == start % 4096`).
   - **Synchronous memory probe:** `FileHandle::try_read_memory` and
     `RemoteFile::try_read_memory` check local memory synchronously with zero
     disk or network I/O. They return zero-copy `Bytes` for single-block memory
     hits (subject to `CallerPins` and `with_zero_copy_min_bytes`) and
     assembled `Bytes` for multi-block memory hits. They return `None` on any
     cache miss, disk-only block, invalid or empty range, `ObjectVersion::Uncached`,
     or shared-mode client without local memory.
   - **Disk hits:** Unpromoted disk hits (`DiskHit::Stay`, or when memory
     allocation finds no room for promotion) read only the touched `4 KiB` page
     spans into `ReadOutput`. A successful promotion into memory reads the
     entire block, up to 1 MiB. Linux uses `O_DIRECT` by default, while disabled
     direct I/O and non-Linux targets use positional file reads.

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
   with `ObjectVersion::Immutable`, `t4` reserves 1 leading byte (`0xff`) for
   the immutable key prefix, so the path limit is 1,023 bytes.

   On 64-bit targets, each `PathTable` leaf slot occupies 16 bytes.
   It contains the file size as a `u64` and an `Arc<FileEntry>`.
   Without a tag filter, `known_size` reads the inline size and skips
   `FileEntry`. With a tag filter, it verifies `FileEntry::matches_tag` before
   it returns the size.
   Both front ends expose this lookup without remote I/O:
   - `async fn T4Caching::known_size(&self, location: &Path) -> Option<u64>`
     queries the path index by path alone, or queries the owner in shared mode.
   - `async fn RemoteCache::known_size(&self, path: &str, version: &ObjectVersion) -> Option<u64>`
     checks the tagged entry for `ObjectVersion::Tag(tag)` and returns
     `Some(size)` only when its tag matches `tag`. It checks the
     `0xff`-prefixed entry for `ObjectVersion::Immutable` and always returns
     `None` for `ObjectVersion::Uncached`. Shared clients query the owner with
     the optional ETag field added in protocol version 10.

   `PathTable` uses second-chance FIFO. The path and ID indexes share one
   buffer for the path and ETag and one `referenced` bit per entry.
   A read through either index can set that bit. Eviction clears the bit
   and moves a referenced entry to the tail. After one full pass, eviction
   removes the oldest live entry even if readers set its bit again.

   `KnownFiles` uses strict FIFO order for its observation fence.
   `CacheBuilder::with_max_tracked_paths` sets both limits.
   At `CacheBuilder::build`, `t4` computes the default
   `max(65_536, 4 * total_chunks)` from configured `memory_capacity` and
   `disk_files` (`CacheFiles::disk_chunks`) via
   `ObjectCache::default_tracked_paths`.
   `KnownFiles` uses that default upfront on in-process caches, shared owners,
   and connected shared clients.
   `PathTable` uses that default on in-process caches, on shared owners, and on
   a shared client once it takes over ownership.
   Connected shared clients hold no local `PathTable` until takeover.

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

   In `RemoteCache`, callers select the version policy with `ObjectVersion`
   (`src/cache/object_version.rs`):
   - `ObjectVersion::Tag(String)` (with `From<String>` and `From<&str>`
     conversions): caches under `path` (`1,024`-byte path and tag limits).
     `RemoteStorage::get` receives `Some(tag)` and must validate it. The tag
     must be a strong validator (HTTP RFC 9110, Section 8.8.1). The cache
     compares tags as exact strings and does not reject weak tags. While an
     entry stays cached, including across log replay, the same
     `(path, tag, size)` must always identify identical bytes. Weak validators
     require `ObjectVersion::Uncached`.
   - `ObjectVersion::Immutable`: caches under `0xff || path` (`1,023`-byte path
     limit) because the caller guarantees the path always names identical
     bytes. `RemoteStorage::get` receives `None`.
   - `ObjectVersion::Uncached`: bypasses the cache (`try_read_memory` returns
     `None`, and `read` or `read_ranges` calls `RemoteStorage::get` directly
     with `None`).

   `ObjectVersion` intentionally omits `From<Option<_>>`, so callers without a
   tag choose explicitly between `Immutable` and `Uncached`.
   `RemoteFile` exposes `object_version(&self) -> &ObjectVersion`, and
   `ObjectVersion::as_tag(&self) -> Option<&str>` returns the wire tag.

6. **Index memory sits outside the chunk budget.** Index nodes come from the
   global allocator. Their size stays bounded. `BlockTable` holds at most one
   entry per chunk across both tiers, and `BoundedPathMap` bounds tracked paths
   in both `PathTable` and `KnownFiles`
   (`CacheBuilder::with_max_tracked_paths`).

### Eviction

7. **`PlacementPolicy` controls both tiers (`src/cache/policy/`).**
   The SemVer-exempt `unstable-placement-policy` feature (off by default)
   exposes `t4::policy` and `CacheBuilder::with_placement_policy`. It exports
   `Admit`, `BlockKey`, `BlockRead`, `BlockWrite`, `ChunkId`, `ClockPolicy`,
   `DiskHit`, `FileVersionId`, `MemoryVictim`, `PlacementPolicy`, `Tier`,
   `TierSizes`, and `VictimAction`. Every hook takes `&self` and keeps
   whatever concurrency-safe state the policy needs. `TierSizes` reports
   `memory_chunks() -> u32` (zero for disk-only caches) and
   `disk_chunks() -> Option<NonZeroU32>`. `FixedPlacementPolicy` is
   workspace-internal behind `__internal`.
   The trait hooks are:
   - `on_memory_hit(chunk, read)` records a memory hit.
   - `on_disk_hit(chunk, read) -> DiskHit` chooses `Stay` or `Promote`. The
     cache asks before issuing the disk read so a promotion reads the block
     into a memory chunk in one I/O.
   - `bypasses_cold_read(read, intent) -> bool` defaults to `false` so
     `on_remote_read` decides per block. `ClockPolicy` and
     `FixedPlacementPolicy` implement it to report when a cold read bypasses
     admission without per-block state. When it returns `true`,
     `ObjectCache::resolve_for_ranges` skips `PersistenceLog::changes` before
     any path eviction (`!has_evicted()`). After a path eviction, it still
     restores an evicted persisted version from the log via `adopt_matching`
     before it bypasses. If no live, persisted, or active fill matches, it skips
     `PathTable::provisional` staging, mints zero `FileVersionId`s, and routes
     through `Cache::fetch_direct`. `PathTable::join_provisional` still joins
     any matching active fill (`ProvisionalGuard` and `provisional_paths`).
   - `on_remote_read(read) -> Admit` chooses `Memory`, `Disk`, `Discard`, or
     `Bypass` while planning fetches. The policy observes every remote block
     read, including widened blocks (`BlockRead::asked() == false`).
   - `on_write(write: &BlockWrite<'_>) -> Admit` chooses where a newly written
     write-through block lands. It defaults to `Admit::Memory`. On a disk-only
     cache (`memory_chunks() == 0`), `Admit::Memory` stores nothing unless
     `spill_to_disk_when_memory_full()` returns `true`. Custom policies that
     want direct disk admission must return `Admit::Disk` as `ClockPolicy` does.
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
   - If the writer finds no disk chunk, it evicts the victim from memory.
     A closed queue or disk also causes eviction.
     If a write or log flush fails, `t4` evicts all memory victims in the batch.
   - If the writer panics, `t4` evicts victims still in the queue. If an active
     batch unwinds or is canceled, `t4` returns its unresolved victims under
     `catch_foreign_unwind`. If the policy panics, `t4` evicts the block
     with `MemoryPlacement::remove`.

   In memory-only mode (`disk_chunks() == None`), `Admit::Disk` degrades to
   `Admit::Discard` and `VictimAction::ToDisk` degrades to `VictimAction::Drop`.
   A memory-admitted fill that finds memory full falls back to
   `Landing::Passing` and delivers bytes to waiting reads without caching.

   The default policy is `ClockPolicy`, a lock-free CLOCK per tier. On two-tier
   caches, remote blocks go to memory, and memory victims move to disk (or drop
   in memory-only mode). On disk-only caches (`memory_chunks == 0`), reads and
   writes admit directly to disk (`Admit::Disk`) and disk hits stay on disk.
   With both tiers, a disk block promotes to memory on its second hit after a
   clock-hand sweep.

   Under `ReadIntent::Bypass`, `ClockPolicy` serves warm memory hits,
   unpromoted disk hits (`DiskHit::Stay`), log-restored disk versions, and
   matching in-flight fills. It leaves CLOCK reference bits unchanged. It
   returns `Admit::Bypass` for cold misses of any size regardless of
   `with_bypass_below`. A custom `PlacementPolicy`
   (`unstable-placement-policy`) receives `ReadIntent::Bypass` and chooses
   admission and promotion. For other intents, `CacheBuilder::with_bypass_below`
   bypasses cold asked misses below `bytes`, except `ReadIntent::Warm`.
   If a caller combines a nonzero `with_bypass_below` with
   `with_placement_policy`, `build()` fails with `Error::InvalidArgument`. Custom `ClockPolicy` builders can still call
   `ClockPolicy::with_bypass_below(bytes)`.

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
   The writer cannot evict disk chunks that readers hold for capacity
   replacement. It skips them and returns them to the policy after the scan,
   though path retirement and read errors can still close them
   (`13-persistence.md`, decision 13).
   `13-persistence.md` describes the queue and the `t4-disk-waker` thread.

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
   disk allocation, and seal the log within the boot. At runtime,
   `DiskWriter` compacts the log online between batches once appended records
   reach the compaction threshold or metadata bounds trigger (`13-persistence.md`,
   decision 8). That threshold defaults to 64 MiB and is configurable internally
   via `__internal` `with_max_log_bytes`.

   At open, `CacheFiles` checks that each path still names its locked file.
   A path change during open causes `build` to fail.
   A short file or an incorrect owner stamp on the first 4 KiB page causes a cold start.
   These checks cannot detect all changes between runs (`13-persistence.md`, decision 13).
   The cache requires exclusive access to its files while open.
   Before each new allocation, `DriveHeadroom` requires at least 66 MiB free
   on the target device. Other devices keep their own budgets.

### Front end

10. **Two front ends fetch from the remote store.**
    - **`T4Caching`** (`src/cache/t4_caching/object_store_integration.rs`,
      behind the default `object-store` feature) wraps an
      `object_store::ObjectStore` (0.14, the version in DataFusion 56). It exposes
      `FileHandle` via `open` and `open_listed`, along with `get_range`,
      `known_size`, `invalidate`, `invalidate_all`, and `stats`.
    - **`RemoteCache`** (`src/cache/t4_caching/remote.rs`, also available with
      `default-features = false`) wraps a user-supplied `RemoteStorage` trait.
      It returns `RemoteFile` handles via `open(path, version, size)` with an
      explicit `ObjectVersion` and no `HEAD` requests. `RemoteFile` supports
      `read`, `read_ranges`, and `try_read_memory`. `RemoteCache` exposes
      `known_size`, `admit_committed`, `invalidate`, `invalidate_all`, and
      `stats`.

    Both front ends share one unified `CacheBuilder<T>`. When `memory_capacity`
    is `0` or omitted with at least one disk file, `CacheBuilder::build`
    creates a disk-only cache on Unix or with simulation. Any positive
    `with_memory_capacity` requires at least 1 MiB. Each optional Unix disk
    file also requires at least 1 MiB. The cache stripes blocks equally across
    files, and every file must configure the same number of whole 1 MiB blocks.
    The cache can use memory alone on Linux, macOS, and Windows.

    `with_disk_queue_depth(u32)` overrides the automatic
    `(devices * 32).clamp(64, 256)` disk queue depth computed from distinct
    `st_dev` devices across disk files, excluding the log file.
    `with_network_bytes_in_flight(u64)` sets the in-flight GET cap (default
    200 MB). `with_straggler_quantile(Option<f64>)` and
    `with_footer_racing(bool)` provide declarative tail-latency controls on
    `CacheBuilder<T>`. `with_straggler_quantile(Some(q))` requires `with_sleep`
    or `with_simulation`, while `None` disables late racing without a timer.
    `with_sleep` defaults to `Some(0.9)`, while `with_simulation` alone
    defaults to `None`. Direct I/O, log file, tracked-path limit,
    `with_zero_copy_min_bytes`, `with_bypass_below`, and
    `with_placement_policy` (`unstable-placement-policy`) are all optional.
    `ReadPolicy`, `with_read_policy`, `with_waiting_gets_merged`, and
    `with_max_log_bytes` are workspace-internal behind `__internal`.

    `t4` plans and issues remote `GET` requests itself. This design lets `t4`
    split, merge, coalesce, and race requests to saturate the NIC (network
    interface card) (`06-read-modes.md`). `InFlight` deduplicates cached and
    discarded blocks: concurrent readers of an active fetch wait on it unless
    a racing plan adds a racer. Cold misses returning `Admit::Bypass`
    (including `ReadIntent::Bypass` under `ClockPolicy`) still hit resident
    tiers, log-restored disk versions,
    and active fetches. Otherwise they issue an exact-range `GET` and claim no
    in-flight block slot.

    **Writes, invalidation, and mutations.** Copies, renames, deletes, and
    listings forward to the inner store. Callers can also invalidate cached
    state explicitly after external changes on either front end:
    - `T4Caching::invalidate(&self, location: &Path)` drops the `KnownFiles`
      entry, bumps the stripe epoch, and retires `PathTable` versions for that
      path. On shared clients, it queues `ForgetPath` and awaits owner
      confirmation when reachable.
    - `T4Caching::invalidate_all(&self)` clears all `KnownFiles` entries under
      ordered stripe locks, bumps every stripe epoch, retires all `PathTable`
      versions, and awaits shared-owner confirmation.
    - `RemoteCache::invalidate(&self, path: &str)` and
      `RemoteCache::invalidate_all(&self)` retire both tagged and immutable
      entries for the path (or all paths) locally or on the shared owner.
      If a caller retires a persisted path after `shutdown()`,
      `persistence_healthy()` becomes false and `disk_healthy()` stays true.

    By default, mutating operations retire cached `KnownFiles` metadata and
    `PathTable` mappings for affected paths and do not cache newly written bytes:
    - Failed conditional writes, copies, or renames returning `AlreadyExists`
      still drop `KnownFiles` metadata while preserving `PathTable` mappings.
    - In-process or on the shared-mode owner, a single-ETag `PutMode::Update`
      (without a named `version`) that fails with `Precondition` retires only
      that rejected ETag from `PathTable` (`PathRetirement::OnlyETag`); shared
      clients retire all `PathTable` mappings for the path.
    - All other `Precondition` or write errors retire all `PathTable` mappings
      for the affected path(s) (`PathRetirement::All`) alongside `KnownFiles`
      metadata.

    Opt-in write-through (`CacheBuilder::<T4Caching>::with_write_through(max_staged_bytes)`)
    takes an explicit byte budget (`0` disables write-through by default). With
    a positive budget such as `64 << 20`, it stages `put`, `put_opts`,
    `put_multipart`, and `put_multipart_opts` payloads locally or on the shared
    owner. Shared clients skip local staging and queue path retirement on the
    owner. Clones share both the byte staging budget and a 16,384-piece staging
    cap. `T4Caching` admits committed blocks best-effort into the cache and
    never fails a committed remote write.

    Because `PutResult` carries no `last_modified`, writes still invalidate
    `KnownFiles`. While blocks stay resident, the first unconditional read
    sends at most one `HEAD` and zero body `GET`s. A conditional `If-Match`
    read on cold metadata instead forwards directly to the origin (`0` `HEAD`s
    and `1` body `GET`).

    Each in-flight write-through ticket tracks concurrent observations directly
    in `AdmissionTrack` (`src/cache/storage/write_admission.rs`) via
    `ConcurrentObservation::{Duplicate, Fenced, Checking}`. That ticket state
    lets observation evidence survive FIFO metadata eviction.
    When a write finishes after a `Duplicate` or `Fenced` observation,
    `WriteReservation::recheck_size` transitions the ticket to `Checking` so
    later observations fence admission. It removes any matching previous
    metadata slot and increments the stripe epoch only when that removal
    succeeds. Unless a `Duplicate` observation already matches the committed
    `(tag, size)`, `recheck_size` returns `Some(size)` to request a
    confirmatory probe.
    `WriteReservation::complete` then issues that confirmatory `HEAD` request
    with the caller's `PutOptions` or `PutMultipartOptions` extensions before
    it admits the blocks.

    On `RemoteCache`, `RemoteCache::admit_committed(path, version, pieces)`
    admits up to 16,384 non-empty caller-committed vectored `Bytes` pieces
    and returns a `RemoteFile` with zero remote requests. On a local cache or
    shared owner, one `PersistenceLog::changes` lock (or `Tiers::retire_lock`
    without a log) serializes admission across `adopt_matching` and
    `PathTable::admit_committed`. `PathTable::admit_committed` retires the
    superseded namespace key before it publishes the new entry, so lock-free
    lookups can briefly miss both keys. When retirement removes a logged
    version with pending frees, it flushes the log once:
    - `ObjectVersion::Tag(tag)` retires any `Immutable` entry and any `Tag`
      entry with a different `(tag, size)`. It reuses a matching committed,
      persisted (`adopt_matching`), or provisional `(path, tag, size)` entry,
      so resident blocks stay intact and the write fills gaps.
    - `ObjectVersion::Immutable` always retires both `Immutable` and `Tag`
      entries. When ID capacity remains, it mints a fresh `FileVersionId` and
      replaces resident blocks even if the byte size stays unchanged.
    - `ObjectVersion::Uncached` (or writes over cache limits) admits no
      blocks and retires all cacheable keys for the path (`forget_committed`).
      A 1,024-byte path retires only the tagged key because `0xff || path`
      exceeds the 1,024-byte key limit (immutable keys require
      `path.len() <= 1,023`). Paths over 1,024 bytes are uncacheable and need
      no retirement.
    - If `pieces` yields more than 16,384 non-empty pieces (with total size at
      most `FileVersion::MAX_SIZE`), the owner admits only metadata. Matching
      `Tag` entries keep their blocks, while `Immutable` writes retire old
      blocks without a replacement fill.
    - Shared clients do not stage or admit blocks. They sum piece lengths,
      queue superseded-key retirement on the owner, and run best-effort
      `sync_forgets()` before they return. Cacheable `ObjectVersion::Tag` writes
      send `ExceptVersion { e_tag, size }` for `path`. When
      `path.len() <= 1,023`, they also send `All` for the immutable key.
      `Immutable`, `Uncached`, and over-limit writes send `All` for each
      cacheable key (tagged only at 1,024 bytes, none above 1,024 bytes).

    **`ObjectStore` edge semantics.** `T4Caching::get_range(&self, location, range)`
    reads a byte range and issues no `Attributes` `HEAD`. Each response to
    a byte request must cover the requested range, and a full GET must cover
    `0..meta.size`. Forwarded `If-Match` responses verify the returned ETag
    (`EntityTag::matches`).

    Streamed responses check exact byte lengths, accept up to 64 consecutive
    empty pieces, and reject the 65th (`BodyBounds`). They defer final-block settlement until EOF confirmation. On an oversized
    response, a primary fetch retires settled prefixes via `abort_oversized`,
    while a late racer records `IoPhase::Failed` and leaves the primary fetch
    active.

    For a non-`HEAD` `GET` with `If-Match`, `T4Caching` skips the initial
    `HEAD` and serves cached bytes when the strong ETag matches. It requests
    attributes only if the cache lacks them (decision 11).

    The adapter forwards these requests directly to the inner store without
    `GetQueue` or its telemetry.

    - A GET with a different `If-Match` tag or an `If-None-Match` condition
    - A GET with an `If-Modified-Since` or `If-Unmodified-Since` condition
    - A conditional or ranged `HEAD`
    - A request for a named `version`
    - An untagged `get_opts` request (no strong ETag)

    Plain `HEAD` requests report `range = 0..size`. `get_ranges` rejects empty
    or inverted ranges (`start >= end`) and ranges that start at or past EOF
    (`start >= size`). For ranges that start before EOF and cross it
    (`start < size < end`), `get_ranges` clamps the end to `size`. With a
    strong ETag, `get_ranges` uses `ReadSpans` and `O(touched blocks)`
    planning, like `FileHandle::read_ranges` and `RemoteFile::read_ranges`.
    `ReadSpans` merges ranges whose 4 KiB page windows overlap or touch and
    keeps exact outer caller byte boundaries. Without a cacheable strong ETag,
    `get_ranges`
    (`UntaggedSpans`) coalesces gaps up to `OBJECT_STORE_COALESCE_DEFAULT`
    (`1 MiB`), fetches through `Network::fetch_direct`, and caches no blocks.
    `get_ranges` permits up to `MAX_ATTEMPTS = 3` total attempts (two retries)
    on version or precondition changes.

    `T4Caching::get_range` without a cacheable strong ETag (and `Ok(None)`
    fallbacks) also routes through `Network::fetch_direct` and caches no
    blocks. That path uses `GetQueue`, reports `Io::Get` events, increments
    `CacheStats::{remote_gets, remote_bytes_read}`, and returns 4 KiB
    page-offset-aligned buffers. Untagged `get_opts` forwards directly to the
    inner store without `GetQueue` or its telemetry, along with `get_opts`
    `Ok(None)` and `Precondition` retries. For `get_range`, only invalid or
    out-of-bounds calls and `Precondition` retries forward directly to the
    inner store.

    When `with_zero_copy_min_bytes` is nonzero, `get_ranges` and `read_ranges`
    copy any split sub-slice shorter than `zero_copy_min_bytes` via
    `ReadOutput::copy_slice` into a compact 4 KiB page-offset-aligned buffer.
    Uncoalesced and exact-span reads avoid a second copy, and allocation
    failures keep the original slice. For cold-landed blocks larger than
    64 KiB, sub-slices up to 64 KiB also copy out when
    `zero_copy_min_bytes <= 64 KiB`.

    `delete_stream` caps in-flight path tracking at
    `InFlightDeletes::MAX_IN_FLIGHT = 32_768`. It pauses input-stream polling
    while it collects a ready output batch, then releases that pause before
    `sync_forgets()` and output delivery. It resolves unambiguous single-path
    `NotFound` errors and keeps other pending paths valid. It deduplicates
    repeated input stream errors via
    `last_input_failure == Some(current_observation)` rather than a permanent
    full-cache wipe. Once pending paths and input errors drain to zero, it
    resets `overflowed`.

    Before EOF, `delete_stream` sends a final empty batch through
    `sync_forgets()` if unconfirmed paths remain. On mid-stream errors or early
    stream drop, it invalidates in-flight paths or clears all cached metadata
    when tracking overflows. The cache groups up to 1,024 ready results from
    store requests already in flight. Each batch requests one retirement
    confirmation and needs at most one pass over pending paths.

11. **`T4Caching` caches object metadata in `KnownFiles` and guards against
    stale updates.** `KnownFiles` caches `ObjectMeta` and `Attributes` per path
    inside a `BoundedPathMap` with FIFO eviction. `with_max_tracked_paths`
    configures its size. By default, `CacheBuilder::build` computes capacity
    from `memory_capacity` and `disk_files` (`CacheFiles::disk_chunks`) as
    `max(65_536, 4 * total_chunks)` across all roles. Entries have two states:
    `Verified` (from store `LIST`, `HEAD`, or `GET` responses) and `Listed`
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
    version, even if `LIST` omits the version. When `LIST` omits `e_tag`
    (`meta.e_tag.is_none()`), `KnownFile::covers` preserves a strong-ETag
    verified entry when `size` and whole-second `last_modified.timestamp()`
    match and `version` is compatible. `KnownFile::compatible_version` treats
    versions as compatible when both `version` strings match or either entry
    omits `version`.

    Whole-second matching tolerates HTTP `HEAD` sub-second truncation and still
    retires stale entries across whole-second mutations. A covered observation
    preserves the existing entry and its attributes. If an untagged `LIST` hits
    a covered entry during an in-flight write, `KnownFiles::remember` records
    `ConcurrentObservation::Fenced` (`note_fenced_observation`) instead of
    `Duplicate`. On a successful staged strong-ETag write-through,
    `WriteReservation::complete` then still runs a confirmatory `recheck_size`
    `HEAD` (even for content-addressed tags). An uncovered observation replaces
    the metadata and drops the old attributes. A different ETag or size also
    retires superseded versions in `PathTable`.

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
    - A failed `If-Match` without `If-None-Match` or timestamp conditions, and
      with one strong ETag (`EntityTag::strong`), retires the rejected ETag
      (`PathRetirement::OnlyETag`). If `KnownFiles` holds a compatible verified
      entry with a strong ETag, it retires `PathRetirement::ExceptVersion`
      instead. `EntityTag::strong` follows RFC 9110 section 8.8.3 and also
      accepts bare opaque tokens and quoted spaces or tabs for store
      compatibility. Unquoted
      whitespace or commas, leading or trailing whitespace outside quotes, weak
      `W/` tags, `*`, empty strings, and control characters fail `single_etag`
      and force `PathRetirement::All`.
    - `NotModified` without `If-Match` or timestamp conditions, and with one
      strong `If-None-Match` ETag (`EntityTag::strong`), preserves a compatible
      verified entry. It retires all other versions (`PathRetirement::ExceptETag`,
      or `PathRetirement::ExceptVersion` when a compatible strong-ETag verified
      entry exists). Any other `If-None-Match` value (such as multiple tags,
      weak tags, or `*`) forces `PathRetirement::All`.
    - Mixed `If-Match` and `If-None-Match` conditions, or any timestamp
      condition, force `PathRetirement::All`. A timestamp-only `304` also
      removes verified metadata because a timestamp cutoff can match an older
      replacement.

    Without a strong ETag, `get_ranges` pins each span to the snapshot version
    if the store supplied one. A `NotFound` response to an unversioned request
    retires all versions of the path. Any other span failure calls
    `KnownFiles::forget_if_current`. That method matches untagged lineage
    (`Observations::lineage_gen`, which `LIST -> HEAD` metadata upgrades
    preserve) or an explicit `version`. It routes through
    `apply_path_invalidation` so failed untagged reads fence earlier cold
    probes. That helper uses `Remove` when the entry matches or does not exist,
    and `BumpCompatibleObservation` when another version occupies the slot.

    If a condition fails or the pinned version disappears, the adapter
    requests current metadata before it retries the entire read.
    A caller that names a historical version in `get_opts` leaves current
    metadata and blocks intact.

    `Attributes` include the content type and user metadata. They live in
    memory only. A `HEAD` or `GET` response supplies them.
    If a verified entry lacks attributes, `head` sends a `HEAD`.
    On a verified entry without attributes, `get_opts` with cached bytes also
    sends a `HEAD`. A `Listed` hint with a matching `If-Match` skips that
    attribute probe.

    When `GetOptions::extensions` is empty, concurrent `HEAD` probes coalesce
    single-flight across 64 `HeadStripe` locks that hold `Arc<HeadFlight>`
    entries. Each flight keys on
    `(Path, HeadGeneration { stripe, epoch, slot, evicted })`. `HeadFlight`
    implements `Wake` directly, and waiters defer `Waker` registration until
    `Poll::Pending` so immediately ready probes skip waker allocations.
    Waiters drive the inner `HEAD` future cooperatively and do not hold stripe
    or flight locks across `poll` or `drop`. When the last waiter drops, the
    flight cancels.

    Store errors publish `FlightAnswer::Failed`, so waiting followers issue
    parallel direct `HEAD` requests and do not serialize retries. Mid-poll
    driver panics publish `FlightAnswer::Panicked`, so followers retry through
    a fresh shared flight. When `GetOptions::extensions` is non-empty, the
    adapter bypasses coalescing and forwards the caller's extensions through
    `ask_store`. An attribute update for the same verified bytes needs no new
    retirement.

    A shared client runs a best-effort retirement flush before a successful
    current-version `HEAD` or forwarded read. Forwarded requests with an
    explicit `GetOptions::version` skip that flush. All compatible verified
    snapshots share one `SlotLease::barrier_gen`
    (`fetch_max(..., Ordering::Release)`), so earlier compatible handles also
    wait for that flush. If the owner remains unreachable after one reconnect
    probe, the retirement stays queued for later replay or takeover. A warm
    `HEAD` runs that flush only for an unconfirmed entry retirement, while
    cached body reads confirm earlier retirements through `StartRead`.

    For any cached `get_opts` range above 32 MiB, the stream reads at most
    32 MiB per window. This includes partial ranges and `Listed` entries
    with a matching `If-Match`. The cache checks the first window before
    it returns the headers. Each later poll reads at most one more window
    with the same ETag, size, and `GetOptions::extensions` (including any
    `ReadIntent` such as `ReadIntent::Bypass`).

    `open_listed` reuses a verified entry only when the caller supplies
    a matching ETag and size. A conflicting hint stays on the handle
    and leaves the verified entry intact. A successful conditional read
    can then verify the new version. If no verified entry exists, the
    cache records the hint as `Listed`. A hint alone cannot answer `head`
    or an unconditional `get`.

    For a `Listed` entry, a matching `If-Match` request can skip the
    `HEAD` for attributes. It returns empty attributes if no store
    response supplied them.
    `FileHandle::read`, `FileHandle::read_ranges`, `FileHandle::try_read_memory`,
    and `get_ranges` return bytes only and never issue a `HEAD` for attributes.

### Observability

12. **`T4Caching::stats()` and `RemoteCache::stats()` return a 64-byte
    lock-free `CacheStats` snapshot.** `CacheStats` and `CacheMode`
    (`src/cache/stats.rs`) are both `#[non_exhaustive]` and implement
    `Clone, Copy, Debug, PartialEq, Eq`. `CacheMode` reports the local process
    role: `InProcess`, `SharedOwner`, `SharedClient`, or `SharedDisconnected`.

    Snapshots take no locks, perform no I/O, and never issue IPC to another
    process. Passive gauges use standard atomics with zero Shuttle schedule
    points and perform zero hot-path atomic writes on memory hits.
    `stats()` scans memory chunks once via `CallerPins::pinned_chunks()`, so
    snapshot creation scales with memory chunk count. `memory_pinned_bytes()`
    multiplies that stored chunk count by the block size. The scan
    short-circuits each chunk via `UNSTRIPED_OWNER` (pinned) and
    `STRIPED_OWNER` (unpinned when clear) before it scans the 61 stripes.

    Shared clients (`SharedClient` and `SharedDisconnected`) report `0` for
    local tier, `tracked_paths`, and `evicted_blocks` fields, and report
    their own `remote_gets` and `remote_bytes_read`.

    `CacheStats` is 64 bytes on 64-bit targets and exposes 12 public getters.
    They cover role and health (`mode`, `disk_healthy`, `persistence_healthy`),
    memory (`memory_capacity_bytes`, `memory_used_bytes`, `memory_pinned_bytes`),
    and disk (`disk_capacity_bytes`, `disk_used_bytes`).
    The remaining getters report `tracked_paths`, `remote_gets`,
    `remote_bytes_read`, and `evicted_blocks`. `evicted_blocks` counts live
    block evictions across memory and disk tiers (including demotions) and
    excludes explicit path retirement. `disk_healthy` stays `true` after clean
    `shutdown()` and post-shutdown invalidations (`AppendState::Invalidated`).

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
| `src/cache/object_version.rs` | `ObjectVersion` (`Tag`, `Immutable`, `Uncached`) | 4, 5, 10 |
| `src/cache/stats.rs` | `CacheStats` and `CacheMode` lock-free snapshots | 12 |
| `src/cache/io_report.rs` | `IoReport` unwind-safe I/O lifecycle reporting | 10 |
| `src/cache/cache_stores/` | `CacheStore` enum, `StoreRound` (`drive`, `wait_for_fetches`), `CacheStoreFetch` trait, `InProcessCacheStore`, and multiprocess `SharedCacheStore` (`11-shared-mode.md`) | 3, 10 |
| `src/cache/network/` | `Network`, `RangeReader`, racing and streaming `GET` execution (`get.rs`), and `GetQueue` (`get_queue/`) | 10 |
| `src/cache/storage/cache_store/` | `ObjectCache` reads, fills (`FetchedBlocks`), promotions, evictions (`publication.rs`), `write_through.rs`, and `disk_writer/` (`DiskWriter`, `PendingDisk`, `batch.rs`) | 3, 7, 8, 9 |
| `src/cache/storage/in_flight/` | `InFlight` fetch deduplication and wait timeouts | 4, 10 |
| `src/cache/storage/persistence/` | Disk-tier persistence log, strict replay, and online compaction | 9 |
| `src/cache/policy/` | `PlacementPolicy` (`bypasses_cold_read`), `ClockPolicy`, `FixedPlacementPolicy`, `ReadPolicy`, `FetchRuns`, and `RaceStragglers` | 7 |
| `src/cache/storage/index/` | `PathTable` (`paths/mod.rs`), `BlockTable`, `FileVersion`, `PageWindow`, `ReadPlan`, and `ReadSpans` (`spans.rs`) | 1, 3, 4, 5, 6 |
| `src/cache/bounded_path_map.rs` | Bounded path map shared by `PathTable` and `KnownFiles` | 4, 11 |
| `src/cache/read_output/`, `src/cache/page_align.rs` | Page-aligned output buffers and Verus-verified alignment/layout arithmetic | 3 |
| `src/cache/storage/chunks/`, `src/cache/storage/memory/`, `src/cache/storage/disk/`, `src/cache/storage/cache_file_owner.rs`, `src/cache/storage/write_admission.rs` | Free-chunk bitmap, `ChunkTable`, `MemoryPool` + `caller_pins/`, `DiskChunks`, `CacheFiles`, `DriveHeadroom`, `CacheFileOwner`, `AdmissionGate`, and `AdmissionTickets` / `AdmissionTrack` (`ConcurrentObservation`) | 2, 3, 8, 9, 10, 11 |
| `src/io/` | `IoWorker`, Linux `io_uring`, fallback thread pool, simulated driver, and `AlignedBuf` | 2 |
| `src/sim/` | Deterministic simulation engine (`Simulation`), virtual clock, and fault-injecting in-memory disk (`simulation` feature) | 9 |

Unit tests sit beside each module. Seeded concurrency tests
(`cargo test --locked --features shuttle`) exercise `ChunkTable`, `ClockPolicy`,
`ObjectCache`, `KnownFiles`, and shared mode under arbitrary thread and I/O
interleavings (`12-seeded-concurrency-tests.md`). Deterministic simulation
tests, Verus proofs, and fuzz targets (`fuzz/README.md`) check invariants
across crash, fault, and concurrent-mutation scenarios
(`14-simulation-and-verification.md`). Unit and Shuttle suites call
`ObjectCache::check_at_rest`. Integration, property, and fuzz suites call
`t4::__internal::CacheVerifier` (`__verify`) to verify that `BlockTable` and
both tiers agree with no leaked chunks.
