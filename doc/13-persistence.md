# 13 — Persistence

Status: built and measured on Linux NVMe. The persistence log keeps the disk
tier warm across clean shutdowns and process kills within one host boot.

`t4` is a cache: the remote store holds the authoritative data. The cache may
lose any block, but it must never return wrong bytes (`03-cache.md`). Keeping
the disk tier warm across restarts within one host boot avoids refetching
cached blocks. Persistence guarantees cache coherence, not crash durability
across reboots: there is no `fsync` and no clean-reboot mark. Within a host
boot, `T4Caching::shutdown().await` and `RemoteCache::shutdown().await` drain
pending disk writes and seal the log (`AppendState::Sealed`).

| Process termination | Stage 1 (snapshot, superseded) | Stage 2 (current log) |
|---|---|---|
| Clean drop or `shutdown().await` | Warm | Warm |
| `SIGKILL` or process crash | Cold | Warm in steady state. Recent writer batches can require up to 48 MiB of refetches. A crash during owner rotation can cause a cold start. |
| Any exit followed by host reboot | Warm after clean drop, else cold | Cold |

The 48 MiB limit applies only to recent writer batches (decision 4).
It excludes blocks that moved from disk to RAM if the writer flushed their `Free` records before the crash.

At startup, a crash between the `<log>` rename in `PersistenceLog::rebase` and `CacheFileOwner::claim` can leave different owner IDs.
The next build rejects the mismatch and starts cold.
If the write to `<log>.tmp` fails before the rename, the previous owner stamps and log remain valid.

## Terms

| Term | Definition |
|---|---|
| **Log** | Optional file configured via `CacheBuilder::with_log_file`: header, base snapshot, and appended records |
| **Base** | Full disk-tier snapshot (`LogBase`, format 2): file versions with blocks on disk, their `(block_index, ChunkId)` entries, and `next_id` |
| **Record** | Checksummed batch of entries: 12-byte header (`[len, body_crc32c, header_crc32c]`) followed by encoded entries (at most `16 MiB` per record body) |
| **Entry** | `Path` (path, `e_tag`, size, version ID), `Add` (version ID, block index, chunk), or `Free` (chunk) |
| **Batch** | Up to `min(16, queue_depth)` blocks written to disk together, one batch at a time |
| **Owner page** | First 4 KiB page (`CacheFileOwner::PAGE`) of every cache file, stamped with `b"t4 owner"` magic and a 16-byte owner ID |

## Decisions

1. **The log guarantees coherence, not cross-reboot durability.** The log may
   lose trailing entries, but it must never name a chunk that holds bytes
   belonging to a different block. Corruption could happen in two ways:
   naming a chunk before its block is written, or continuing to name a chunk
   after it is overwritten. Every rule below closes one of those two hazards
   without calling `fsync` (decision 4).

2. **An append-only log replaces exit-only snapshots.** Stage 1 wrote a
   snapshot only at clean drop and deleted it on open, so any killed process
   restarted cold. Stage 2 keeps a live log consisting of a `LogBase`
   followed by incremental records appended around each disk write batch
   (decision 3). Replay applies every complete record to the base in order.
   It advances `next_id` past every `Path` entry so version IDs never repeat
   within a cache lifecycle (`03-cache.md`, decision 5).

3. **The disk writer records a path at its first disk write.** The
   live path directory and the log share a version ID. Only the log tracks
   disk ownership. A version that stays in RAM adds no `Path` record.

   The writer processes one batch at a time.

   1. The writer allocates chunks and evicts disk blocks as necessary.
   2. Under the log lock, the writer looks up each unknown ID in `PathTable`.
      It discards blocks for absent IDs. It queues a `Path` for each new
      ID and flushes all pending records before any chunk overwrite.
   3. The writer submits the data writes and waits for completion.
   4. Under the same log lock, the writer checks each ID again. It publishes
      each successful, live block and queues its `Add`. The next batch,
      compaction, or shutdown flushes these entries.

   `PathTable` uses second-chance FIFO. The path and ID indexes share one
   `referenced` bit per entry. Eviction clears the bit and moves a referenced
   entry to the tail at most once per pass.

   Version resolution and retirement follow explicit rules by namespace and
   caller mode. Tagged entries key under `path`, while `RemoteCache`
   `ObjectVersion::Immutable` entries key under `0xff || path`. Each key has at
   most one live ID in the log. Retirement also covers IDs that `PathTable`
   evicts from the directory:
   - **Reads (`resolve_for_read` and `adopt_matching`):** A read restores an
     evicted ID from the log if the log still holds a matching `(path, tag,
     size)` entry. `ObjectVersion::Immutable` matches `(0xff || path, "",
     size)` and reuses resident blocks. When
     `PlacementPolicy::bypasses_cold_read` returns `true` and no entry or
     active fill matches, `resolve_for_read` skips `PersistenceLog::changes`
     unless `PathTable::has_evicted()` is `true`. It skips `provisional`
     staging and commits no 0-block `PathTable` entry.
   - **`T4Caching` write-through (`resolve_fresh_write`):** Successful write
     admission retires all previous IDs for `path`. This rule covers evicted
     IDs in the log even if the replacement stays in RAM. If ID capacity
     remains, the cache allocates a fresh `FileVersionId`.
   - **`RemoteCache::admit_committed` (in-process cache or shared-mode owner):**
     A shared client admits no blocks. It sums piece lengths, queues
     superseded-key retirement on the owner, and runs best-effort
     `sync_forgets()` before it returns. On an in-process cache or shared owner,
     admission holds one `PersistenceLog::changes` lock (or `Tiers::retire_lock`
     without a log) across `adopt_matching` and `PathTable::admit_committed`.
     When retirement removes a logged version with pending frees, it flushes
     the log once:
     - `ObjectVersion::Tag(tag)` retires any `Immutable` (`0xff || path`) entry
       and any `Tag` entry with a different `(tag, size)`. If a matching
       `(path, tag, size)` exists in `PathTable`, `provisional`, or the log
       (`adopt_matching`), it reuses that `FileVersionId` and keeps its blocks.
     - `ObjectVersion::Immutable` never calls `adopt_matching`. It retires both
       `Immutable` (`0xff || path`) and `Tag` (`path`) entries. When ID
       capacity remains, it mints a fresh `FileVersionId` and replaces resident
       blocks even when the byte size stays identical.
     - `ObjectVersion::Uncached` (or an uncacheable path, tag, or size) admits
       no blocks and retires all cacheable keys for the path. A 1,024-byte path
       retires only the tagged key because `0xff || path` exceeds the
       1,024-byte key limit (immutable keys require `path.len() <= 1,023`).
       Paths over 1,024 bytes are uncacheable and need no retirement.

   Retirement flushes all pending `Free` records for a known ID to the OS
   page cache before it returns. That flush covers earlier frees from promotion
   or eviction. Both `T4Caching::{invalidate, invalidate_all}` and
   `RemoteCache::{invalidate, invalidate_all}` follow this path, including on
   disk-only caches (`memory_capacity = 0`). Compaction-retry metadata caps and
   the `Add` byte cap (decision 8) never block `Free` records. Retired or
   overwritten disk chunks therefore flush before reuse or retirement return
   and cannot resurrect on same-boot crash replay. On an already `Sealed` log
   (decision 6), `retire_versions` truncates the log into
   `AppendState::Invalidated` only when it retires a version still in
   `known_versions`. That keeps `CacheStats::disk_healthy()` `true` and marks
   `CacheStats::persistence_healthy()` `false`. If the path has no
   logged disk version, the sealed log stays intact.

4. **Appends never call `fsync`.** After a process dies, the OS page cache
   retains appended log bytes, and completed direct-I/O chunk writes are
   already on the drive. In steady state, a `SIGKILL` can lose up to
   three recent writer batches (48 MiB).

   - The last written batch without a flushed `Add` record
   - The batch in flight
   - The queued batch

   Promotion to RAM removes the disk copy from the index.
   If the writer flushed its `Free` record before the crash, replay cannot
   restore that block. These refetches are additional to the three batches.

5. **Log lifetime is scoped to one host boot.** A machine crash can lose dirty
   page-cache bytes or reorder volatile drive writes, which breaks the
   ordering in decision 3. The log header therefore records the host boot UUID
   (`/proc/sys/kernel/random/boot_id` on Linux, `kern.bootsessionuuid` on
   macOS). Opening a cache replays the log only if the boot ID matches.

   Sync-free appends require the kernel page cache for the mounted filesystem
   to survive process exit within one `boot_id`. A forced filesystem shutdown
   or journal abort can discard dirty pages without a reboot. The guarantee
   excludes these events.

   After any host reboot (planned or unplanned), the cache starts cold. Desktop
   hosts such as Studio terminate without dropping the cache
   (`archive/10-spiral-integration.md`, decision 7), so cross-reboot syncs
   and clean-exit marks are omitted. Callers that want pending writes drained
   and sealed within the current host boot call `T4Caching::shutdown().await` or
   `RemoteCache::shutdown().await` (decision 6).

6. **Clean shutdown and `Drop` seal the log or mark it failed, and startup
   rebases it.**
   - **`shutdown().await`** drains `DiskWriter` and closes disk allocation.
     It flushes and seals `PersistenceLog` (`AppendState::Sealed`).
     Later reads append no records. A subsequent `Drop` leaves the log intact.
     If a path retirement removes a persisted version after shutdown, the log
     truncates into `AppendState::Invalidated` (or `AppendState::Failed` if
     invalidation I/O fails). `AppendState::Invalidated` prevents replay of
     retired blocks, causes repeated `shutdown()` calls to return `Err`, sets
     `persistence_healthy()` to `false`, and leaves `disk_healthy()` `true`.

     If the writer panics, `FinishGuard::drop` calls `Tiers::writer_panicked`
     before `PendingDisk::finish_writer` wakes the `shutdown()` callers.
     `CacheFiles::fail` closes disk allocation and calls `PersistenceLog::mark_failed()`.
     That call clears the metadata and rejects further entries.
     It truncates the open log or clears the owner stamps if truncation fails.
     The next restart starts cold.
   - **`Drop`:** In threaded mode, dropping a cache without a prior
     `shutdown().await` synchronously stops the writer, drains queued writes,
     and closes disk allocation. It then seals the log (or calls
     `mark_failed()` if the writer failed), ignoring persistence I/O errors.
     If the last handle drops inside a waker running on `t4-io-worker`, `Drop`
     skips waiting and log sealing: it marks the log failed, closes disk
     allocation, and stops the writer asynchronously so it cannot deadlock
     against the worker. In simulation mode (`--features simulation`), `Drop`
     simulates process termination and skips draining and flushing. Only
     `shutdown().await` performs a clean shutdown in simulation mode.
   - **Startup rebase.** Each build checks the log against the old owner
     stamps under the file locks, generates one fresh owner ID, even after a
     warm restart, writes the valid block locations (or an empty base) under
     that ID to `<log>.tmp`, renames `<log>.tmp` over `<log>`, and then stamps
     all files with that fresh owner ID before any chunk can be reused. An
     offline copy or hard link of a previous build's log retains the old ID and
     can no longer claim reused chunks (copying or hard-linking `<log>` while
     the cache is running violates exclusive file ownership). If `<log>.tmp`
     fails before the rename, the previous owner stamps and `<log>` remain warm;
     if the process dies after the rename and before `claim` finishes, the new
     `<log>` mismatches the unclaimed file stamps and the next build falls back
     to a cold start.

7. **Replay enforces strict format and Verus-verified chunk invariants.**
   `LogBase::FORMAT = 2` (`b"t4 disk\n"`) and `DiskLog::FORMAT = 2`
   (`b"t4 log\n\0"`) use little-endian encoding. `DiskLog` writes the magic,
   format, 16-byte boot ID, base length, base CRC32C, and `LogBase` bytes,
   followed by records. Each record begins with a 12-byte header
   `[len: u32, body_crc32c: u32, header_crc32c: u32]`. Pending flushes split
   entries into records whose body never exceeds `MAX_RECORD_BODY_BYTES`
   (`16 MiB`).

   Replay validates every invariant:
   - Header checks verify the magic, format, block size, `chunks_per_file`,
     boot ID, and every cache file's device, inode, creation time, and owner
     stamp in order.
   - Base and record decoding enforce `PathTable::MAX_PATH_LEN` (`1024`
     bytes), `PathTable::MAX_ETAG_LEN` (`1024` bytes), valid UTF-8 ETags,
     ascending unique paths in `LogBase`, and valid block ranges.
   - `ReplayChunks` keeps `next_id` above all recorded IDs.
     Replay rejects an `Add` for an occupied chunk or an unknown version.
     It rejects a `Free` for a free chunk.
   - Startup replay (`DiskLog::replay`) stops before a truncated final record
     header or body because `SIGKILL` can tear the final append. Any checksum
     mismatch, zero length, unknown entry tag, or invariant violation triggers
     a cold start, even on the last complete record. Replaying only the earlier
     prefix is unsafe because the corrupt record or a later record might hold
     a `Free` entry for an overwritten chunk.

8. **The disk writer compacts the live log.** The writer checks the
   thresholds between batches. If retirement crosses a threshold, it
   requests compaction and wakes the writer. The writer drains partial
   batches and can compact an empty queue before shutdown.

   Any of these conditions triggers compaction.

   - `appended_bytes >= max_log_bytes.max(base_bytes)` (`max_log_bytes`
     defaults to `64 MiB`, overridable internally via `__internal`
     `with_max_log_bytes`). The `max(base_bytes)` floor amortizes base rewrites
     against appended records.
   - `registered_versions >= registered_version_threshold` bounds accumulated
     post-base version metadata.
   - `logged_paths.len() > logged_paths_limit` bounds `logged_paths` memory
     to `O(base_paths.len() + max_tracked_paths)` using contiguous sorted
     `BasePaths` for in-place binary search. When `with_max_tracked_paths` is
     small relative to a block-heavy base, this bound takes precedence over
     `base_bytes` amortization.

   Under the append lock, the writer flushes pending entries and checks
   that the log length equals `base_bytes + appended_bytes`. It releases the
   lock to replay that prefix and write the new base to `<log>.tmp`.
   `DiskLog::replay_complete` rejects a torn tail.
   Foreground operations can still adopt versions and record frees in the live log.
   Each disk eviction needs a `ChangesGuard` so that it records a `Free`
   when the cache uses a log.

   The writer takes the lock again to apply concurrent frees and retirements.
   It checks that `<log>` still names the open file before the atomic rename.
   The cache must own both paths exclusively because POSIX `rename` cannot
   check the destination identity atomically.

   Only versions with disk blocks enter the base. Compaction preserves
   `PathTable` and provisional reads. A later disk write can register an omitted ID again.

   A failure of `<log>.tmp` or the rename leaves the live log active.
   A transient `stat` error on the live log has the same effect.
   The writer retries after another `max(1 MiB, max_log_bytes / 8)` bytes
   or `max(64, max_tracked_paths / 8)` registration attempts.
   A retirement flush can trigger one early retry per base.

   `LogAppend::retry` stores active compaction-deferral retry state in
   production, while `PersistenceLog::throttled` also covers sealed and failed
   logs. Two separate ceilings bound log growth:
   - **Metadata caps (stop new path and version registrations only):**
     Registrations stop when `logged_paths` hits `2 * logged_paths_limit` or
     `registered_versions` hits `2 * registered_version_threshold`
     (`accepts_new_paths`). Already-registered versions can still write blocks
     under the byte ceiling.
   - **Hard `Add` record byte cap (stops all disk block writes):** With
     `threshold = max(max_log_bytes, base_bytes)`, the hard `Add` admission
     limit is `limit = threshold + max(threshold, 1 MiB)`. At that limit, even
     already-registered versions stop disk block writes, while `Free` records
     still append. `LogAppend::block_write_capacity` computes remaining `Add`
     capacity minus pending entries, optional new `Path`/`Free` entries, and
     12-byte record headers (`16 MiB` record splits).

     When `block_write_capacity()` is `0` during deferral, foreground
     `CacheFiles::takes_a_block` calls `LogChanges::can_queue_block()` and
     skips new block writes until `retry_due()` triggers. Each skipped check
     decrements `retry.paths_left` over the retry interval
     (`max(64, max_tracked_paths / 8)` operations). Once due,
     `can_queue_block()` admits probe blocks while the retry is due to wake
     `t4-disk-writer` for another compaction attempt. While capacity stays `0`,
     `write_disk_batch` discards those blocks, appends no `Add` records, and
     calls `compact_log()`.

     `Tiers::write_disk_batch` reserves exact log bytes via
     `LogChanges::reserve_block` before it calls `evict_for_write`. On a retry,
     `evict_for_write` caps eviction to `batch = 1` and stops after one
     `Free`. That avoids needless eviction of warm disk victims when the byte
     cap is full. Both post-flush and pre-publication clamp to
     `block_write_capacity()`.

   Each batch or refusal at a limit counts toward the next retry, and a
   successful rotation permits new registrations and block writes again.
   Neither metadata caps nor the byte cap restrict `Free` records. Disk
   eviction, promotion, and path retirement queue `Free` records. The log
   flushes pending `Free` records before chunk reuse or logged-version
   retirement so crash replay stays sound. Shutdown can still seal the live log
   for warm recovery.

   Live log damage, removal of `<log>`, or a change to the destination identity
   invalidates the log and closes disk writes. In all three cases, the writer
   clears the owner stamps.

9. **Disk writes run off the read path.** `FetchedBlocks::settle`
   publishes a complete memory block without disk I/O.
   It queues blocks for disk as soon as their last bytes arrive.
   In threaded mode, `t4-disk-writer` holds `Arc<Tiers>` and waits on a
   condition variable. It writes one batch at a time and parks until I/O completes.
   - **Batch sizing:** `PendingDisk` uses `max_batch = min(16, queue_depth)`.
     Memory victims wait in their memory chunks until a batch fires. Caches
     with fewer than 16 memory chunks flush victims one block at a time
     (`batch_size = 1`) instead of inflating the caller's memory budget. At
     most `max_batch` blocks queue behind the active write.
   - **Landed disk buffers:** Blocks admitted straight to disk land in
     dedicated page-aligned buffers outside the memory tier. That path
     includes `Admit::Memory` blocks that spill when memory stays full and
     `PlacementPolicy::spill_to_disk_when_memory_full()` returns `true`.
     Concurrent GETs therefore avoid contending for small memory tiers. When
     all bytes arrive, the block joins `PendingDisk` (waiting if the queue is
     full) and triggers a batch. Its `InFlight` entry stays live and serves
     concurrent readers from those pages while the write is pending.
   - **Lazy `t4-disk-waker` helper:** In threaded mode, the first landing
     that finds `PendingDisk` full spawns `t4-disk-waker` lazily. That helper
     invokes waiting `Waker::wake()` calls off `t4-disk-writer`, so it avoids
     deadlocks against executor task locks. If spawning fails (`EAGAIN`), the
     cache leaves the block uncached (`leave_uncached`) so the read still
     succeeds.
   - **Cancellation safety:** Dropping a read future does not cancel an
     already-queued batch. Chunk pins stay held until disk I/O completes.

10. **Only the shared-mode owner maintains the persistence log.** In
    multiprocess shared mode, only the owner maintains the disk tier and
    persistence log. Clients keep no log. The next owner replays the log on
    takeover (`11-shared-mode.md`, decision 7).

11. **Replay rejects duplicate IDs.** Every base ID must be below
    `base.next_id`. A later `Path` can name any unused ID below
    `FileVersionId::LIMIT`. For example, a RAM victim can reach disk
    after compaction records a higher ID. Replay advances `next_id` to
    the maximum of its current value and the new ID plus one.
    A restart can reuse IDs that never reached the log.

12. **Persistence fails closed on live log errors.** Any failed log append
    latches `AppendState::Failed`, clears pending metadata, invalidates `<log>`,
    and closes disk chunk allocation before the batch writes to disk. Nothing
    appends after a doubtful write, and the next restart starts cold. Memory
    reads, existing disk reads, and remote fetches continue normally. If the
    boot UUID is unreadable or file creation times are unavailable, `t4`
    deletes any stale log and runs without persistence. Legacy `.snapshot`
    files from Stage 1 are ignored.

    Callers inspect disk and persistence health lock-free via
    `T4Caching::stats()` or `RemoteCache::stats()` (`src/cache/stats.rs`):
    - `CacheStats::persistence_healthy() -> bool`: returns `false` once
      `PersistenceLog` leaves healthy states (`AppendState::Failed`,
      `AppendState::Invalidated`, `AppendState::Abandoned`, or simulated
      `abandon_unflushed`). It returns `true` when the cache configures no
      persistence log or holds an `Active` or cleanly `Sealed` log.
    - `CacheStats::disk_healthy() -> bool`: returns `false` once a fatal error
      closes `CacheFiles` disk allocation (`CacheFiles::fail_closed`). It stays
      `true` for memory-only caches, after clean `shutdown().await`, and after
      post-`shutdown()` invalidations (`AppendState::Invalidated`).

13. **Owner pages and file lengths identify stale logs and short files at open.**
    A cache file can be shared across different file sets in the same boot. For
    example, a cache on `[a, b]` logs to `a.log`. A later cache on `[b]` starts
    cold, overwrites `b`'s chunks, and leaves `a.log` stale. External processes
    can also truncate or replace cache files between runs.

    `CacheFiles` requires the same capacity in whole 1 MiB blocks for every file.
    Each file needs at least `CacheFileOwner::PAGE + chunks_per_file * 1 MiB` bytes.

    - **Leading owner page (offset 0, 4 KiB):** The page starts with a
      24-byte stamp `[b"t4 owner", owner_id]` where `owner_id` is 16 random
      bytes. Each build records the new ID in the owner pages and in
      `LogBase` if persistence is active.
    - **At open:** After taking `flock`, `CacheFiles::open_file` verifies that
      each pathname still resolves to the locked inode and fails `build` if the
      path was replaced during open. If every file has length at least
      `expected_len` and matches the `LogBase` owner stamp on its leading page
      (`CacheFileOwner::of`), replay proceeds. Otherwise the cache starts cold.
      Both paths rotate the owner ID before chunk reuse (decision 6).
    - **Offline changes.** Replay verifies file identity, minimum length, and the owner stamp.
      It does not verify block checksums. An in-place zero write can preserve
      `ino`, `birthtime`, `st_size`, and the stamp on page zero.
      A truncate followed by sparse extension to the original length can
      also preserve all four values. Crash recovery does not cover such changes.
    - **While open.** The cache or shared owner requires exclusive access to its files.
      `t4` does not detect external changes at runtime.
      Any live disk read error (`EIO` or a short read returning
      `UnexpectedEof`) evicts only the failed chunk (`evict_disk_reader`), so
      the read falls back to the remote store while the disk tier stays open.
    - **Free space.** Before a new allocation, `DriveHeadroom` requires at least
      66 MiB free on the target device. Multiple cache files on one physical
      `st_dev` device share one budget inside one cache instance. Separate
      unshared `t4` instances on the same filesystem check headroom
      independently (`04-multi-device.md`). At 66 MiB, one 1 MiB reservation
      leaves 65 MiB and blocks the next allocation on that device. Other writers
      can still consume that space.

      A low estimate or a failed probe restricts only that device to writes
      that fit existing in-place extents. Larger writes need a full reservation.
      On Linux, the cache permits in-place writes on ext4 and tmpfs.
      It also permits them on XFS. Cache files must remain free of reflink
      clones because a shared XFS extent can require new space.
      On copy-on-write (CoW) or unknown filesystems, each overwrite needs
      a full reservation, even for a chunk that already holds data.

      Simulated devices use in-place writes by default. Under `unstable-sim`,
      `Simulation::set_device_overwrites_allocate_blocks(device, true)` selects
      CoW for one device, and `Simulation::set_overwrites_allocate_blocks(true)`
      selects CoW for device 0. Both methods panic if a file is open on the
      target device. A CoW write needs temporary space for every page that it
      touches. Only new pages reduce free space after the write.

      For in-place files, the cache records the longest prefix of each chunk after successful writes.
      Replay restores the lengths of retained blocks. The writer can reuse
      a free extent or evict a disk block whose extent fits the write.
      It returns shorter blocks to the policy without eviction.

      If every slot on a device holds a full in-place extent (`not_full == 0`),
      `sample_for_batch` skips the probe and keeps the device eligible.
      `not_full` counts slots that need more space for a full write.
      Pins can still prevent reuse of every slot.

      For capacity replacement, the writer closes a disk chunk only if it holds the sole pin.
      A skipped chunk keeps its index entry and its log record.
      If the writer finds no slot, it evicts the memory victim to free space for new blocks.

14. **Persistence is opt-in and accepts any log path.** Persistence runs only
    when the caller sets `CacheBuilder::with_log_file(path)`. Without it,
    each build claims its files with fresh owner stamps and starts cold.
    Because owner stamps bind a log to its exact cache files, the log file
    may reside at any path.

## Measurements

### Stage 2 restart workloads

The full CI suite uses the following `disk_restart` workloads
(`bench/ci/runner.py`). Each block holds 1 MiB. The block counts exclude
scratch data for churn.

| Workload | Blocks | Blocks per object |
|---|---:|---:|
| `disk_restart::64m-files` | 65,536 | 64 |
| `disk_restart::1m-files` | 16,384 | 1 |
| `disk_restart::64m-churn` | 65,536 | 64 |

CI compares commits on the same host. For cumulative drift, CI resolves
`anchor_ref=latest-release` at run time (`bench/ci/workflow_policy.py`).

### Historical Stage 2 Linux NVMe measurements (21 Dec 2026)

[Run 50754467296](https://github.com/spiraldb/t4/actions/runs/50754467296)
measured commit `623f907` on a bare-metal `c8gd.metal-24xl` with Graviton4
and three 1.9 TB NVMe drives in RAID0. This run used smaller workloads.

| Workload | Blocks | Cache rebuild (`build_ms`) | Log replay (`log_replay_ms`) | Refetched blocks |
|---|---:|---:|---:|---:|
| `disk_restart::64m-files` | 8,192 | 1.95 ms | 2.08 ms | 0 |
| `disk_restart::1m-files` | 2,048 | 2.56 ms | 2.41 ms | 0 |
| `disk_restart::64m-churn` | 4,096 | 1.22 ms | 1.65 ms | 0 |

### Historical Stage 1 snapshot baseline (16 Nov 2026)

Stage 1 (clean-exit snapshots with `fdatasync`, before Stage 2 removed syncs)
was measured on a different host (`z3-highmem-22-highlssd`, XFS on local SSDs
without volatile write cache), so compare its rows only with each other:

| Run | Snapshot size | Shutdown after fill | Shutdown at rest | Build | Cold build |
|---|---|---|---|---|---|
| 20 GiB, 64 MiB files, 1 sparse file | 206 KiB | 15.3 ms | 0.65–0.68 ms | 1.7–2.1 ms | 0.24 ms |
| 20 GiB, 1 MiB files, 1 sparse file | 2.8 MiB | 17.4 ms | 8.7–9.6 ms | 7.3–8.1 ms | 0.25 ms |
| 256 GiB, 64 MiB files, 3 eager files | 2.6 MiB | 18.0 ms | 7.7–9.4 ms | 18.5–19.2 ms | 0.79 ms |

In Stage 1, 11.1 ms of post-fill shutdown went to XFS `fdatasync` on cache
files. Stage 2 removed those syncs.

## Rejected

- **Write-ahead logging (WAL) with `O_DSYNC`:** A synchronous WAL pays a
  flush per batch for cross-reboot durability that a cache does not need
  (`03-cache.md`).
- **Periodic snapshots holding freed chunks back until durable:** Periodic
  snapshots require syncs and reserve free chunks that trigger unnecessary
  evictions.
- **Lock-free concurrent base snapshots.** The append lock protects the
  prefix boundary and the final rename. The writer applies each concurrent
  `Free` once, so replay can still reject duplicates (decision 8).
- **Rebasing the log on drop:** Rebasing at drop is redundant because the
  next build rebases before writing any chunk.
- **Clean-exit mark for planned reboots:** A clean-exit mark required
  `fdatasync` and a clean-exit hook that Studio cannot invoke.
  `shutdown().await` drains and seals within one boot without syncing.
- **Implicit frees (adds only, confirmed by next record):** Implicit frees
  required writing adds before data writes and tracking failed-write masks.
  `Free` entries are simpler.
- **Per-block CRC32C checksums for cross-reboot survival:** Per-block
  checksums cost a CRC on every written block and 4 bytes per `Add`. They
  also force full-block reads on first access after restart instead of
  sub-block page reads. Cold starts after reboots are acceptable.
- **Recreating cache files on cold start:** Recreating files requires
  directory write permissions, breaks symlinks, and makes cold startups
  unlink multi-TiB files.
- **Storing owner IDs in extended attributes:** Some filesystems (such as
  older `tmpfs`) do not support extended attributes.

## Later

- **Optional per-block checksums:** Revisit per-block checksums only if cold
  starts after reboots prove costly in production.

## Code map

| Path | Responsibility | Decisions |
|---|---|---|
| `src/cache/storage/persistence/mod.rs` | `LogBase` format 2 encoding and strict decoding | 2, 7 |
| `src/cache/storage/persistence/log/` | `DiskLog` format 2 framing, `BootId`, record replay, Verus-verified `ReplayChunks` | 5, 7, 11 |
| `src/cache/storage/persistence/log_file/` | `PersistenceLog` (`mod.rs`, `tests.rs`), `BasePaths`, disk path registration, online compaction, hard `Add` byte-cap deferral, `finish_and_seal`, `mark_failed` | 6, 8, 12 |
| `src/cache/stats.rs` | `CacheStats::disk_healthy` and `persistence_healthy` | 6, 12 |
| `src/cache/storage/persistence/replay_oracle.rs` | `CommittedLogPrefixes` and mutation oracle for fuzzing and unit tests | 7 |
| `src/cache/storage/cache_file_owner.rs` | Leading 4 KiB owner-page stamp (`CacheFileOwner`) | 13 |
| `src/cache/storage/disk/headroom.rs` | `DriveHeadroom` amortized `fstatvfs` checks and atomic batch space reservations | 13 |
| `src/cache/storage/disk/cache_files.rs` | `CacheFiles` open/replay/claim flow, chunk-and-log lifecycle lockstep, and startup pathname/owner verification | 6, 12, 13, 14 |
| `src/cache/storage/cache_store/mod.rs` | `Tiers::restore_blocks`, `ObjectCache::shutdown`, and path/version retirement | 6, 12 |
| `src/cache/storage/cache_store/disk_writer/` | `PendingDisk`, `t4-disk-writer`, lazy `t4-disk-waker`, `LandedBlock`, `write_disk_batch` (`batch.rs`), and `Drop` drain | 3, 6, 9, 12, 13 |
| `src/cache/storage/cache_store/publication.rs` | Unified block publication and per-chunk eviction (`evict_disk_reader`) | 3, 12 |
| `src/cache/t4_caching/shutdown_tests.rs` | Multi-waker and writer-panic teardown tests for `shutdown().await` and `Drop` | 6, 9, 12 |
| `tests/simulation_dst.rs`, `tests/simulation_dst/` | Seeded deterministic crash, torn-write, disk-only invalidation, compaction-fault, headroom, and reboot tests (`seeded_replay.rs`, `disk_only_invalidation.rs`, `crash_recovery.rs`, `disk_faults.rs`, `headroom.rs`, etc., `14-simulation-and-verification.md`) | 5, 7, 8, 13 |
| `bench/src/bin/disk_restart.rs`, `bench/disk_restart/` | Restart and log-replay benchmark | Measurements |
