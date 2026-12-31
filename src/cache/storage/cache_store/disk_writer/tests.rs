#![cfg_attr(
    all(unix, not(feature = "shuttle")),
    expect(
        clippy::cast_possible_truncation,
        reason = "The test fixtures use bounded ranges and low bytes for data patterns."
    )
)]
use std::num::NonZeroU32;
use std::pin::pin;
use std::sync::atomic::Ordering;
use std::task::Context;
use std::task::Poll;
use std::task::Wake;
use std::task::Waker;

use super::*;
use crate::cache::FileVersionId;
use crate::cache::read_output::ReadOutput;
#[cfg(all(unix, not(feature = "shuttle")))]
use crate::cache::storage::index::Location;
use crate::io::test_schedule::TestSchedule;
#[cfg(all(unix, not(feature = "shuttle")))]
use crate::io::time::Clock;

fn landed_block(index: u32) -> LandedBlock {
    let key = BlockKey::new(FileVersionId::new(1), index);
    let mut pages = ReadOutput::new_zeroed_padding(0..4096).unwrap();
    pages.copy_in(0, &[0xAB; 4096]);
    LandedBlock::new(key, pages, None).expect("fresh landing has no lent slices")
}

struct RecordThreadWaker(mpsc::Sender<Option<String>>);

impl Wake for RecordThreadWaker {
    fn wake(self: Arc<Self>) {
        drop(self.0.send(thread::current().name().map(str::to_owned)));
    }
}

#[cfg(all(unix, test, not(any(loom, feature = "shuttle"))))]
#[test]
fn compaction_wakes_a_partial_batch_and_keeps_it_active_until_complete() {
    let pending = Arc::new(PendingDisk::new(
        16,
        NonZeroU32::new(2).unwrap(),
        #[cfg(feature = "simulation")]
        None,
    ));
    let key = BlockKey::new(FileVersionId::new(1), 0);
    assert!(matches!(
        pending.enqueue_victim(ChunkId::new(0), key),
        VictimEnqueue::Queued
    ));
    let timeout = std::time::Duration::from_secs(5);
    // The signal under the queue lock prevents hand-off before the worker waits.
    let (parked, wait) = mpsc::channel();
    pending.queue.lock().unwrap().on_wait = Some(parked.clone());
    let worker = Arc::clone(&pending);
    let (taken, ready) = mpsc::channel();
    let writer = thread::spawn(move || {
        let batch = worker.take_batch().unwrap();
        taken.send(batch.blocks.len()).unwrap();
    });
    wait.recv_timeout(timeout).unwrap();
    pending.request_compaction();
    assert_eq!(ready.recv_timeout(timeout).unwrap(), 1);
    writer.join().unwrap();

    pending.request_compaction();
    pending.completed();
    {
        let mut queue = pending.queue.lock().unwrap();
        assert!(!queue.active && queue.flush == FlushRequest::Compact);
        queue.on_wait = Some(parked);
    }
    let observer = Arc::clone(&pending);
    let (idle, done) = mpsc::channel();
    let waiter = thread::spawn(move || {
        observer.wait_for_idle();
        idle.send(()).unwrap();
    });
    wait.recv_timeout(timeout).unwrap();
    assert!(done.is_empty());
    assert!(pending.take_batch().unwrap().blocks.is_empty());
    pending.completed();
    done.recv_timeout(timeout).unwrap();
    waiter.join().unwrap();
    assert!(!pending.queue.lock().unwrap().active);
}

#[test]
fn lazy_waker_stays_unspawned_until_full_and_declines_cleanly_on_spawn_failure() {
    TestSchedule::once(|| {
        let pending = PendingDisk::new(
            2,
            NonZeroU32::MIN,
            #[cfg(feature = "simulation")]
            None,
        );
        let noop = futures_util::task::noop_waker();
        let mut noop_cx = Context::from_waker(&noop);

        // 1. Enqueuing when `PendingDisk` has room spawns zero `t4-disk-waker` threads.
        assert!(matches!(
            pin!(pending.enqueue_landed(landed_block(0)))
                .as_mut()
                .poll(&mut noop_cx),
            Poll::Ready(Ok(()))
        ));
        assert!(!pending.has_waker_thread());

        // 2. If `t4-disk-waker` thread creation fails on a full queue, `enqueue_landed`
        //    returns `Err(block)` without registering a waiter that could run inline.
        pending.set_fail_waker_spawn(true);
        let returned = match pin!(pending.enqueue_landed(landed_block(1)))
            .as_mut()
            .poll(&mut noop_cx)
        {
            Poll::Ready(Err(block)) => block,
            other => panic!("expected declined Err(block), got {:?}", other.is_ready()),
        };
        returned.ended(None);
        assert!(!pending.has_waker_thread());
        assert!(pending.queue.lock().unwrap().waiting_landings.is_empty());

        // 3. Once thread creation succeeds, polling a full queue lazily starts
        //    `t4-disk-waker` and dispatches wakeups on that helper thread.
        pending.set_fail_waker_spawn(false);
        let (tx, rx) = mpsc::channel();
        let waker = Waker::from(Arc::new(RecordThreadWaker(tx)));
        let mut wake_cx = Context::from_waker(&waker);
        let mut parked = pin!(pending.enqueue_landed(landed_block(2)));
        assert!(parked.as_mut().poll(&mut wake_cx).is_pending());
        assert!(pending.has_waker_thread());

        let batch = pending.take_batch().expect("queued block 0");
        assert_eq!(batch.blocks.len(), 1);
        pending.wake_all(batch.wakers);
        assert_eq!(rx.recv().unwrap().as_deref(), Some("t4-disk-waker"));
        assert!(matches!(
            parked.as_mut().poll(&mut wake_cx),
            Poll::Ready(Ok(()))
        ));
    });
}

#[test]
fn waker_channel_closes_on_finish_and_drop_without_blocking() {
    struct DropOwnerOnWake {
        owner: Mutex<Option<Arc<PendingDisk>>>,
        done: mpsc::Sender<Option<String>>,
    }

    impl Wake for DropOwnerOnWake {
        fn wake(self: Arc<Self>) {
            let owner = self.owner.lock().unwrap().take();
            drop(owner);
            drop(self.done.send(thread::current().name().map(str::to_owned)));
        }
    }

    TestSchedule::once(|| {
        let noop = futures_util::task::noop_waker();
        let mut noop_cx = Context::from_waker(&noop);

        // 1. `finish_writer` closes the waker channel so `t4-disk-waker` exits naturally and
        //    never respawns afterwards.
        {
            let pending = PendingDisk::new(
                2,
                NonZeroU32::MIN,
                #[cfg(feature = "simulation")]
                None,
            );
            let exited = pending.waker.exited_flag();
            assert!(matches!(
                pin!(pending.enqueue_landed(landed_block(0)))
                    .as_mut()
                    .poll(&mut noop_cx),
                Poll::Ready(Ok(()))
            ));
            {
                let mut parked = pin!(pending.enqueue_landed(landed_block(1)));
                assert!(parked.as_mut().poll(&mut noop_cx).is_pending());
                assert!(pending.has_waker_thread());
            }

            pending.finish_writer(false);
            assert!(!pending.has_waker_thread());
            assert!(!pending.ensure_waker(), "closed waker must not respawn");
            while !exited.load(Ordering::Acquire) {
                thread::yield_now();
            }
        }

        // 2. Dropping `PendingDisk` directly closes the channel so `t4-disk-waker` exits.
        {
            let pending = PendingDisk::new(
                2,
                NonZeroU32::MIN,
                #[cfg(feature = "simulation")]
                None,
            );
            let exited = pending.waker.exited_flag();
            assert!(matches!(
                pin!(pending.enqueue_landed(landed_block(0)))
                    .as_mut()
                    .poll(&mut noop_cx),
                Poll::Ready(Ok(()))
            ));
            {
                let mut parked = pin!(pending.enqueue_landed(landed_block(1)));
                assert!(parked.as_mut().poll(&mut noop_cx).is_pending());
                assert!(pending.has_waker_thread());
            }

            drop(pending);
            while !exited.load(Ordering::Acquire) {
                thread::yield_now();
            }
        }

        // 3. Dropping the last `Arc<PendingDisk>` inline on `t4-disk-waker` closes the
        //    channel cleanly without blocking or self-joining.
        {
            let pending = Arc::new(PendingDisk::new(
                2,
                NonZeroU32::MIN,
                #[cfg(feature = "simulation")]
                None,
            ));
            let exited = pending.waker.exited_flag();
            assert!(matches!(
                pin!(pending.enqueue_landed(landed_block(0)))
                    .as_mut()
                    .poll(&mut noop_cx),
                Poll::Ready(Ok(()))
            ));
            let (done_tx, done_rx) = mpsc::channel();
            let waker = Waker::from(Arc::new(DropOwnerOnWake {
                owner: Mutex::new(Some(Arc::clone(&pending))),
                done: done_tx,
            }));
            let mut wake_cx = Context::from_waker(&waker);
            let wakers = {
                let mut parked = pin!(pending.enqueue_landed(landed_block(1)));
                assert!(parked.as_mut().poll(&mut wake_cx).is_pending());
                assert!(pending.has_waker_thread());

                let mut queue = pending.queue.lock().unwrap();
                queue.waiting_landings.take_all()
            };
            pending.wake_all(wakers);
            drop(pending);

            assert_eq!(done_rx.recv().unwrap().as_deref(), Some("t4-disk-waker"));
            while !exited.load(Ordering::Acquire) {
                thread::yield_now();
            }
        }
    });
}

#[cfg(all(unix, not(feature = "shuttle")))]
#[test]
fn dropping_final_cache_from_io_worker_waker_with_queued_write_batch_releases_flock() {
    use std::time::Duration;
    use std::time::Instant;

    use crate::cache::policy::Admit;
    use crate::cache::policy::FixedPlacementPolicy;
    use crate::cache::policy::PlacementPolicy;
    use crate::cache::policy::TierSizes;
    use crate::cache::storage::CacheFiles;
    use crate::cache::storage::DiskFile;
    use crate::cache::storage::ObjectCache;
    use crate::io::aligned_buf::AlignedBuf;
    use crate::io::file_system::FileSystem;

    struct DropCacheOnIoWorkerWake {
        cache: Mutex<Option<Arc<ObjectCache>>>,
        entered: mpsc::Sender<()>,
        go: Mutex<mpsc::Receiver<()>>,
        done: mpsc::Sender<(String, bool)>,
    }

    impl Wake for DropCacheOnIoWorkerWake {
        fn wake(self: Arc<Self>) {
            let _ = self.entered.send(());
            let _ = self.go.lock().unwrap().recv();
            drop(self.cache.lock().unwrap().take());
            let name = thread::current().name().unwrap_or("").to_owned();
            drop(self.done.send((name, thread::panicking())));
        }
    }

    let dir = tempfile::tempdir().unwrap();
    let cache_path = dir.path().join("io-worker-drop.cache");
    let log_path = dir.path().join("io-worker-drop.log");
    let fs = FileSystem::default();
    let mib = crate::cache::BLOCK_SIZE_U64;
    // `queue_depth = 1` sets `max_batch = 1`, so two landed blocks form an active batch plus
    // a second queued batch waiting in `PendingDisk`.
    let disk = CacheFiles::open(
        &fs,
        &[DiskFile::new(cache_path.clone(), 4 * mib)],
        Some(&log_path),
        NonZeroU32::MIN,
        false,
    )
    .unwrap();
    let placement: Arc<dyn PlacementPolicy> = Arc::new(FixedPlacementPolicy::new(
        TierSizes::new(NonZeroU32::MIN, NonZeroU32::new(4)),
        Admit::Disk,
    ));
    let cache = Arc::new(
        ObjectCache::open(
            NonZeroU32::MIN,
            Some(disk),
            placement,
            None,
            Clock::default(),
            #[cfg(feature = "simulation")]
            None,
        )
        .unwrap(),
    );

    // Seed block 0 on disk so we can read it back via `t4-io-worker`.
    let file = cache.resolve(b"seed", Some("v1"), mib).unwrap();
    let block0_key = BlockKey::new(file.version().id(), 0);
    let mut seed_pages = ReadOutput::new_zeroed_padding(0..4096).unwrap();
    seed_pages.copy_in(0, &[0x55; 4096]);
    let seed_landed = LandedBlock::new(block0_key, seed_pages, None).unwrap();
    assert!(pollster::block_on(cache.tiers.disk().pending.enqueue_landed(seed_landed)).is_ok());
    cache.wait_for_disk_writes();

    let disk_chunk = match cache.tiers.blocks.get(block0_key) {
        Some(Location::Disk(chunk)) => chunk,
        other => panic!("expected seed block on disk, got {other:?}"),
    };

    // Start a disk read whose waker runs on `t4-io-waker` and pauses before dropping `cache`.
    let (entered_tx, entered_rx) = mpsc::channel();
    let (go_tx, go_rx) = mpsc::channel();
    let (done_tx, done_rx) = mpsc::channel();
    let waker_state = Arc::new(DropCacheOnIoWorkerWake {
        cache: Mutex::new(Some(Arc::clone(&cache))),
        entered: entered_tx,
        go: Mutex::new(go_rx),
        done: done_tx,
    });
    let waker = Waker::from(waker_state);
    let mut cx = Context::from_waker(&waker);
    {
        let reader = cache
            .tiers
            .disk()
            .files
            .read_chunk_handle(disk_chunk, block0_key)
            .unwrap();
        let buf = AlignedBuf::new_zeroed(crate::PAGE_SIZE_NZ_U32).unwrap();
        let pause = cache.tiers.disk().files.pausing_next_read();
        let mut read_fut = Box::pin(cache.tiers.disk().files.read_into(&reader, 0, buf).unwrap());
        pause.wait_until_started();
        assert!(read_fut.as_mut().poll(&mut cx).is_pending());
        pause.resume();
        entered_rx
            .recv_timeout(Duration::from_secs(5))
            .expect("t4-io-waker must invoke disk-read waker");
        drop(read_fut);
    }

    // Pause `t4-io-worker` on a second read so `t4-disk-writer` takes batch 1 and blocks on
    // `t4-io-worker` while batch 2 queues behind it in `PendingDisk`.
    let second_reader = cache
        .tiers
        .disk()
        .files
        .read_chunk_handle(disk_chunk, block0_key)
        .unwrap();
    let second_buf = AlignedBuf::new_zeroed(crate::PAGE_SIZE_NZ_U32).unwrap();
    let hold_io_worker = cache.tiers.disk().files.pausing_next_read();
    let _second_read = cache
        .tiers
        .disk()
        .files
        .read_into(&second_reader, 0, second_buf)
        .unwrap();
    hold_io_worker.wait_until_started();
    drop(second_reader);

    let make_landed = |idx: u32| {
        let key = BlockKey::new(file.version().id(), idx);
        let mut pages = ReadOutput::new_zeroed_padding(0..4096).unwrap();
        pages.copy_in(0, &[idx as u8; 4096]);
        LandedBlock::new(key, pages, None).unwrap()
    };
    let pending = Arc::clone(&cache.tiers.disk().pending);
    assert!(pollster::block_on(pending.enqueue_landed(make_landed(1))).is_ok());
    let deadline = Instant::now() + Duration::from_secs(5);
    while !pending.queue.lock().unwrap().active && Instant::now() < deadline {
        thread::sleep(Duration::from_millis(1));
    }
    assert!(
        pending.queue.lock().unwrap().active,
        "t4-disk-writer must take batch 1 and block on paused t4-io-worker"
    );
    assert!(pollster::block_on(pending.enqueue_landed(make_landed(2))).is_ok());
    assert_eq!(pending.queue.lock().unwrap().blocks.len(), 1);
    drop(pending);

    // Drop the caller's handle and release `t4-io-worker` + `t4-io-waker` so the waker drops
    // the final cache cleanly.
    drop(cache);
    hold_io_worker.resume();
    go_tx.send(()).unwrap();
    assert_eq!(
        done_rx
            .recv_timeout(Duration::from_secs(5))
            .expect("ObjectCache::drop on t4-io-waker must not deadlock"),
        ("t4-io-waker".into(), false)
    );

    let probe = fs.open_existing(&cache_path, true).unwrap();
    let deadline = Instant::now() + Duration::from_secs(5);
    while matches!(probe.try_lock(), Err(crate::Error::Busy)) && Instant::now() < deadline {
        thread::sleep(Duration::from_millis(5));
    }
    probe
        .try_lock()
        .expect("flock must release after t4-disk-writer and t4-io-worker both finish");
}

#[cfg(all(unix, not(feature = "shuttle")))]
#[test]
fn dropping_final_cache_on_io_worker_thread_fails_files_without_deadlocking_writer() {
    use std::ptr::NonNull;
    use std::time::Duration;
    use std::time::Instant;

    use crate::cache::policy::Admit;
    use crate::cache::policy::FixedPlacementPolicy;
    use crate::cache::policy::PlacementPolicy;
    use crate::cache::policy::TierSizes;
    use crate::cache::storage::CacheFiles;
    use crate::cache::storage::DiskFile;
    use crate::cache::storage::ObjectCache;
    use crate::cache::storage::index::PathTable;
    use crate::io::aligned_buf::AlignedBuf;
    use crate::io::file_system::FileSystem;
    use crate::io::io_task::FilePosition;
    use crate::io::io_task::PageWrite;

    struct DropOnIoWorker {
        _backing: Mutex<AlignedBuf>,
        cache: Mutex<Option<Arc<ObjectCache>>>,
        done: mpsc::Sender<(String, bool, bool)>,
    }

    impl Drop for DropOnIoWorker {
        fn drop(&mut self) {
            let Some(cache) = self.cache.lock().unwrap().take() else {
                return;
            };
            let on_worker = cache.tiers.disk().files.is_io_worker_thread();
            drop(cache);
            let name = thread::current().name().unwrap_or("").to_owned();
            drop(self.done.send((name, on_worker, thread::panicking())));
        }
    }

    let dir = tempfile::tempdir().unwrap();
    let cache_path = dir.path().join("io-worker-inline-drop.cache");
    let log_path = dir.path().join("io-worker-inline-drop.log");
    let fs = FileSystem::default();
    let mib = crate::cache::BLOCK_SIZE_U64;
    let disk = CacheFiles::open(
        &fs,
        &[DiskFile::new(cache_path.clone(), 4 * mib)],
        Some(&log_path),
        NonZeroU32::MIN,
        false,
    )
    .unwrap();
    let placement: Arc<dyn PlacementPolicy> = Arc::new(FixedPlacementPolicy::new(
        TierSizes::new(NonZeroU32::MIN, NonZeroU32::new(4)),
        Admit::Disk,
    ));
    let cache = Arc::new(
        ObjectCache::open(
            NonZeroU32::MIN,
            Some(disk),
            placement,
            None,
            Clock::default(),
            #[cfg(feature = "simulation")]
            None,
        )
        .unwrap(),
    );

    // Seed block 0 on disk (leaving its `Add` entry buffered/unflushed in `<log>`).
    let file = cache.resolve(b"seed", Some("v1"), 3 * mib).unwrap();
    let block0_key = BlockKey::new(file.version().id(), 0);
    let mut seed_pages = ReadOutput::new_zeroed_padding(0..4096).unwrap();
    seed_pages.copy_in(0, &[0x55; 4096]);
    let seed_landed = LandedBlock::new(block0_key, seed_pages, None).unwrap();
    assert!(pollster::block_on(cache.tiers.disk().pending.enqueue_landed(seed_landed)).is_ok());
    cache.wait_for_disk_writes();

    let disk_chunk = match cache.tiers.blocks.get(block0_key) {
        Some(Location::Disk(chunk)) => chunk,
        other => panic!("expected seed block on disk, got {other:?}"),
    };

    // Pause `t4-io-worker` on a read so we can queue `_trigger_write` (whose buffer guard
    // holds the final `Arc<ObjectCache>` and drops inline on `t4-io-worker`) ahead of
    // `t4-disk-writer`'s active batch 1.
    let reader = cache
        .tiers
        .disk()
        .files
        .read_chunk_handle(disk_chunk, block0_key)
        .unwrap();
    let read_buf = AlignedBuf::new_zeroed(crate::PAGE_SIZE_NZ_U32).unwrap();
    let hold_io_worker = cache.tiers.disk().files.pausing_next_read();
    let _paused_read = cache
        .tiers
        .disk()
        .files
        .read_into(&reader, 0, read_buf)
        .unwrap();
    hold_io_worker.wait_until_started();
    drop(reader);

    let (done_tx, done_rx) = mpsc::channel();
    let mut backing = AlignedBuf::new_zeroed(crate::PAGE_SIZE_NZ_U32).unwrap();
    let ptr = NonNull::new(backing.as_mut_ptr()).unwrap();
    let guard = Arc::new(DropOnIoWorker {
        _backing: Mutex::new(backing),
        cache: Mutex::new(Some(Arc::clone(&cache))),
        done: done_tx,
    });
    // SAFETY: `ptr` points to `_backing`, which stays valid for `PAGE_SIZE` bytes until
    // `guard` drops after the write completes.
    let lent = unsafe { AlignedBuf::lent(ptr, crate::PAGE_SIZE_NZ_U32, guard) };
    {
        let noop = Waker::noop();
        let mut cx = Context::from_waker(noop);
        let mut trigger = pin!(cache.tiers.disk().files.write_batch(vec![PageWrite {
            buf: lent,
            at: FilePosition::new(0, 3 * mib + crate::PAGE_SIZE_U64),
        }]));
        assert!(trigger.as_mut().poll(&mut cx).is_pending());
    }

    let make_landed = |idx: u32| {
        let key = BlockKey::new(file.version().id(), idx);
        let mut pages = ReadOutput::new_zeroed_padding(0..4096).unwrap();
        pages.copy_in(0, &[idx as u8; 4096]);
        LandedBlock::new(key, pages, None).unwrap()
    };
    let pending = Arc::clone(&cache.tiers.disk().pending);
    assert!(pollster::block_on(pending.enqueue_landed(make_landed(1))).is_ok());
    let deadline = Instant::now() + Duration::from_secs(5);
    while !pending.queue.lock().unwrap().active && Instant::now() < deadline {
        thread::sleep(Duration::from_millis(1));
    }
    assert!(
        pending.queue.lock().unwrap().active,
        "t4-disk-writer must take batch 1 and block on paused t4-io-worker"
    );
    assert!(pollster::block_on(pending.enqueue_landed(make_landed(2))).is_ok());
    drop(pending);

    drop(cache);
    hold_io_worker.resume();
    assert_eq!(
        done_rx
            .recv_timeout(Duration::from_secs(5))
            .expect("dropping final ObjectCache inline on t4-io-worker must not deadlock"),
        ("t4-io-worker".into(), true, false)
    );

    let mut reopened = CacheFiles::open(
        &fs,
        &[DiskFile::new(cache_path, 4 * mib)],
        Some(&log_path),
        NonZeroU32::MIN,
        false,
    );
    let deadline = Instant::now() + Duration::from_secs(5);
    while matches!(reopened, Err(crate::Error::Busy)) && Instant::now() < deadline {
        thread::sleep(Duration::from_millis(5));
        reopened = CacheFiles::open(
            &fs,
            &[DiskFile::new(
                dir.path().join("io-worker-inline-drop.cache"),
                4 * mib,
            )],
            Some(&log_path),
            NonZeroU32::MIN,
            false,
        );
    }
    let mut reopened = reopened.expect("flock must release after writer and io-worker exit");
    let paths = PathTable::with_capacity(
        std::num::NonZeroUsize::new(PathTable::DEFAULT_MIN_CAPACITY).unwrap(),
    );
    assert!(
        reopened.restore_paths(&paths).is_empty(),
        "inline t4-io-worker drop must fail files rather than sealing unflushed Add entries"
    );
}

#[cfg(feature = "shuttle")]
#[test]
fn invalid_policy_victims_do_not_stop_disk_replacement() {
    use shuttle::future::block_on;

    use super::super::test_policy::TestPolicy;
    use crate::cache::BLOCK_SIZE_U64;
    use crate::cache::policy::Admit;
    use crate::cache::policy::FetchRuns;
    use crate::cache::policy::PlacementPolicy;
    use crate::cache::policy::Tier;
    use crate::cache::storage::DiskFile;
    use crate::cache::storage::ObjectCache;
    use crate::io::file_system::FileSystem;

    TestSchedule::check(|| {
        let files = CacheFiles::open(
            &FileSystem::default(),
            &[DiskFile::new("cache".into(), 2 * BLOCK_SIZE_U64)],
            None,
            NonZeroU32::MIN,
            false,
        )
        .unwrap();
        let policy = Arc::new(TestPolicy::new());
        policy.set_admit(Admit::Disk);
        // Put both invalid IDs ahead of the real victims in the policy FIFO.
        for id in [u32::MAX, files.chunk_count()] {
            policy.on_admit(
                Tier::Disk,
                ChunkId::new(id),
                BlockKey::new(FileVersionId::new(1), 0),
            );
        }
        let cache = ObjectCache::new(NonZeroU32::MIN, files, policy).unwrap();
        let reads = FetchRuns::default();
        for i in 0..4 {
            let path = [b'f', i];
            let file = cache.resolve(&path, Some("v1"), 1).unwrap();
            let mut read = block_on(cache.read(&file, 0..1, None, &reads)).unwrap();
            block_on(cache.take_fetched(&mut read, 0..1, &[i])).unwrap();
            cache.wait_for_disk_writes();
            let hit = block_on(cache.read(&file, 0..1, None, &reads)).unwrap();
            assert!(hit.fetches().is_empty());
            assert_eq!(hit.into_bytes().unwrap(), &[i][..]);
        }
        cache.check_at_rest().unwrap();
    });
}
