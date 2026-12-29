use super::*;

/// Wrapper future storing its inner `'static` future in a shared slot so an `arm_on_wake` callback
/// can drop the inner future (and the SOLE remaining `T4Caching` clone it owns!) right inside
/// `RawWaker::wake` while `HostileExecutor` holds the task lock.
struct DroppableFutureSlot<T> {
    inner: Arc<DroppableSlotState<T>>,
}

struct DroppableSlotState<T> {
    future: Mutex<Option<BoxFuture<'static, T>>>,
    drop_requested: AtomicBool,
}

impl<T> DroppableFutureSlot<T> {
    fn new(fut: BoxFuture<'static, T>) -> (Self, Arc<DroppableSlotState<T>>) {
        let state = Arc::new(DroppableSlotState {
            future: Mutex::new(Some(fut)),
            drop_requested: AtomicBool::new(false),
        });
        (
            Self {
                inner: Arc::clone(&state),
            },
            state,
        )
    }
}

impl<T> DroppableSlotState<T> {
    fn drop_now(&self) {
        self.drop_requested.store(true, Ordering::Release);
        let taken = self
            .future
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take();
        drop(taken);
    }
}

impl<T> Future for DroppableFutureSlot<T> {
    type Output = Option<T>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        if self.inner.drop_requested.load(Ordering::Acquire) {
            self.inner.drop_now();
            return Poll::Ready(None);
        }
        let mut fut = match self
            .inner
            .future
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take()
        {
            Some(fut) => fut,
            None => return Poll::Ready(None),
        };
        match fut.as_mut().poll(cx) {
            Poll::Ready(out) => Poll::Ready(Some(out)),
            Poll::Pending => {
                if self.inner.drop_requested.load(Ordering::Acquire) {
                    drop(fut);
                    Poll::Ready(None)
                } else {
                    *self
                        .inner
                        .future
                        .lock()
                        .unwrap_or_else(PoisonError::into_inner) = Some(fut);
                    if self.inner.drop_requested.load(Ordering::Acquire) {
                        self.inner.drop_now();
                        Poll::Ready(None)
                    } else {
                        Poll::Pending
                    }
                }
            }
        }
    }
}

#[test]
fn hostile_executor_waker_lock_and_last_handle_drop_sweep() {
    TestSchedule::once(|| {
        // 1. Cold miss, warm RAM hit, warm disk hit, DiskWriter queue backpressure (`queue_depth=1`),
        //    and `shutdown().await` all driven under `HostileExecutor`'s held task lock.
        let dir = CacheDirectory::new();
        let chaos = ChaosObjectStore::new(0x4057_11E0);
        let exec = HostileExecutor::new();

        let p_ram = Path::from("hostile/ram.bin");
        let ram_bytes = VersionCatalog::encode_payload(0, 1, MIB as usize);
        chaos.write_behind(&p_ram, ram_bytes.clone());

        let ram_store = dir
            .holding(
                T4Caching::builder(Arc::clone(&chaos) as Arc<dyn ObjectStore>)
                    .with_memory_capacity(2 * MIB)
                    .with_disk_file(dir.path().join("ram.cache"), 2 * MIB)
                    .with_direct_io(false)
                    .with_placement_policy(|sizes| FixedPlacementPolicy::new(sizes, Admit::Memory)),
            )
            .build()
            .unwrap();
        // Cold miss -> warm RAM hit.
        assert_eq!(
            exec.drive(ram_store.get_range(&p_ram, 0..MIB)).unwrap(),
            ram_bytes
        );
        chaos.take_requests();
        assert_eq!(
            exec.drive(ram_store.get_range(&p_ram, 0..MIB)).unwrap(),
            ram_bytes
        );
        assert!(chaos.take_requests().is_empty(), "warm RAM hit");
        exec.drive(ram_store.shutdown()).unwrap();
        drop(ram_store);

        // Disk tier with `queue_depth = 1` (`max_batch = 1`): streaming a 4 MiB object lands 4
        // blocks back-to-back into a 1-slot `DiskQueue`, exercising `waiting_landings` backpressure,
        // warm disk read wakeup from `IoWorker`, and `shutdown().await`.
        let p_disk = Path::from("hostile/disk-backpressure.bin");
        let disk_bytes = VersionCatalog::encode_payload(1, 2, 4 * MIB as usize);
        chaos.write_behind(&p_disk, disk_bytes.clone());

        let disk_store = dir
            .holding(
                T4Caching::builder(Arc::clone(&chaos) as Arc<dyn ObjectStore>)
                    .with_memory_capacity(MIB)
                    .with_disk_file(dir.path().join("disk.cache"), 6 * MIB)
                    .with_log_file(dir.path().join("disk.log"))
                    .with_queue_depth(1)
                    .with_direct_io(false)
                    .with_placement_policy(|sizes| FixedPlacementPolicy::new(sizes, Admit::Disk)),
            )
            .build()
            .unwrap();
        assert_eq!(
            exec.drive(disk_store.get_range(&p_disk, 0..(4 * MIB)))
                .unwrap(),
            disk_bytes
        );
        disk_store
            .cache_store()
            .local_cache()
            .unwrap()
            .wait_for_disk_writes();
        chaos.take_requests();
        // Warm disk hit wakes `HostileExecutor` from `IoWorker` completion relay.
        assert_eq!(
            exec.drive(disk_store.get_range(&p_disk, 0..(4 * MIB)))
                .unwrap(),
            disk_bytes
        );
        assert!(chaos.take_requests().is_empty(), "warm disk hit");
        exec.drive(disk_store.shutdown()).unwrap();
        assert!(exec.clone_count() > 0 && exec.wake_count() > 0 && exec.drop_count() > 0);
        drop(disk_store);

        // 2. Contended `GetQueue` (`bytes_in_flight = 1 MiB` < concurrent 1 MiB reads):
        //    mid-wait `cancel_after_polls(1)` & `(2)` under held task lock + turn handoff to a
        //    live sibling waiter.
        let p_q0 = Path::from("hostile/q0.bin");
        let p_q1 = Path::from("hostile/q1.bin");
        let p_q2 = Path::from("hostile/q2.bin");
        let q_bytes = VersionCatalog::encode_payload(2, 3, MIB as usize);
        for p in [&p_q0, &p_q1, &p_q2] {
            chaos.write_behind(p, q_bytes.clone());
        }
        // Head/warm metadata first so subsequent `get_range` enters `GetQueue` immediately.
        let queue_store = dir
            .holding(
                T4Caching::builder(Arc::clone(&chaos) as Arc<dyn ObjectStore>)
                    .with_memory_capacity(4 * MIB)
                    .with_network_rate(MIB, Duration::from_secs(1))
                    .with_waiting_gets_merged(0),
            )
            .build()
            .unwrap();
        for p in [&p_q0, &p_q1, &p_q2] {
            let _ = exec.drive(queue_store.head(p)).unwrap();
        }

        let (entered_rx, release_tx) = chaos.gate_next_get();
        let holder_store = queue_store.clone();
        let p_q0_bg = p_q0.clone();
        let holder = thread::spawn(move || {
            let holder_exec = HostileExecutor::new();
            holder_exec.drive(holder_store.get_range(&p_q0_bg, 0..MIB))
        });
        entered_rx.recv().unwrap();

        // `GetQueue` (cap = 1 MiB) is now saturated by `p_q0`: cancel `p_q1` mid-wait after 1 poll
        // and after 2 polls (exercising displaced-waker drop + cancellation under held task lock).
        assert!(
            exec.cancel_after_polls(queue_store.get_range(&p_q1, 0..MIB), 1)
                .is_none()
        );
        assert!(
            exec.cancel_after_polls(queue_store.get_range(&p_q1, 0..MIB), 2)
                .is_none()
        );

        // Park a live waiter on `p_q2`, then release `p_q0` to verify turn handoff wakes `p_q2`.
        let (parked_tx, parked_rx) = mpsc::channel();
        let waiter_store = queue_store.clone();
        let p_q2_bg = p_q2.clone();
        let waiter = thread::spawn(move || {
            let waiter_exec = HostileExecutor::new();
            let mut fut = Box::pin(waiter_store.get_range(&p_q2_bg, 0..MIB));
            let mut signaled = false;
            waiter_exec.drive(poll_fn(|cx| {
                let poll = fut.as_mut().poll(cx);
                if poll.is_pending() && !signaled {
                    signaled = true;
                    let _ = parked_tx.send(());
                }
                poll
            }))
        });
        parked_rx.recv().unwrap();
        let _ = release_tx.send(());
        assert_eq!(holder.join().unwrap().unwrap(), q_bytes);
        assert_eq!(waiter.join().unwrap().unwrap(), q_bytes);
        drop(queue_store);

        // 3. Shared-mode `owner` + `client` concurrent reads, `cancel_after_polls(1)` mid-RPC
        //    (`CR-D-43`), and dropping the FINAL `client` AND FINAL `owner` handle inside
        //    `HostileExecutor::arm_on_wake` while holding the task lock!
        let shared_dir = CacheDirectory::new();
        #[cfg(feature = "shuttle")]
        let transport = crate::cache::cache_stores::TestTransport::default();
        let build_shared = || {
            let builder = shared_dir.holding(
                T4Caching::builder(Arc::clone(&chaos) as Arc<dyn ObjectStore>)
                    .with_memory_capacity(2 * MIB)
                    .with_disk_file(shared_dir.path().join("shared-hostile.cache"), 4 * MIB)
                    .with_log_file(shared_dir.path().join("shared-hostile.log"))
                    .with_direct_io(false)
                    .with_placement_policy(|sizes| FixedPlacementPolicy::new(sizes, Admit::Disk))
                    .with_multiprocess_sharing(),
            );
            #[cfg(feature = "shuttle")]
            let builder = builder.with_test_transport(transport.clone());
            builder.build().unwrap()
        };

        let owner = build_shared();
        let client = build_shared();
        assert!(owner.cache_store().local_cache().is_some());
        assert!(client.cache_store().owner_connection().is_some());

        let p_shared = Path::from("hostile/shared-rpc.bin");
        let p_inflight = Path::from("hostile/shared-inflight.bin");
        let shared_bytes = VersionCatalog::encode_payload(3, 4, MIB as usize);
        chaos.write_behind(&p_shared, shared_bytes.clone());
        chaos.write_behind(&p_inflight, shared_bytes.clone());

        // Warm `p_shared` on disk in `owner`, then run concurrent `owner` + `client` reads.
        assert_eq!(
            exec.drive(owner.get_range(&p_shared, 0..MIB)).unwrap(),
            shared_bytes
        );
        owner
            .cache_store()
            .local_cache()
            .unwrap()
            .wait_for_disk_writes();
        let _ = exec.drive(client.head(&p_shared)).unwrap();
        let _ = exec.drive(owner.head(&p_inflight)).unwrap();
        let _ = exec.drive(client.head(&p_inflight)).unwrap();

        let owner_bg = owner.clone();
        let p_shared_o = p_shared.clone();
        let t_owner = thread::spawn(move || {
            HostileExecutor::new().drive(owner_bg.get_range(&p_shared_o, 0..MIB))
        });
        let client_bg = client.clone();
        let p_shared_c = p_shared.clone();
        let t_client = thread::spawn(move || {
            HostileExecutor::new().drive(client_bg.get_range(&p_shared_c, 0..MIB))
        });
        assert_eq!(t_owner.join().unwrap().unwrap(), shared_bytes);
        assert_eq!(t_client.join().unwrap().unwrap(), shared_bytes);

        // Mid-RPC `cancel_after_polls(1)` (`CR-D-43`): park `owner`'s fetch on `p_inflight` so
        // `client`'s read blocks on an in-flight owner RPC, then cancel `client`'s read under the
        // held task lock after 1 poll.
        let (inf_entered_rx, inf_release_tx) = chaos.gate_next_get();
        let owner_fetcher = owner.clone();
        let p_inf_o = p_inflight.clone();
        let owner_fetch_job = thread::spawn(move || {
            HostileExecutor::new().drive(owner_fetcher.get_range(&p_inf_o, 0..MIB))
        });
        inf_entered_rx.recv().unwrap();
        assert!(
            exec.cancel_after_polls(client.get_range(&p_inflight, 0..MIB), 1)
                .is_none()
        );
        let _ = inf_release_tx.send(());
        assert_eq!(owner_fetch_job.join().unwrap().unwrap(), shared_bytes);
        owner
            .cache_store()
            .local_cache()
            .unwrap()
            .wait_for_disk_writes();

        // 3a. Drop the FINAL `client` handle (`OwnerConnection::drop`) inside `arm_on_wake` while
        //     `HostileExecutor` holds the task lock!
        let weak_client_store = Arc::downgrade(&client.cache_store());
        let client_dropped_in_wake = Arc::new(AtomicBool::new(false));
        let p_client_drop = Path::from("hostile/client-final-drop.bin");
        chaos.write_behind(&p_client_drop, shared_bytes.clone());
        let _ = exec.drive(client.head(&p_client_drop)).unwrap();

        let (c_entered_rx, c_release_tx) = chaos.gate_next_get();
        let owner_holder = owner.clone();
        let p_cd_owner = p_client_drop.clone();
        let owner_gate_job = thread::spawn(move || {
            HostileExecutor::new().drive(owner_holder.get_range(&p_cd_owner, 0..MIB))
        });
        c_entered_rx.recv().unwrap();

        let client_wake_exec = HostileExecutor::new();
        let client_wake_arm = client_wake_exec.clone();
        // Move the sole remaining `client` clone into `DroppableFutureSlot` so `slot_state.drop_now()`
        // inside `arm_on_wake` drops the last reference to `client`!
        let in_poll = Arc::new(AtomicBool::new(false));
        let in_poll_bg = Arc::clone(&in_poll);
        let (mut client_slot_fut, client_slot_state) =
            DroppableFutureSlot::new(Box::pin(async move {
                client.get_range(&p_client_drop, 0..MIB).await
            }));
        assert!(weak_client_store.upgrade().is_some());
        let client_drive_job = thread::spawn(move || {
            client_wake_exec.drive(poll_fn(|cx| {
                in_poll_bg.store(true, Ordering::Release);
                let poll = Pin::new(&mut client_slot_fut).poll(cx);
                in_poll_bg.store(false, Ordering::Release);
                poll
            }))
        });
        wait_until(
            || {
                owner.cache_store().local_cache().unwrap().waiting_reads() == 1
                    && !in_poll.load(Ordering::Acquire)
            },
            "client read parked on owner in-flight claim after WaitingCall spin",
        );
        {
            // Arm `on_wake` once `client` has completed `StartRead`/`TakeGets` and is parked on
            // `Finish`, so the `OwnerFrame::Served` wakeup on `t4-client-reader` drops the final
            // `client` handle (`OwnerConnection::drop`) under the held task lock.
            let weak_check = weak_client_store.clone();
            let flag = Arc::clone(&client_dropped_in_wake);
            client_wake_arm.arm_on_wake(move || {
                client_slot_state.drop_now();
                flag.store(weak_check.upgrade().is_none(), Ordering::Release);
            });
        }
        let _ = c_release_tx.send(());
        assert_eq!(owner_gate_job.join().unwrap().unwrap(), shared_bytes);
        assert!(
            client_drive_job.join().unwrap().is_none(),
            "client future must be dropped inside arm_on_wake"
        );
        assert!(
            client_dropped_in_wake.load(Ordering::Acquire),
            "final client CacheStore/OwnerConnection must hit refcount 0 inside arm_on_wake"
        );

        // 3b. Drop the FINAL `owner` handle (`OwnerListener::drop` + `ObjectCache::drop`) inside
        //     `arm_on_wake` while `HostileExecutor` holds the task lock!
        //     Drop `owner` so `shared-hostile.log` seals `p_shared` on disk, then reopen as sole
        //     owner (cold RAM, warm disk) so `get_range(&p_shared)` suspends on `IoWorker` disk
        //     read and drops the final owner handle inside the disk-read wakeup callback.
        AtRestCheck::verify(&owner);
        drop(owner);

        let reopened_owner = build_shared();
        let _ = exec.drive(reopened_owner.head(&p_shared)).unwrap();
        let pause = reopened_owner
            .cache_store()
            .local_cache()
            .unwrap()
            .pausing_next_read();
        let weak_reopened = Arc::downgrade(&reopened_owner.cache_store());
        let owner_dropped_in_wake = Arc::new(AtomicBool::new(false));
        let owner_wake_exec = HostileExecutor::new();
        let (mut reopened_slot_fut, reopened_slot_state) =
            DroppableFutureSlot::new(Box::pin(async move {
                reopened_owner.get_range(&p_shared, 0..MIB).await
            }));
        assert!(weak_reopened.upgrade().is_some());
        {
            let weak_check = weak_reopened.clone();
            let flag = Arc::clone(&owner_dropped_in_wake);
            owner_wake_exec.arm_on_wake(move || {
                reopened_slot_state.drop_now();
                flag.store(weak_check.upgrade().is_none(), Ordering::Release);
            });
        }
        let (parked_tx, parked_rx) = mpsc::channel();
        let owner_drive_job = thread::spawn(move || {
            owner_wake_exec.drive(poll_fn(|cx| {
                let poll = Pin::new(&mut reopened_slot_fut).poll(cx);
                if poll.is_pending() {
                    let _ = parked_tx.send(());
                }
                poll
            }))
        });
        parked_rx.recv().unwrap();
        pause.resume();
        let outcome = owner_drive_job.join().unwrap();
        assert!(
            outcome.is_none(),
            "warm disk read on reopened owner must wake from IoWorker and drop final owner in arm_on_wake"
        );
        assert!(
            owner_dropped_in_wake.load(Ordering::Acquire),
            "final owner CacheStore/OwnerListener/ObjectCache must hit refcount 0 inside arm_on_wake"
        );
    });
}
