use super::*;

impl TestStorage {
    fn two_stage(
        gate_a1: Arc<ManualGate>,
        gate_a2: Arc<ManualGate>,
        gate_b: Arc<ManualGate>,
    ) -> Arc<Self> {
        Self::new(move |path, _, range| {
            let payload = PacedSource::bytes_for(path, range.end - range.start);
            match path {
                "file-a" => {
                    let split = payload.len() / 2;
                    let first = payload.slice(..split);
                    let second = payload.slice(split..);
                    let g1 = Arc::clone(&gate_a1);
                    let g2 = Arc::clone(&gate_a2);
                    Ok(Box::pin(stream::unfold(0u8, move |stage| {
                        let first = first.clone();
                        let second = second.clone();
                        let g1 = Arc::clone(&g1);
                        let g2 = Arc::clone(&g2);
                        async move {
                            match stage {
                                0 => {
                                    g1.wait().await;
                                    Some((Ok(first), 1))
                                }
                                1 => {
                                    g2.wait().await;
                                    Some((Ok(second), 2))
                                }
                                _ => None,
                            }
                        }
                    })))
                }
                "file-b" => {
                    let gate = Arc::clone(&gate_b);
                    Ok(Box::pin(stream::unfold(Some(payload), move |pending| {
                        let gate = Arc::clone(&gate);
                        async move {
                            let bytes = pending?;
                            gate.wait().await;
                            Some((Ok(bytes), None))
                        }
                    })))
                }
                _ => Ok(Box::pin(stream::iter([Ok(payload)]))),
            }
        })
    }
}

#[derive(Clone, Default)]
struct GatedSleeps(Arc<Mutex<Vec<Arc<ManualGate>>>>);

impl GatedSleeps {
    fn make_sleep(
        &self,
    ) -> impl Fn(std::time::Duration) -> BoxFuture<'static, ()> + Send + Sync + 'static {
        let gates = Arc::clone(&self.0);
        move |_| {
            let gate = Arc::new(ManualGate::default());
            gates.lock().unwrap().push(Arc::clone(&gate));
            Box::pin(async move {
                gate.wait().await;
            })
        }
    }

    fn len(&self) -> usize {
        self.0.lock().unwrap().len()
    }

    fn open(&self, index: usize) {
        self.0.lock().unwrap()[index].open();
    }
}

impl RemoteCache {
    fn assert_idle(&self) {
        assert_eq!(self.inner.network.bytes_in_flight(), 0);
        assert_eq!(self.inner.network.stalled_bytes_in_flight(), 0);
        let store = self.inner.cache_store();
        let owned = store.local_cache().unwrap();
        #[cfg(unix)]
        owned.wait_for_disk_writes();
        assert!(owned.in_flight_is_empty());
        assert_eq!(owned.waiting_reads(), 0);
    }
}

#[test]
fn bypass_below_skips_only_small_cold_reads_unless_warm() {
    let mib = crate::cache::BLOCK_SIZE_U64;
    let threshold = 16 * 1024;
    let data = Bytes::from(vec![7; mib as usize]);
    for (len, intent, bypass) in [
        (threshold - 1, None, true),
        (4096, Some(ReadIntent::Latency), true),
        (4096, Some(ReadIntent::Throughput), true),
        (4096, Some(ReadIntent::Warm), false),
        (threshold, None, false),
        (threshold + 1, None, false),
    ] {
        let source = TestStorage::bytes(data.clone());
        let cache = source
            .builder()
            .with_bypass_below(threshold)
            .build()
            .unwrap();
        let file = cache.open("file", "v1", mib);
        let asked = 128..128 + len;
        let expected = data.slice(128..128 + len as usize);
        assert_eq!(
            block_on(file.read(asked.clone(), intent)).unwrap(),
            expected
        );
        let fetched = if bypass { asked.clone() } else { 0..mib };
        assert_eq!(source.recorded_ranges(), [("file".to_owned(), fetched)]);
        assert_eq!(file.try_read_memory(asked), (!bypass).then_some(expected));
    }
}

#[test]
fn nonzero_bypass_threshold_conflicts_with_custom_placement() {
    let source = TestStorage::bytes(Bytes::new());
    let custom = || {
        source
            .builder()
            .with_placement_policy(|sizes| FixedPlacementPolicy::new(sizes, Admit::Discard))
    };
    assert!(custom().with_bypass_below(0).build().is_ok());
    assert!(matches!(
        custom().with_bypass_below(16 * 1024).build(),
        Err(crate::Error::InvalidArgument(
            "with_bypass_below cannot be combined with a custom placement policy"
        ))
    ));
}

#[test]
fn in_flight_wait_timeout_builder_validation() {
    let source = TestStorage::versioned_table();
    let zero_with_sleep = source
        .builder()
        .with_sleep(|_| Box::pin(std::future::ready(())))
        .with_in_flight_wait_timeout(std::time::Duration::ZERO)
        .build();
    assert!(matches!(
        zero_with_sleep,
        Err(crate::Error::InvalidArgument(
            "in-flight wait timeout must be > 0"
        ))
    ));

    let missing_sleep = source
        .builder()
        .with_in_flight_wait_timeout(std::time::Duration::from_millis(10))
        .build();
    assert!(matches!(
        missing_sleep,
        Err(crate::Error::InvalidArgument(
            "in-flight wait timeout requires with_sleep"
        ))
    ));

    let zero_without_sleep = source
        .builder()
        .with_in_flight_wait_timeout(std::time::Duration::ZERO)
        .build();
    assert!(matches!(
        zero_without_sleep,
        Err(crate::Error::InvalidArgument(
            "in-flight wait timeout must be > 0"
        ))
    ));

    let valid = source
        .builder()
        .with_sleep(|_| Box::pin(std::future::ready(())))
        .with_in_flight_wait_timeout(std::time::Duration::from_millis(25));
    assert!(format!("{valid:?}").contains("in_flight_wait_timeout: Some(25ms)"));
    assert!(valid.build().is_ok());
}

#[test]
fn stalled_owner_reader_evicts_and_recovers_when_resumed_or_dropped() {
    let mib = crate::cache::BLOCK_SIZE_U64;
    let data = Bytes::from((0..mib).map(|i| (i % 251) as u8).collect::<Vec<_>>());

    for resume_stalled in [true, false] {
        let first_gate = Arc::new(ManualGate::default());
        let sleeps = GatedSleeps::default();
        let source = TestStorage::stall_first(data.clone(), Arc::clone(&first_gate));
        let cache = RemoteCache::builder(Arc::<TestStorage>::clone(&source))
            .with_memory_capacity(4 << 20)
            .with_read_policy(FetchRuns::default())
            .with_sleep(sleeps.make_sleep())
            .with_in_flight_wait_timeout(std::time::Duration::from_millis(25))
            .build()
            .unwrap();

        let file = cache.open("stalled", "v1", mib);
        let mut reader1 = Box::pin(file.read(0..mib, None));
        let mut cx = std::task::Context::from_waker(futures_util::task::noop_waker_ref());
        assert!(
            reader1.as_mut().poll(&mut cx).is_pending(),
            "reader 1 claims block 0 and stalls on first stream chunk"
        );
        assert_eq!(source.get_count(), 1);

        // Stop polling reader 1 while keeping its future alive.
        let waker2 = CountingWaker::waker();
        let waker3 = CountingWaker::waker();
        let mut reader2 = Box::pin(file.read(0..mib, None));
        let mut reader3 = Box::pin(file.read(0..mib, None));
        assert!(
            reader2
                .as_mut()
                .poll(&mut std::task::Context::from_waker(&waker2))
                .is_pending()
        );
        assert!(
            reader3
                .as_mut()
                .poll(&mut std::task::Context::from_waker(&waker3))
                .is_pending()
        );

        let store = cache.inner.cache_store();
        let owned = store.local_cache().unwrap();
        assert_eq!(owned.waiting_reads(), 2);
        assert_eq!(sleeps.len(), 2);

        sleeps.open(0);
        sleeps.open(1);
        let (r2, r3) = block_on(futures_util::future::join(reader2, reader3));
        assert_eq!(r2.unwrap(), data);
        assert_eq!(r3.unwrap(), data);
        assert_eq!(
            source.get_count(),
            2,
            "peers coalesce onto one replacement GET"
        );

        if resume_stalled {
            first_gate.open();
            assert_eq!(block_on(reader1).unwrap(), data);
        } else {
            drop(reader1);
        }

        cache.assert_idle();
        assert_eq!(file.try_read_memory(0..mib), Some(data.clone()));
    }
}

#[cfg(unix)]
#[test]
fn shared_mode_remote_client_recovers_from_stalled_blocks_without_session_sleep() {
    let mib = crate::cache::BLOCK_SIZE_U64;
    let bulk_blocks = FetchRuns::BULK_GET_MOST / mib;
    for (blocks, intent) in [(1u64, None), (bulk_blocks, Some(ReadIntent::Throughput))] {
        let dir = tempfile::tempdir().unwrap();
        let len = blocks * mib;
        let mem = blocks.max(4) * mib + (4 << 20);
        let data = Bytes::from((0..len).map(|i| (i % 251) as u8).collect::<Vec<_>>());
        let first_gate = Arc::new(ManualGate::default());
        let source = TestStorage::stall_first(data.clone(), Arc::clone(&first_gate));

        let build = |with_timeout: bool| {
            let mut builder = RemoteCache::builder(Arc::<TestStorage>::clone(&source))
                .with_memory_capacity(mem)
                .with_disk_file(dir.path().join("cache"), 8 << 20)
                .with_multiprocess_sharing()
                .with_read_policy(FetchRuns::default());
            if with_timeout {
                builder = builder
                    .with_sleep(|_| panic!("owner Sleep must never run on t4-session"))
                    .with_in_flight_wait_timeout(std::time::Duration::from_millis(50));
            }
            builder.build().unwrap()
        };
        let owner = build(true);
        let client = build(false);
        assert!(client.inner.cache_store().owner_connection().is_some());

        let owner_file = owner.open("shared-stalled", "v1", len);
        let mut stalled = Box::pin(owner_file.read(0..len, intent));
        let mut cx = std::task::Context::from_waker(futures_util::task::noop_waker_ref());
        assert!(stalled.as_mut().poll(&mut cx).is_pending());
        assert_eq!(source.get_count(), 1);

        let client_file = client.open("shared-stalled", "v1", len);
        assert_eq!(block_on(client_file.read(0..len, intent)).unwrap(), data);
        assert_eq!(source.get_count(), 2);

        first_gate.open();
        assert_eq!(block_on(stalled).unwrap(), data);
        owner.assert_idle();
    }
}

#[test]
fn stalled_owner_exhausting_network_cap_allows_peer_timeout_bypass() {
    let mib = crate::cache::BLOCK_SIZE_U64;
    let data = Bytes::from((0..mib).map(|i| (i % 251) as u8).collect::<Vec<_>>());

    for resume_stalled in [true, false] {
        let first_gate = Arc::new(ManualGate::default());
        let sleeps = GatedSleeps::default();
        let source = TestStorage::stall_first(data.clone(), Arc::clone(&first_gate));
        let cache = RemoteCache::builder(Arc::<TestStorage>::clone(&source))
            .with_memory_capacity(4 << 20)
            .with_read_policy(FetchRuns::default())
            .with_network_rate(mib, std::time::Duration::from_secs(1))
            .with_sleep(sleeps.make_sleep())
            .with_in_flight_wait_timeout(std::time::Duration::from_millis(25))
            .build()
            .unwrap();

        let file = cache.open("capped", "v1", mib);
        let mut cx = std::task::Context::from_waker(futures_util::task::noop_waker_ref());

        // Reader 1 claims block 0 and holds the sole 1 MiB GetPlace permit.
        let mut reader1 = Box::pin(file.read(0..mib, None));
        assert!(reader1.as_mut().poll(&mut cx).is_pending());
        assert_eq!(source.get_count(), 1);
        assert_eq!(cache.inner.network.bytes_in_flight(), mib);

        // Reader 2 waits on InFlight first.
        let mut reader2 = Box::pin(file.read(0..mib, None));
        assert!(reader2.as_mut().poll(&mut cx).is_pending());
        assert_eq!(sleeps.len(), 1);

        // Timeout 1: InFlight evicts the stalled claim; Round 2 queues behind the wedged 1 MiB cap.
        sleeps.open(0);
        assert!(reader2.as_mut().poll(&mut cx).is_pending());
        assert_eq!(sleeps.len(), 2);
        assert_eq!(source.get_count(), 1);

        // Timeout 2: GetQueue marks Reader 1 stalled and admits Reader 2 to fetch block 0.
        sleeps.open(1);
        assert_eq!(block_on(reader2).unwrap(), data);
        assert_eq!(source.get_count(), 2);
        assert_eq!(
            cache.inner.network.bytes_in_flight(),
            0,
            "active peer released its unfrozen permit on completion"
        );
        assert_eq!(
            cache.inner.network.stalled_bytes_in_flight(),
            mib,
            "stalled owner remains marked stalled until it resumes or drops"
        );

        if resume_stalled {
            first_gate.open();
            assert_eq!(block_on(reader1).unwrap(), data);
        } else {
            drop(reader1);
        }

        cache.assert_idle();
    }
}

#[test]
fn stalled_merged_get_sender_allows_joined_peer_timeout_bypass() {
    let mib = crate::cache::BLOCK_SIZE_U64;
    let data = Bytes::from((0..2 * mib).map(|i| (i % 251) as u8).collect::<Vec<_>>());

    for resume_stalled in [true, false] {
        let blocker_gate = Arc::new(ManualGate::default());
        let merged_gate = Arc::new(ManualGate::default());
        let sleeps = GatedSleeps::default();
        let source = TestStorage::gated_sequence(
            data.clone(),
            [
                Some(Arc::clone(&blocker_gate)),
                Some(Arc::clone(&merged_gate)),
                None,
            ],
        );
        let cache = RemoteCache::builder(Arc::<TestStorage>::clone(&source))
            .with_memory_capacity(6 << 20)
            .with_read_policy(FetchRuns::default())
            .with_network_rate(2 * mib, std::time::Duration::from_secs(1))
            .with_waiting_gets_merged(2 * mib)
            .with_sleep(sleeps.make_sleep())
            .with_in_flight_wait_timeout(std::time::Duration::from_millis(25))
            .build()
            .unwrap();

        let blocker_file = cache.open("blocker", "v1", 2 * mib);
        let merged_file = cache.open("merged", "v1", 2 * mib);
        let mut cx = std::task::Context::from_waker(futures_util::task::noop_waker_ref());

        // Reader 0 occupies the full 2 MiB network cap.
        let mut blocker = Box::pin(blocker_file.read(0..2 * mib, None));
        assert!(blocker.as_mut().poll(&mut cx).is_pending());
        assert_eq!(cache.inner.network.bytes_in_flight(), 2 * mib);

        // Reader 1 (block 0) and Reader 2 (block 1) queue as adjacent waiting GETs.
        let mut joined_peer = Box::pin(merged_file.read(0..mib, None));
        let mut merged_sender = Box::pin(merged_file.read(mib..2 * mib, None));
        assert!(joined_peer.as_mut().poll(&mut cx).is_pending());
        assert!(merged_sender.as_mut().poll(&mut cx).is_pending());
        assert_eq!(sleeps.len(), 2);

        // Finish blocker so GetQueue admits Reader 1 + Reader 2 as one merged 2 MiB GET.
        blocker_gate.open();
        assert_eq!(block_on(blocker).unwrap(), data);

        // Poll merged_sender: starts the merged 0..2 MiB GET and stalls on merged_gate.
        assert!(merged_sender.as_mut().poll(&mut cx).is_pending());
        assert_eq!(cache.inner.network.bytes_in_flight(), 2 * mib);

        // Poll joined_peer: receives GetTurn::Joined and starts waiting on JoinedGet::wait_bytes.
        assert!(joined_peer.as_mut().poll(&mut cx).is_pending());
        assert_eq!(sleeps.len(), 3);

        // Fire JoinedGet's wait_bytes timeout: joined_peer re-enters GetQueue with merging
        // disabled and waits behind the stalled merged sender's 2 MiB cap.
        sleeps.open(2);
        assert!(joined_peer.as_mut().poll(&mut cx).is_pending());
        assert_eq!(sleeps.len(), 4);

        // Fire GetQueue's stall timeout: joined_peer takes a bounded recovery place and
        // fetches solo 0..1 MiB without re-merging.
        sleeps.open(3);
        assert_eq!(block_on(joined_peer).unwrap(), data.slice(..mib as usize));
        assert_eq!(
            source.recorded_ranges(),
            [
                ("blocker".to_owned(), 0..2 * mib),
                ("merged".to_owned(), 0..2 * mib),
                ("merged".to_owned(), 0..mib),
            ]
        );
        assert_eq!(cache.inner.network.bytes_in_flight(), 0);
        assert_eq!(cache.inner.network.stalled_bytes_in_flight(), 2 * mib);

        if resume_stalled {
            merged_gate.open();
            assert_eq!(
                block_on(merged_sender).unwrap(),
                data.slice(mib as usize..2 * mib as usize)
            );
        } else {
            drop(merged_sender);
        }

        cache.assert_idle();
    }
}

#[derive(Default)]
struct VirtualClock {
    state: Mutex<VirtualClockState>,
}

#[derive(Default)]
struct VirtualClockState {
    now: std::time::Duration,
    next_id: u64,
    timers: std::collections::BTreeMap<(std::time::Duration, u64), Option<std::task::Waker>>,
}

struct VirtualSleep {
    clock: Arc<VirtualClock>,
    deadline: std::time::Duration,
    id: u64,
    armed: bool,
}

impl Future for VirtualSleep {
    type Output = ();

    fn poll(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<()> {
        let this = self.get_mut();
        let mut state = this.clock.state.lock().unwrap();
        if state.now >= this.deadline {
            state.timers.remove(&(this.deadline, this.id));
            this.armed = false;
            std::task::Poll::Ready(())
        } else {
            state
                .timers
                .insert((this.deadline, this.id), Some(cx.waker().clone()));
            std::task::Poll::Pending
        }
    }
}

impl Drop for VirtualSleep {
    fn drop(&mut self) {
        if self.armed {
            self.clock
                .state
                .lock()
                .unwrap()
                .timers
                .remove(&(self.deadline, self.id));
        }
    }
}

impl VirtualClock {
    fn sleep(self: &Arc<Self>, duration: std::time::Duration) -> BoxFuture<'static, ()> {
        let clock = Arc::clone(self);
        let (deadline, id) = {
            let mut state = clock.state.lock().unwrap();
            let id = state.next_id;
            state.next_id += 1;
            let deadline = state.now + duration;
            state.timers.insert((deadline, id), None);
            (deadline, id)
        };
        Box::pin(VirtualSleep {
            clock,
            deadline,
            id,
            armed: true,
        })
    }

    fn drive<F: Future>(&self, future: F) -> F::Output {
        let (woken, waker) = CountingWaker::new();
        let mut cx = std::task::Context::from_waker(&waker);
        let mut future = std::pin::pin!(future);
        loop {
            let _ = woken.take();
            if let std::task::Poll::Ready(output) = future.as_mut().poll(&mut cx) {
                return output;
            }
            if woken.take() > 0 {
                continue;
            }
            let wakers = {
                let mut state = self.state.lock().unwrap();
                let (&(next_deadline, _), _) = state
                    .timers
                    .iter()
                    .next()
                    .expect("virtual clock has no pending timer to advance");
                state.now = next_deadline;
                let mut ready = Vec::new();
                while let Some((&(deadline, _), _)) = state.timers.iter().next() {
                    if deadline > state.now {
                        break;
                    }
                    if let Some((_, Some(waker))) = state.timers.pop_first() {
                        ready.push(waker);
                    }
                }
                ready
            };
            for waker in wakers {
                waker.wake();
            }
        }
    }
}

struct ActiveGetGuard {
    active: Arc<AtomicUsize>,
    active_non_stalled: Option<Arc<AtomicUsize>>,
}

impl Drop for ActiveGetGuard {
    fn drop(&mut self) {
        self.active.fetch_sub(1, Ordering::AcqRel);
        if let Some(active) = &self.active_non_stalled {
            active.fetch_sub(1, Ordering::AcqRel);
        }
    }
}

struct PacedSource {
    clock: Arc<VirtualClock>,
    latency: std::time::Duration,
    stalled_path: Option<String>,
    stalled_gate: Arc<ManualGate>,
    total_gets: AtomicUsize,
    active_gets: Arc<AtomicUsize>,
    max_concurrent_gets: AtomicUsize,
    active_non_stalled: Arc<AtomicUsize>,
    max_concurrent_non_stalled: AtomicUsize,
}

impl PacedSource {
    fn new(
        clock: Arc<VirtualClock>,
        latency: std::time::Duration,
        stalled_path: Option<String>,
        stalled_gate: Arc<ManualGate>,
    ) -> Self {
        Self {
            clock,
            latency,
            stalled_path,
            stalled_gate,
            total_gets: AtomicUsize::new(0),
            active_gets: Arc::new(AtomicUsize::new(0)),
            max_concurrent_gets: AtomicUsize::new(0),
            active_non_stalled: Arc::new(AtomicUsize::new(0)),
            max_concurrent_non_stalled: AtomicUsize::new(0),
        }
    }

    fn bytes_for(path: &str, len: u64) -> Bytes {
        let seed = path
            .bytes()
            .fold(0u8, |acc, byte| acc.wrapping_mul(31).wrapping_add(byte));
        Bytes::from(
            (0..len)
                .map(|offset| ((offset % 251) as u8) ^ seed)
                .collect::<Vec<_>>(),
        )
    }
}

#[async_trait]
impl RemoteStorage for PacedSource {
    async fn get(
        &self,
        path: &str,
        _version: Option<&str>,
        range: Range<u64>,
    ) -> RemoteResult<RemoteByteStream> {
        self.total_gets.fetch_add(1, Ordering::Relaxed);
        let is_stalled = self.stalled_path.as_deref() == Some(path);
        let now_active = self.active_gets.fetch_add(1, Ordering::AcqRel) + 1;
        self.max_concurrent_gets
            .fetch_max(now_active, Ordering::AcqRel);
        let non_stalled = if is_stalled {
            None
        } else {
            let now_non_stalled = self.active_non_stalled.fetch_add(1, Ordering::AcqRel) + 1;
            self.max_concurrent_non_stalled
                .fetch_max(now_non_stalled, Ordering::AcqRel);
            Some(Arc::clone(&self.active_non_stalled))
        };
        let guard = ActiveGetGuard {
            active: Arc::clone(&self.active_gets),
            active_non_stalled: non_stalled,
        };
        let payload = Self::bytes_for(path, range.end - range.start);
        if is_stalled {
            let gate = Arc::clone(&self.stalled_gate);
            return Ok(Box::pin(stream::unfold(
                Some((payload, guard)),
                move |pending| {
                    let gate = Arc::clone(&gate);
                    async move {
                        let (bytes, guard) = pending?;
                        gate.wait().await;
                        drop(guard);
                        Some((Ok(bytes), None))
                    }
                },
            )));
        }
        let clock = Arc::clone(&self.clock);
        let latency = self.latency;
        Ok(Box::pin(stream::unfold(
            Some((payload, guard)),
            move |pending| {
                let clock = Arc::clone(&clock);
                async move {
                    let (bytes, guard) = pending?;
                    clock.sleep(latency).await;
                    drop(guard);
                    Some((Ok(bytes), None))
                }
            },
        )))
    }
}

#[test]
fn sustained_network_congestion_never_exceeds_bytes_in_flight_cap() {
    let mib = crate::cache::BLOCK_SIZE_U64;
    let clock = Arc::new(VirtualClock::default());
    let source = Arc::new(PacedSource::new(
        Arc::clone(&clock),
        std::time::Duration::from_millis(15),
        None,
        Arc::new(ManualGate::default()),
    ));
    let cache = RemoteCache::builder(Arc::<PacedSource>::clone(&source))
        .with_memory_capacity(10 << 20)
        .with_read_policy(FetchRuns::default())
        .with_network_rate(mib, std::time::Duration::from_secs(1))
        .with_sleep({
            let clock = Arc::clone(&clock);
            move |duration| clock.sleep(duration)
        })
        .with_in_flight_wait_timeout(std::time::Duration::from_millis(35))
        .build()
        .unwrap();

    let paths: Vec<String> = (0..8).map(|i| format!("congested-{i}")).collect();
    let files: Vec<_> = paths
        .iter()
        .map(|path| cache.open(path.clone(), "v1", mib))
        .collect();
    let reads = futures_util::future::join_all(files.iter().map(|file| file.read(0..mib, None)));
    let results = clock.drive(reads);

    for (path, result) in paths.iter().zip(results) {
        assert_eq!(result.unwrap(), PacedSource::bytes_for(path, mib));
    }
    assert_eq!(source.total_gets.load(Ordering::Relaxed), 8);
    assert_eq!(
        source.max_concurrent_gets.load(Ordering::Acquire),
        1,
        "active network progress must never bypass the 1 MiB bytes_in_flight cap"
    );
    assert_eq!(cache.inner.network.bytes_in_flight(), 0);
    assert_eq!(cache.inner.network.stalled_bytes_in_flight(), 0);
}

#[test]
fn stalled_owner_and_four_queued_peers_cap_concurrent_recovery_gets_at_one() {
    let mib = crate::cache::BLOCK_SIZE_U64;
    for resume_stalled in [true, false] {
        let clock = Arc::new(VirtualClock::default());
        let stalled_gate = Arc::new(ManualGate::default());
        let source = Arc::new(PacedSource::new(
            Arc::clone(&clock),
            std::time::Duration::from_millis(15),
            Some("stalled-owner".to_owned()),
            Arc::clone(&stalled_gate),
        ));
        let cache = RemoteCache::builder(Arc::<PacedSource>::clone(&source))
            .with_memory_capacity(8 << 20)
            .with_read_policy(FetchRuns::default())
            .with_network_rate(mib, std::time::Duration::from_secs(1))
            .with_sleep({
                let clock = Arc::clone(&clock);
                move |duration| clock.sleep(duration)
            })
            .with_in_flight_wait_timeout(std::time::Duration::from_millis(35))
            .build()
            .unwrap();

        let owner_file = cache.open("stalled-owner", "v1", mib);
        let mut stalled_owner = Box::pin(owner_file.read(0..mib, None));
        let waker = futures_util::task::noop_waker_ref();
        let mut cx = std::task::Context::from_waker(waker);
        assert!(stalled_owner.as_mut().poll(&mut cx).is_pending());
        assert_eq!(cache.inner.network.bytes_in_flight(), mib);

        let peer_paths: Vec<String> = (0..4).map(|i| format!("peer-{i}")).collect();
        let peer_files: Vec<_> = peer_paths
            .iter()
            .map(|path| cache.open(path.clone(), "v1", mib))
            .collect();
        let peer_reads =
            futures_util::future::join_all(peer_files.iter().map(|file| file.read(0..mib, None)));
        let results = clock.drive(peer_reads);

        for (path, result) in peer_paths.iter().zip(results) {
            assert_eq!(result.unwrap(), PacedSource::bytes_for(path, mib));
        }
        assert_eq!(source.total_gets.load(Ordering::Relaxed), 5);
        assert_eq!(
            source.max_concurrent_non_stalled.load(Ordering::Acquire),
            1,
            "at most 1 recovery GET may run at a time under a 1 MiB cap"
        );
        assert_eq!(
            source.max_concurrent_gets.load(Ordering::Acquire),
            2,
            "at most 1 frozen owner stream + 1 active recovery GET"
        );
        assert_eq!(cache.inner.network.bytes_in_flight(), 0);
        assert_eq!(cache.inner.network.stalled_bytes_in_flight(), mib);

        if resume_stalled {
            stalled_gate.open();
            assert_eq!(
                block_on(stalled_owner).unwrap(),
                PacedSource::bytes_for("stalled-owner", mib)
            );
        } else {
            drop(stalled_owner);
        }

        cache.assert_idle();
    }
}

#[test]
fn stalled_recovery_get_after_original_owner_departs_still_recovers_next_reader() {
    let mib = crate::cache::BLOCK_SIZE_U64;
    let data = Bytes::from((0..mib).map(|i| (i % 251) as u8).collect::<Vec<_>>());
    let gate_a = Arc::new(ManualGate::default());
    let gate_b = Arc::new(ManualGate::default());
    let sleeps = GatedSleeps::default();
    let source = TestStorage::gated_sequence(data.clone(), [Some(gate_a), Some(gate_b), None]);
    let cache = RemoteCache::builder(Arc::<TestStorage>::clone(&source))
        .with_memory_capacity(4 << 20)
        .with_read_policy(FetchRuns::default())
        .with_network_rate(mib, std::time::Duration::from_secs(1))
        .with_sleep(sleeps.make_sleep())
        .with_in_flight_wait_timeout(std::time::Duration::from_millis(25))
        .build()
        .unwrap();

    let file_a = cache.open("file-a", "v1", mib);
    let file_b = cache.open("file-b", "v1", mib);
    let mut cx = std::task::Context::from_waker(futures_util::task::noop_waker_ref());

    // 1. GET A takes the 1 MiB permit and stalls.
    let mut reader_a = Box::pin(file_a.read(0..mib, None));
    assert!(reader_a.as_mut().poll(&mut cx).is_pending());
    assert_eq!(cache.inner.network.bytes_in_flight(), mib);

    // 2. GET B queues behind A, then recovers after its timeout and also stalls.
    let mut reader_b = Box::pin(file_b.read(0..mib, None));
    assert!(reader_b.as_mut().poll(&mut cx).is_pending());
    assert_eq!(sleeps.len(), 1);
    sleeps.open(0);
    assert!(reader_b.as_mut().poll(&mut cx).is_pending());
    assert_eq!(cache.inner.network.bytes_in_flight(), mib);
    assert_eq!(cache.inner.network.stalled_bytes_in_flight(), mib);
    assert_eq!(source.get_count(), 2);

    // 3. A drops and returns its stalled permit while B remains stalled.
    drop(reader_a);
    assert_eq!(cache.inner.network.bytes_in_flight(), mib);
    assert_eq!(cache.inner.network.stalled_bytes_in_flight(), 0);

    // 4. Reader C requests B's block: evicts B's InFlight claim on timeout 1, then
    //    marks B stalled in GetQueue on timeout 2 and completes with the expected bytes.
    let mut reader_c = Box::pin(file_b.read(0..mib, None));
    assert!(reader_c.as_mut().poll(&mut cx).is_pending());
    assert_eq!(sleeps.len(), 2);

    sleeps.open(1);
    assert!(reader_c.as_mut().poll(&mut cx).is_pending());
    assert_eq!(sleeps.len(), 3);
    assert_eq!(source.get_count(), 2);

    sleeps.open(2);
    assert_eq!(block_on(reader_c).unwrap(), data);
    assert_eq!(source.get_count(), 3);
    assert_eq!(cache.inner.network.bytes_in_flight(), 0);
    assert_eq!(cache.inner.network.stalled_bytes_in_flight(), mib);

    drop(reader_b);
    cache.assert_idle();
}

#[test]
fn resumed_owner_progress_prevents_recovery_admission_on_waiter_cancellation() {
    let mib = crate::cache::BLOCK_SIZE_U64;
    let gate_a1 = Arc::new(ManualGate::default());
    let gate_a2 = Arc::new(ManualGate::default());
    let gate_b = Arc::new(ManualGate::default());
    let sleeps = GatedSleeps::default();
    let source = TestStorage::two_stage(
        Arc::clone(&gate_a1),
        Arc::clone(&gate_a2),
        Arc::clone(&gate_b),
    );
    let cache = RemoteCache::builder(Arc::<TestStorage>::clone(&source))
        .with_memory_capacity(10 << 20)
        .with_read_policy(FetchRuns::default())
        .with_network_rate(2 * mib, std::time::Duration::from_secs(1))
        .with_waiting_gets_merged(0)
        .with_sleep(sleeps.make_sleep())
        .with_in_flight_wait_timeout(std::time::Duration::from_millis(25))
        .build()
        .unwrap();

    let file_a = cache.open("file-a", "v1", 2 * mib);
    let file_b = cache.open("file-b", "v1", mib);
    let file_c = cache.open("file-c", "v1", 2 * mib);
    let file_d = cache.open("file-d", "v1", mib);
    let mut cx = std::task::Context::from_waker(futures_util::task::noop_waker_ref());

    // 1. A (2 MiB) takes the full 2 MiB cap and stalls on chunk 1.
    let mut reader_a = Box::pin(file_a.read(0..2 * mib, None));
    assert!(reader_a.as_mut().poll(&mut cx).is_pending());
    assert_eq!(cache.inner.network.bytes_in_flight(), 2 * mib);

    // 2. B (1 MiB) queues behind A, marks A stalled after 1 timeout, and stays open on gate_b.
    let mut reader_b = Box::pin(file_b.read(0..mib, None));
    assert!(reader_b.as_mut().poll(&mut cx).is_pending());
    assert_eq!(sleeps.len(), 1);
    sleeps.open(0);
    assert!(reader_b.as_mut().poll(&mut cx).is_pending());
    assert_eq!(cache.inner.network.bytes_in_flight(), mib);
    assert_eq!(cache.inner.network.stalled_bytes_in_flight(), 2 * mib);

    // 3. C (2 MiB) and D (1 MiB) queue behind B (1 MiB + 2 MiB > 2 MiB holds up C and D).
    let mut reader_c = Box::pin(file_c.read(0..2 * mib, None));
    let mut reader_d = Box::pin(file_d.read(0..mib, None));
    assert!(reader_c.as_mut().poll(&mut cx).is_pending());
    assert!(reader_d.as_mut().poll(&mut cx).is_pending());
    assert_eq!(source.get_count(), 2);

    // 4. Stalled owner A resumes and lands chunk 1 (1 MiB), restoring A's 2 MiB active cost.
    gate_a1.open();
    assert!(reader_a.as_mut().poll(&mut cx).is_pending());

    // 5. C cancels: because A resumed (3 MiB active > 2 MiB cap), D must NOT be admitted.
    drop(reader_c);
    assert!(reader_d.as_mut().poll(&mut cx).is_pending());
    assert_eq!(
        source.get_count(),
        2,
        "resumed owner A must count against bytes_in_flight so D is not admitted early"
    );
    assert_eq!(cache.inner.network.bytes_in_flight(), 3 * mib);
    assert_eq!(cache.inner.network.stalled_bytes_in_flight(), 0);

    // 6. Completing A drops active bytes to B's 1 MiB, admitting D (1 MiB + 1 MiB <= 2 MiB).
    gate_a2.open();
    assert_eq!(
        block_on(reader_a).unwrap(),
        PacedSource::bytes_for("file-a", 2 * mib)
    );
    assert_eq!(
        block_on(reader_d).unwrap(),
        PacedSource::bytes_for("file-d", mib)
    );
    gate_b.open();
    assert_eq!(
        block_on(reader_b).unwrap(),
        PacedSource::bytes_for("file-b", mib)
    );

    cache.assert_idle();
}

#[test]
fn instant_replacement_timer_after_sibling_recovery_preserves_waiter_wakeup() {
    let mib = crate::cache::BLOCK_SIZE_U64;
    let data = Bytes::from((0..mib).map(|i| (i % 251) as u8).collect::<Vec<_>>());
    let gate_a = Arc::new(ManualGate::default());
    let gate_b = Arc::new(ManualGate::default());
    // Gate 0 = B's timer, Gate 1 = C's first timer, Gate 2 = C's replacement timer (pre-opened!).
    let pre_opened = Arc::new(ManualGate::default());
    pre_opened.open();
    let planned_sleeps = Arc::new(Mutex::new(std::collections::VecDeque::from([
        Arc::new(ManualGate::default()),
        Arc::new(ManualGate::default()),
        pre_opened,
    ])));
    let issued_sleeps = Arc::new(Mutex::new(Vec::<Arc<ManualGate>>::new()));
    let source = TestStorage::gated_sequence(data.clone(), [Some(gate_a), Some(gate_b), None]);
    let cache = RemoteCache::builder(source)
        .with_memory_capacity(6 << 20)
        .with_read_policy(FetchRuns::default())
        .with_network_rate(mib, std::time::Duration::from_secs(1))
        .with_sleep({
            let planned = Arc::clone(&planned_sleeps);
            let issued = Arc::clone(&issued_sleeps);
            move |_| {
                let gate = planned.lock().unwrap().pop_front().unwrap_or_else(|| {
                    let ready = Arc::new(ManualGate::default());
                    ready.open();
                    ready
                });
                issued.lock().unwrap().push(Arc::clone(&gate));
                Box::pin(async move {
                    gate.wait().await;
                })
            }
        })
        .with_in_flight_wait_timeout(std::time::Duration::from_millis(25))
        .build()
        .unwrap();

    let file_a = cache.open("file-a", "v1", mib);
    let file_b = cache.open("file-b", "v1", mib);
    let file_c = cache.open("file-c", "v1", mib);
    let mut noop_cx = std::task::Context::from_waker(futures_util::task::noop_waker_ref());
    let (c_wakes, c_waker) = CountingWaker::new();
    let mut c_cx = std::task::Context::from_waker(&c_waker);

    // 1. A occupies the 1 MiB cap and stalls; B and C queue behind A.
    let mut reader_a = Box::pin(file_a.read(0..mib, None));
    let mut reader_b = Box::pin(file_b.read(0..mib, None));
    let mut reader_c = std::pin::pin!(file_c.read(0..mib, None));
    assert!(reader_a.as_mut().poll(&mut noop_cx).is_pending());
    assert!(reader_b.as_mut().poll(&mut noop_cx).is_pending());
    assert!(reader_c.as_mut().poll(&mut c_cx).is_pending());
    assert_eq!(issued_sleeps.lock().unwrap().len(), 2);

    // 2. C's first timer expires first: recovery admits B (which stalls on gate_b),
    //    and C's replacement timer is already Ready on its first poll.
    issued_sleeps.lock().unwrap()[1].open();
    let _ = c_wakes.take();
    assert!(reader_c.as_mut().poll(&mut c_cx).is_pending());
    assert!(reader_b.as_mut().poll(&mut noop_cx).is_pending());
    assert!(
        c_wakes.take() > 0,
        "an immediately-ready replacement timer must self-wake C rather than stranding it"
    );

    // 3. Driving C strictly on scheduled wakes completes C without any unscheduled forced poll.
    let got_c = loop {
        match reader_c.as_mut().poll(&mut c_cx) {
            std::task::Poll::Ready(res) => break res.unwrap(),
            std::task::Poll::Pending => {
                assert!(
                    c_wakes.take() > 0,
                    "C returned Pending without scheduling a wake"
                );
            }
        }
    };
    assert_eq!(got_c, data);
    drop(reader_a);
    drop(reader_b);
    cache.assert_idle();
}

#[test]
fn resumed_owner_that_stalls_again_recovers_after_one_timeout() {
    let mib = crate::cache::BLOCK_SIZE_U64;
    let gate_a1 = Arc::new(ManualGate::default());
    let gate_a2 = Arc::new(ManualGate::default());
    let gate_b = Arc::new(ManualGate::default());
    let sleeps = GatedSleeps::default();
    let source = TestStorage::two_stage(Arc::clone(&gate_a1), gate_a2, gate_b);
    let cache = RemoteCache::builder(Arc::<TestStorage>::clone(&source))
        .with_memory_capacity(6 << 20)
        .with_read_policy(FetchRuns::default())
        .with_network_rate(mib, std::time::Duration::from_secs(1))
        .with_waiting_gets_merged(0)
        .with_sleep(sleeps.make_sleep())
        .with_in_flight_wait_timeout(std::time::Duration::from_millis(25))
        .build()
        .unwrap();

    let file_a = cache.open("file-a", "v1", mib);
    let file_b = cache.open("file-b", "v1", mib);
    let file_c = cache.open("file-c", "v1", mib);
    let mut cx = std::task::Context::from_waker(futures_util::task::noop_waker_ref());

    // 1. A stalls; B recovers after 1 timeout and also stalls.
    let mut reader_a = Box::pin(file_a.read(0..mib, None));
    let mut reader_b = Box::pin(file_b.read(0..mib, None));
    assert!(reader_a.as_mut().poll(&mut cx).is_pending());
    assert!(reader_b.as_mut().poll(&mut cx).is_pending());
    sleeps.open(0);
    assert!(reader_b.as_mut().poll(&mut cx).is_pending());
    assert_eq!(source.get_count(), 2);

    // 2. C queues, then A resumes, delivers 512 KiB, and stalls again on gate_a2.
    let mut reader_c = Box::pin(file_c.read(0..mib, None));
    assert!(reader_c.as_mut().poll(&mut cx).is_pending());
    assert_eq!(sleeps.len(), 2);
    gate_a1.open();
    assert!(reader_a.as_mut().poll(&mut cx).is_pending());

    // 3. C's initial timer expires, observes A's progress, and resets to one fresh window.
    sleeps.open(1);
    assert!(reader_c.as_mut().poll(&mut cx).is_pending());
    assert_eq!(sleeps.len(), 3);
    assert_eq!(source.get_count(), 2);

    // 4. After that single full timeout with zero progress, C must start immediately.
    sleeps.open(2);
    assert_eq!(
        block_on(reader_c).unwrap(),
        PacedSource::bytes_for("file-c", mib)
    );
    assert_eq!(source.get_count(), 3);

    drop(reader_a);
    drop(reader_b);
    cache.assert_idle();
}

#[test]
fn stats_follow_claims_and_permits_across_queue_cancellation() {
    let mib = crate::cache::BLOCK_SIZE_U64;
    let gate = Arc::new(ManualGate::default());
    let data = Bytes::from(vec![9; mib as usize]);
    let source = TestStorage::stall_first(data.clone(), Arc::clone(&gate));
    let cache = source
        .builder()
        .with_network_rate(mib, std::time::Duration::from_secs(1))
        .build()
        .unwrap();
    let first = cache.open("first", "v1", mib);
    let second = cache.open("second", "v1", mib);
    let local = cache.inner.local_cache().unwrap();
    let network = &cache.inner.network;
    let mut cx = std::task::Context::from_waker(futures_util::task::noop_waker_ref());
    let mut active = std::pin::pin!(first.read(0..mib, None));
    assert!(active.as_mut().poll(&mut cx).is_pending());
    {
        let mut queued = std::pin::pin!(second.read(0..mib, None));
        assert!(queued.as_mut().poll(&mut cx).is_pending());
        let busy = cache.stats();
        assert_eq!(local.in_flight_blocks(), 2);
        assert_eq!(network.bytes_in_flight(), mib);
        assert_eq!(network.gets_waiting(), 1);
        assert_eq!(busy.remote_gets(), 1);
        assert_eq!(busy.remote_bytes_read(), 0);
    }
    assert_eq!(network.gets_waiting(), 0);
    assert_eq!(local.in_flight_blocks(), 1);
    gate.open();
    assert_eq!(block_on(active).unwrap(), data);
    let idle = cache.stats();
    assert_eq!(local.in_flight_blocks(), 0);
    assert_eq!(network.bytes_in_flight(), 0);
    assert_eq!(idle.remote_bytes_read(), mib);
    assert_eq!(block_on(first.read(0..mib, None)).unwrap(), data);
    assert_eq!(cache.stats(), idle);
}
