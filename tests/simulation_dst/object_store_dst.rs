#![expect(
    clippy::cast_possible_truncation,
    reason = "The test fixtures use bounded ranges and low bytes for data patterns."
)]
use futures_util::FutureExt;
use futures_util::TryStreamExt;
use futures_util::stream::BoxStream;
use object_store::CopyOptions;
use object_store::GetOptions;
use object_store::GetResult;
use object_store::GetResultPayload;
use object_store::ListResult;
use object_store::MultipartUpload;
use object_store::ObjectMeta;
use object_store::ObjectStore;
use object_store::ObjectStoreExt;
use object_store::PutMultipartOptions;
use object_store::PutOptions;
use object_store::PutPayload;
use object_store::PutResult;
use object_store::RenameOptions;
use object_store::memory::InMemory;
use object_store::path::Path;
use t4::T4Caching;
use t4_models::PageAlignment;

use super::*;

#[derive(Debug, Clone, Copy)]
enum ReadFault {
    BeforeBody,
    AfterPrefix,
}

#[derive(Debug)]
struct NetworkStore {
    objects: InMemory,
    sim: Simulation,
    latency: Duration,
    fault: std::sync::Mutex<Option<ReadFault>>,
}

impl std::fmt::Display for NetworkStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.objects.fmt(f)
    }
}

#[async_trait]
impl ObjectStore for NetworkStore {
    async fn get_opts(&self, path: &Path, options: GetOptions) -> object_store::Result<GetResult> {
        self.sim.sleep(self.latency).await;
        let head = options.head;
        let mut result = self.objects.get_opts(path, options).await?;
        if head {
            return Ok(result);
        }
        let error = || object_store::Error::Generic {
            store: "simulation",
            source: io::Error::from(io::ErrorKind::ConnectionReset).into(),
        };
        let fault = self.fault.lock().unwrap().take();
        match fault {
            None => (),
            Some(ReadFault::BeforeBody) => return Err(error()),
            Some(ReadFault::AfterPrefix) => {
                let prefix = self
                    .objects
                    .get_range(path, result.range.start..result.range.start + 32)
                    .await?;
                result.payload =
                    GetResultPayload::Stream(Box::pin(stream::iter([Ok(prefix), Err(error())])));
            }
        }
        Ok(result)
    }

    async fn put_opts(
        &self,
        path: &Path,
        data: PutPayload,
        opts: PutOptions,
    ) -> object_store::Result<PutResult> {
        self.sim.sleep(self.latency).await;
        self.objects.put_opts(path, data, opts).await
    }

    async fn put_multipart_opts(
        &self,
        path: &Path,
        opts: PutMultipartOptions,
    ) -> object_store::Result<Box<dyn MultipartUpload>> {
        self.objects.put_multipart_opts(path, opts).await
    }

    fn delete_stream(
        &self,
        paths: BoxStream<'static, object_store::Result<Path>>,
    ) -> BoxStream<'static, object_store::Result<Path>> {
        self.objects.delete_stream(paths)
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        self.objects.list(prefix)
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> object_store::Result<ListResult> {
        self.objects.list_with_delimiter(prefix).await
    }

    async fn copy_opts(
        &self,
        from: &Path,
        to: &Path,
        opts: CopyOptions,
    ) -> object_store::Result<()> {
        self.objects.copy_opts(from, to, opts).await
    }

    async fn rename_opts(
        &self,
        from: &Path,
        to: &Path,
        opts: RenameOptions,
    ) -> object_store::Result<()> {
        self.objects.rename_opts(from, to, opts).await
    }
}

struct ObjectScenario {
    exec: LocalExecutor,
    network: Arc<NetworkStore>,
    paths: [Path; 5],
    expected: BTreeMap<Path, Bytes>,
}

impl ObjectScenario {
    fn build(&self) -> T4Caching {
        T4Caching::builder(Arc::<NetworkStore>::clone(&self.network))
            .with_memory_capacity(2 * BLOCK)
            .with_disk_file("nvme0/data", 3 * BLOCK)
            .with_disk_file("nvme1/data", 3 * BLOCK)
            .with_log_file("objects.log")
            .with_max_log_bytes(256)
            .with_max_tracked_paths(2)
            .with_write_through(16 * 1024)
            // The wrapper uses the default memory policy for writes and disk for remote reads.
            .with_placement_policy(|sizes| OnAdmitHookPolicy {
                inner: FixedPlacementPolicy::new(sizes, Admit::Disk),
                on_admit_hook: |_, _, _| {},
            })
            .with_simulation(self.exec.simulation())
            .build()
            .unwrap()
    }

    fn check(&self, cache: &T4Caching) {
        self.exec.drive(async {
            for path in &self.paths {
                let Some(data) = self.expected.get(path) else {
                    assert!(matches!(
                        cache.get(path).await,
                        Err(object_store::Error::NotFound { .. })
                    ));
                    assert!(matches!(
                        cache.head(path).await,
                        Err(object_store::Error::NotFound { .. })
                    ));
                    assert!(matches!(
                        cache.open(path).await,
                        Err(object_store::Error::NotFound { .. })
                    ));
                    continue;
                };
                let stored = self.network.objects.get(path).await.unwrap();
                let meta = stored.meta.clone();
                assert_eq!(stored.bytes().await.unwrap(), *data);
                assert_eq!(meta.size, data.len() as u64);
                let result = cache.get(path).await.unwrap();
                assert_eq!(result.meta.e_tag, meta.e_tag);
                assert_eq!(result.bytes().await.unwrap(), *data);
                assert_eq!(cache.head(path).await.unwrap(), meta);
                let ranges = [17..4333, 4095..5100];
                let single = cache.get_range(path, ranges[0].clone()).await.unwrap();
                assert_eq!(single, data.slice(17..4333));
                PageAlignment::assert_offset(&single, 17, "get_range");
                let parts = cache.get_ranges(path, &ranges).await.unwrap();
                assert_eq!(parts.len(), ranges.len());
                for (part, range) in parts.iter().zip(&ranges) {
                    assert_eq!(part, &data.slice(range.start as usize..range.end as usize));
                    PageAlignment::assert_offset(part, range.start, "get_ranges");
                }
                for handle in [
                    cache.open(path).await.unwrap(),
                    cache.open_listed(meta.clone()),
                ] {
                    assert_eq!(handle.meta(), &meta);
                    if let Some(mem) = handle.try_read_memory(99..5011) {
                        assert_eq!(mem, data.slice(99..5011));
                        PageAlignment::assert_offset(&mem, 99, "try_read_memory");
                    }
                    let bytes = handle.read(99..5011, None).await.unwrap();
                    assert_eq!(bytes, data.slice(99..5011));
                    PageAlignment::assert_offset(&bytes, 99, "read");
                }
            }
            let actual: Vec<_> = cache.list(None).try_collect().await.unwrap();
            let expected: Vec<_> = self.network.objects.list(None).try_collect().await.unwrap();
            assert_eq!(actual, expected);
            assert!(actual.iter().map(|m| &m.location).eq(self.expected.keys()));
        });
        self.exec.simulation().run_until_idle();
        CacheVerifier::check_at_rest(cache).unwrap();
    }

    #[expect(
        clippy::cognitive_complexity,
        reason = "The assertions follow one scenario in execution order."
    )]
    fn run(seed: u64, order: IoCompletionOrder) {
        let sim = Simulation::manual(seed);
        sim.set_completion_order(order);
        sim.set_prefix_device("nvme1/*", 1);
        let random = PatternBuilder::ops(seed, 13);
        let mut paths = std::array::from_fn(|i| Path::from(format!("table/part-{i}")));
        paths.rotate_left(random[0] as usize % 5);
        let [path_a, path_b, path_c, path_d, path_e] = paths.clone();
        let network = Arc::new(NetworkStore {
            objects: InMemory::new(),
            sim: sim.clone(),
            latency: Duration::from_millis(1 + u64::from(random[1] % 7)),
            fault: Default::default(),
        });
        let mut scenario = Self {
            exec: LocalExecutor::new(sim.clone()),
            network: Arc::clone(&network),
            paths,
            expected: BTreeMap::new(),
        };
        let exec = &scenario.exec;
        let mut cache = scenario.build();
        let first = PatternBuilder::bytes(random[2], 8192);
        exec.drive(cache.put(&path_a, first.clone().into()))
            .unwrap();
        scenario.expected.insert(path_a.clone(), first.clone());
        let handle = exec.drive(cache.open(&path_a)).unwrap();
        let hit = handle.try_read_memory(31..513).unwrap();
        assert_eq!(hit, first.slice(31..513));
        PageAlignment::assert_offset(&hit, 31, "write-through");
        drop(hit);
        drop(handle);
        scenario.check(&cache);

        // Cancel the overwrite before the backend timer expires.
        let second = PatternBuilder::bytes(random[3], 32768);
        assert!(
            cache
                .put(&path_a, second.clone().into())
                .now_or_never()
                .is_none()
        );
        scenario.check(&cache);
        let mut upload = exec.drive(cache.put_multipart(&path_b)).unwrap();
        for part in second.chunks(16384) {
            exec.drive(upload.put_part(Bytes::copy_from_slice(part).into()))
                .unwrap();
        }
        exec.drive(upload.complete()).unwrap();
        drop(upload);
        scenario.expected.insert(path_b.clone(), second.clone());
        *network.fault.lock().unwrap() = Some(ReadFault::BeforeBody);
        assert!(exec.drive(cache.get_range(&path_b, 13..20000)).is_err());
        assert!(network.fault.lock().unwrap().is_none());
        sim.short_write_next_chunk(PAGE_SIZE);
        let before = sim.io_stats().chunk_writes();
        scenario.check(&cache);
        assert!(sim.io_stats().chunk_writes() >= before + 2);

        // Cancel a disk read after submission and before completion.
        assert!(cache.get_range(&path_b, 13..88).now_or_never().is_none());
        assert!(sim.pending_io_count() > 0);
        scenario.check(&cache);

        sim.fail_next_chunk_read(io::ErrorKind::Other);
        let before = sim.io_stats().chunk_reads();
        scenario.check(&cache);
        assert!(sim.io_stats().chunk_reads() > before);

        exec.drive(cache.copy(&path_b, &path_c)).unwrap();
        scenario.expected.insert(path_c.clone(), second.clone());
        *network.fault.lock().unwrap() = Some(ReadFault::AfterPrefix);
        assert!(exec.drive(cache.get_range(&path_c, 13..20000)).is_err());
        assert!(network.fault.lock().unwrap().is_none());
        let failures = sim.io_stats().failed_chunk_writes();
        sim.fail_next_chunk_write(io::ErrorKind::Other);
        scenario.check(&cache);
        assert_eq!(sim.io_stats().failed_chunk_writes(), failures + 1);

        sim.set_device_free_space(1, Some(BLOCK));
        let before = sim.io_stats().chunk_writes();
        exec.drive(cache.rename(&path_c, &path_d)).unwrap();
        scenario.expected.remove(&path_c);
        scenario.expected.insert(path_d.clone(), second.clone());
        scenario.check(&cache);
        assert_eq!(sim.io_stats().chunk_writes(), before + 1);
        assert_eq!(sim.device_free_space(1), Some(BLOCK));
        sim.set_device_free_space(1, None);

        let third = PatternBuilder::bytes(random[4], 24576);
        exec.drive(cache.put(&path_e, third.clone().into()))
            .unwrap();
        scenario.expected.insert(path_e.clone(), third.clone());
        scenario.check(&cache);
        // Warm two distinct chunks, then submit both reads before the first completion.
        for path in [&path_d, &path_e] {
            let bytes = exec.drive(cache.get_range(path, 37..8181)).unwrap();
            assert_eq!(bytes, scenario.expected[path].slice(37..8181));
            sim.run_until_idle();
        }
        let before = sim.io_stats().chunk_reads();
        let submitted = std::sync::Mutex::new(Vec::new());
        let reads = [&path_d, &path_e]
            .into_iter()
            .enumerate()
            .map(|(id, path)| {
                let submitted = &submitted;
                let cache = &cache;
                Box::pin(async move {
                    submitted.lock().unwrap().push(id);
                    cache.get_range(path, 37..8181).await
                }) as BoxFuture<'_, object_store::Result<Bytes>>
            })
            .collect();
        let (results, wakes) = exec.drive_all_recording(reads);
        let submitted = submitted.into_inner().unwrap();
        assert_eq!(sim.io_stats().chunk_reads(), before + 2);
        match order {
            IoCompletionOrder::Lifo => assert_eq!(wakes.first(), submitted.last()),
            IoCompletionOrder::Fifo => assert_eq!(wakes.first(), submitted.first()),
            IoCompletionOrder::SeededRandom => {}
        }
        for (result, data) in results.into_iter().zip([second, third]) {
            let bytes = result.unwrap();
            assert_eq!(bytes, data.slice(37..8181));
            PageAlignment::assert_offset(&bytes, 37, "concurrent disk read");
        }
        exec.drive(cache.shutdown()).unwrap();
        drop(cache);
        cache = scenario.build();
        scenario.check(&cache);

        // Mix overwrites on both sides of the write-through limit with copies across FIFO eviction.
        for &op in &random[5..] {
            let path = &scenario.paths[usize::from(op) % scenario.paths.len()];
            let data = if op & 1 == 0 && path != &path_e {
                exec.drive(cache.copy(&path_e, path)).unwrap();
                scenario.expected[&path_e].clone()
            } else {
                let size = if op & 2 == 0 { 8192 } else { 32768 };
                let bytes = PatternBuilder::bytes(op, size);
                exec.drive(cache.put(path, bytes.clone().into())).unwrap();
                bytes
            };
            scenario.expected.insert(path.clone(), data);
            scenario.check(&cache);
        }

        exec.drive(cache.delete(&path_a)).unwrap();
        scenario.expected.remove(&path_a);
        scenario.check(&cache);
        let deleted = vec![path_b.clone(), path_d.clone()];
        let paths = stream::iter(deleted.clone().into_iter().map(Ok));
        assert_eq!(
            exec.drive(cache.delete_stream(Box::pin(paths)).try_collect::<Vec<_>>())
                .unwrap(),
            deleted
        );
        scenario.expected.remove(&path_b);
        scenario.expected.remove(&path_d);
        scenario.check(&cache);

        sim.crash_process();
        drop(cache);
        cache = scenario.build();
        scenario.check(&cache);
        exec.drive(cache.shutdown()).unwrap();
    }
}

#[test]
fn memory_only_mutations_leave_the_log_unchanged() {
    let sim = Simulation::manual(37038);
    let exec = LocalExecutor::new(sim.clone());
    let path = Path::from("target");
    let cache = T4Caching::builder(Arc::new(InMemory::new()))
        .with_memory_capacity(2 * BLOCK)
        .with_disk_file("data", 4 * BLOCK)
        .with_log_file("objects.log")
        .with_write_through(64 << 20)
        .with_placement_policy(|sizes| FixedPlacementPolicy::new(sizes, Admit::Memory))
        .with_simulation(&sim)
        .build()
        .unwrap();
    let base = sim.file_size("objects.log").unwrap();
    for bytes in [b"old", b"new"] {
        exec.drive(cache.put(&path, Bytes::from_static(bytes).into()))
            .unwrap();
    }
    exec.drive(cache.delete(&path)).unwrap();
    assert_eq!(sim.file_size("objects.log").unwrap(), base);
    exec.drive(cache.shutdown()).unwrap();
    assert_eq!(sim.file_size("objects.log").unwrap(), base);
}

#[test]
fn busy_writer_defers_retirement_compaction_until_batch_end() {
    let sim = Simulation::manual(246);
    let exec = LocalExecutor::new(sim.clone());
    let inner = Arc::new(InMemory::new());
    let queued = Path::from("queued");
    let active = Path::from("active");
    let spill = Path::from("spill");
    let build = || {
        T4Caching::builder(Arc::<InMemory>::clone(&inner))
            .with_memory_capacity(BLOCK)
            .with_disk_file("data", 4 * BLOCK)
            .with_log_file("objects.log")
            .with_max_log_bytes(1)
            .with_write_through(64 << 20)
            .with_simulation(&sim)
            .build()
            .unwrap()
    };
    let cache = build();
    let put = |path: &Path| {
        exec.drive(cache.put(path, Bytes::from_static(b"abc").into()))
            .unwrap();
    };
    for path in [&queued, &active, &spill] {
        put(path);
        sim.run_until_idle();
    }
    // The first pair now resides on disk. The next put queues both the RAM victim
    // and the new block. Its long path exceeds the minimum threshold (the base size).
    let pressure = Path::from("p".repeat(512));
    put(&pressure);
    assert!(sim.has_pending_work());
    assert_eq!(sim.pending_io_count(), 0);
    let log_size = || sim.file_size("objects.log").unwrap();
    let before = log_size();
    exec.drive(cache.delete(&queued)).unwrap();
    let first_free = log_size();
    assert!(
        first_free > before,
        "queued batch: {before} -> {first_free}"
    );

    // The writer drains the queue. Both writes wait for the next I/O step.
    assert!(sim.step());
    assert_eq!(sim.pending_io_count(), 2);
    let before = log_size();
    exec.drive(cache.delete(&active)).unwrap();
    let second_free = log_size();
    assert!(
        second_free > before,
        "active batch: {before} -> {second_free}"
    );
    sim.run_until_idle();
    assert!(log_size() < second_free);
    sim.crash_process();
    drop(cache);

    let reopened = build();
    assert_eq!(CacheVerifier::check_at_rest(&reopened).unwrap().len(), 2);
    assert_eq!(exec.drive(reopened.known_size(&queued)), None);
    assert_eq!(exec.drive(reopened.known_size(&active)), None);
    assert_eq!(exec.drive(reopened.known_size(&spill)), Some(3));
    assert_eq!(exec.drive(reopened.known_size(&pressure)), Some(3));
    exec.drive(reopened.shutdown()).unwrap();
}

#[test]
fn parked_partial_victim_batch_flushes_and_compacts_on_retirement() {
    for manual in [true, false] {
        let sim = if manual {
            Simulation::manual(247)
        } else {
            Simulation::new(247)
        };
        let exec = LocalExecutor::new(sim.clone());
        let inner = Arc::new(InMemory::new());
        let build = || {
            T4Caching::builder(Arc::<InMemory>::clone(&inner))
                .with_memory_capacity(16 * BLOCK)
                .with_disk_file("data", 40 * BLOCK)
                .with_log_file("objects.log")
                // Sixteen Paths fit. The next flush adds 16 Adds and a Free.
                .with_max_log_bytes(720)
                .with_placement_policy(|sizes| FixedPlacementPolicy::new(sizes, Admit::Memory))
                .with_simulation(&sim)
                .build()
                .unwrap()
        };
        let cache = build();
        let disk_path = |index: usize| Path::from(format!("disk-{index:02}"));
        let spill_probe = |index: usize| Path::from(format!("spill-{index:02}"));
        let ram_path = |index: usize| Path::from(format!("ram-{index:02}-{}", "r".repeat(256)));
        let admit = |path: &Path| {
            exec.drive(inner.put(path, Bytes::from_static(b"abc").into()))
                .unwrap();
            assert_eq!(
                exec.drive(cache.get_range(path, 0..3)).unwrap(),
                Bytes::from_static(b"abc")
            );
        };
        // Fill 16 memory chunks, queue all 16 as victims, and flush that full batch to disk.
        for index in 0..16 {
            admit(&disk_path(index));
        }
        for index in 0..16 {
            admit(&spill_probe(index));
        }
        if manual {
            assert!(sim.has_pending_work());
            sim.run_until_idle();
        } else {
            assert!(!sim.has_pending_work());
        }

        // Auto mode admits the last spill probe after the full batch completes.
        // Fill the rest of RAM, then park eight victims below the batch threshold.
        let free_slots = if manual { 16 } else { 15 };
        for index in 0..free_slots + 8 {
            admit(&ram_path(index));
        }
        assert!(!sim.has_pending_work());

        let log_size = || sim.file_size("objects.log").unwrap();
        let before = log_size();
        let deleted = disk_path(0);
        exec.drive(cache.delete(&deleted)).unwrap();
        if manual {
            let after_delete = log_size();
            assert!(after_delete > before);
            assert!(sim.step(), "retirement must wake the partial batch");
            let submitted = log_size();
            assert!(submitted > after_delete);
            sim.run_until_idle();
            assert!(log_size() < submitted);
        } else {
            // Auto-stepping drains the woken partial batch after dropping the log lock.
            assert!(!sim.has_pending_work());
        }

        sim.crash_process();
        drop(cache);
        let reopened = build();
        // 15 surviving initial disk blocks + 8 flushed partial-batch victims = 23 disk blocks.
        assert_eq!(
            CacheVerifier::check_at_rest(&reopened).unwrap().len(),
            23,
            "manual={manual}"
        );
        assert_eq!(exec.drive(reopened.known_size(&deleted)), None);
        assert_eq!(exec.drive(reopened.known_size(&disk_path(1))), Some(3));
        exec.drive(reopened.shutdown()).unwrap();
    }
}

#[test]
fn idle_retirement_replaces_a_provisional_version_before_crash() {
    // Two Paths and the first Add fit below 880 bytes. The last Add and Free cross it.
    let target = "a".repeat(512);
    let survivor = "b".repeat(256);
    let old = Bytes::from_static(b"old");
    let new = Bytes::from_static(b"new");
    for fault in [None, Some(0), Some(9)] {
        let sim = Simulation::manual(244);
        let exec = LocalExecutor::new(sim.clone());
        let source = StragglerSource::new(sim.clone(), new.clone(), &target);
        let build = || {
            RemoteCache::builder(Arc::<StragglerSource>::clone(&source))
                .with_memory_capacity(BLOCK)
                .with_disk_file("data", 4 * BLOCK)
                .with_log_file("objects.log")
                .with_max_log_bytes(880)
                .with_placement_policy(|sizes| FixedPlacementPolicy::new(sizes, Admit::Disk))
                .with_simulation(&sim)
                .build()
                .unwrap()
        };
        let cache = build();
        exec.drive(cache.admit_committed(&target, "old", [old.clone()]));
        sim.run_until_idle();
        let file = cache.open(&target, "new", 3);
        let mut read = Box::pin(file.read(0..3, None));
        // Stall the read so the survivor gets a later ID than the provisional version.
        assert!(
            read.as_mut()
                .poll(&mut Context::from_waker(Waker::noop()))
                .is_pending()
        );
        assert_eq!(source.gets_started(), 1);
        exec.drive(cache.admit_committed(&survivor, "live", [old.clone()]));
        sim.run_until_idle();
        let before = sim.file_size("objects.log").unwrap();
        assert!(before > 512);
        match fault {
            None => {}
            Some(0) => sim.fail_next_log_append(io::ErrorKind::Other),
            Some(bytes) => sim.tear_next_log_append(bytes),
        }
        // Release the read claim before the write replaces the provisional ID.
        drop(read);
        drop(file);
        exec.drive(cache.admit_committed(&target, "new", [new.clone()]));
        if fault.is_none() {
            assert!(sim.file_size("objects.log").unwrap() > before);
            assert!(sim.step());
            let before_compaction = sim.file_size("objects.log").unwrap();
            sim.run_until_idle();
            assert!(sim.file_size("objects.log").unwrap() < before_compaction);
            CacheVerifier::check_remote_at_rest(&cache).unwrap();
        } else {
            assert_eq!(sim.file_size("objects.log").unwrap(), 0);
        }
        sim.crash_process();
        drop(cache);
        let reopened = build();
        assert_eq!(
            CacheVerifier::check_remote_at_rest(&reopened)
                .unwrap()
                .len(),
            if fault.is_none() { 2 } else { 0 }
        );
        if fault.is_none() {
            let live = reopened.open(&survivor, "live", 3);
            let gets = source.gets_started();
            assert_eq!(exec.drive(live.read(0..3, None)).unwrap(), old);
            let replacement = reopened.open(&target, "new", 3);
            assert_eq!(exec.drive(replacement.read(0..3, None)).unwrap(), new);
            assert_eq!(source.gets_started(), gets);
        }
        exec.drive(reopened.shutdown()).unwrap();
    }
}

#[test]
fn idle_forget_wakes_writer_for_compaction_before_crash() {
    for tear in [false, true] {
        let sim = Simulation::manual(245);
        let exec = LocalExecutor::new(sim.clone());
        let inner = Arc::new(InMemory::new());
        let target = Path::from("a".repeat(512));
        let survivor = Path::from("b".repeat(256));
        let build = || {
            T4Caching::builder(Arc::<InMemory>::clone(&inner))
                .with_memory_capacity(BLOCK)
                .with_disk_file("data", 4 * BLOCK)
                .with_log_file("objects.log")
                .with_max_log_bytes(880)
                .with_placement_policy(|sizes| FixedPlacementPolicy::new(sizes, Admit::Disk))
                .with_simulation(&sim)
                .build()
                .unwrap()
        };
        let cache = build();
        for path in [&target, &survivor] {
            exec.drive(inner.put(path, Bytes::from_static(b"abc").into()))
                .unwrap();
            exec.drive(cache.get_range(path, 0..3)).unwrap();
            sim.run_until_idle();
        }
        let before = sim.file_size("objects.log").unwrap();
        if tear {
            sim.tear_next_log_append(9);
        }
        exec.drive(cache.delete(&target)).unwrap();
        if !tear {
            assert!(sim.file_size("objects.log").unwrap() > before);
            assert!(sim.step(), "retirement must wake the idle writer");
            sim.run_until_idle();
        }
        let after = sim.file_size("objects.log").unwrap();
        assert!(after < before, "{before} -> {after}");
        assert_eq!(after == 0, tear);
        sim.crash_process();
        drop(cache);
        let reopened = build();
        assert_eq!(
            CacheVerifier::check_at_rest(&reopened).unwrap().len(),
            usize::from(!tear)
        );
        assert_eq!(exec.drive(reopened.known_size(&target)), None);
        assert_eq!(
            exec.drive(reopened.known_size(&survivor)),
            (!tear).then_some(3)
        );
        exec.drive(reopened.shutdown()).unwrap();
    }
}

#[test]
fn kill_after_overwrite_and_delete() {
    let results = [false, true].map(|delete| {
        let sim = Simulation::manual(37037);
        let exec = LocalExecutor::new(sim.clone());
        let inner = Arc::new(InMemory::new());
        let path = Path::from("target");
        let old = PatternBuilder::bytes(101, BLOCK as usize);
        let build = || {
            T4Caching::builder(Arc::<InMemory>::clone(&inner))
                .with_memory_capacity(BLOCK)
                .with_disk_file("data", 4 * BLOCK)
                .with_log_file("objects.log")
                .with_placement_policy(|sizes| FixedPlacementPolicy::new(sizes, Admit::Disk))
                .with_simulation(&sim)
                .build()
                .unwrap()
        };
        let cache = build();
        // The next batch flushes the first block's Add before the mutation.
        for key in [&path, &Path::from("other")] {
            exec.drive(inner.put(key, old.clone().into())).unwrap();
            assert_eq!(
                exec.drive(cache.get_range(key, 0..4096)).unwrap(),
                old.slice(..4096)
            );
            sim.run_until_idle();
        }
        let stale = exec.drive(inner.head(&path)).unwrap();
        if delete {
            exec.drive(cache.delete(&path)).unwrap();
        } else {
            exec.drive(cache.put(&path, Bytes::from_static(b"new").into()))
                .unwrap();
        }
        sim.crash_process();
        drop(cache);
        let reopened = build();
        exec.drive(reopened.open_listed(stale).read(0..4096, None))
            .map(|bytes| bytes[0])
    });
    assert!(
        matches!(
            results,
            [
                Err(object_store::Error::Precondition { .. }),
                Err(object_store::Error::NotFound { .. })
            ]
        ),
        "{results:?}"
    );
}

#[test]
fn kill_after_promoted_disk_hit_or_unflushed_provisional_retirement() {
    for (promote_first, delete) in [(true, false), (true, true), (false, true)] {
        let sim = Simulation::manual(37038);
        let exec = LocalExecutor::new(sim.clone());
        let inner = Arc::new(InMemory::new());
        let path = Path::from("target");
        let old = PatternBuilder::bytes(101, BLOCK as usize);
        let build = || {
            T4Caching::builder(Arc::<InMemory>::clone(&inner))
                .with_memory_capacity(BLOCK)
                .with_disk_file("data", 8 * BLOCK)
                .with_log_file("objects.log")
                .with_max_tracked_paths(2)
                .with_simulation(&sim)
                .build()
                .unwrap()
        };
        let cache = build();
        exec.drive(inner.put(&path, old.clone().into())).unwrap();
        let stale = exec.drive(inner.head(&path)).unwrap();
        assert_eq!(
            exec.drive(cache.get_range(&path, 0..4096)).unwrap(),
            old.slice(..4096)
        );
        // Evict `target` from the 1-block RAM tier to disk and flush its `Add` via a second
        // disk eviction batch.
        for idx in 0..3u8 {
            let filler = Path::from(format!("filler-{idx}"));
            let bytes = PatternBuilder::bytes(110 + idx, BLOCK as usize);
            exec.drive(inner.put(&filler, bytes.clone().into()))
                .unwrap();
            for _ in 0..2 {
                assert_eq!(
                    exec.drive(cache.get_range(&filler, 0..4096)).unwrap(),
                    bytes.slice(..4096)
                );
            }
            sim.run_until_idle();
        }

        if promote_first {
            // Under default `ClockPolicy`, two disk hits promote `target` back to RAM and
            // queue `LogEntry::Free` in `append.pending` without flushing `<log>`.
            for _ in 0..2 {
                assert_eq!(
                    exec.drive(cache.get_range(&path, 0..4096)).unwrap(),
                    old.slice(..4096)
                );
            }
            sim.run_until_idle();
        } else {
            // Commit an unflushed provisional v2 in RAM over disk-persisted v1 before delete.
            let mid = PatternBuilder::bytes(202, BLOCK as usize);
            exec.drive(inner.put(&path, mid.clone().into())).unwrap();
            let mid_meta = exec.drive(inner.head(&path)).unwrap();
            assert_eq!(
                exec.drive(cache.open_listed(mid_meta).read(0..4096, None))
                    .unwrap(),
                mid.slice(..4096)
            );
        }

        if delete {
            exec.drive(cache.delete(&path)).unwrap();
        } else {
            exec.drive(cache.put(&path, Bytes::from_static(b"new").into()))
                .unwrap();
        }
        sim.crash_process();
        drop(cache);

        let reopened = build();
        assert_eq!(exec.drive(reopened.known_size(&path)), None);
        let res = exec.drive(reopened.open_listed(stale).read(0..4096, None));
        if delete {
            assert!(
                matches!(res, Err(object_store::Error::NotFound { .. })),
                "{res:?}"
            );
        } else {
            assert!(
                matches!(res, Err(object_store::Error::Precondition { .. })),
                "{res:?}"
            );
        }
    }
}

#[test]
fn post_shutdown_retirement_invalidates_sealed_log_and_simulated_drop_preserves_committed_log() {
    let sim = Simulation::manual(37039);
    let exec = LocalExecutor::new(sim.clone());
    let inner = Arc::new(InMemory::new());
    let build = || {
        T4Caching::builder(Arc::<InMemory>::clone(&inner))
            .with_memory_capacity(BLOCK)
            .with_disk_file("data", 4 * BLOCK)
            .with_log_file("objects.log")
            .with_placement_policy(|sizes| FixedPlacementPolicy::new(sizes, Admit::Disk))
            .with_simulation(&sim)
            .build()
            .unwrap()
    };

    // 1. Simulated `Drop` without `shutdown().await` or `crash_process()` preserves already
    //    flushed `<log>` entries (modeling abrupt process exit per `doc/13-persistence.md`).
    let warm = Path::from("warm");
    let warm_bytes = PatternBuilder::bytes(77, BLOCK as usize);
    let other = Path::from("other");
    let other_bytes = PatternBuilder::bytes(88, BLOCK as usize);
    let cache = build();
    exec.drive(inner.put(&warm, warm_bytes.clone().into()))
        .unwrap();
    exec.drive(inner.put(&other, other_bytes.clone().into()))
        .unwrap();
    assert_eq!(
        exec.drive(cache.get_range(&warm, 0..4096)).unwrap(),
        warm_bytes.slice(..4096)
    );
    sim.run_until_idle();
    assert_eq!(
        exec.drive(cache.get_range(&other, 0..4096)).unwrap(),
        other_bytes.slice(..4096)
    );
    sim.run_until_idle();
    drop(cache);

    let reopened = build();
    assert_eq!(exec.drive(reopened.known_size(&warm)), Some(BLOCK));

    // 2. Post-`shutdown().await` retirement invalidates the sealed log so same-boot reopen
    //    never resurrects retired disk blocks.
    let stale_warm = exec.drive(inner.head(&warm)).unwrap();
    exec.drive(reopened.shutdown()).unwrap();
    exec.drive(reopened.delete(&warm)).unwrap();
    drop(reopened);

    let after_sealed_delete = build();
    assert_eq!(exec.drive(after_sealed_delete.known_size(&warm)), None);
    assert!(matches!(
        exec.drive(
            after_sealed_delete
                .open_listed(stale_warm)
                .read(0..4096, None)
        ),
        Err(object_store::Error::NotFound { .. })
    ));
}

#[test]
fn seeded_object_store_faults_and_restarts() {
    const DEFAULTS: [u64; 3] = [100, 202, 3];
    for (seed, order) in DstSeedRange::resolve_with_orders(&DEFAULTS) {
        DstSeedRange::announce(seed);
        ObjectScenario::run(seed, order);
    }
}

#[test]
fn t4_caching_runs_single_threaded_with_zero_threads_and_persists_on_shutdown() {
    let sim = Simulation::manual(31415);
    let exec = LocalExecutor::new(sim.clone());
    let inner = Arc::new(InMemory::new());
    let path = Path::from("parquet/part-0.parquet");
    let payload = PatternBuilder::bytes(9, (2 * BLOCK) as usize);
    pollster::block_on(inner.put(&path, payload.clone().into())).unwrap();

    let build = || {
        T4Caching::builder(Arc::<InMemory>::clone(&inner))
            .with_memory_capacity(BLOCK)
            .with_disk_file("nvme.cache", 4 * BLOCK)
            .with_log_file("t4.log")
            .with_placement_policy(|sizes| FixedPlacementPolicy::new(sizes, Admit::Disk))
            .with_simulation(&sim)
            .build()
            .unwrap()
    };

    let store = build();
    ThreadInspector::assert_no_t4_background_threads();
    let bytes = exec.drive(async {
        let result = store.get(&path).await.unwrap();
        result.bytes().await.unwrap()
    });
    assert_eq!(bytes, payload);
    exec.drive(store.shutdown()).unwrap();
    drop(store);

    // Reopen in same boot and verify known_size and warm read from disk.
    let reopened = build();
    ThreadInspector::assert_no_t4_background_threads();
    assert_eq!(
        exec.drive(reopened.known_size(&path)),
        Some(payload.len() as u64)
    );
    let again = exec.drive(async {
        let handle = reopened.open(&path).await.unwrap();
        handle.read(0..payload.len() as u64, None).await.unwrap()
    });
    assert_eq!(again, payload);
    exec.drive(reopened.shutdown()).unwrap();
    ThreadInspector::assert_no_t4_background_threads();
}

#[test]
fn t4_caching_bounded_paths_online_compaction_crash_and_warm_recovery() {
    const OBJECTS: usize = 36;
    const MAX_LOG_BYTES: u64 = 1024;

    let sim = Simulation::manual(271828);
    let exec = LocalExecutor::new(sim.clone());
    let inner = Arc::new(InMemory::new());
    let mut paths = Vec::with_capacity(OBJECTS);
    let mut payloads = Vec::with_capacity(OBJECTS);
    for i in 0..OBJECTS {
        let path = Path::from(format!(
            "compact-dst/part-{i:03}-padding-for-bounded-log-compaction.parquet"
        ));
        let payload = PatternBuilder::bytes(200 + i as u8, BLOCK as usize);
        pollster::block_on(inner.put(&path, payload.clone().into())).unwrap();
        paths.push(path);
        payloads.push(payload);
    }

    let build = || {
        T4Caching::builder(Arc::<InMemory>::clone(&inner))
            .with_memory_capacity(BLOCK)
            .with_disk_file("compact_t4.cache", 4 * BLOCK)
            .with_log_file("compact_t4.log")
            .with_max_log_bytes(MAX_LOG_BYTES)
            .with_max_tracked_paths(3)
            .with_placement_policy(|sizes| FixedPlacementPolicy::new(sizes, Admit::Disk))
            .with_simulation(&sim)
            .build()
            .unwrap()
    };

    let store = build();
    let mut prev_log_size = sim.file_size("compact_t4.log").unwrap();
    let mut compactions = 0usize;
    for i in 0..OBJECTS {
        let got = exec.drive(async {
            let res = store.get(&paths[i]).await.unwrap();
            res.bytes().await.unwrap()
        });
        assert_eq!(got, payloads[i]);
        sim.run_until_idle();
        let log_size = sim.file_size("compact_t4.log").unwrap();
        if log_size < prev_log_size {
            compactions += 1;
        }
        prev_log_size = log_size;
    }
    assert!(
        compactions >= 2,
        "expected online log compactions under bounded paths, saw {compactions}"
    );

    // Abrupt SIGKILL crash without calling shutdown(), then reopen warm in the same boot.
    sim.crash_process();
    drop(store);

    let reopened = build();
    let known: Vec<usize> = (0..OBJECTS)
        .filter(|&i| exec.drive(reopened.known_size(&paths[i])).is_some())
        .collect();
    assert!(
        !known.is_empty() && known.len() <= 3,
        "bounded paths + compacted log must recover 1..=3 warm tracked paths, got {known:?}"
    );
    let chunk_reads_before = sim.io_stats().chunk_reads();
    for &i in &known {
        let got = exec.drive(async {
            let handle = reopened.open(&paths[i]).await.unwrap();
            handle.read(0..BLOCK, None).await.unwrap()
        });
        assert_eq!(got, payloads[i]);
    }
    assert!(
        sim.io_stats().chunk_reads() > chunk_reads_before,
        "warm recovered blocks must be served from simulated disk"
    );
    exec.drive(reopened.shutdown()).unwrap();
}
