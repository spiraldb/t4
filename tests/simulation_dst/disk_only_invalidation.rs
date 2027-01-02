use t4::ObjectVersion;

use super::*;

/// The disk writer flushes the last batch's Add records at the next log append.
/// An idle writer proves only that the data reached disk.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Entry {
    Absent,
    Pending,
    Landed(u64),
    Durable,
}

#[derive(Default, Debug)]
struct Coverage {
    warm_during_write: usize,
    commit_during_write: usize,
    uncached: usize,
    empty: usize,
    invalid: usize,
    clamped: usize,
    invalidate_during_write: usize,
    invalidate_all_during_write: usize,
    in_flight_crashes: usize,
    durable_survivors: usize,
    reboots: usize,
    sealed_noop: usize,
    sealed_path_with_other: usize,
    sealed_all: usize,
    evictions: u64,
}

#[derive(Debug, PartialEq, Eq)]
struct Observation {
    sizes: [Option<u64>; 4],
    gets: usize,
    pending_io: usize,
    evictions: u64,
    appends: u64,
}

struct Replay<'a> {
    exec: LocalExecutor,
    store: Arc<ReferenceStore>,
    // Adjacent keys share a path. The low bit selects the immutable namespace.
    keys: [(&'static str, ObjectVersion, Bytes); 4],
    entries: [Entry; 4],
    churn: bool,
    coverage: &'a mut Coverage,
}

impl<'a> Replay<'a> {
    fn build(&self) -> RemoteCache {
        // The larger tier also fits writes that still hold chunks after retirement.
        let blocks = if self.churn { 2 } else { 8 };
        RemoteCache::builder(Arc::<ReferenceStore>::clone(&self.store))
            .with_memory_capacity(0)
            .with_disk_file("invalidate.cache", blocks * BLOCK)
            .with_log_file("invalidate.log")
            .with_bypass_below(8192)
            .with_simulation(self.exec.simulation())
            .build()
            .unwrap()
    }

    fn warm(&mut self, cache: &RemoteCache, index: usize) {
        self.coverage.warm_during_write +=
            usize::from(self.exec.simulation().pending_io_count() > 0);
        let (path, version, bytes) = &self.keys[index];
        let size = bytes.len() as u64;
        let file = cache.open(*path, version.clone(), size);
        let read = self
            .exec
            .drive(file.read(0..size, Some(ReadIntent::Warm)))
            .unwrap();
        assert!(read == *bytes, "wrong bytes for {path} {version:?}");
        if self.entries[index] == Entry::Absent {
            self.entries[index] = Entry::Pending;
        }
    }

    fn commit(&mut self, cache: &RemoteCache, index: usize) {
        self.coverage.commit_during_write +=
            usize::from(self.exec.simulation().pending_io_count() > 0);
        let (path, version, bytes) = &self.keys[index];
        let file = self
            .exec
            .drive(cache.admit_committed(*path, version.clone(), [bytes.clone()]));
        assert_eq!(file.size(), bytes.len() as u64);
        self.entries[index ^ 1] = Entry::Absent;
        // A matching tag retains its blocks. An immutable commit always replaces them.
        if *version == ObjectVersion::Immutable || self.entries[index] == Entry::Absent {
            self.entries[index] = Entry::Pending;
        }
    }

    fn uncached(&mut self, cache: &RemoteCache, index: usize) {
        let (path, _, bytes) = &self.keys[index | 1];
        let file =
            self.exec
                .drive(cache.admit_committed(*path, ObjectVersion::Uncached, [bytes.clone()]));
        self.entries[index] = Entry::Absent;
        self.entries[index ^ 1] = Entry::Absent;
        assert_eq!(
            self.exec
                .drive(cache.known_size(path, &ObjectVersion::Uncached)),
            None
        );
        let before = self.store.gets();
        assert_eq!(
            self.exec
                .drive(file.read(0..1, Some(ReadIntent::Warm)))
                .unwrap(),
            bytes.slice(..1)
        );
        assert_eq!(self.store.gets(), before + 1);
        self.coverage.uncached += 1;
    }

    fn boundaries(&mut self, cache: &RemoteCache, index: usize) {
        let (path, version, bytes) = &self.keys[index];
        let size = bytes.len() as u64;
        let file = cache.open(*path, version.clone(), size);
        let empty = self.exec.drive(cache.admit_committed("empty", "v", []));
        assert_eq!(empty.size(), 0);
        assert_eq!(
            self.exec.drive(cache.known_size("empty", &"v".into())),
            Some(0)
        );
        self.coverage.empty += 1;
        let before = self.store.gets();
        for (handle, range) in [
            (&empty, 0..1),
            (&file, 0..0),
            (&file, size..size + 1),
            (&file, size..0),
            (&file, u64::MAX - 1..u64::MAX),
        ] {
            let error = self.exec.drive(handle.read(range, None)).unwrap_err();
            assert!(matches!(
                error.downcast_ref::<Error>(),
                Some(Error::RangeOutOfBounds)
            ));
            self.coverage.invalid += 1;
        }
        assert_eq!(self.store.gets(), before);
        let last = self
            .exec
            .drive(file.read(size - 1..u64::MAX, None))
            .unwrap();
        assert_eq!(last, bytes.slice(bytes.len() - 1..));
        self.coverage.clamped += 1;
    }

    fn invalidate(&mut self, cache: &RemoteCache, index: usize, all: bool) {
        let pending = self.exec.simulation().pending_io_count() > 0
            && self
                .entries
                .iter()
                .enumerate()
                .any(|(i, entry)| *entry == Entry::Pending && (all || i / 2 == index / 2));
        if all {
            self.exec.drive(cache.invalidate_all());
            self.entries.fill(Entry::Absent);
            self.coverage.invalidate_all_during_write += usize::from(pending);
        } else {
            self.exec.drive(cache.invalidate(self.keys[index].0));
            self.entries[index] = Entry::Absent;
            self.entries[index ^ 1] = Entry::Absent;
            self.coverage.invalidate_during_write += usize::from(pending);
        }
    }

    fn seal(&mut self, cache: &RemoteCache, action: usize) {
        self.exec.drive(cache.shutdown()).unwrap();
        assert!(cache.stats().persistence_healthy());
        if self.churn {
            return;
        }
        for entry in &mut self.entries {
            if *entry != Entry::Absent {
                *entry = Entry::Durable;
            }
        }
        let Some(index) = self.entries.iter().position(|e| *e == Entry::Durable) else {
            return;
        };
        match action {
            0 => {
                for path in ["", "missing", &"x".repeat(1025)] {
                    self.exec.drive(cache.invalidate(path));
                    assert!(cache.stats().persistence_healthy());
                }
                self.coverage.sealed_noop += 1;
                return;
            }
            1 => {
                self.exec.drive(cache.invalidate(self.keys[index].0));
                // An unrelated path must also disappear on reopen.
                self.coverage.sealed_path_with_other += usize::from(
                    self.entries
                        .iter()
                        .enumerate()
                        .any(|(i, entry)| *entry == Entry::Durable && i / 2 != index / 2),
                );
            }
            _ => {
                self.exec.drive(cache.invalidate_all());
                self.coverage.sealed_all += 1;
            }
        }
        assert!(!cache.stats().persistence_healthy());
        self.entries.fill(Entry::Absent);
    }

    fn observe(&mut self, cache: &RemoteCache, reopened: bool, crashed: bool) -> Observation {
        let sim = self.exec.simulation();
        let appends = sim.io_stats().log_appends();
        let mut sizes = [None; 4];
        for (i, (path, version, bytes)) in self.keys.iter().enumerate() {
            let known = self.exec.drive(cache.known_size(path, version));
            sizes[i] = known;
            let entry = &mut self.entries[i];
            if crashed && !self.churn && *entry == Entry::Durable {
                self.coverage.durable_survivors += 1;
            }
            if reopened && *entry != Entry::Absent && (self.churn || *entry != Entry::Durable) {
                // Only unflushed blocks or eviction victims can disappear.
                *entry = if known.is_none() {
                    Entry::Absent
                } else {
                    Entry::Durable
                };
            }
            assert_eq!(
                known,
                (*entry != Entry::Absent).then_some(bytes.len() as u64),
                "{path} {version:?} {entry:?}"
            );
            if matches!(entry, Entry::Landed(at) if *at < appends) {
                *entry = Entry::Durable;
            }
            if *entry == Entry::Pending && !sim.has_pending_work() {
                *entry = Entry::Landed(appends);
            }
        }
        if reopened {
            assert_eq!(
                self.exec.drive(cache.known_size("empty", &"v".into())),
                None
            );
        }
        let evictions = cache.stats().evicted_blocks();
        if !self.churn {
            assert_eq!(evictions, 0);
        }
        Observation {
            sizes,
            gets: self.store.gets(),
            pending_io: sim.pending_io_count(),
            evictions,
            appends,
        }
    }

    /// Small probes bypass cold misses. Each hit must account for exactly one disk chunk.
    fn check_disk(&self, cache: &RemoteCache, reopened: bool) {
        let mut hits = 0;
        for (i, (path, version, bytes)) in self.keys.iter().enumerate() {
            let size = bytes.len() as u64;
            let file = cache.open(*path, version.clone(), size);
            let before = hits;
            for start in (0..size).step_by(BLOCK as usize) {
                let end = (start + 8192 - 1).min(size);
                let gets = self.store.gets();
                let read = self.exec.drive(file.read(start..end, None)).unwrap();
                assert_eq!(
                    read,
                    self.store.expected(path, version.as_tag(), start..end)
                );
                let hit = self.store.gets() == gets;
                if !self.churn || self.entries[i] == Entry::Absent {
                    assert_eq!(hit, self.entries[i] != Entry::Absent, "{path} {version:?}");
                }
                hits += usize::from(hit);
            }
            if reopened {
                assert_eq!(hits > before, self.entries[i] != Entry::Absent);
            }
        }
        assert_eq!(
            CacheVerifier::check_remote_at_rest(cache).unwrap().len(),
            hits
        );
    }

    fn run(
        seed: u64,
        churn: bool,
        contents: &Bytes,
        coverage: &'a mut Coverage,
    ) -> (Vec<Observation>, Vec<u8>) {
        let mut rng = SimRng::new(seed);
        let sim = Simulation::manual(seed);
        sim.set_completion_order(DstSeedRange::order(&mut rng));
        let keys = [
            ("a", "v1".into(), contents.slice(..4095)),
            ("a", ObjectVersion::Immutable, contents.slice(1..4097)),
            ("b", "v2".into(), contents.slice(2..4099)),
            (
                "b",
                ObjectVersion::Immutable,
                if churn {
                    contents.clone()
                } else {
                    contents.slice(3..4)
                },
            ),
        ];
        let store = ReferenceStore::new(keys.iter().map(|(path, version, bytes)| {
            (
                (*path).to_owned(),
                version.as_tag().map(str::to_owned),
                bytes.clone(),
            )
        }));
        let mut replay = Self {
            exec: LocalExecutor::new(sim.clone()),
            store,
            keys,
            entries: [Entry::Absent; 4],
            churn,
            coverage,
        };
        let mut cache = replay.build();
        let mut trace = Vec::new();
        for step in 1..=96 {
            let index = rng.next_usize(4);
            let op = rng.next_usize(16);
            let reopened = op >= 11;
            match op {
                0..=3 => replay.warm(&cache, index),
                4..=5 => replay.commit(&cache, index),
                6 => replay.uncached(&cache, index),
                7 => replay.boundaries(&cache, index),
                8 | 9 => replay.invalidate(&cache, index, op == 9),
                10 => {
                    sim.step();
                }
                _ => {
                    replay.coverage.evictions += cache.stats().evicted_blocks();
                    match op {
                        11 => {
                            replay.coverage.in_flight_crashes +=
                                usize::from(sim.pending_io_count() > 0);
                            sim.crash_process();
                        }
                        12 => {
                            sim.reboot_host();
                            replay.entries.fill(Entry::Absent);
                            replay.coverage.reboots += 1;
                        }
                        _ => replay.seal(&cache, op - 13),
                    }
                    drop(cache);
                    cache = replay.build();
                }
            }
            if sim.has_pending_work() && rng.next_usize(3) == 0 {
                sim.step();
            }
            let drain = step % 6 == 0;
            if drain {
                sim.run_until_idle();
            }
            trace.push(replay.observe(&cache, reopened, op == 11));
            if drain || reopened {
                replay.check_disk(&cache, reopened);
            }
        }
        replay.exec.drive(cache.shutdown()).unwrap();
        (trace, sim.read_file("invalidate.log").unwrap())
    }
}

#[test]
fn seeded_replay_disk_only_invalidation_across_restarts() {
    const SEEDS: [u64; 10] = [1, 2, 3, 7, 11, 42, 99, 535, 2025, 0x5eed_cafe];
    let contents = PatternBuilder::bytes(11, (BLOCK + 1) as usize);
    let mut coverage = Coverage::default();
    let seeds = DstSeedRange::resolve(&SEEDS);
    for &seed in &seeds {
        DstSeedRange::announce(seed);
        for churn in [false, true] {
            let first = Replay::run(seed, churn, &contents, &mut coverage);
            let second = Replay::run(seed, churn, &contents, &mut coverage);
            assert!(first == second, "seed {seed} churn {churn} diverged");
        }
    }
    if seeds == SEEDS {
        let counts = [
            coverage.warm_during_write,
            coverage.commit_during_write,
            coverage.uncached,
            coverage.empty,
            coverage.invalid,
            coverage.clamped,
            coverage.invalidate_during_write,
            coverage.invalidate_all_during_write,
            coverage.in_flight_crashes,
            coverage.durable_survivors,
            coverage.reboots,
            coverage.sealed_noop,
            coverage.sealed_path_with_other,
            coverage.sealed_all,
        ];
        assert!(
            counts.into_iter().all(|n| n > 0) && coverage.evictions > 0,
            "{coverage:?}"
        );
    }
}
