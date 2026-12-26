use super::*;

#[test]
fn a_read_policy_splits_a_run_into_gets() {
    crate::io::test_schedule::TestSchedule::check(|| {
        let reads = ScriptedReads::one_per_block();
        let (_dir, store, inner, _, data) = planned_by(&reads, Admit::Memory);
        let path = Path::from("a");
        assert_eq!(get_range(&store, &path, 0..3 * MIB), data);
        assert_eq!(
            inner.take_asked(),
            [
                Asked::Head,
                bounded(0..MIB),
                bounded(MIB..2 * MIB),
                bounded(2 * MIB..3 * MIB)
            ]
        );
        assert_eq!(get_range(&store, &path, 0..3 * MIB), data);
        assert_eq!(inner.take_asked(), [], "every block cached");
    });
}

#[test]
fn a_get_merged_over_a_hit_drops_its_bytes() {
    crate::io::test_schedule::TestSchedule::check(|| {
        let reads = ScriptedReads::new(|read| ReadPlan::new(vec![PlannedGet::once(read.blocks())]));
        let (_dir, store, inner, remote_reads, data) = planned_by(&reads, Admit::Memory);
        let path = Path::from("a");
        get_range(&store, &path, MIB..2 * MIB);
        inner.take_asked();
        remote_reads.lock().unwrap().clear();

        assert_eq!(
            get_range(&store, &path, 10..3 * MIB - 10),
            data.slice(10..3 * MIB as usize - 10)
        );
        assert_eq!(inner.take_asked(), [bounded(0..3 * MIB)]);
        assert_eq!(
            *remote_reads.lock().unwrap(),
            [(0, None, true), (2, None, true)],
            "the hit asked about nothing"
        );
        assert_eq!(get_range(&store, &path, 0..3 * MIB), data);
        assert_eq!(inner.take_asked(), Vec::<Asked>::new());
        store
            .cache_store()
            .owned()
            .unwrap()
            .check_at_rest()
            .unwrap();
    });
}

#[test]
fn a_widened_get_caches_past_the_read() {
    crate::io::test_schedule::TestSchedule::check(|| {
        let reads = ScriptedReads::new(|read| {
            ReadPlan::new(vec![PlannedGet::once(
                read.blocks().start..read.file_blocks(),
            )])
        });
        let (_dir, store, inner, remote_reads, data) = planned_by(&reads, Admit::Memory);
        let path = Path::from("a");
        assert_eq!(
            get_range(&store, &path, 0..MIB),
            data.slice(0..MIB as usize)
        );
        assert_eq!(inner.take_asked(), [Asked::Head, bounded(0..3 * MIB)]);
        assert_eq!(
            *remote_reads.lock().unwrap(),
            [(0, None, true), (1, None, false), (2, None, false)]
        );
        assert_eq!(
            get_range(&store, &path, MIB..3 * MIB),
            data.slice(MIB as usize..)
        );
        assert_eq!(inner.take_asked(), [], "the widened blocks were cached");
    });
}

#[test]
fn racing_gets_take_the_first_answer() {
    crate::io::test_schedule::TestSchedule::check(|| {
        let three = std::num::NonZeroU8::new(3).unwrap();
        let reads = ScriptedReads::new(move |read| {
            ReadPlan::new(
                read.remote_runs()
                    .map(|run| PlannedGet::new(run, three))
                    .collect(),
            )
        });
        let (_dir, store, _inner, _, data) = planned_by(&reads, Admit::Memory);
        assert_eq!(
            get_range(&store, &Path::from("a"), 0..MIB),
            data.slice(0..MIB as usize)
        );
        let get = |racer, phase| Heard::Get {
            bytes: 0..MIB,
            racer,
            phase,
        };
        let heard = reads.heard();
        for racer in 0..3 {
            assert!(heard.contains(&get(racer, "started")), "{heard:?}");
        }
        let ended: Vec<_> = heard
            .iter()
            .filter(|heard| {
                matches!(
                    heard,
                    Heard::Get {
                        phase: "finished" | "cancelled",
                        ..
                    }
                )
            })
            .collect();
        assert_eq!(ended.len(), 3, "each racer ended once: {heard:?}");
        assert_eq!(
            ended
                .iter()
                .filter(|heard| matches!(
                    heard,
                    Heard::Get {
                        phase: "finished",
                        ..
                    }
                ))
                .count(),
            1,
            "one answer taken: {heard:?}"
        );
    });
}

type TestSleep = Box<dyn Fn(Duration) -> BoxFuture<'static, ()> + Send + Sync>;

fn raced_late_by(
    inner: &Arc<CountingStore>,
    reads: &ScriptedReads,
    sleep: Option<TestSleep>,
) -> (CacheDirectory, T4Caching, Bytes) {
    let dir = CacheDirectory::new();
    let builder = dir.builder(inner).with_read_policy(reads.clone());
    let builder = match sleep {
        Some(sleep) => builder.with_sleep(sleep),
        None => builder,
    };
    let store = builder.build().unwrap();
    let data = file_bytes(3 * MIB, 7);
    put(inner.as_ref(), &Path::from("a"), &data);
    inner.take_asked();
    (dir, store, data)
}

fn late_racing() -> ScriptedReads {
    ScriptedReads::new(|read| {
        ReadPlan::new(
            read.remote_runs()
                .map(|run| PlannedGet::once(run).with_late_race(Duration::from_millis(1)))
                .collect(),
        )
    })
}

#[test]
fn a_straggling_get_is_raced_for_the_rest_of_its_body() {
    crate::io::test_schedule::TestSchedule::check(|| {
        let reads = late_racing();
        let inner = Arc::new(CountingStore::default());
        // The timer is done once the store's stalled body is waited on.
        let stalled = Arc::clone(&inner.stalled);
        let sleep = move |_| {
            let stalled = Arc::clone(&stalled);
            poll_fn(move |cx| {
                if stalled.load(Ordering::Relaxed) {
                    Poll::Ready(())
                } else {
                    cx.waker().wake_by_ref();
                    Poll::Pending
                }
            })
            .boxed()
        };
        let (_dir, store, data) = raced_late_by(&inner, &reads, Some(Box::new(sleep)));
        inner.stall_next_body((MIB / 4) as usize);
        assert_eq!(
            get_range(&store, &Path::from("a"), 0..MIB),
            data.slice(0..MIB as usize)
        );
        assert_eq!(
            inner.take_asked(),
            [Asked::Head, bounded(0..MIB), bounded(MIB / 4..MIB)]
        );
        let heard = reads.heard();
        let get = |bytes, racer, phase| Heard::Get {
            bytes,
            racer,
            phase,
        };
        assert!(heard.contains(&get(0..MIB, 0, "cancelled")), "{heard:?}");
        for phase in ["started", "answered", "finished", "landed"] {
            assert!(heard.contains(&get(MIB / 4..MIB, 1, phase)), "{heard:?}");
        }
    });
}

#[test]
fn a_late_race_waits_for_its_timer() {
    crate::io::test_schedule::TestSchedule::check(|| {
        let never = |_| pending().boxed();
        let timers: [Option<TestSleep>; 2] = [None, Some(Box::new(never))];
        for sleep in timers {
            let reads = late_racing();
            let inner = Arc::new(CountingStore::default());
            let (_dir, store, data) = raced_late_by(&inner, &reads, sleep);
            assert_eq!(
                get_range(&store, &Path::from("a"), 0..MIB),
                data.slice(0..MIB as usize)
            );
            assert_eq!(inner.take_asked(), [Asked::Head, bounded(0..MIB)]);
            assert!(
                reads
                    .heard()
                    .iter()
                    .all(|heard| !matches!(heard, Heard::Get { racer: 1, .. })),
                "no late racer"
            );
        }
    });
}

/// The late request may answer while the first waits for memory to land a piece.
#[test]
fn a_late_race_won_mid_landing_loses_no_bytes() {
    crate::io::test_schedule::TestSchedule::check(|| {
        let reads = late_racing();
        let inner = Arc::new(CountingStore::default());
        let at_once = |_| std::future::ready(()).boxed();
        let (_dir, store, data) = raced_late_by(&inner, &reads, Some(Box::new(at_once)));
        let filler = file_bytes(4 * MIB, 9);
        put(inner.as_ref(), &Path::from("b"), &filler);
        assert_eq!(get_range(&store, &Path::from("b"), 0..4 * MIB), filler);
        // Memory is full: landing a block first writes another to disk.
        assert_eq!(
            get_range(&store, &Path::from("a"), 0..MIB),
            data.slice(0..MIB as usize)
        );
    });
}

#[derive(Clone, Default)]
struct Stage(Arc<AtomicUsize>);

impl Stage {
    fn set(&self, step: usize) {
        self.0.store(step, Ordering::Release);
    }

    async fn wait(&self, step: usize) {
        poll_fn(|cx| {
            if self.0.load(Ordering::Acquire) >= step {
                Poll::Ready(())
            } else {
                cx.waker().wake_by_ref();
                Poll::Pending
            }
        })
        .await;
    }
}

#[test]
fn a_mismatched_late_race_body_fails_without_breaking_the_first() {
    crate::io::test_schedule::TestSchedule::check(|| {
        for late_len in [(MIB / 8) as usize, MIB as usize] {
            let reads = late_racing();
            let inner = Arc::new(CountingStore::default());
            let stage = Stage::default();
            let sleep_stage = stage.clone();
            let sleep = move |_| {
                let stage = sleep_stage.clone();
                async move { stage.wait(1).await }.boxed()
            };
            let (_dir, store, data) = raced_late_by(&inner, &reads, Some(Box::new(sleep)));

            let first_stage = stage.clone();
            inner.next_body(move |body| {
                let (q, h) = ((MIB / 4) as usize, (MIB / 2) as usize);
                let steps = [
                    (0, 1, body.slice(..q)),
                    (2, 3, body.slice(q..h)),
                    (4, 4, body.slice(h..)),
                ];
                stream::unfold(steps.into_iter(), move |mut iter| {
                    let stage = first_stage.clone();
                    async move {
                        let (wait, next, piece) = iter.next()?;
                        stage.wait(wait).await;
                        stage.set(next);
                        Some((Ok(piece), iter))
                    }
                })
                .boxed()
            });

            struct AdvanceOnDrop(Stage);
            impl Drop for AdvanceOnDrop {
                fn drop(&mut self) {
                    self.0.set(4);
                }
            }
            let late_stage = stage.clone();
            inner.next_body(move |body| {
                late_stage.set(2);
                let mut piece = body.to_vec();
                piece.resize(late_len, 0xAB);
                let finish = AdvanceOnDrop(late_stage.clone());
                stream::unfold(
                    (Some(Bytes::from(piece)), finish),
                    move |(mut piece, finish)| {
                        let stage = late_stage.clone();
                        async move {
                            stage.wait(3).await;
                            piece.take().map(|bytes| (Ok(bytes), (None, finish)))
                        }
                    },
                )
                .boxed()
            });

            assert_eq!(
                get_range(&store, &Path::from("a"), 0..MIB),
                data.slice(0..MIB as usize)
            );
            assert_eq!(
                inner.take_asked(),
                [Asked::Head, bounded(0..MIB), bounded(MIB / 4..MIB)]
            );
            let heard = reads.heard();
            let get = |bytes, racer, phase| Heard::Get {
                bytes,
                racer,
                phase,
            };
            for phase in ["started", "answered", "failed"] {
                assert!(heard.contains(&get(MIB / 4..MIB, 1, phase)), "{heard:?}");
            }
            for phase in ["finished", "landed"] {
                assert!(!heard.contains(&get(MIB / 4..MIB, 1, phase)), "{heard:?}");
                assert!(heard.contains(&get(0..MIB, 0, phase)), "{heard:?}");
            }
        }
    });
}

#[test]
fn a_get_is_heard_landed_after_it_finished() {
    crate::io::test_schedule::TestSchedule::check(|| {
        let reads = ScriptedReads::new(|read| FetchRuns::default().plan(read));
        let (_dir, store, _inner, _, data) = planned_by(&reads, Admit::Disk);
        assert_eq!(
            get_range(&store, &Path::from("a"), 0..MIB),
            data.slice(0..MIB as usize)
        );
        let phases: Vec<_> = reads
            .heard()
            .into_iter()
            .filter_map(|heard| match heard {
                Heard::Get { phase, .. } => Some(phase),
                Heard::DiskRead { .. } => None,
            })
            .collect();
        assert_eq!(phases, ["started", "answered", "finished", "landed"]);
    });
}

#[test]
fn a_plan_the_cache_cant_carry_out_fetches_the_runs() {
    crate::io::test_schedule::TestSchedule::check(|| {
        let reads = ScriptedReads::new(|_| ReadPlan::default());
        let (_dir, store, inner, _, data) = planned_by(&reads, Admit::Memory);
        assert_eq!(
            get_range(&store, &Path::from("a"), 0..2 * MIB),
            data.slice(0..2 * MIB as usize)
        );
        assert_eq!(inner.take_asked(), [Asked::Head, bounded(0..2 * MIB)]);
    });
}

#[test]
fn the_callers_intent_reaches_both_policies() {
    crate::io::test_schedule::TestSchedule::check(|| {
        let reads = ScriptedReads::new(|read| FetchRuns::default().plan(read));
        let (_dir, store, _inner, remote_reads, data) = planned_by(&reads, Admit::Memory);
        let mut options = GetOptions {
            range: Some(GetRange::Bounded(0..MIB)),
            ..GetOptions::default()
        };
        options.extensions.insert(ReadIntent::Latency);
        let bytes = block_on(async {
            store
                .get_opts(&Path::from("a"), options)
                .await?
                .bytes()
                .await
        });
        assert_eq!(bytes.unwrap(), data.slice(0..MIB as usize));
        assert_eq!(*reads.intents.lock().unwrap(), [Some(ReadIntent::Latency)]);
        assert_eq!(
            *remote_reads.lock().unwrap(),
            [(0, Some(ReadIntent::Latency), true)]
        );
    });
}

#[test]
fn the_read_policy_hears_reads_from_disk() {
    crate::io::test_schedule::TestSchedule::check(|| {
        let reads = ScriptedReads::new(|read| FetchRuns::default().plan(read));
        let (_dir, store, _inner, _, data) = planned_by(&reads, Admit::Disk);
        let path = Path::from("a");
        get_range(&store, &path, 0..MIB);
        reads.heard.lock().unwrap().clear();

        assert_eq!(
            get_range(&store, &path, 0..MIB),
            data.slice(0..MIB as usize)
        );
        let read = |phase| Heard::DiskRead {
            drive: 0,
            bytes: MIB as u32,
            phase,
        };
        assert_eq!(reads.heard(), [read("started"), read("finished")]);
    });
}

#[test]
fn a_reads_gets_go_out_before_its_disk_reads_are_waited_on() {
    crate::io::test_schedule::TestSchedule::check(|| {
        let reads = ScriptedReads::new(|read| FetchRuns::default().plan(read));
        let (_dir, store, _inner, _, data) = planned_by(&reads, Admit::Disk);
        let path = Path::from("a");
        get_range(&store, &path, 0..MIB);
        reads.heard.lock().unwrap().clear();

        assert_eq!(
            get_range(&store, &path, 0..2 * MIB),
            data.slice(0..2 * MIB as usize)
        );
        let heard = reads.heard();
        let at = |wanted: &Heard| heard.iter().position(|heard| heard == wanted).unwrap();
        let get_started = at(&Heard::Get {
            bytes: MIB..2 * MIB,
            racer: 0,
            phase: "started",
        });
        let disk_read_finished = at(&Heard::DiskRead {
            drive: 0,
            bytes: MIB as u32,
            phase: "finished",
        });
        assert!(get_started < disk_read_finished, "{heard:?}");
    });
}

/// `most` a second over GETs of a second caps the bytes in flight at `most`.
fn capped(
    inner: &Arc<CountingStore>,
    most: u64,
    merged_up_to: u64,
) -> (CacheDirectory, T4Caching, Bytes) {
    let dir = CacheDirectory::new();
    let store = dir
        .builder(inner)
        .with_memory_capacity(8 * MIB)
        .with_network_rate(most, Duration::from_secs(1))
        .with_waiting_gets_merged(merged_up_to)
        .build()
        .unwrap();
    let path = Path::from("a");
    let data = file_bytes(6 * MIB, 5);
    put(inner.as_ref(), &path, &data);
    block_on(store.head(&path)).unwrap();
    inner.take_asked();
    (dir, store, data)
}

fn read_at_once(store: &T4Caching, data: &Bytes, ranges: &[Range<u64>]) {
    let path = Path::from("a");
    let reads = block_on(join_all(
        ranges
            .iter()
            .map(|range| store.get_range(&path, range.clone())),
    ));
    for (read, range) in reads.into_iter().zip(ranges) {
        assert_eq!(
            read.unwrap(),
            data.slice(range.start as usize..range.end as usize)
        );
    }
}

fn block_start(block: u64) -> Range<u64> {
    block * MIB..block * MIB + 10
}

#[test]
fn gets_past_the_cap_wait_for_a_place() {
    crate::io::test_schedule::TestSchedule::check(|| {
        for (most, out) in [(MIB, 1), (8 * MIB, 3)] {
            let inner = Arc::new(CountingStore::default());
            let (_dir, store, data) = capped(&inner, most, 0);
            inner.answer_gets_late(true);
            read_at_once(
                &store,
                &data,
                &[block_start(0), block_start(2), block_start(4)],
            );
            assert_eq!(
                inner.take_asked(),
                [
                    bounded(0..MIB),
                    bounded(2 * MIB..3 * MIB),
                    bounded(4 * MIB..5 * MIB)
                ]
            );
            assert_eq!(inner.most_gets_out(), out, "at most {most}");
        }
    });
}

#[test]
fn waiting_gets_of_adjacent_blocks_go_as_one() {
    crate::io::test_schedule::TestSchedule::check(|| {
        let inner = Arc::new(CountingStore::default());
        let (_dir, store, data) = capped(&inner, 3 * MIB, 4 * MIB);
        inner.answer_gets_late(true);
        let ranges = [
            3 * MIB..6 * MIB,
            block_start(1),
            block_start(0),
            block_start(2),
        ];
        read_at_once(&store, &data, &ranges);
        assert_eq!(
            inner.take_asked(),
            [bounded(3 * MIB..6 * MIB), bounded(0..3 * MIB)]
        );
        read_at_once(
            &store,
            &data,
            &[block_start(0), block_start(1), block_start(2)],
        );
        assert_eq!(inner.take_asked(), [], "each block cached");
    });
}

/// A straggler's race mustn't wait behind the straggler.
#[test]
fn a_late_race_goes_beside_the_cap() {
    crate::io::test_schedule::TestSchedule::check(|| {
        let reads = late_racing();
        let inner = Arc::new(CountingStore::default());
        let stalled = Arc::clone(&inner.stalled);
        let sleep = move |_| {
            let stalled = Arc::clone(&stalled);
            poll_fn(move |cx| {
                if stalled.load(Ordering::Relaxed) {
                    Poll::Ready(())
                } else {
                    cx.waker().wake_by_ref();
                    Poll::Pending
                }
            })
            .boxed()
        };
        let dir = CacheDirectory::new();
        let store = dir
            .builder(&inner)
            .with_read_policy(reads)
            .with_sleep(sleep)
            .with_network_rate(MIB, Duration::from_secs(1))
            .build()
            .unwrap();
        let data = file_bytes(3 * MIB, 7);
        put(inner.as_ref(), &Path::from("a"), &data);
        inner.take_asked();
        inner.stall_next_body((MIB / 4) as usize);
        assert_eq!(
            get_range(&store, &Path::from("a"), 0..MIB),
            data.slice(0..MIB as usize)
        );
        assert_eq!(
            inner.take_asked(),
            [Asked::Head, bounded(0..MIB), bounded(MIB / 4..MIB)]
        );
    });
}

#[test]
fn stalled_owner_reader_recovers_after_in_flight_wait_timeout() {
    crate::io::test_schedule::TestSchedule::check(|| {
        for resume_stalled in [true, false] {
            let dir = CacheDirectory::new();
            let inner = Arc::new(CountingStore::default());
            let path = Path::from("stalled");
            let data = file_bytes(MIB, 31);
            put(inner.as_ref(), &path, &data);
            inner.take_asked();

            let first_gate = Arc::new(ManualGate::default());
            let sleep_gate = Arc::new(ManualGate::default());
            let gate_for_body = Arc::clone(&first_gate);
            inner.next_body(move |bytes| {
                Box::pin(stream::unfold(Some(bytes), move |pending| {
                    let gate = Arc::clone(&gate_for_body);
                    async move {
                        let bytes = pending?;
                        gate.wait().await;
                        Some((Ok(bytes), None))
                    }
                }))
            });

            let store = dir
                .builder(&inner)
                .with_read_policy(FetchRuns::default())
                .with_sleep({
                    let gate = Arc::clone(&sleep_gate);
                    move |_| {
                        let gate = Arc::clone(&gate);
                        Box::pin(async move {
                            gate.wait().await;
                        })
                    }
                })
                .with_in_flight_wait_timeout(Duration::from_millis(25))
                .build()
                .unwrap();

            let file = block_on(store.open(&path)).unwrap();
            inner.take_asked();

            let mut reader1 = Box::pin(file.read(0..MIB, None));
            let waker = futures_util::task::noop_waker_ref();
            let mut cx = std::task::Context::from_waker(waker);
            assert!(reader1.as_mut().poll(&mut cx).is_pending());
            assert_eq!(inner.gets_out_now(), 1);

            let waker2 = CountingWaker::waker();
            let waker3 = CountingWaker::waker();
            let mut reader2 = Box::pin(file.read(0..MIB, None));
            let mut reader3 = Box::pin(file.read(0..MIB, None));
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

            let cache_store = store.cache_store();
            let owned = cache_store.owned().unwrap();
            assert_eq!(owned.waiting_reads(), 2);

            sleep_gate.open();
            let (r2, r3) = block_on(join(reader2, reader3));
            assert_eq!(r2.unwrap(), data);
            assert_eq!(r3.unwrap(), data);
            assert_eq!(inner.take_asked(), [bounded(0..MIB), bounded(0..MIB)]);

            if resume_stalled {
                first_gate.open();
                assert_eq!(block_on(reader1).unwrap(), data);
            } else {
                drop(reader1);
            }

            owned.check_at_rest().unwrap();
        }
    });
}
