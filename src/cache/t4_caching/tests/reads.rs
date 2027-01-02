use super::*;
use crate::cache::storage::AtRestError;
use crate::io::test_schedule::TestSchedule;

impl CountingStore {
    fn record_get_conditions(&self) -> Arc<Mutex<Vec<Option<String>>>> {
        let conditions = Arc::new(Mutex::new(Vec::new()));
        let observed = Arc::clone(&conditions);
        self.on_get(move |mem, path, options| {
            if !options.head {
                observed.lock().unwrap().push(options.if_match.clone());
            }
            mem.get_opts(path, options)
        });
        conditions
    }

    fn serve_without_strong_etag(&self, tag: Option<&'static str>) {
        self.on_get(move |mem, path, options| {
            Box::pin(async move {
                assert_eq!(options.if_match, None);
                let mut answer = mem.get_opts(path, options).await?;
                answer.meta.e_tag = tag.map(str::to_owned);
                Ok(answer)
            })
        });
    }
}

#[test]
fn untagged_get_range_queues_and_reports_cold_and_warm_reads() {
    TestSchedule::check(|| {
        for tag in [None, Some(r#"W/"weak""#)] {
            let dir = CacheDirectory::new();
            let inner = Arc::new(CountingStore::default());
            let reads = ScriptedReads::one_per_block();
            let store = dir
                .builder(&inner)
                .with_read_policy(reads.clone())
                .with_network_bytes_in_flight(64)
                .with_waiting_gets_merged(64)
                .build()
                .unwrap();
            let path = Path::from("direct");
            let data = file_bytes(8192, 7);
            put(inner.as_ref(), &path, &data);
            inner.serve_without_strong_etag(tag);

            // The cold GET holds the full budget. The two warm GETs lack a shared version key.
            let gate = Arc::new(ManualGate::default());
            let wait = Arc::clone(&gate);
            inner.next_body(move |body| {
                stream::once(async move {
                    wait.wait().await;
                    Ok(body)
                })
                .boxed()
            });
            let ranges = [4083..4147, 13..45, 45..77];
            let mut pending = Box::pin(join_all(
                ranges.clone().map(|range| store.get_range(&path, range)),
            ));
            assert!(pending.as_mut().now_or_never().is_none());
            assert_eq!(inner.take_asked(), [Asked::Head, bounded(4083..4147)]);
            let stats = store.stats();
            assert_eq!(store.network().bytes_in_flight(), 64);
            assert_eq!(store.network().gets_waiting(), 2);
            assert_eq!(stats.remote_gets(), 1);

            gate.open();
            let results = block_on(pending)
                .into_iter()
                .collect::<Result<Vec<_>, _>>()
                .unwrap();
            assert_range_bytes(&data, &ranges, &results, usize::MAX);
            assert_eq!(inner.take_asked(), [bounded(13..45), bounded(45..77)]);
            let stats = store.stats();
            assert_eq!(stats.remote_gets(), 3);
            assert_eq!(stats.remote_bytes_read(), 128);
            assert_eq!(store.network().bytes_in_flight(), 0);
            assert_eq!(store.network().gets_waiting(), 0);
            let expected = ranges.into_iter().flat_map(|bytes| {
                Heard::get_phases(bytes, ["started", "answered", "finished", "landed"])
            });
            assert_eq!(reads.heard(), expected.collect::<Vec<_>>());
        }
    });
}

impl Heard {
    fn get_phases<const N: usize>(bytes: Range<u64>, phases: [&'static str; N]) -> [Self; N] {
        phases.map(|phase| Self::Get {
            bytes: bytes.clone(),
            racer: 0,
            phase,
        })
    }
}

#[test]
fn untagged_get_ranges_queues_each_span_and_cancels_the_whole_read() {
    TestSchedule::check(|| {
        for tag in [None, Some(r#"W/"weak""#)] {
            let dir = CacheDirectory::new();
            let inner = Arc::new(CountingStore::default());
            let reads = ScriptedReads::one_per_block();
            let store = dir
                .builder(&inner)
                .with_read_policy(reads.clone())
                .with_network_bytes_in_flight(64)
                .build()
                .unwrap();
            let path = Path::from("spans");
            let data = file_bytes(2 * MIB + 64, 7);
            put(inner.as_ref(), &path, &data);
            inner.serve_without_strong_etag(tag);

            // The two nearby ranges share the budget. The distant span must wait.
            let first = 4083..4147;
            let last = 2 * MIB + 5..2 * MIB + 21;
            let ranges = [last.clone(), 4131..4147, 4083..4098];
            inner.stall_next_body(4);
            let mut pending = Box::pin(store.get_ranges(&path, &ranges));
            assert!(pending.as_mut().now_or_never().is_none());
            assert!(inner.stalled.load(Ordering::Relaxed));
            assert_eq!(inner.take_asked(), [Asked::Head, bounded(first.clone())]);
            assert_eq!(store.network().bytes_in_flight(), 64);
            assert_eq!(store.network().gets_waiting(), 1);
            drop(pending);
            assert_eq!(store.network().bytes_in_flight(), 0);
            assert_eq!(store.network().gets_waiting(), 0);
            assert_eq!(inner.gets_out_now(), 0);
            let mut events =
                Heard::get_phases(first.clone(), ["started", "answered", "cancelled"]).to_vec();
            assert_eq!(reads.heard(), events);

            let single = 13..45;
            for asked in [&ranges[..], std::slice::from_ref(&single)] {
                let result = block_on(store.get_ranges(&path, asked)).unwrap();
                assert_range_bytes(&data, asked, &result, usize::MAX);
            }
            let spans = [first, last, single];
            assert_eq!(inner.take_asked(), spans.clone().map(bounded));
            for span in spans {
                events.extend(Heard::get_phases(
                    span,
                    ["started", "answered", "finished", "landed"],
                ));
            }
            assert_eq!(reads.heard(), events);
            assert_eq!(store.stats().remote_gets(), 4);
            assert_eq!(store.stats().remote_bytes_read(), 4 + 64 + 16 + 32);
        }
    });
}

#[test]
fn uncacheable_strong_etag_queues_get_range_and_retries_only_after_precondition() {
    TestSchedule::check(|| {
        let dir = CacheDirectory::new();
        let inner = Arc::new(CountingStore::default());
        let reads = ScriptedReads::one_per_block();
        let store = dir
            .builder(&inner)
            .with_read_policy(reads.clone())
            .with_network_bytes_in_flight(16)
            .build()
            .unwrap();
        let path = Path::from("x".repeat(PathTable::MAX_PATH_LEN + 1));
        let data = file_bytes(64, 1);
        put(inner.as_ref(), &path, &data);
        let tag = block_on(inner.store.head(&path)).unwrap().e_tag.unwrap();
        let conditions = inner.record_get_conditions();

        let cold = get_range(&store, &path, 3..19);
        assert_eq!(cold, data.slice(3..19));
        assert!(agrees_with_its_offset(&cold, 3));
        assert_eq!(store.stats().remote_gets(), 1);
        let file = store.verified_file(&path).unwrap();
        assert_eq!(file.strong_etag(), Some(tag.as_str()));
        assert!(file.cache_identity().is_none());
        let warm = get_range(&store, &path, 19..35);
        assert_eq!(warm, data.slice(19..35));
        assert!(agrees_with_its_offset(&warm, 19));
        assert_eq!(store.stats().remote_gets(), 2);
        assert_eq!(
            inner.take_asked(),
            [Asked::Head, bounded(3..19), bounded(19..35)]
        );

        // Cancel the partial body after an external write. The queued GET still pins the old tag.
        inner.stall_next_body(4);
        let mut partial = Box::pin(store.get_range(&path, 0..16));
        assert!(partial.as_mut().now_or_never().is_none());
        let mut queued = Box::pin(store.get_range(&path, 6..22));
        assert!(queued.as_mut().now_or_never().is_none());
        assert_eq!(inner.take_asked(), [bounded(0..16)]);
        assert_eq!(store.network().bytes_in_flight(), 16);
        assert_eq!(store.network().gets_waiting(), 1);

        let new = file_bytes(64, 2);
        put(inner.as_ref(), &path, &new);
        drop(partial);
        assert_eq!(block_on(queued).unwrap(), new.slice(6..22));
        assert_eq!(inner.take_asked(), [bounded(6..22), bounded(6..22)]);
        assert_eq!(
            *conditions.lock().unwrap(),
            [
                Some(tag.clone()),
                Some(tag.clone()),
                Some(tag.clone()),
                Some(tag),
                None
            ]
        );
        let stats = store.stats();
        assert_eq!(store.network().bytes_in_flight(), 0);
        assert_eq!(store.network().gets_waiting(), 0);
        assert_eq!(stats.remote_gets(), 4);
        assert_eq!(stats.remote_bytes_read(), 32 + 4);
        let mut events = Vec::new();
        for range in [3..19, 19..35] {
            events.extend(Heard::get_phases(
                range,
                ["started", "answered", "finished", "landed"],
            ));
        }
        events.extend(Heard::get_phases(
            0..16,
            ["started", "answered", "cancelled"],
        ));
        events.extend(Heard::get_phases(6..22, ["started", "failed"]));
        assert_eq!(reads.heard(), events);
    });
}

#[test]
fn queued_untagged_get_range_retries_the_original_range_after_growth() {
    TestSchedule::check(|| {
        for tag in [None, Some(r#"W/"weak""#)] {
            let dir = CacheDirectory::new();
            let inner = Arc::new(CountingStore::default());
            let store = dir
                .builder(&inner)
                .with_network_bytes_in_flight(16)
                .build()
                .unwrap();
            let path = Path::from("grow");
            inner.serve_without_strong_etag(tag);
            put(inner.as_ref(), &path, &file_bytes(16, 1));

            // The first GET holds the budget while the second refreshes the old size.
            inner.stall_next_body(0);
            let mut first = Box::pin(store.get_range(&path, 0..16));
            assert!(first.as_mut().now_or_never().is_none());
            let handle = block_on(store.open(&path)).unwrap();
            let mut queued = Box::pin(store.get_range(&path, 8..32));
            assert!(queued.as_mut().now_or_never().is_none());
            assert_eq!(
                inner.take_asked(),
                [Asked::Head, bounded(0..16), Asked::Head]
            );
            assert_eq!(store.network().gets_waiting(), 1);

            let grown = file_bytes(64, 2);
            put(inner.as_ref(), &path, &grown);
            // The reader must reject the stale extent before it reads this body.
            let polled = Arc::new(AtomicBool::new(false));
            let observed = Arc::clone(&polled);
            inner.next_body(move |body| {
                stream::once(async move {
                    observed.store(true, Ordering::Relaxed);
                    Ok(body)
                })
                .boxed()
            });
            drop(first);
            assert_eq!(block_on(queued).unwrap(), grown.slice(8..32));
            assert!(!polled.load(Ordering::Relaxed));
            assert_eq!(inner.take_asked(), [bounded(8..16), bounded(8..32)]);

            // An open handle keeps its original size limit.
            assert_eq!(
                block_on(handle.read(8..32, None)).unwrap(),
                grown.slice(8..16)
            );
            assert_eq!(inner.take_asked(), [bounded(8..16)]);
        }
    });
}

#[test]
fn cold_untagged_range_reads_use_the_new_eof_after_growth() {
    arbtest::arbtest(|u| {
        let old_size = u.int_in_range(1..=63u64)?;
        let start = u.int_in_range(0..=old_size - 1)?;
        let end = u.int_in_range(old_size + 1..=128)?;
        let end = *u.choose(&[old_size + 1, end, u64::MAX])?;
        let tag = *u.choose(&[None, Some(r#"W/"weak""#)])?;
        TestSchedule::check(move || {
            let (_dir, store, inner) = t4_caching();
            let path = Path::from("grow");
            // Only the size distinguishes the two versions.
            inner.on_get(move |mem, path, options| {
                Box::pin(async move {
                    assert_eq!(options.if_match, None);
                    let mut answer = mem.get_opts(path, options).await?;
                    answer.meta.e_tag = tag.map(str::to_owned);
                    answer.meta.last_modified = std::time::UNIX_EPOCH.into();
                    Ok(answer)
                })
            });
            put(inner.as_ref(), &path, &file_bytes(old_size, 1));
            inner.answer_gets_late(true);
            let mut read = Box::pin(store.get_range(&path, start..end));
            assert!(read.as_mut().now_or_never().is_none());
            assert!(read.as_mut().now_or_never().is_none());
            assert_eq!(inner.take_asked(), [Asked::Head, bounded(start..old_size)]);

            let grown = file_bytes(64, 2);
            put(inner.as_ref(), &path, &grown);
            let expected = block_on(inner.store.get_range(&path, start..end)).unwrap();
            assert_eq!(block_on(read).unwrap(), expected);
            assert_eq!(inner.take_asked(), [bounded(start..end)]);

            let path = Path::from("grow-spans");
            put(inner.as_ref(), &path, &file_bytes(old_size, 1));
            let ranges = [start..end, 0..1];
            let mut read = Box::pin(store.get_ranges(&path, &ranges));
            assert!(read.as_mut().now_or_never().is_none());
            assert!(read.as_mut().now_or_never().is_none());
            assert_eq!(inner.take_asked(), [Asked::Head, bounded(0..old_size)]);
            put(inner.as_ref(), &path, &grown);
            let bytes = block_on(read).unwrap();
            assert_range_bytes(&grown, &ranges, &bytes, usize::MAX);
            assert_eq!(inner.take_asked(), [Asked::Head, bounded(0..end.min(64))]);
        });
        Ok(())
    })
    .size_min(5)
    .budget_ms(100)
    .run();
}

#[derive(Clone, Copy)]
enum Replacement {
    WriteThrough,
    External,
}

impl Replacement {
    fn race(self, expect_superseded: bool) {
        let dir = CacheDirectory::new();
        let inner = Arc::new(CountingStore::default());
        let store = dir
            .builder(&inner)
            .with_write_through(64 << 20)
            .build()
            .unwrap();
        let path = Path::from("superseded");
        let old = file_bytes(16, 1);
        let new = file_bytes(16, 2);
        put(inner.as_ref(), &path, &old);
        let original = block_on(store.head(&path)).unwrap().e_tag.unwrap();
        let snapshot = store.verified_file(&path).unwrap();
        let owners = Arc::strong_count(&snapshot);
        let conditions = inner.record_get_conditions();

        let (start, ready) = mpsc::channel();
        let (bytes, current) = thread::scope(|scope| {
            let reader = scope.spawn(|| {
                start.send(()).unwrap();
                block_on(store.get_range(&path, 2..6)).unwrap()
            });
            ready.recv().unwrap();
            if expect_superseded {
                // The reader must already hold the old snapshot before the writer runs.
                assert!(Arc::strong_count(&snapshot) > owners);
            }
            match self {
                Self::WriteThrough => put(&store, &path, &new),
                Self::External => {
                    put(inner.as_ref(), &path, &new);
                    // A plain HEAD can reuse the old metadata.
                    block_on(store.invalidate(&path));
                }
            }
            let current = block_on(store.head(&path)).unwrap().e_tag.unwrap();
            (reader.join().unwrap(), current)
        });
        assert_ne!(current, original);
        assert!(bytes == old.slice(2..6) || bytes == new.slice(2..6));
        if expect_superseded {
            assert_eq!(bytes, new.slice(2..6));
            match self {
                Self::WriteThrough => {
                    assert!(conditions.lock().unwrap().is_empty());
                    assert_eq!(store.stats().remote_gets(), 0);
                }
                Self::External => {
                    assert_eq!(*conditions.lock().unwrap(), [Some(current)]);
                    assert_eq!(store.stats().remote_gets(), 1);
                }
            }
            inner.take_asked();
            assert_eq!(get_range(&store, &path, 2..6), bytes);
            assert!(inner.take_asked().is_empty());
        }
    }

    fn check(self) {
        // The first DFS schedule lets the writer finish before the reader checks the lease.
        shuttle::check_dfs(move || self.race(true), Some(1));
        TestSchedule::check(move || self.race(false));
    }
}

#[test]
fn superseded_get_range_hits_the_write_through_block() {
    Replacement::WriteThrough.check();
}

#[test]
fn superseded_get_range_fetches_and_caches_the_external_replacement() {
    Replacement::External.check();
}

#[test]
fn untagged_get_range_cancellation_releases_the_waiter_and_the_partial_body() {
    TestSchedule::check(|| {
        let dir = CacheDirectory::new();
        let inner = Arc::new(CountingStore::default());
        let reads = ScriptedReads::one_per_block();
        let store = dir
            .builder(&inner)
            .with_read_policy(reads.clone())
            .with_network_bytes_in_flight(16)
            .build()
            .unwrap();
        let path = Path::from("cancel");
        inner.serve_without_strong_etag(None);
        put(inner.as_ref(), &path, &file_bytes(32, 1));
        inner.stall_next_body(4);
        let mut body = Box::pin(store.get_range(&path, 0..16));
        assert!(body.as_mut().now_or_never().is_none());
        assert!(inner.stalled.load(Ordering::Relaxed));
        let mut queued = Box::pin(store.get_range(&path, 16..32));
        assert!(queued.as_mut().now_or_never().is_none());
        assert_eq!(store.network().gets_waiting(), 1);
        drop(queued);
        assert_eq!(store.network().gets_waiting(), 0);
        assert_eq!(store.network().bytes_in_flight(), 16);
        drop(body);
        assert_eq!(store.network().bytes_in_flight(), 0);
        assert_eq!(store.network().gets_waiting(), 0);
        assert_eq!(inner.gets_out_now(), 0);
        assert_eq!(inner.take_asked(), [Asked::Head, bounded(0..16)]);
        // Only the admitted GET starts I/O.
        assert_eq!(
            reads.heard(),
            Heard::get_phases(0..16, ["started", "answered", "cancelled"])
        );
    });
}

#[cfg(feature = "shuttle")]
#[test]
fn warm_untagged_get_range_confirms_retirement_before_the_get_response() {
    TestSchedule::check(|| {
        let dir = CacheDirectory::new();
        let inner = Arc::new(CountingStore::default());
        let transport = TestTransport::default();
        let build = || {
            dir.builder(&inner)
                .with_test_transport(transport.clone())
                .with_multiprocess_sharing()
                .build()
                .unwrap()
        };
        let _owner = build();
        let client = build();
        let path = Path::from("retire");
        let data = file_bytes(16, 1);
        put(inner.as_ref(), &path, &data);
        inner.serve_without_strong_etag(None);
        let answer = block_on(inner.get(&path)).unwrap();
        client.remember_without_sync(&path, &answer);
        let cache = client.cache_store();
        assert_eq!(cache.unconfirmed_retirements(), 1);
        assert!(
            client
                .verified_file(&path)
                .unwrap()
                .needs_retirement_sync(&cache)
        );
        inner.take_asked();

        let observed = Arc::clone(&cache);
        // Check before the GET response can cause a second retirement.
        inner.next_body(move |body| {
            assert_eq!(observed.unconfirmed_retirements(), 0);
            stream::once(async move { Ok(body) }).boxed()
        });
        assert_eq!(get_range(&client, &path, 0..4), data.slice(..4));
        assert_eq!(inner.take_asked(), [bounded(0..4)]);
        assert_eq!(cache.unconfirmed_retirements(), 0);
    });
}

#[test]
fn untagged_get_range_retries_a_short_extent_but_preserves_origin_errors() {
    TestSchedule::check(|| {
        let (_dir, store, inner) = t4_caching();
        let path = Path::from("shrink");
        inner.serve_without_strong_etag(None);
        put(inner.as_ref(), &path, &file_bytes(64, 1));
        block_on(store.head(&path)).unwrap();
        inner.take_asked();

        let short = file_bytes(16, 2);
        put(inner.as_ref(), &path, &short);
        assert_eq!(get_range(&store, &path, 8..32), short.slice(8..));
        assert_eq!(inner.take_asked(), [bounded(8..32), bounded(8..32)]);
        assert_eq!(store.stats().remote_gets(), 1);

        inner.script_get_errors([Some(object_store::Error::Generic {
            store: "origin",
            source: "transient".into(),
        })]);
        assert!(matches!(
            block_on(store.get_range(&path, 0..8)),
            Err(object_store::Error::Generic { store: "origin", source }) if source.to_string() == "transient"
        ));
        assert_eq!(inner.take_asked(), [bounded(0..8)]);
        assert_eq!(store.stats().remote_gets(), 2);

        block_on(inner.delete(&path)).unwrap();
        assert!(matches!(
            block_on(store.get_range(&path, 0..8)),
            Err(object_store::Error::NotFound { .. })
        ));
        assert_eq!(inner.take_asked(), [bounded(0..8)]);
        assert_eq!(store.known_files_len(), 0);
    });
}

#[test]
fn untagged_get_range_forwards_invalid_ranges_once() {
    TestSchedule::check(|| {
        let (_dir, store, inner) = t4_caching();
        let path = Path::from("invalid");
        inner.serve_without_strong_etag(None);
        put(inner.as_ref(), &path, &file_bytes(16, 1));
        for range in [0..0, Range { start: 8, end: 4 }, 16..17, 17..u64::MAX] {
            let origin = block_on(inner.store.get_range(&path, range.clone())).unwrap_err();
            let error = block_on(store.get_range(&path, range.clone())).unwrap_err();
            assert_eq!(error.to_string(), origin.to_string());
            let mut asked = inner.take_asked();
            asked.retain(|request| *request != Asked::Head);
            assert_eq!(asked, [bounded(range)]);
        }
        assert_eq!(store.stats().remote_gets(), 0);
    });
}

#[test]
fn cold_bypass_preserves_page_offsets_for_object_store_reads() {
    TestSchedule::check(|| {
        let dir = CacheDirectory::new();
        let inner = Arc::new(CountingStore::default());
        let transport = TestTransport::default();
        let build = || {
            dir.builder(&inner)
                .with_multiprocess_sharing()
                .with_test_transport(transport.clone())
        };
        let owner = build().with_bypass_below(1024).build().unwrap();
        // Only the owner knows the threshold.
        let client = build().build().unwrap();
        assert!(client.cache_store().owner_connection().is_some());
        let path = Path::from("small");
        let data = file_bytes(512, 7);
        put(inner.as_ref(), &path, &data);
        inner.on_get(|mem, path, options| {
            if !options.head {
                assert!(options.if_match.is_some());
            }
            mem.get_opts(path, options)
        });
        for store in [&owner, &client] {
            let full = block_on(store.get(&path)).unwrap();
            let bytes = block_on(full.bytes()).unwrap();
            assert_eq!(bytes, data);
            assert_eq!(inner.take_asked(), [Asked::Head, bounded(0..512)]);
            assert!(agrees_with_its_offset(&bytes, 0));
            let part = get_range(store, &path, 13..127);
            assert_eq!(part, data.slice(13..127));
            assert!(agrees_with_its_offset(&part, 13));
            assert_eq!(inner.take_asked(), [bounded(13..127)]);
            assert_eq!(block_on(store.known_size(&path)), None);
        }
    });
}

#[test]
fn bypass_extension_applies_to_each_stream_window() {
    TestSchedule::once(|| {
        let (_dir, store, inner) = t4_caching();
        let path = Path::from("windows.parquet");
        let window = 32 * MIB;
        let data = file_bytes(window + MIB, 7);
        put(inner.as_ref(), &path, &data);
        let file = block_on(store.open(&path)).unwrap();
        let tag = file.meta().e_tag.clone().unwrap();
        inner.take_asked();
        inner.on_get(move |mem, path, options| {
            assert_eq!(options.if_match.as_ref(), Some(&tag));
            assert_eq!(
                options.extensions.get::<ReadIntent>(),
                Some(&ReadIntent::Bypass)
            );
            mem.get_opts(path, options)
        });
        for end in [500, window + 500] {
            let mut options = GetOptions::new().with_range(Some(13..end));
            options.extensions.insert(ReadIntent::Bypass);
            let result = block_on(store.get_opts(&path, options)).unwrap();
            assert_eq!(result.range, 13..end);
            let mut body = result.into_stream();
            for start in (13..end).step_by(window as usize) {
                let stop = end.min(start + window);
                let bytes = block_on(body.try_next()).unwrap().unwrap();
                assert_eq!(bytes, data.slice(start as usize..stop as usize));
                assert!(agrees_with_its_offset(&bytes, start));
                assert_eq!(inner.take_asked(), [bounded(start..stop)]);
                assert_eq!(block_on(store.known_size(&path)), None);
            }
            assert!(block_on(body.next()).is_none());
        }
        assert_eq!(store.stats().memory_used_bytes(), 0);
        assert_eq!(store.stats().disk_used_bytes(), 0);
    });
}

#[test]
fn a_hit_asks_the_store_nothing() {
    TestSchedule::check(|| {
        let (_dir, store, inner) = t4_caching();
        let path = Path::from("a");
        let data = file_bytes(2 * MIB, 0);
        put(inner.as_ref(), &path, &data);

        get_range(&store, &path, 10..MIB + 10);
        assert_eq!(inner.take_asked(), [Asked::Head, bounded(0..2 * MIB)]);
        let bytes = get_range(&store, &path, 5..2 * MIB - 5);
        assert_eq!(bytes, data.slice(5..2 * MIB as usize - 5));
        assert_eq!(inner.take_asked(), Vec::<Asked>::new());
    });
}

#[test]
fn a_read_fetches_only_the_blocks_the_cache_lacks() {
    TestSchedule::check(|| {
        let (_dir, store, inner) = t4_caching();
        let path = Path::from("a");
        let size = 3 * MIB + MIB / 2;
        let data = file_bytes(size, 0);
        put(inner.as_ref(), &path, &data);

        get_range(&store, &path, MIB + 1..MIB + 2);
        inner.take_asked();
        let bytes = get_range(&store, &path, 0..size);
        assert_eq!(bytes, data);
        let mut asked = inner.take_asked();
        asked.sort_by_key(|asked| format!("{asked:?}"));
        assert_eq!(asked, [bounded(0..MIB), bounded(2 * MIB..size)]);
    });
}

#[test]
fn ranges_read_through_the_cache() {
    TestSchedule::check(|| {
        let (_dir, store, inner) = t4_caching();
        let path = Path::from("a");
        let data = file_bytes(3 * MIB, 0);
        put(inner.as_ref(), &path, &data);

        let ranges = [0..10, 2 * MIB..2 * MIB + 10, MIB + 5..MIB + 6];
        let read = block_on(store.get_ranges(&path, &ranges)).unwrap();
        for (range, bytes) in ranges.iter().zip(read) {
            assert_eq!(bytes, data.slice(range.start as usize..range.end as usize));
        }
        inner.take_asked();
        block_on(store.get_ranges(&path, &ranges)).unwrap();
        assert_eq!(inner.take_asked(), Vec::<Asked>::new());
    });
}

fn assert_range_bytes(data: &Bytes, ranges: &[Range<u64>], results: &[Bytes], min_bytes: usize) {
    use crate::PAGE_SIZE_U64 as PAGE;

    assert_eq!(results.len(), ranges.len());
    for (asked, bytes) in ranges.iter().zip(results) {
        let end = asked.end.min(data.len() as u64);
        assert_eq!(bytes, &data[asked.start as usize..end as usize]);
        if bytes.len() < min_bytes {
            assert_eq!(bytes.as_ptr() as u64 % PAGE, asked.start % PAGE);
        }
    }
}

#[test]
fn duplicate_ranges_share_each_exact_read() {
    TestSchedule::once(|| {
        let inner = Arc::new(CountingStore::default());
        let store = T4Caching::builder(Arc::<CountingStore>::clone(&inner))
            .with_memory_capacity(2 * MIB)
            .with_zero_copy_min_bytes(32 * 1024)
            .build()
            .unwrap();
        let path = Path::from("duplicates");
        let data = file_bytes(4 * MIB, 4);
        put(inner.as_ref(), &path, &data);

        let ranges = [
            0..4_096,
            0..4_096,
            4_000_000..4_004_096,
            4_000_000..4_004_096,
        ];
        let read = block_on(store.get_ranges(&path, &ranges)).unwrap();
        assert_range_bytes(&data, &ranges, &read, 32 * 1024);
        assert_eq!(read[0].as_ptr(), read[1].as_ptr());
        assert_eq!(read[2].as_ptr(), read[3].as_ptr());
        store
            .cache_store()
            .local_cache()
            .unwrap()
            .check_at_rest()
            .unwrap();
    });
}

#[test]
fn small_coalesced_ranges_release_the_memory_chunk() {
    TestSchedule::once(|| {
        let inner = Arc::new(CountingStore::default());
        let store = T4Caching::builder(Arc::<CountingStore>::clone(&inner))
            .with_memory_capacity(2 * MIB)
            .with_zero_copy_min_bytes(32 * 1024)
            .build()
            .unwrap();
        let path = Path::from("warm");
        let data = file_bytes(MIB, 1);
        put(inner.as_ref(), &path, &data);
        assert_eq!(get_range(&store, &path, 0..MIB), data);
        inner.take_asked();

        let cache = store.cache_store();
        let local = cache.local_cache().unwrap();
        for ranges in [[100_000..104_000, 140_000..144_000], [100..300, 200..400]] {
            let held = block_on(store.get_ranges(&path, &ranges)).unwrap();
            assert_eq!(local.check_at_rest().unwrap().len(), 1);
            assert_range_bytes(&data, &ranges, &held, 32 * 1024);
        }

        let ranges = [100_000..104_000, 140_000..180_000];
        let mut held = block_on(store.get_ranges(&path, &ranges)).unwrap();
        assert_eq!(inner.take_asked(), []);
        assert_range_bytes(&data, &ranges, &held, 32 * 1024);
        assert!(matches!(
            local.check_at_rest(),
            Err(AtRestError::ChunkHeld {
                tier: Tier::Memory,
                ..
            })
        ));
        drop(held.pop().unwrap());
        assert_eq!(local.check_at_rest().unwrap().len(), 1);
        assert_range_bytes(&data, &ranges[..1], &held, 32 * 1024);
    });
}

#[test]
fn small_coalesced_ranges_release_the_client_span() {
    TestSchedule::check(|| {
        let dir = CacheDirectory::new();
        let inner = Arc::new(CountingStore::default());
        let transport = TestTransport::default();
        let shared = || {
            dir.builder(&inner)
                .with_test_transport(transport.clone())
                .with_multiprocess_sharing()
        };
        let owner = shared().build().unwrap();
        let client = shared()
            .with_zero_copy_min_bytes(32 * 1024)
            .build()
            .unwrap();
        let path = Path::from("warm");
        let data = file_bytes(MIB, 2);
        put(inner.as_ref(), &path, &data);
        assert_eq!(get_range(&owner, &path, 0..MIB), data);
        let connection = client.cache_store().owner_connection().unwrap();
        let pages = connection.region_free_pages().unwrap();
        let merged = get_range(&client, &path, 100_000..144_000);
        assert!(connection.region_holds(&merged));
        drop(merged);

        let ranges = [100_000..104_000, 140_000..144_000];
        let held = block_on(client.get_ranges(&path, &ranges)).unwrap();
        // The reply follows Ended on the same connection.
        assert_eq!(block_on(client.known_size(&path)), Some(MIB));
        assert_eq!(connection.region_free_pages(), Some(pages));
        assert_range_bytes(&data, &ranges, &held, 32 * 1024);
    });
}

#[test]
fn coalesced_ranges_apply_the_minimum_to_each_clamped_length() {
    TestSchedule::once(|| {
        let size = MIB + 4095;
        let data = file_bytes(size, 3);
        let path = Path::from("gap");
        for tagged in [true, false] {
            let inner = Arc::new(CountingStore::default());
            put(inner.as_ref(), &path, &data);
            if !tagged {
                inner.on_get(|mem, path, opts| {
                    Box::pin(async move {
                        let mut answer = mem.get_opts(path, opts).await?;
                        answer.meta.e_tag = None;
                        Ok(answer)
                    })
                });
            }
            for min in [0, 4096, usize::MAX] {
                let store = T4Caching::builder(Arc::<CountingStore>::clone(&inner))
                    .with_memory_capacity(2 * MIB)
                    .with_zero_copy_min_bytes(min)
                    .build()
                    .unwrap();
                for len in [4095, 4096, 4097] {
                    // Strong tags bridge only adjacent pages. Untagged reads bridge both gaps.
                    for first in [100_000..104_096, size - len - 4096..size - len] {
                        let separate = tagged && first.start == 100_000;
                        let last = size - len..size + 1;
                        // Equal ranges share an address in the merged buffer until the copy.
                        let ranges = [last.clone(), first.clone(), first, last];
                        let read = block_on(store.get_ranges(&path, &ranges)).unwrap();
                        assert_range_bytes(&data, &ranges, &read, min);
                        for (a, b) in [(0, 3), (1, 2)] {
                            let shared = read[a].as_ptr() == read[b].as_ptr();
                            assert_eq!(
                                shared,
                                separate || read[a].len() >= min,
                                "tagged={tagged} min={min} len={len} separate={separate}"
                            );
                        }
                    }
                }
            }
        }
    });
}

#[test]
fn coalesced_ranges_copy_short_slices_on_the_last_page() {
    TestSchedule::once(|| {
        const BASE: u64 = u64::MAX - MIB;
        let path = Path::from("tail");
        let data = file_bytes(MIB, 3);
        for tagged in [true, false] {
            let inner = Arc::new(CountingStore::default());
            put(inner.as_ref(), &path, &data);
            // The in-memory object stores only the last MiB.
            inner.on_get(move |mem, path, mut opts| {
                Box::pin(async move {
                    if let Some(GetRange::Bounded(range)) = &mut opts.range {
                        *range = range.start - BASE..range.end - BASE;
                    }
                    let mut answer = mem.get_opts(path, opts).await?;
                    answer.meta.size = u64::MAX;
                    answer.range = BASE + answer.range.start..BASE + answer.range.end;
                    if !tagged {
                        answer.meta.e_tag = None;
                    }
                    Ok(answer)
                })
            });
            let store = T4Caching::builder(inner)
                .with_memory_capacity(2 * MIB)
                .with_zero_copy_min_bytes(4096)
                .build()
                .unwrap();
            let tail = u64::MAX - 7..u64::MAX;
            // Extend the final span so both tail results are split slices.
            let ranges = [
                tail.clone(),
                tail,
                BASE..BASE + 1,
                u64::MAX - 9..u64::MAX - 6,
            ];
            let read = block_on(store.get_ranges(&path, &ranges)).unwrap();
            assert_ne!(read[0].as_ptr(), read[1].as_ptr(), "tagged={tagged}");
            for (asked, bytes) in ranges.iter().zip(read) {
                assert_eq!(
                    bytes,
                    data[(asked.start - BASE) as usize..(asked.end - BASE) as usize]
                );
                assert!(agrees_with_its_offset(&bytes, asked.start));
            }
        }
    });
}

/// Each is near a range that reads, so that the two are merged.
#[test]
fn an_invalid_range_among_others_fails() {
    TestSchedule::check(|| {
        let (_dir, store, inner) = t4_caching();
        let path = Path::from("a");
        put(inner.as_ref(), &path, &file_bytes(1000, 0));

        #[allow(clippy::reversed_empty_ranges)]
        for invalid in [1000..1010, 1001..1010, 5..5, 1001..1001, 20..10, 8..2] {
            let read = block_on(store.get_ranges(&path, &[0..10, invalid.clone()]));
            assert!(
                matches!(read, Err(object_store::Error::Generic { .. })),
                "{invalid:?}: {read:?}"
            );
        }
        let clamped = block_on(store.get_ranges(&path, &[0..10, 990..1010])).unwrap();
        assert_eq!(clamped[1], file_bytes(1000, 0).slice(990..));
    });
}

/// The cache knows the longer file's size until a remote read catches the change.
#[test]
fn a_range_past_the_end_of_a_file_cut_short_behind_the_cache_fails() {
    TestSchedule::check(|| {
        let (_dir, store, inner) = t4_caching();
        let path = Path::from("a");
        put(inner.as_ref(), &path, &file_bytes(1000, 0));
        block_on(store.head(&path)).unwrap();
        put(inner.as_ref(), &path, &file_bytes(500, 1));

        let error = block_on(store.get_ranges(&path, &[0..10, 600..610])).unwrap_err();
        let past_the_end = "starting at 600, but object was only 500 bytes long";
        assert!(error.to_string().contains(past_the_end), "{error}");
    });
}

/// A hit asks the store nothing, so the old file reads on until a remote read catches it.
#[test]
fn a_file_changed_behind_the_cache_is_caught_by_a_remote_read() {
    TestSchedule::check(|| {
        let (_dir, store, inner) = t4_caching();
        let path = Path::from("a");
        let old = file_bytes(2 * MIB, 0);
        put(inner.as_ref(), &path, &old);
        get_range(&store, &path, 0..10);

        let new = file_bytes(2 * MIB, 1);
        put(inner.as_ref(), &path, &new);
        assert_eq!(get_range(&store, &path, 0..10), old.slice(0..10), "a hit");
        // Block 1 is remote: its fetch, on the old e_tag, finds the new file.
        let bytes = get_range(&store, &path, MIB..MIB + 10);
        assert_eq!(bytes, new.slice(MIB as usize..MIB as usize + 10));
        assert_eq!(get_range(&store, &path, 0..10), new.slice(0..10));
        inner.take_asked();
        assert_eq!(get_range(&store, &path, 0..10), new.slice(0..10));
        assert_eq!(inner.take_asked(), Vec::<Asked>::new());
    });
}

#[test]
fn overlapping_reads_of_a_block_send_one_get() {
    TestSchedule::check(|| {
        let (_dir, store, inner) = t4_caching();
        let path = Path::from("a");
        let data = file_bytes(2 * MIB, 0);
        put(inner.as_ref(), &path, &data);
        block_on(store.head(&path)).unwrap();
        inner.take_asked();

        inner.answer_gets_late(true);
        let (first, second) = block_on(join(
            store.get_range(&path, 0..10),
            store.get_range(&path, 5..MIB),
        ));
        assert_eq!(first.unwrap(), data.slice(0..10));
        assert_eq!(second.unwrap(), data.slice(5..MIB as usize));
        assert_eq!(inner.take_asked(), [bounded(0..MIB)]);
    });
}

#[test]
fn overlapping_reads_of_a_discarded_block_send_one_get() {
    fn check(store: &T4Caching, inner: &CountingStore, data: &Bytes) {
        let path = Path::from("a");
        block_on(store.head(&path)).unwrap();
        inner.take_asked();

        // The second reader joins after the first piece and needs bytes from both.
        inner.next_body(|mut body| {
            let first = body.split_to(8193);
            stream::iter([Ok(first)])
                .chain(stream::once(async move {
                    yield_now().await;
                    Ok(body)
                }))
                .boxed()
        });
        let (first, second) = block_on(join(store.get_range(&path, 0..10), async {
            // Cancel one waiter while the other still needs the whole response.
            assert!(store.get_range(&path, 0..50).now_or_never().is_none());
            store.get_range(&path, 5..MIB).await
        }));
        assert_eq!(first.unwrap(), data.slice(0..10));
        assert_eq!(second.unwrap(), data.slice(5..MIB as usize));
        assert_eq!(inner.take_asked(), [bounded(0..MIB)]);
        let next = block_on(store.get_range(&path, 0..MIB)).unwrap();
        assert_eq!(next, data.slice(0..MIB as usize));
        assert_eq!(inner.take_asked(), [bounded(0..MIB)], "nothing cached");
    }

    TestSchedule::check(|| {
        let reads = ScriptedReads::new(|read| FetchRuns::default().plan(read));
        let (_dir, store, inner, _, data) = planned_by(&reads, Admit::Discard);
        let memory_only = T4Caching::builder(Arc::<CountingStore>::clone(&inner))
            .with_memory_capacity(MIB)
            .with_placement_policy(|sizes| FixedPlacementPolicy::new(sizes, Admit::Disk))
            .build()
            .unwrap();
        check(&store, &inner, &data);
        check(&memory_only, &inner, &data);
    });
}

#[test]
fn a_file_deleted_behind_the_cache_is_forgotten_on_remote_read() {
    TestSchedule::check(|| {
        let (_dir, store, inner) = t4_caching();
        let path = Path::from("a");
        let old = file_bytes(2 * MIB, 0);
        put(inner.as_ref(), &path, &old);
        assert_eq!(get_range(&store, &path, 0..10), old.slice(0..10));

        block_on(inner.delete(&path)).unwrap();
        assert!(matches!(
            block_on(store.get_range(&path, MIB..MIB + 10)),
            Err(object_store::Error::NotFound { .. })
        ));
        assert!(matches!(
            block_on(store.head(&path)),
            Err(object_store::Error::NotFound { .. })
        ));
        assert!(matches!(
            block_on(store.get_range(&path, 0..10)),
            Err(object_store::Error::NotFound { .. })
        ));
    });
}

#[test]
fn a_transient_get_error_does_not_hide_not_found_invalidation() {
    TestSchedule::check(|| {
        let reads = ScriptedReads::one_per_block();
        let transient = || object_store::Error::Generic {
            store: "test",
            source: "transient".into(),
        };
        let (_dir, store, inner, ..) = planned_by(&reads, Admit::Memory);
        let path = Path::from("a");
        block_on(store.head(&path)).unwrap();

        block_on(inner.delete(&path)).unwrap();
        inner.script_get_errors([Some(transient())]);
        assert!(matches!(
            block_on(store.get_range(&path, 0..2 * MIB)),
            Err(object_store::Error::Generic { .. })
        ));
        assert!(matches!(
            block_on(store.head(&path)),
            Err(object_store::Error::NotFound { .. })
        ));

        let new = file_bytes(2 * MIB, 1);
        put(inner.as_ref(), &path, &file_bytes(2 * MIB, 0));
        block_on(store.head(&path)).unwrap();
        put(inner.as_ref(), &path, &new);
        inner.script_get_errors([Some(transient()), None]);
        assert!(matches!(
            block_on(store.get_range(&path, 0..2 * MIB)),
            Err(object_store::Error::Generic { .. })
        ));
        assert_eq!(
            block_on(store.head(&path)).unwrap(),
            block_on(inner.head(&path)).unwrap(),
            "the sibling GET's invalidation outlives the read's error"
        );
    });
}

/// A GET that finds the file gone or changed forgets it immediately and aborts any stalled
/// sibling GET instead of waiting for the stalled body to finish.
#[test]
fn a_read_given_up_forgets_a_file_a_sibling_get_found_missing() {
    TestSchedule::check(|| {
        for missing in [
            object_store::Error::NotFound {
                path: "a".to_owned(),
                source: "deleted".into(),
            },
            object_store::Error::Precondition {
                path: "a".to_owned(),
                source: "overwritten".into(),
            },
        ] {
            let reads = ScriptedReads::one_per_block();
            let (_dir, store, inner, ..) = planned_by(&reads, Admit::Memory);
            let path = Path::from("a");
            let handle = block_on(store.open(&path)).unwrap();
            inner.take_asked();
            inner.stall_next_body((MIB / 4) as usize);
            inner.script_get_errors([None, Some(missing)]);

            let mut read = Box::pin(handle.read(0..2 * MIB, None));
            let mut context = Context::from_waker(std::task::Waker::noop());
            let mut aborted = false;
            wait_until(
                || {
                    if let Poll::Ready(res) = read.as_mut().poll(&mut context) {
                        assert!(res.is_err());
                        aborted = true;
                    }
                    aborted
                },
                "failing sibling GET aborts the stalled GET and fails the pinned read",
            );
            assert!(inner.stalled.load(Ordering::Relaxed));
            drop(read);

            assert_eq!(
                inner.take_asked(),
                [bounded(0..MIB), bounded(MIB..2 * MIB)],
                "both GETs went out before the stalled sibling was aborted"
            );
            block_on(store.head(&path)).unwrap();
            assert_eq!(inner.take_asked(), [Asked::Head]);
        }

        // On an unpinned `get_range`, sibling `Precondition` aborts the stalled GET immediately
        // and falls back to an unconditional `forward` GET without hanging on the stalled body.
        let reads = ScriptedReads::one_per_block();
        let (_dir, store, inner, ..) = planned_by(&reads, Admit::Memory);
        let path = Path::from("a");
        block_on(store.head(&path)).unwrap();
        inner.take_asked();
        inner.stall_next_body((MIB / 4) as usize);
        inner.script_get_errors([
            None,
            Some(object_store::Error::Precondition {
                path: "a".to_owned(),
                source: "overwritten".into(),
            }),
        ]);

        let bytes = block_on(store.get_range(&path, 0..2 * MIB)).unwrap();
        assert_eq!(bytes.len() as u64, 2 * MIB);
        assert!(inner.stalled.load(Ordering::Relaxed));
        assert_eq!(
            inner.take_asked(),
            [bounded(0..MIB), bounded(MIB..2 * MIB), bounded(0..2 * MIB)],
        );
    });
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum WriteThrough {
    Put,
    Multipart,
    Copy,
    Rename,
    Delete,
}

impl WriteThrough {
    const ALL: [Self; 5] = [
        Self::Put,
        Self::Multipart,
        Self::Copy,
        Self::Rename,
        Self::Delete,
    ];

    async fn run(
        self,
        store: &T4Caching,
        from: &Path,
        to: &Path,
        bytes: &Bytes,
    ) -> object_store::Result<()> {
        match self {
            Self::Put => store.put(to, bytes.clone().into()).await.map(drop),
            Self::Multipart => {
                let mut upload = store.put_multipart(to).await?;
                upload.put_part(bytes.clone().into()).await?;
                upload.complete().await.map(drop)
            }
            Self::Copy => store.copy(from, to).await,
            Self::Rename => store.rename(from, to).await,
            Self::Delete => store.delete(to).await,
        }
    }
}

#[test]
fn a_write_given_up_on_after_it_lands_is_read_back() {
    TestSchedule::check(|| {
        let stale: Vec<_> = WriteThrough::ALL
            .into_iter()
            .filter(|&write| {
                let (_dir, store, inner) = t4_caching();
                let (from, to) = (Path::from("from"), Path::from("to"));
                put(inner.as_ref(), &from, &file_bytes(MIB, 1));
                put(inner.as_ref(), &to, &file_bytes(MIB, 2));
                get_range(&store, &to, 0..MIB);

                inner.ack_writes_late(true);
                let bytes = file_bytes(MIB, 3);
                let written = write.run(&store, &from, &to, &bytes);
                assert!(written.now_or_never().is_none(), "{write:?} given up on");
                inner.ack_writes_late(false);

                let in_store = block_on(async { inner.get(&to).await?.bytes().await });
                let read = block_on(async { store.get(&to).await?.bytes().await });
                in_store.ok() != read.ok()
            })
            .collect();
        assert_eq!(stale, [], "these writes left the old file to be read");
    });
}

#[test]
fn conditional_reads_go_to_the_store() {
    TestSchedule::check(|| {
        let (_dir, store, inner) = t4_caching();
        let path = Path::from("a");
        let data = file_bytes(MIB, 0);
        put(inner.as_ref(), &path, &data);
        let e_tag = block_on(store.head(&path)).unwrap().e_tag;
        get_range(&store, &path, 0..10);
        inner.take_asked();

        let unchanged = GetOptions {
            if_none_match: e_tag.clone(),
            ..GetOptions::default()
        };
        let error = block_on(store.get_opts(&path, unchanged)).unwrap_err();
        assert!(
            matches!(error, object_store::Error::NotModified { .. }),
            "{error}"
        );
        assert_eq!(inner.take_asked(), [Asked::Get(None)]);

        // `If-Match` on the e_tag the cache holds: a hit.
        let matching = GetOptions {
            if_match: e_tag,
            range: Some(GetRange::Bounded(0..10)),
            ..GetOptions::default()
        };
        let bytes =
            block_on(async { store.get_opts(&path, matching).await?.bytes().await }).unwrap();
        assert_eq!(bytes, data.slice(0..10));
        assert_eq!(inner.take_asked(), Vec::<Asked>::new());
    });
}

#[test]
fn conditional_and_ranged_head_goes_to_the_store() {
    TestSchedule::check(|| {
        let (_dir, store, inner) = t4_caching();
        let path = Path::from("a");
        let data = file_bytes(MIB, 0);
        put(inner.as_ref(), &path, &data);
        let meta = block_on(inner.head(&path)).unwrap();
        inner.take_asked();

        for warm in [false, true] {
            if warm {
                get_range(&store, &path, 0..10);
                inner.take_asked();
            }

            let mismatched = GetOptions {
                head: true,
                if_match: Some("wrong".into()),
                ..GetOptions::default()
            };
            let error = block_on(store.get_opts(&path, mismatched)).unwrap_err();
            assert!(
                matches!(error, object_store::Error::Precondition { .. }),
                "warm={warm}: {error}"
            );
            assert_eq!(inner.take_asked(), [Asked::Head]);

            for if_match in [meta.e_tag.clone(), Some("*".into())] {
                let options = GetOptions {
                    head: true,
                    if_match,
                    ..GetOptions::default()
                };
                let expected = block_on(inner.get_opts(&path, options.clone())).unwrap();
                inner.take_asked();

                let result = block_on(store.get_opts(&path, options)).unwrap();
                assert_eq!(result.meta, expected.meta);
                assert_eq!(result.range, expected.range);
                assert_eq!(inner.take_asked(), [Asked::Head]);
            }

            let in_bounds = GetOptions {
                head: true,
                range: Some(GetRange::Bounded(10..20)),
                ..GetOptions::default()
            };
            let result = block_on(store.get_opts(&path, in_bounds)).unwrap();
            assert_eq!(result.meta, meta);
            assert_eq!(result.range, 10..20);
            assert_eq!(inner.take_asked(), [Asked::Head]);

            let out_of_bounds = GetOptions {
                head: true,
                range: Some(GetRange::Bounded(
                    (data.len() as u64 + 1)..(data.len() as u64 + 10),
                )),
                ..GetOptions::default()
            };
            let expected = block_on(inner.get_opts(&path, out_of_bounds.clone())).unwrap_err();
            inner.take_asked();

            let error = block_on(store.get_opts(&path, out_of_bounds)).unwrap_err();
            assert_eq!(
                std::mem::discriminant(&error),
                std::mem::discriminant(&expected),
                "warm={warm}: {error}"
            );
            assert_eq!(inner.take_asked(), [Asked::Head]);
        }

        let head = GetOptions {
            head: true,
            ..GetOptions::default()
        };
        let plain = block_on(store.get_opts(&path, head)).unwrap();
        assert_eq!(plain.meta, meta);
        assert_eq!(plain.range, 0..meta.size);
        let body = block_on(plain.into_stream().try_collect::<Vec<_>>()).unwrap();
        assert!(body.iter().all(Bytes::is_empty), "a HEAD has no body");
        assert_eq!(inner.take_asked(), Vec::<Asked>::new());
    });
}

#[test]
fn a_listed_file_is_read_without_a_head() {
    TestSchedule::check(|| {
        let (_dir, store, inner) = t4_caching();
        let data = file_bytes(2 * MIB, 0);
        for name in ["x/1", "x/2", "y/3"] {
            put(inner.as_ref(), &Path::from(name), &data);
        }
        block_on(store.list(Some(&Path::from("x"))).try_collect::<Vec<_>>()).unwrap();
        block_on(store.list_with_delimiter(Some(&Path::from("y")))).unwrap();
        for name in ["x/1", "x/2", "y/3"] {
            let bytes = get_range(&store, &Path::from(name), 10..20);
            assert_eq!(bytes, data.slice(10..20));
            assert_eq!(inner.take_asked(), [bounded(0..MIB)], "{name}");
        }
    });
}

#[test]
fn a_delayed_list_does_not_resurrect_overwritten_or_deleted_metadata() {
    TestSchedule::check(|| {
        let (_dir, store, inner) = t4_caching();
        let (a, b) = (Path::from("a"), Path::from("b"));
        put(inner.as_ref(), &a, &file_bytes(MIB, 0));
        put(inner.as_ref(), &b, &file_bytes(MIB, 1));
        get_range(&store, &a, 0..10);
        get_range(&store, &b, 0..10);

        let stale_list = store.list(None);
        let new_a = file_bytes(MIB + 7, 2);
        put(&store, &a, &new_a);
        block_on(stale_list.try_collect::<Vec<_>>()).unwrap();
        assert_eq!(get_range(&store, &a, 0..MIB + 7), new_a);

        let stale_offset = store.list_with_offset(None, &a);
        let new_b = file_bytes(MIB + 9, 3);
        put(&store, &b, &new_b);
        block_on(stale_offset.try_collect::<Vec<_>>()).unwrap();
        assert_eq!(get_range(&store, &b, 0..MIB + 9), new_b);

        let stale_before_delete = store.list(None);
        let to_delete = stream::iter([Ok(a.clone())]).boxed();
        block_on(store.delete_stream(to_delete).try_collect::<Vec<_>>()).unwrap();
        block_on(stale_before_delete.try_collect::<Vec<_>>()).unwrap();
        assert!(matches!(
            block_on(store.head(&a)),
            Err(object_store::Error::NotFound { .. })
        ));
        assert!(matches!(
            block_on(store.get_range(&a, 0..10)),
            Err(object_store::Error::NotFound { .. })
        ));
    });
}

#[test]
fn stale_head_and_delimiter_list_do_not_resurrect_after_put() {
    TestSchedule::check(|| {
        for via_head in [true, false] {
            let (_dir, store, inner) = t4_caching();
            let path = Path::from("a");
            let new = file_bytes(MIB + 5, 1);
            put(inner.as_ref(), &path, &file_bytes(MIB, 0));

            let (captured, release) = inner.gate_next_meta();
            let (observer, observe_path) = (store.clone(), path.clone());
            let reader = thread::spawn(move || {
                if via_head {
                    drop(block_on(observer.head(&observe_path)).unwrap());
                } else {
                    block_on(observer.list_with_delimiter(None)).unwrap();
                }
            });

            captured.recv().unwrap();
            put(&store, &path, &new);
            drop(release);
            reader.join().unwrap();

            assert_eq!(
                block_on(store.head(&path)).unwrap(),
                block_on(inner.head(&path)).unwrap()
            );
            assert_eq!(get_range(&store, &path, 0..MIB + 5), new);
        }
    });
}

#[test]
#[expect(
    clippy::cognitive_complexity,
    reason = "The assertions follow one scenario in execution order."
)]
fn large_get_fetches_only_the_next_window_until_eof_drop_or_overwrite() {
    TestSchedule::once(|| {
        const WINDOW: u64 = 32 * MIB;
        let path = Path::from("windows");
        let attributes = object_store::Attributes::from_iter([(
            object_store::Attribute::ContentType,
            "text/plain",
        )]);
        // Each 1 MiB block starts at a different offset in the 251-byte pattern.
        let pattern = file_bytes(2 * WINDOW + 1, 7);
        for (size, overwrite) in [
            (WINDOW - 1, false),
            (WINDOW, false),
            (WINDOW + 1, false),
            (2 * WINDOW + 1, false),
            (2 * WINDOW + 1, true),
        ] {
            let inner = Arc::new(CountingStore::default());
            // One GET per contiguous run exposes each window directly.
            let store = T4Caching::builder(Arc::<CountingStore>::clone(&inner))
                .with_memory_capacity(WINDOW + MIB)
                .with_read_policy(ScriptedReads::new(|read| {
                    ReadPlan::new(read.remote_runs().map(PlannedGet::once).collect())
                }))
                .build()
                .unwrap();
            let options = PutOptions {
                attributes: attributes.clone(),
                ..Default::default()
            };
            let bytes = pattern.slice(..size as usize);
            block_on(inner.put_opts(&path, bytes.clone().into(), options)).unwrap();
            // LIST supplies an ETag but omits the attributes.
            let meta = block_on(store.list(None).try_next()).unwrap().unwrap();
            let options = GetOptions {
                if_match: overwrite.then(|| meta.e_tag.clone().unwrap()),
                ..Default::default()
            };
            let result = block_on(store.get_opts(&path, options)).unwrap();
            assert_eq!(result.range, 0..size);
            assert_eq!(result.attributes, attributes);
            assert_eq!(result.meta, meta);
            if size <= WINDOW {
                // The eager GET supplies the attributes along with the body.
                assert_eq!(inner.take_asked(), [bounded(0..size)]);
                assert_eq!(block_on(result.bytes()).unwrap(), bytes);
                assert_eq!(get_range(&store, &path, 0..size), bytes);
                assert!(inner.take_asked().is_empty());
                continue;
            }
            assert_eq!(inner.take_asked(), [bounded(0..WINDOW)]);
            let mut body = result.into_stream();
            let first = bytes.slice(..WINDOW as usize);
            assert_eq!(block_on(body.try_next()).unwrap().unwrap(), first);
            assert!(inner.take_asked().is_empty());
            if overwrite {
                put(inner.as_ref(), &path, &file_bytes(size, 9));
                assert!(matches!(
                    block_on(body.try_next()),
                    Err(object_store::Error::Precondition { .. })
                ));
                assert_eq!(inner.take_asked(), [bounded(WINDOW..2 * WINDOW)]);
                assert!(block_on(body.next()).is_none());
                continue;
            }
            if size > 2 * WINDOW {
                drop(body);
                assert_eq!(get_range(&store, &path, 0..WINDOW), first);
                assert!(inner.take_asked().is_empty());
                body = block_on(store.get(&path)).unwrap().into_stream();
                assert_eq!(block_on(body.try_next()).unwrap().unwrap(), first);
                assert!(inner.take_asked().is_empty());
            }
            for start in (WINDOW..size).step_by(WINDOW as usize) {
                let end = (start + WINDOW).min(size);
                assert_eq!(
                    block_on(body.try_next()).unwrap().unwrap(),
                    bytes.slice(start as usize..end as usize)
                );
                assert_eq!(inner.take_asked(), [bounded(start..end)]);
            }
            assert!(block_on(body.next()).is_none());
            assert!(inner.take_asked().is_empty());
        }
    });
}

#[test]
fn rejected_block_headers_retire_the_pin_without_publication() {
    TestSchedule::once(|| {
        for fault in ["tag", "size", "range"] {
            let (_dir, store, inner) = t4_caching();
            let path = Path::from(fault);
            put(inner.as_ref(), &path, &file_bytes(MIB + 1, 4));
            let handle = block_on(store.open(&path)).unwrap();
            block_on(handle.read(0..1, None)).unwrap();
            inner.on_get(move |mem, path, opts| {
                Box::pin(async move {
                    let mut answer = mem.get_opts(path, opts).await?;
                    match fault {
                        "tag" => answer.meta.e_tag = Some("fabricated".into()),
                        "size" => answer.meta.size += 1,
                        "range" => answer.range.start -= 1,
                        _ => unreachable!(),
                    }
                    Ok(answer)
                })
            });
            assert!(matches!(
                block_on(handle.read(MIB..MIB + 1, None)),
                Err(object_store::Error::Precondition { .. })
            ));
            inner.clear_on_get();
            inner.take_asked();
            assert_eq!(block_on(store.known_size(&path)), None, "{fault}");
            assert_eq!(&block_on(store.head(&path)).unwrap(), handle.meta());
            assert_eq!(inner.take_asked(), [Asked::Head], "{fault}");
        }
    });
}

#[test]
fn untagged_spans_ignore_the_backend_prefix_and_compare_version_evidence() {
    TestSchedule::once(|| {
        let (_dir, store, inner) = t4_caching();
        let path = Path::from("object");
        let data = file_bytes(2 * MIB + 1, 3);
        let ranges = [0..1, 2 * MIB..2 * MIB + 1];
        put(inner.as_ref(), &path, &data);
        inner.on_get(|mem, path, opts| {
            Box::pin(async move {
                let head = opts.head;
                let mut answer = mem.get_opts(path, opts).await?;
                answer.meta.location = Path::from("prefix/object");
                answer.meta.e_tag = None;
                answer.meta.version = (!head).then(|| "get-only".into());
                Ok(answer)
            })
        });
        let spans = block_on(store.get_ranges(&path, &ranges)).unwrap();
        assert_eq!(spans, [data.slice(..1), data.slice((2 * MIB) as usize..)]);
        assert_eq!(block_on(store.head(&path)).unwrap().location, path);
        assert_eq!(
            inner.take_asked(),
            [Asked::Head, bounded(0..1), bounded(2 * MIB..2 * MIB + 1)]
        );

        // Two GETs can disagree even when the HEAD omits the version.
        let other = Path::from("conflict");
        put(inner.as_ref(), &other, &data);
        inner.on_get(|mem, path, opts| {
            Box::pin(async move {
                let head = opts.head;
                let mut answer = mem.get_opts(path, opts).await?;
                answer.meta.e_tag = None;
                answer.meta.version = (!head).then(|| answer.range.start.to_string());
                Ok(answer)
            })
        });
        assert!(matches!(
            block_on(store.get_ranges(&other, &ranges)),
            Err(object_store::Error::Precondition { .. })
        ));
    });
}

#[test]
fn final_untagged_span_mismatch_retires_the_last_head() {
    TestSchedule::once(|| {
        for pinned in [false, true] {
            let (_dir, store, inner) = t4_caching();
            let path = Path::from("object");
            put(inner.as_ref(), &path, &file_bytes(16, 0));
            inner.on_get(move |mem, path, mut opts| {
                Box::pin(async move {
                    let head = opts.head;
                    if !head {
                        assert_eq!(opts.version.take().as_deref(), pinned.then_some("v1"));
                    }
                    let mut answer = mem.get_opts(path, opts).await?;
                    answer.meta.e_tag = None;
                    answer.meta.version = pinned.then(|| if head { "v1" } else { "v2" }.into());
                    if !head && !pinned {
                        answer.meta.size += 1;
                    }
                    Ok(answer)
                })
            });
            assert!(matches!(
                block_on(store.get_ranges(&path, &[0..1, 1..2])),
                Err(object_store::Error::Precondition { .. })
            ));
            assert_eq!(inner.take_asked().len(), 6);
            inner.clear_on_get();
            assert!(block_on(store.head(&path)).unwrap().e_tag.is_some());
            assert_eq!(inner.take_asked(), [Asked::Head]);
        }
    });
}

#[test]
fn ambiguous_conditions_retire_warm_metadata_and_blocks() {
    TestSchedule::once(|| {
        for case in [
            "wildcard",
            "list",
            "weak-304",
            "weak-412",
            "padded-412",
            "timestamp",
            "empty",
            "mixed",
        ] {
            let (_dir, store, inner) = t4_caching();
            let path = Path::from(case);
            let old = file_bytes(32, 1);
            let new = file_bytes(32, 2);
            put(inner.as_ref(), &path, &old);
            if case == "weak-304" {
                inner.on_get(|mem, path, mut opts| {
                    Box::pin(async move {
                        let conditions = opts.clone();
                        opts.if_match = None;
                        opts.if_none_match = None;
                        let mut answer = mem.get_opts(path, opts).await?;
                        answer.meta.e_tag = Some(r#"W/"same""#.into());
                        conditions.check_preconditions(&answer.meta)?;
                        Ok(answer)
                    })
                });
            }
            assert_eq!(get_range(&store, &path, 0..32), old);
            let old_tag = block_on(store.head(&path)).unwrap().e_tag.unwrap();
            put(inner.as_ref(), &path, &new);
            let new_tag = block_on(inner.head(&path)).unwrap().e_tag.unwrap();
            let mut options = GetOptions::new();
            match case {
                "wildcard" => options.if_none_match = Some("*".into()),
                "list" => options.if_none_match = Some(format!("{old_tag}, {new_tag}")),
                "empty" => options.if_match = Some(String::new()),
                "mixed" => options.if_match = Some(r#""v1", W/"v2""#.into()),
                "weak-304" => options.if_none_match = Some(old_tag),
                "weak-412" => options.if_match = Some(r#" W/"other""#.into()),
                "padded-412" => options.if_match = Some(" other ".into()),
                "timestamp" => options.if_unmodified_since = Some(std::time::UNIX_EPOCH.into()),
                _ => unreachable!(),
            }
            let error = block_on(store.get_opts(&path, options)).unwrap_err();
            assert!(matches!(
                error,
                object_store::Error::NotModified { .. } | object_store::Error::Precondition { .. }
            ));
            assert_eq!(block_on(store.known_size(&path)), None, "{case}");
            inner.take_asked();
            assert_eq!(get_range(&store, &path, 0..32), new);
            assert_eq!(inner.take_asked(), [Asked::Head, bounded(0..32)], "{case}");
        }
    });
}

#[test]
fn large_get_retries_an_overwrite_before_it_returns_headers() {
    TestSchedule::once(|| {
        let old = Bytes::from(vec![1; (37 * MIB) as usize]);
        for range in [None, Some(GetRange::Offset(4 * MIB))] {
            let (_dir, store, inner) = t4_caching();
            let path = Path::from("overwrite");
            put(inner.as_ref(), &path, &old);
            let stale = block_on(store.head(&path)).unwrap();
            let size = if range.is_some() { 38 * MIB } else { 64 };
            let new = file_bytes(size, 2);
            put(inner.as_ref(), &path, &new);
            let fresh = block_on(inner.head(&path)).unwrap();
            inner.take_asked();
            let options = GetOptions::new().with_range(range.clone());
            let answer = block_on(store.get_opts(&path, options)).unwrap();
            let expected = range
                .as_ref()
                .map_or(0..size, |r| r.as_range(size).unwrap());
            assert_ne!(stale.e_tag, fresh.e_tag);
            assert_eq!(answer.meta, fresh);
            assert_eq!(answer.range, expected);
            assert_eq!(
                block_on(answer.bytes()).unwrap(),
                new.slice(expected.start as usize..)
            );
            assert_eq!(inner.take_asked().last(), Some(&Asked::Get(range)));
        }
    });
}

#[test]
fn an_uncacheable_large_get_forwards_the_original_range_once() {
    TestSchedule::once(|| {
        let (_dir, store, inner) = t4_caching();
        let path = Path::from("x".repeat(PathTable::MAX_PATH_LEN + 1));
        let data = Bytes::from(vec![3; (34 * MIB) as usize]);
        put(inner.as_ref(), &path, &data);
        let meta = block_on(store.head(&path)).unwrap();
        inner.take_asked();
        let range = GetRange::Offset(MIB);
        let options = GetOptions::new().with_range(Some(range.clone()));
        let answer = block_on(store.get_opts(&path, options)).unwrap();
        assert_eq!(answer.meta, meta);
        assert_eq!(answer.range, MIB..34 * MIB);
        assert_eq!(inner.take_asked(), [Asked::Get(Some(range))]);
        assert_eq!(
            block_on(answer.bytes()).unwrap(),
            data.slice(MIB as usize..)
        );
        assert!(inner.take_asked().is_empty());
    });
}

#[test]
fn large_ranges_and_listed_if_match_fetch_one_window_per_poll() {
    TestSchedule::once(|| {
        const WINDOW: u64 = 32 * MIB;
        let path = Path::from("ranges");
        let size = WINDOW + 3 * MIB;
        let data = file_bytes(size, 5);
        for range in [
            None,
            Some(GetRange::Bounded(MIB..size - 1)),
            Some(GetRange::Offset(MIB)),
            Some(GetRange::Suffix(size - MIB)),
        ] {
            let inner = Arc::new(CountingStore::default());
            let store = T4Caching::builder(Arc::<CountingStore>::clone(&inner))
                .with_memory_capacity(size)
                .with_read_policy(ScriptedReads::new(|read| {
                    ReadPlan::new(read.remote_runs().map(PlannedGet::once).collect())
                }))
                .build()
                .unwrap();
            put(inner.as_ref(), &path, &data);
            let meta = block_on(inner.head(&path)).unwrap();
            let expected = range
                .as_ref()
                .map_or(0..size, |r| r.as_range(size).unwrap());
            let options = GetOptions {
                if_match: if range.is_none() {
                    store.open_listed(meta.clone());
                    meta.e_tag.clone()
                } else {
                    block_on(store.head(&path)).unwrap();
                    None
                },
                range,
                ..Default::default()
            };
            inner.take_asked();
            let answer = block_on(store.get_opts(&path, options)).unwrap();
            assert_eq!(answer.meta, meta);
            assert_eq!(answer.range, expected);
            let split = expected.start + WINDOW;
            assert_eq!(inner.take_asked(), [bounded(expected.start..split)]);
            let mut body = answer.into_stream();
            assert_eq!(
                block_on(body.try_next()).unwrap().unwrap(),
                data.slice(expected.start as usize..split as usize)
            );
            assert_eq!(
                get_range(&store, &path, expected.start..expected.start + 1),
                data.slice(expected.start as usize..expected.start as usize + 1)
            );
            assert!(inner.take_asked().is_empty());
            assert_eq!(
                block_on(body.try_next()).unwrap().unwrap(),
                data.slice(split as usize..expected.end as usize)
            );
            assert_eq!(inner.take_asked(), [bounded(split..size)]);
            assert!(block_on(body.next()).is_none());
        }
    });
}
