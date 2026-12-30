use super::*;
use crate::io::test_schedule::TestSchedule;

#[cfg(not(feature = "shuttle"))]
#[derive(Debug, PartialEq, Eq)]
struct RecordedWrite {
    path: Vec<u8>,
    file_size: u64,
    block_index: u32,
}

#[cfg(not(feature = "shuttle"))]
struct WriteRecordingPlacement {
    inner: FixedPlacementPolicy,
    writes: Arc<Mutex<Vec<RecordedWrite>>>,
}

#[cfg(not(feature = "shuttle"))]
impl PlacementPolicy for WriteRecordingPlacement {
    fn on_memory_hit(&self, chunk: ChunkId, read: &BlockRead<'_>) {
        self.inner.on_memory_hit(chunk, read);
    }

    fn on_disk_hit(&self, chunk: ChunkId, read: &BlockRead<'_>) -> DiskHit {
        self.inner.on_disk_hit(chunk, read)
    }

    fn on_remote_read(&self, read: &BlockRead<'_>) -> Admit {
        self.inner.on_remote_read(read)
    }

    fn on_write(&self, write: &BlockWrite<'_>) -> Admit {
        self.writes.lock().unwrap().push(RecordedWrite {
            path: write.path().to_vec(),
            file_size: write.file_size(),
            block_index: write.block().index(),
        });
        self.inner.on_write(write)
    }

    fn on_admit(&self, tier: Tier, chunk: ChunkId, block: crate::cache::BlockKey) {
        self.inner.on_admit(tier, chunk, block)
    }

    fn pick_memory_victims(&self, count: usize) -> Vec<MemoryVictim> {
        self.inner.pick_memory_victims(count)
    }

    fn pick_disk_victims(&self, count: usize) -> Vec<ChunkId> {
        self.inner.pick_disk_victims(count)
    }
}

#[cfg(not(feature = "shuttle"))]
#[test]
fn admit_committed_serves_single_multi_block_and_empty_objects_with_zero_gets() {
    let mib = crate::cache::BLOCK_SIZE_U64;
    let single = Bytes::from((0u32..8192).map(|i| (i % 251) as u8).collect::<Vec<_>>());
    let multi = Bytes::from(
        (0..(2 * mib + 37) as usize)
            .map(|i| ((i * 7 + 3) % 251) as u8)
            .collect::<Vec<_>>(),
    );
    let source = TestStorage::bytes(multi.clone());
    let writes = Arc::new(Mutex::new(Vec::new()));
    let cache = RemoteCache::builder(Arc::<TestStorage>::clone(&source))
        .with_memory_capacity(8 << 20)
        .with_placement_policy({
            let writes = Arc::clone(&writes);
            move |sizes| WriteRecordingPlacement {
                inner: FixedPlacementPolicy::new(sizes, Admit::Memory),
                writes,
            }
        })
        .build()
        .unwrap();

    for version in [Some("v1".to_owned()), None] {
        // Single-block object.
        let file =
            block_on(cache.admit_committed("dir/single.bin", version.clone(), [single.clone()]));
        assert_eq!(file.path(), "dir/single.bin");
        assert_eq!(file.version(), version.as_deref());
        assert_eq!(file.size(), single.len() as u64);
        let offset = 13u64;
        let range = offset..5000;
        let expected = single.slice(range.start as usize..range.end as usize);
        let mem = file.try_read_memory(range.clone()).unwrap();
        assert_eq!(mem, expected);
        assert_eq!(mem.as_ptr() as usize % crate::PAGE_SIZE, offset as usize);
        let read = block_on(file.read(range, None)).unwrap();
        assert_eq!(read, expected);
        assert_eq!(read.as_ptr() as usize % crate::PAGE_SIZE, offset as usize);

        // Multi-block object (2 MiB + 37 bytes across 3 blocks).
        let multi_file =
            block_on(cache.admit_committed("dir/multi.bin", version.clone(), [multi.clone()]));
        assert_eq!(multi_file.size(), multi.len() as u64);
        // Cross-block read starting at an unaligned offset.
        let cross_offset = mib - 500;
        let cross_end = 2 * mib + 37;
        let cross_expected = multi.slice(cross_offset as usize..cross_end as usize);
        let cross_mem = multi_file.try_read_memory(cross_offset..cross_end).unwrap();
        assert_eq!(cross_mem, cross_expected);
        assert_eq!(
            cross_mem.as_ptr() as usize % crate::PAGE_SIZE,
            (cross_offset % crate::PAGE_SIZE_U64) as usize
        );
        let cross_read = block_on(multi_file.read(cross_offset..cross_end, None)).unwrap();
        assert_eq!(cross_read, cross_expected);
        assert_eq!(
            cross_read.as_ptr() as usize % crate::PAGE_SIZE,
            (cross_offset % crate::PAGE_SIZE_U64) as usize
        );

        // 0-byte object: zero blocks, zero GETs, out-of-bounds on nonempty read.
        let empty = block_on(cache.admit_committed("dir/empty.bin", version, std::iter::empty()));
        assert_eq!(empty.size(), 0);
        assert_eq!(empty.try_read_memory(0..1), None);
        assert!(block_on(empty.read(0..1, None)).is_err());
    }

    assert_eq!(source.get_count(), 0);

    // PlacementPolicy::on_write must observe unprefixed paths even for immutable (None) files.
    let recorded = writes.lock().unwrap();
    let entry = |path: &[u8], file_size: u64, block_index: u32| RecordedWrite {
        path: path.to_vec(),
        file_size,
        block_index,
    };
    assert_eq!(
        *recorded,
        vec![
            entry(b"dir/single.bin", single.len() as u64, 0),
            entry(b"dir/multi.bin", multi.len() as u64, 0),
            entry(b"dir/multi.bin", multi.len() as u64, 1),
            entry(b"dir/multi.bin", multi.len() as u64, 2),
            entry(b"dir/single.bin", single.len() as u64, 0),
            entry(b"dir/multi.bin", multi.len() as u64, 0),
            entry(b"dir/multi.bin", multi.len() as u64, 1),
            entry(b"dir/multi.bin", multi.len() as u64, 2),
        ]
    );
}

#[test]
fn warm_remote_hint_tracks_rollback_and_fifo_eviction() {
    #[cfg(feature = "shuttle")]
    use shuttle::future::block_on;
    TestSchedule::once(|| {
        let source = TestStorage::new(|_, _, _| panic!("unexpected remote read"));
        let cache = RemoteCache::builder(source)
            .with_memory_capacity(4 << 20)
            .with_max_tracked_paths(1)
            .build()
            .unwrap();
        let admit = |path: &str, tag: &str, byte| {
            block_on(cache.admit_committed(path, Some(tag.into()), [Bytes::from(vec![byte])]))
        };
        let original = admit("p", "a", 1);
        assert_eq!(original.try_read_memory(0..1).unwrap()[0], 1);
        let first = original.version_hint.get().unwrap();
        let stale = original.clone();
        admit("p", "b", 2);
        assert!(original.try_read_memory(0..1).is_none());
        admit("p", "a", 1);
        assert_eq!(stale.try_read_memory(0..1).unwrap()[0], 1);
        assert_ne!(stale.version_hint.get().unwrap(), first);
        assert_eq!(block_on(stale.read(0..1, None)).unwrap()[0], 1);
        admit("q", "a", 3);
        assert!(stale.try_read_memory(0..1).is_none());
    });
}

#[cfg(not(feature = "shuttle"))]
#[test]
fn admit_committed_replaces_prior_version_including_with_empty_object() {
    let source = TestStorage::bytes(Bytes::from_static(b"remote-fallback"));
    let cache = RemoteCache::builder(Arc::<TestStorage>::clone(&source))
        .with_memory_capacity(4 << 20)
        .build()
        .unwrap();

    let v1 = block_on(cache.admit_committed(
        "mutable",
        Some("v1".into()),
        [Bytes::from_static(b"version-one")],
    ));
    assert_eq!(
        v1.try_read_memory(0..11),
        Some(Bytes::from_static(b"version-one"))
    );

    let v2 = block_on(cache.admit_committed(
        "mutable",
        Some("v2".into()),
        [Bytes::from_static(b"version-two-longer")],
    ));
    assert_eq!(v1.try_read_memory(0..11), None);
    assert_eq!(
        v2.try_read_memory(0..18),
        Some(Bytes::from_static(b"version-two-longer"))
    );
    assert_eq!(
        block_on(v2.read(0..18, None)).unwrap(),
        Bytes::from_static(b"version-two-longer")
    );

    // Replacing with a 0-byte v3 displaces v2 in PathTable without issuing any GET.
    let v3 =
        block_on(cache.admit_committed("mutable", Some("v3".into()), [Bytes::new(), Bytes::new()]));
    assert_eq!(v3.size(), 0);
    assert_eq!(v2.try_read_memory(0..18), None);
    assert_eq!(source.get_count(), 0);
}

#[cfg(not(feature = "shuttle"))]
#[test]
fn admit_committed_falls_back_gracefully_for_uncacheable_long_paths() {
    let payload = Bytes::from_static(b"long-path-payload");
    let pieces = [Bytes::new(), payload.slice(0..5), payload.slice(5..)];
    let source = TestStorage::bytes(payload.clone());
    let cache = RemoteCache::builder(Arc::<TestStorage>::clone(&source))
        .with_memory_capacity(4 << 20)
        .build()
        .unwrap();

    // 1024-byte immutable path exceeds the 1023-byte limit (1 byte reserved for 0xff prefix).
    let path_1024 = "p".repeat(1024);
    let uncacheable_immutable =
        block_on(cache.admit_committed(path_1024.clone(), None, pieces.clone()));
    assert_eq!(uncacheable_immutable.size(), payload.len() as u64);
    assert_eq!(
        uncacheable_immutable.try_read_memory(0..payload.len() as u64),
        None
    );
    assert_eq!(
        block_on(uncacheable_immutable.read(0..payload.len() as u64, None)).unwrap(),
        payload
    );
    assert_eq!(source.get_count(), 1);

    // 1024-byte versioned path IS cacheable and hits with zero additional GETs.
    let cacheable_versioned =
        block_on(cache.admit_committed(path_1024, Some("v1".into()), [payload.clone()]));
    assert_eq!(
        cacheable_versioned.try_read_memory(0..payload.len() as u64),
        Some(payload.clone())
    );
    assert_eq!(source.get_count(), 1);

    // 1025-byte versioned path exceeds the 1024-byte PathTable limit and falls back.
    let uncacheable_versioned =
        block_on(cache.admit_committed("q".repeat(1025), Some("v1".into()), pieces));
    assert_eq!(uncacheable_versioned.size(), payload.len() as u64);
    assert_eq!(
        uncacheable_versioned.try_read_memory(0..payload.len() as u64),
        None
    );
    assert_eq!(
        block_on(uncacheable_versioned.read(0..payload.len() as u64, None)).unwrap(),
        payload
    );
    assert_eq!(source.get_count(), 2);
}

#[cfg(not(feature = "shuttle"))]
#[test]
fn admit_committed_multi_piece_preserves_alignment_across_blocks_and_ignores_empty_pieces() {
    let mib = crate::cache::BLOCK_SIZE_U64;
    let total_len = (2 * mib + 37) as usize;
    let expected = Bytes::from(
        (0..total_len)
            .map(|i| ((i * 13 + 7) % 251) as u8)
            .collect::<Vec<_>>(),
    );
    let pieces = [
        Bytes::new(),
        expected.slice(0..137),
        Bytes::new(),
        expected.slice(137..mib as usize + 519),
        expected.slice(mib as usize + 519..mib as usize + 4096 + 17),
        Bytes::new(),
        expected.slice(mib as usize + 4096 + 17..2 * mib as usize + 1),
        expected.slice(2 * mib as usize + 1..),
        Bytes::new(),
    ];
    let source = TestStorage::bytes(expected.clone());
    let cache = RemoteCache::builder(Arc::<TestStorage>::clone(&source))
        .with_memory_capacity(8 << 20)
        .build()
        .unwrap();

    for version in [Some("v1".to_owned()), None] {
        let file = block_on(cache.admit_committed(
            "dir/chunked.bin",
            version.clone(),
            pieces.iter().cloned(),
        ));
        assert_eq!(file.path(), "dir/chunked.bin");
        assert_eq!(file.version(), version.as_deref());
        assert_eq!(file.size(), expected.len() as u64);

        for range in [
            13..5000,
            mib - 513..mib + 4111,
            2 * mib - 77..2 * mib + 37,
            0..expected.len() as u64,
        ] {
            let want = expected.slice(range.start as usize..range.end as usize);
            let want_align = (range.start % crate::PAGE_SIZE_U64) as usize;
            let mem = file.try_read_memory(range.clone()).unwrap();
            assert_eq!(mem, want);
            assert_eq!(mem.as_ptr() as usize % crate::PAGE_SIZE, want_align);
            let read = block_on(file.read(range, None)).unwrap();
            assert_eq!(read, want);
            assert_eq!(read.as_ptr() as usize % crate::PAGE_SIZE, want_align);
        }
    }
    assert_eq!(source.get_count(), 0);
}

#[test]
fn empty_payload_and_piece_overflow_both_replace_resident_bytes() {
    #[cfg(feature = "shuttle")]
    use shuttle::future::block_on;

    TestSchedule::once(|| {
        let source = TestStorage::new(|_, _, _| panic!("admission must not fetch bytes"));
        let cache = RemoteCache::builder(source)
            .with_memory_capacity(4 << 20)
            .build()
            .unwrap();
        for count in [0, 16_385] {
            let old = block_on(cache.admit_committed(
                "file",
                Some("old".into()),
                [Bytes::from_static(b"old")],
            ));
            assert_eq!(old.try_read_memory(0..3), Some(Bytes::from_static(b"old")));
            let pieces = std::iter::repeat_n(Bytes::from_static(b"x"), count);
            let new = block_on(cache.admit_committed("file", Some("new".into()), pieces));
            assert_eq!(new.size(), count as u64);
            assert_eq!(old.try_read_memory(0..3), None);
            assert_eq!(new.try_read_memory(0..1), None);
            #[cfg(any(unix, feature = "object-store"))]
            assert_eq!(
                cache
                    .inner
                    .cache_store
                    .local_cache()
                    .unwrap()
                    .known_size(b"file"),
                Some(count as u64)
            );
        }
    });
}

#[cfg(not(feature = "shuttle"))]
#[test]
fn admit_committed_caps_retained_pieces_and_falls_back_cleanly() {
    struct TrackedByte {
        byte: [u8; 1],
        live: Arc<AtomicUsize>,
    }
    impl AsRef<[u8]> for TrackedByte {
        fn as_ref(&self) -> &[u8] {
            &self.byte
        }
    }
    impl Drop for TrackedByte {
        fn drop(&mut self) {
            self.live.fetch_sub(1, Ordering::AcqRel);
        }
    }

    let cap = AdmittedPieces::MAX_ADMITTED_PIECES;
    let over_count = cap + 8;
    let expected: Bytes = (0..over_count)
        .map(|i| ((i * 7 + 3) % 251) as u8)
        .collect::<Vec<_>>()
        .into();
    let source = TestStorage::bytes(expected.clone());
    let cache = RemoteCache::builder(Arc::<TestStorage>::clone(&source))
        .with_memory_capacity(4 << 20)
        .build()
        .unwrap();

    // Exactly MAX_ADMITTED_PIECES non-empty pieces (plus empties) admits to memory with zero GETs.
    let exact_iter = (0..cap).flat_map(|i| [Bytes::new(), expected.slice(i..i + 1)]);
    let v1 = block_on(cache.admit_committed("capped-pieces", Some("v1".into()), exact_iter));
    assert_eq!(v1.size(), cap as u64);
    assert_eq!(
        v1.try_read_memory(0..cap as u64),
        Some(expected.slice(0..cap))
    );
    assert_eq!(source.get_count(), 0);

    // Exceeding the cap drops retained pieces before pulling the next piece, displaces v1, and
    // falls back to RemoteStorage::get with the full summed size.
    let (live, peak_live, live_after_cap) = (
        Arc::new(AtomicUsize::new(0)),
        Arc::new(AtomicUsize::new(0)),
        Arc::new(AtomicUsize::new(usize::MAX)),
    );
    let tracked = (0..over_count).map({
        let (live, peak, after_cap, data) = (
            Arc::clone(&live),
            Arc::clone(&peak_live),
            Arc::clone(&live_after_cap),
            expected.clone(),
        );
        move |i| {
            if i == cap + 1 {
                after_cap.store(live.load(Ordering::Acquire), Ordering::Release);
            }
            let now = live.fetch_add(1, Ordering::AcqRel) + 1;
            peak.fetch_max(now, Ordering::AcqRel);
            Bytes::from_owner(TrackedByte {
                byte: [data[i]],
                live: Arc::clone(&live),
            })
        }
    });

    let v2 = block_on(cache.admit_committed("capped-pieces", Some("v2".into()), tracked));
    assert_eq!(live.load(Ordering::Acquire), 0);
    assert_eq!(peak_live.load(Ordering::Acquire), cap + 1);
    assert_eq!(live_after_cap.load(Ordering::Acquire), 0);
    assert_eq!(v1.try_read_memory(0..cap as u64), None);
    assert_eq!(v2.size(), over_count as u64);
    assert_eq!(v2.try_read_memory(0..v2.size()), None);
    assert_eq!(source.get_count(), 0);
    assert_eq!(block_on(v2.read(0..v2.size(), None)).unwrap(), expected);
    assert_eq!(source.get_count(), 1);
}

#[cfg(all(unix, not(feature = "shuttle")))]
#[test]
fn shared_client_releases_each_committed_piece_before_the_next() {
    let dir = tempfile::tempdir().unwrap();
    let source = TestStorage::bytes(Bytes::new());
    let build = || {
        RemoteCache::builder(Arc::<TestStorage>::clone(&source))
            .with_memory_capacity(1 << 20)
            .with_disk_file(dir.path().join("cache"), 4 << 20)
            .with_direct_io(false)
            .with_multiprocess_sharing()
            .build()
            .unwrap()
    };
    let _owner = build();
    let client = build();
    assert!(client.inner.local_cache().is_none());

    let piece = Bytes::from(vec![1; 4096]);
    let pieces = (0..3).map(|_| {
        assert!(piece.is_unique());
        piece.clone()
    });
    let file = block_on(client.admit_committed("file", Some("v1".into()), pieces));
    assert_eq!(file.size(), 3 * 4096);
    assert!(piece.is_unique());
    assert_eq!(source.get_count(), 0);
}

#[cfg(not(feature = "shuttle"))]
#[test]
fn admit_committed_respects_bypass_and_discard_policies() {
    let payload = Bytes::from_static(b"uncached-write");
    for admit in [Admit::Bypass, Admit::Discard] {
        let source = TestStorage::bytes(payload.clone());
        let cache = RemoteCache::builder(Arc::<TestStorage>::clone(&source))
            .with_memory_capacity(4 << 20)
            .with_placement_policy(move |sizes| FixedPlacementPolicy::new(sizes, admit))
            .build()
            .unwrap();

        let file =
            block_on(cache.admit_committed("ephemeral", Some("v1".into()), [payload.clone()]));
        assert_eq!(source.get_count(), 0);
        assert_eq!(file.try_read_memory(0..payload.len() as u64), None);
        assert_eq!(
            block_on(file.read(0..payload.len() as u64, None)).unwrap(),
            payload
        );
        assert_eq!(source.get_count(), 1);
    }
}

#[cfg(all(unix, not(feature = "shuttle")))]
#[test]
fn admit_committed_to_disk_and_spillover_persist_across_restart() {
    let mib = crate::cache::BLOCK_SIZE_U64;
    let disk_payload = Bytes::from((0u32..8192).map(|i| (i % 251) as u8).collect::<Vec<_>>());
    let spill_payload = Bytes::from(
        (0..(2 * mib + 37) as usize)
            .map(|i| ((i * 5 + 11) % 251) as u8)
            .collect::<Vec<_>>(),
    );

    // 1. Direct Admit::Disk admission persists across restart with zero GETs.
    {
        let dir = tempfile::tempdir().unwrap();
        let source = TestStorage::bytes(disk_payload.clone());
        let build = || {
            RemoteCache::builder(Arc::<TestStorage>::clone(&source))
                .with_memory_capacity(4 << 20)
                .with_disk_file(dir.path().join("cache"), 8 << 20)
                .with_log_file(dir.path().join("log"))
                .with_placement_policy(|sizes| FixedPlacementPolicy::new(sizes, Admit::Disk))
                .build()
                .unwrap()
        };
        {
            let cache = build();
            let file = block_on(cache.admit_committed(
                "persisted-disk",
                Some("v1".into()),
                [disk_payload.clone()],
            ));
            assert_eq!(file.try_read_memory(0..disk_payload.len() as u64), None);
            cache
                .inner
                .cache_store()
                .local_cache()
                .unwrap()
                .wait_for_disk_writes();
        }
        let reopened = build();
        let file = reopened.open(
            "persisted-disk",
            Some("v1".into()),
            disk_payload.len() as u64,
        );
        let bytes = block_on(file.read(17..5000, None)).unwrap();
        assert_eq!(bytes, disk_payload.slice(17..5000));
        assert_eq!(bytes.as_ptr() as usize % crate::PAGE_SIZE, 17);
        assert_eq!(source.get_count(), 0);
    }

    // 2. Memory-full spillover under default ClockPolicy persists across restart with zero GETs.
    {
        let dir = tempfile::tempdir().unwrap();
        let source = TestStorage::bytes(spill_payload.clone());
        let build = || {
            RemoteCache::builder(Arc::<TestStorage>::clone(&source))
                .with_memory_capacity(1 << 20)
                .with_disk_file(dir.path().join("cache"), 8 << 20)
                .with_log_file(dir.path().join("log"))
                .build()
                .unwrap()
        };
        {
            let cache = build();
            // 3 blocks into 1 MiB memory forces eviction/spillover to disk under ClockPolicy.
            let file =
                block_on(cache.admit_committed("persisted-spill", None, [spill_payload.clone()]));
            // Wait for background disk writes to flush all evicted/spilled blocks.
            cache
                .inner
                .cache_store()
                .local_cache()
                .unwrap()
                .wait_for_disk_writes();
            // Verify all 3 blocks are readable before restart with zero GETs.
            let full = block_on(file.read(0..spill_payload.len() as u64, None)).unwrap();
            assert_eq!(full, spill_payload);
            assert_eq!(source.get_count(), 0);
            // Admit a 4th block to evict `persisted-spill`'s remaining memory-resident block
            // to disk before restart (dropping `cache` drains queued disk writes only).
            let _evict = block_on(cache.admit_committed(
                "evictor",
                Some("v1".into()),
                [Bytes::from(vec![0xFFu8; mib as usize])],
            ));
            cache
                .inner
                .cache_store()
                .local_cache()
                .unwrap()
                .wait_for_disk_writes();
        }
        let reopened = build();
        let file = reopened.open("persisted-spill", None, spill_payload.len() as u64);
        let bytes = block_on(file.read(0..spill_payload.len() as u64, None)).unwrap();
        assert_eq!(bytes, spill_payload);
        assert_eq!(source.get_count(), 0);
    }

    // Replacing a persisted version via `admit_committed` (even when `v2` was already committed in
    // memory by a prior read before `<log>` flushed) must durably retire `v1`'s disk blocks so
    // neither an unscheduled crash nor FIFO path eviction before restart can resurrect `v1`.
    {
        let dir = tempfile::tempdir().unwrap();
        let disk_path = dir.path().join("retire-on-admit.cache");
        let log_path = dir.path().join("retire-on-admit.log");
        let fallback_v1 = Bytes::from_static(b"remote-v1-fallback");
        let admitted_v1 = Bytes::from_static(b"cached-v1-stale!!!");
        let admitted_v2 = Bytes::from_static(b"cached-v2-fresh!!!");
        let source = TestStorage::bytes(admitted_v2.clone());
        let build = |admit: Admit| {
            RemoteCache::builder(Arc::<TestStorage>::clone(&source))
                .with_memory_capacity(mib)
                .with_disk_file(&disk_path, 4 * mib)
                .with_log_file(&log_path)
                .with_max_tracked_paths(2)
                .with_placement_policy(move |sizes| FixedPlacementPolicy::new(sizes, admit))
                .build()
                .unwrap()
        };
        {
            let cache = build(Admit::Disk);
            drop(block_on(cache.admit_committed(
                "target",
                Some("v1".into()),
                [admitted_v1.clone()],
            )));
            cache
                .inner
                .cache_store()
                .local_cache()
                .unwrap()
                .wait_for_disk_writes();
            block_on(cache.shutdown()).unwrap();
        }
        // Confirm `v1` genuinely persisted to `<log>` and serves warm with zero remote GETs.
        {
            let warm = build(Admit::Memory);
            let file_v1 = warm.open("target", Some("v1".into()), admitted_v1.len() as u64);
            assert_eq!(
                block_on(file_v1.read(0..admitted_v1.len() as u64, None)).unwrap(),
                admitted_v1
            );
            assert_eq!(source.get_count(), 0, "persisted v1 must replay warm");

            // Read `v2` into memory (committing `v2` into `PathTable` without flushing `<log>`),
            // then call matching `admit_committed("target", Some("v2"))`: `resolve_for_write`
            // must still retire `v1` from `<log>` and flush its `Free` immediately.
            let file_v2 = warm.open("target", Some("v2".into()), admitted_v2.len() as u64);
            assert_eq!(
                block_on(file_v2.read(0..admitted_v2.len() as u64, None)).unwrap(),
                admitted_v2
            );
            assert_eq!(source.get_count(), 1);
            drop(block_on(warm.admit_committed(
                "target",
                Some("v2".into()),
                [admitted_v2],
            )));
            // Overflow `max_tracked_paths = 2` and drop without `shutdown()` so only the eager
            // `Free` flush prevents `<log>` from replaying `v1` on same-boot reopen.
            for filler in ["filler-a", "filler-b", "filler-c"] {
                drop(block_on(warm.admit_committed(
                    filler,
                    Some("v1".into()),
                    [Bytes::from_static(b"filler")],
                )));
            }
        }
        let fallback_source = TestStorage::bytes(fallback_v1.clone());
        let reopened = RemoteCache::builder(Arc::<TestStorage>::clone(&fallback_source))
            .with_memory_capacity(mib)
            .with_disk_file(&disk_path, 4 * mib)
            .with_log_file(&log_path)
            .with_max_tracked_paths(2)
            .with_placement_policy(|sizes| FixedPlacementPolicy::new(sizes, Admit::Disk))
            .build()
            .unwrap();
        let reopened_v1 = reopened.open("target", Some("v1".into()), admitted_v1.len() as u64);
        assert_eq!(
            block_on(reopened_v1.read(0..fallback_v1.len() as u64, None)).unwrap(),
            fallback_v1,
            "retired v1 disk blocks must not resurrect after matching admit_committed + FIFO eviction"
        );
        assert_eq!(fallback_source.get_count(), 1);
    }
}

#[cfg(feature = "shuttle")]
#[test]
fn concurrent_admit_committed_races_remote_file_read_safely() {
    use shuttle::future::block_on;

    use crate::io::sync::thread;
    use crate::io::test_schedule::TestSchedule;

    let mib = crate::cache::BLOCK_SIZE_U64;
    let payload = Bytes::from(
        (0..(mib + 4096 + 73) as usize)
            .map(|i| ((i * 11 + 5) % 251) as u8)
            .collect::<Vec<_>>(),
    );
    let len = payload.len() as u64;
    let read_start = mib - 317;
    let expected = payload.slice(read_start as usize..);

    TestSchedule::iterations(64, move || {
        let source = TestStorage::split_bytes(payload.clone());
        let cache = RemoteCache::builder(source)
            .with_memory_capacity(4 << 20)
            .build()
            .unwrap();

        let writer_cache = cache.clone();
        let writer_pieces = [
            Bytes::new(),
            payload.slice(0..513),
            Bytes::new(),
            payload.slice(513..mib as usize + 19),
            payload.slice(mib as usize + 19..),
        ];
        let writer = thread::spawn(move || {
            block_on(writer_cache.admit_committed("raced/object", Some("v1".into()), writer_pieces))
        });

        let reader_cache = cache;
        let expected_read = expected.clone();
        let reader = thread::spawn(move || {
            let file = reader_cache.open("raced/object", Some("v1".into()), len);
            let bytes = block_on(file.read(read_start..len, None)).unwrap();
            assert_eq!(bytes, expected_read);
            assert_eq!(
                bytes.as_ptr() as usize % crate::PAGE_SIZE,
                (read_start % crate::PAGE_SIZE_U64) as usize
            );
        });

        let admitted = writer.join().unwrap();
        reader.join().unwrap();
        assert_eq!(admitted.size(), len);
        assert_eq!(admitted.try_read_memory(0..len), Some(payload.clone()));
    });
}
