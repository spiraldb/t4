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

    for version in ["v1".into(), ObjectVersion::Immutable] {
        // Single-block object.
        let file =
            block_on(cache.admit_committed("dir/single.bin", version.clone(), [single.clone()]));
        assert_eq!(file.path(), "dir/single.bin");
        assert_eq!(file.object_version().as_tag(), version.as_tag());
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

        if version.as_tag().is_some() {
            // A repeat must skip every resident block before the policy sees the write.
            let repeat =
                block_on(cache.admit_committed("dir/multi.bin", version.clone(), [multi.clone()]));
            assert_eq!(repeat.version_hint.get(), multi_file.version_hint.get());
        }

        // 0-byte object: zero blocks, zero GETs, out-of-bounds on nonempty read.
        let empty = block_on(cache.admit_committed("dir/empty.bin", version, std::iter::empty()));
        assert_eq!(empty.size(), 0);
        assert_eq!(empty.try_read_memory(0..1), None);
        assert!(block_on(empty.read(0..1, None)).is_err());
    }

    assert_eq!(source.get_count(), 0);

    // PlacementPolicy::on_write must observe unprefixed paths even for immutable files.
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

#[cfg(not(feature = "shuttle"))]
#[test]
fn tagged_commit_fills_only_the_missing_block() {
    let block = crate::cache::BLOCK_SIZE_U64;
    let bytes = Bytes::from(vec![7; block as usize + 1]);
    let source = TestStorage::bytes(bytes.clone());
    let writes = Arc::new(Mutex::new(Vec::new()));
    let cache = RemoteCache::builder(Arc::<TestStorage>::clone(&source))
        .with_memory_capacity(4 * block)
        .with_placement_policy({
            let writes = Arc::clone(&writes);
            move |sizes| WriteRecordingPlacement {
                inner: FixedPlacementPolicy::new(sizes, Admit::Memory),
                writes,
            }
        })
        .build()
        .unwrap();
    let file = cache.open("p", "v1", block + 1);
    assert_eq!(block_on(file.read(0..1, None)).unwrap(), bytes.slice(..1));
    assert_eq!(file.try_read_memory(0..1), Some(bytes.slice(..1)));
    let id = file.version_hint.get().unwrap();
    let admitted = block_on(cache.admit_committed("p", "v1", [bytes.clone()]));
    assert_eq!(admitted.version_hint.get(), Some(id));
    assert_eq!(admitted.try_read_memory(0..block + 1), Some(bytes));
    assert_eq!(source.get_count(), 1);
    assert_eq!(
        *writes.lock().unwrap(),
        [RecordedWrite {
            path: b"p".to_vec(),
            file_size: block + 1,
            block_index: 1,
        }]
    );
}

#[test]
fn same_size_commits_replace_memory_for_immutable_paths_and_changed_tags() {
    #[cfg(feature = "shuttle")]
    use shuttle::future::block_on;

    TestSchedule::once(|| {
        let source = TestStorage::new(|_, _, _| panic!("unexpected remote read"));
        let cache = RemoteCache::builder(source)
            .with_memory_capacity(2 << 20)
            .build()
            .unwrap();
        for (before, version) in [
            ("v1".into(), "v2".into()),
            (ObjectVersion::Immutable, ObjectVersion::Immutable),
        ] {
            let old = block_on(cache.admit_committed("p", before, [Bytes::from_static(b"old")]));
            let pinned = old.try_read_memory(0..3).unwrap();
            let new =
                block_on(cache.admit_committed("p", version.clone(), [Bytes::from_static(b"new")]));
            assert_ne!(
                old.version_hint.get().unwrap(),
                new.version_hint.get().unwrap()
            );
            assert_eq!(new.try_read_memory(0..3).unwrap(), "new");
            if version == ObjectVersion::Immutable {
                assert_eq!(block_on(old.read(0..3, None)).unwrap(), "new");
            } else {
                assert!(old.try_read_memory(0..3).is_none());
            }
            assert_eq!(pinned, "old");
            drop(pinned);
            #[cfg(any(feature = "shuttle", feature = "simulation", feature = "__fuzz"))]
            assert_eq!(cache.check_at_rest().unwrap().len(), 1);
        }
    });
}

#[cfg(not(feature = "shuttle"))]
#[test]
fn committed_mode_changes_retire_both_resident_namespaces() {
    let source = TestStorage::versioned_table();
    let cache = source.builder().build().unwrap();
    let local = cache.inner.local_cache().unwrap();
    let admit = |version, bytes| {
        block_on(cache.admit_committed("file", version, [Bytes::from_static(bytes)]))
    };
    let tagged = admit("".into(), b"efgh");
    let immutable = admit(ObjectVersion::Immutable, b"abcd");
    assert!(tagged.try_read_memory(0..4).is_none());
    assert_eq!(immutable.try_read_memory(0..4).unwrap(), "abcd");
    let tagged = admit("".into(), b"efgh");
    assert!(immutable.try_read_memory(0..4).is_none());
    assert_eq!(tagged.try_read_memory(0..4).unwrap(), "efgh");

    // An independent read restores the immutable key beside the empty tag.
    assert_eq!(block_on(immutable.read(0..4, None)).unwrap(), "abcd");
    assert_eq!(local.tracked_paths_len(), 2);
    let repeated = admit("".into(), b"efgh");
    assert_eq!(repeated.version_hint.get(), tagged.version_hint.get());
    assert!(immutable.try_read_memory(0..4).is_none());
    assert_eq!(block_on(immutable.read(0..4, None)).unwrap(), "abcd");
    let opened = cache.open("file", ObjectVersion::Uncached, 4);
    assert!(opened.try_read_memory(0..4).is_none());
    assert_eq!(block_on(opened.read(0..4, None)).unwrap(), "abcd");
    assert_eq!(source.get_count(), 3);
    assert_eq!(local.tracked_paths_len(), 2);
    let direct = admit(ObjectVersion::Uncached, b"abcd");
    assert_eq!(local.tracked_paths_len(), 0);
    for file in [tagged, immutable, direct] {
        assert!(file.try_read_memory(0..4).is_none());
    }
    assert_eq!(
        admit(ObjectVersion::Immutable, b"next")
            .try_read_memory(0..4)
            .unwrap(),
        "next"
    );
}

#[cfg(all(unix, not(feature = "shuttle")))]
#[test]
fn same_size_commits_replace_disk_blocks_and_replay_only_the_new_bytes() {
    for (before, version) in [
        ("v1".into(), "v2".into()),
        (ObjectVersion::Immutable, ObjectVersion::Immutable),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let source = TestStorage::new(|_, _, _| panic!("unexpected remote read"));
        let build = || {
            source
                .disk_builder(&dir)
                .with_placement_policy(|sizes| FixedPlacementPolicy::new(sizes, Admit::Disk))
                .build()
                .unwrap()
        };
        {
            let cache = build();
            let old = block_on(cache.admit_committed("p", before, [Bytes::from_static(b"old")]));
            cache.inner.local_cache().unwrap().wait_for_disk_writes();
            assert_eq!(block_on(old.read(0..3, None)).unwrap(), "old");
            let new =
                block_on(cache.admit_committed("p", version.clone(), [Bytes::from_static(b"new")]));
            assert_ne!(
                old.version_hint.get().unwrap(),
                new.version_hint.get().unwrap()
            );
            assert_eq!(block_on(new.read(0..3, None)).unwrap(), "new");
            if version == ObjectVersion::Immutable {
                assert_eq!(block_on(old.read(0..3, None)).unwrap(), "new");
            } else {
                assert!(old.try_read_memory(0..3).is_none());
            }
            #[cfg(any(feature = "simulation", feature = "__fuzz"))]
            assert_eq!(cache.check_at_rest().unwrap().len(), 1);
            block_on(cache.shutdown()).unwrap();
        }
        #[cfg(feature = "object-store")]
        {
            let log =
                ObjectCache::replay_log(&dir.path().join("log"), &dir.path().join("cache"), 8)
                    .unwrap();
            assert_eq!(log.versions().len(), 1);
            assert_eq!(log.versions()[0].blocks().len(), 1);
        }
        let reopened = build();
        let file = reopened.open("p", version, 3);
        assert_eq!(block_on(file.read(0..3, None)).unwrap(), "new");
        assert_eq!(source.get_count(), 0);
    }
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
            block_on(cache.admit_committed(path, tag, [Bytes::from(vec![byte])]))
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

    let v1 = block_on(cache.admit_committed("mutable", "v1", [Bytes::from_static(b"version-one")]));
    assert_eq!(
        v1.try_read_memory(0..11),
        Some(Bytes::from_static(b"version-one"))
    );

    let v2 = block_on(cache.admit_committed(
        "mutable",
        "v2",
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
    let v3 = block_on(cache.admit_committed("mutable", "v3", [Bytes::new(), Bytes::new()]));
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
    let uncacheable_immutable = block_on(cache.admit_committed(
        path_1024.clone(),
        ObjectVersion::Immutable,
        pieces.clone(),
    ));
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
    let cacheable_versioned = block_on(cache.admit_committed(path_1024, "v1", [payload.clone()]));
    assert_eq!(
        cacheable_versioned.try_read_memory(0..payload.len() as u64),
        Some(payload.clone())
    );
    assert_eq!(source.get_count(), 1);

    // 1025-byte versioned path exceeds the 1024-byte PathTable limit and falls back.
    let uncacheable_versioned = block_on(cache.admit_committed("q".repeat(1025), "v1", pieces));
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

    for version in ["v1".into(), ObjectVersion::Immutable] {
        let file = block_on(cache.admit_committed(
            "dir/chunked.bin",
            version.clone(),
            pieces.iter().cloned(),
        ));
        assert_eq!(file.path(), "dir/chunked.bin");
        assert_eq!(file.object_version().as_tag(), version.as_tag());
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
fn metadata_only_admission_keeps_matching_blocks_and_retires_other_versions() {
    #[cfg(feature = "shuttle")]
    use shuttle::future::block_on;

    TestSchedule::once(|| {
        let source = TestStorage::new(|_, _, _| panic!("admission must not fetch bytes"));
        let cache = RemoteCache::builder(source)
            .with_memory_capacity(4 << 20)
            .build()
            .unwrap();
        for count in [0usize, 16_385] {
            let original = Bytes::from(vec![b'x'; count.max(3)]);
            let old = block_on(cache.admit_committed("file", "v1", [original.clone()]));
            assert_eq!(old.try_read_memory(0..3), Some(original.slice(..3)));
            let pieces = || std::iter::repeat_n(Bytes::from_static(b"x"), count);
            let tag = if count == 0 {
                "v1"
            } else {
                let repeat = block_on(cache.admit_committed("file", "v1", pieces()));
                assert_eq!(repeat.version_hint.get(), old.version_hint.get());
                assert_eq!(repeat.try_read_memory(0..count as u64), Some(original));
                "v2"
            };
            let new = block_on(cache.admit_committed("file", tag, pieces()));
            assert_ne!(
                old.version_hint.get().unwrap(),
                new.version_hint.get().unwrap()
            );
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
                    .known_size(b"file", None),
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
    let v1 = block_on(cache.admit_committed("capped-pieces", "v1", exact_iter));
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

    let v2 = block_on(cache.admit_committed("capped-pieces", "v2", tracked));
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
    let file = block_on(client.admit_committed("file", "v1", pieces));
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

        let file = block_on(cache.admit_committed("ephemeral", "v1", [payload.clone()]));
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
            let file =
                block_on(cache.admit_committed("persisted-disk", "v1", [disk_payload.clone()]));
            assert_eq!(file.try_read_memory(0..disk_payload.len() as u64), None);
            cache
                .inner
                .cache_store()
                .local_cache()
                .unwrap()
                .wait_for_disk_writes();
        }
        let reopened = build();
        let file = reopened.open("persisted-disk", "v1", disk_payload.len() as u64);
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
            let file = block_on(cache.admit_committed(
                "persisted-spill",
                ObjectVersion::Immutable,
                [spill_payload.clone()],
            ));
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
                "v1",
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
        let file = reopened.open(
            "persisted-spill",
            ObjectVersion::Immutable,
            spill_payload.len() as u64,
        );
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
                "v1",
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
            let file_v1 = warm.open("target", "v1", admitted_v1.len() as u64);
            assert_eq!(
                block_on(file_v1.read(0..admitted_v1.len() as u64, None)).unwrap(),
                admitted_v1
            );
            assert_eq!(source.get_count(), 0, "persisted v1 must replay warm");

            // The read puts v2 in memory. The next write must flush the Free record for v1.
            let file_v2 = warm.open("target", "v2", admitted_v2.len() as u64);
            assert_eq!(
                block_on(file_v2.read(0..admitted_v2.len() as u64, None)).unwrap(),
                admitted_v2
            );
            assert_eq!(source.get_count(), 1);
            drop(block_on(warm.admit_committed(
                "target",
                "v2",
                [admitted_v2],
            )));
            // Overflow `max_tracked_paths = 2` and drop without `shutdown()` so only the eager
            // `Free` flush prevents `<log>` from replaying `v1` on same-boot reopen.
            for filler in ["filler-a", "filler-b", "filler-c"] {
                drop(block_on(warm.admit_committed(
                    filler,
                    "v1",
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
        let reopened_v1 = reopened.open("target", "v1", admitted_v1.len() as u64);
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
fn uncached_commit_retires_both_keys_before_a_reader_can_refill_either() {
    use shuttle::future::block_on;

    use crate::io::sync::thread;

    TestSchedule::iterations(64, || {
        let data = Arc::new(Mutex::new(Bytes::from_static(b"old")));
        let remote = Arc::clone(&data);
        let source = TestStorage::new(move |_, _, _| {
            let bytes = remote.lock().unwrap().clone();
            Ok(Box::pin(stream::iter([Ok(bytes)])))
        });
        let cache = RemoteCache::builder(source)
            .with_memory_capacity(4 << 20)
            .build()
            .unwrap();
        for version in ["".into(), ObjectVersion::Immutable] {
            let file = cache.open("p", version, 3);
            assert_eq!(block_on(file.read(0..3, None)).unwrap(), "old");
            assert_eq!(file.try_read_memory(0..3).unwrap(), "old");
        }
        *data.lock().unwrap() = Bytes::from_static(b"new");
        let tagged = cache.open("p", "", 3);
        let immutable = cache.open("p", ObjectVersion::Immutable, 3);
        let reader = thread::spawn(move || {
            // A refill must stage a read under the same lock as the two removals.
            for (first, second) in [(&immutable, &tagged), (&tagged, &immutable)] {
                if block_on(first.read(0..3, None)).unwrap() == "new" {
                    assert_eq!(block_on(second.read(0..3, None)).unwrap(), "new");
                }
            }
            (tagged, immutable)
        });
        block_on(cache.admit_committed("p", ObjectVersion::Uncached, [Bytes::from_static(b"new")]));
        let (tagged, immutable) = reader.join().unwrap();
        for file in [&tagged, &immutable] {
            assert_eq!(block_on(file.read(0..3, None)).unwrap(), "new");
        }
        assert_eq!(cache.check_at_rest().unwrap().len(), 2);
    });
}

#[cfg(feature = "shuttle")]
#[test]
fn uncached_commit_retires_resident_and_in_flight_reads_in_both_namespaces() {
    use shuttle::future::block_on;

    use crate::io::sync::Barrier;
    use crate::io::sync::thread;

    TestSchedule::iterations(32, || {
        // Both misses must stage a version before the commit can race their publication.
        let staged = Arc::new(Barrier::new(3));
        let ready = Arc::clone(&staged);
        let source = TestStorage::new(move |_, _, range| {
            let bytes = if range.end == 4 {
                ready.wait();
                Bytes::from_static(b"late")
            } else {
                Bytes::from_static(b"old")
            };
            Ok(Box::pin(stream::iter([Ok(bytes)])))
        });
        let cache = RemoteCache::builder(source)
            .with_memory_capacity(4 << 20)
            .build()
            .unwrap();
        let readers = ["".into(), ObjectVersion::Immutable].map(|version| {
            let resident = cache.open("p", version.clone(), 3);
            assert_eq!(block_on(resident.read(0..3, None)).unwrap(), "old");
            assert_eq!(resident.try_read_memory(0..3).unwrap(), "old");
            let miss = cache.open("p", version, 4);
            thread::spawn(move || {
                assert_eq!(block_on(miss.read(0..4, None)).unwrap(), "late");
                (resident, miss)
            })
        });
        staged.wait();
        block_on(cache.admit_committed("p", ObjectVersion::Uncached, [Bytes::from_static(b"new")]));
        for reader in readers {
            let (resident, miss) = reader.join().unwrap();
            assert!(resident.try_read_memory(0..3).is_none());
            assert!(miss.try_read_memory(0..4).is_none());
        }
        assert!(cache.check_at_rest().unwrap().is_empty());
    });
}

#[cfg(feature = "shuttle")]
#[test]
fn concurrent_commits_leave_only_the_last_cached_write_resident() {
    use shuttle::future::block_on;

    use crate::io::sync::thread;

    for (first, second) in [
        ("".into(), ObjectVersion::Immutable),
        ("".into(), ObjectVersion::Uncached),
        (ObjectVersion::Immutable, ObjectVersion::Uncached),
    ] {
        TestSchedule::iterations(32, move || {
            let source = TestStorage::new(|_, _, _| panic!("unexpected remote read"));
            let cache = RemoteCache::builder(source)
                .with_memory_capacity(2 << 20)
                .build()
                .unwrap();
            let old = block_on(cache.admit_committed("p", "old", [Bytes::from_static(b"old")]));
            let writer = cache.clone();
            let version = first.clone();
            let left = thread::spawn(move || {
                block_on(writer.admit_committed("p", version, [Bytes::from_static(b"one")]))
            });
            let right =
                block_on(cache.admit_committed("p", second.clone(), [Bytes::from_static(b"two")]));
            let left = left.join().unwrap();
            assert!(old.try_read_memory(0..3).is_none());
            let expected = match (left.try_read_memory(0..3), right.try_read_memory(0..3)) {
                (Some(bytes), None) if bytes == "one" => 1,
                (None, Some(bytes)) if second.is_cached() && bytes == "two" => 1,
                (None, None) if !second.is_cached() => 0,
                hits => panic!("unexpected resident writes: {hits:?}"),
            };
            assert_eq!(cache.check_at_rest().unwrap().len(), expected);
        });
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

        let (staged, lease) = cache
            .inner
            .local_cache()
            .unwrap()
            .resolve_provisional(b"raced/object", Some("v1"), len)
            .unwrap();
        assert!(lease.is_some());
        let writer_cache = cache.clone();
        let writer_pieces = [
            Bytes::new(),
            payload.slice(0..513),
            Bytes::new(),
            payload.slice(513..mib as usize + 19),
            payload.slice(mib as usize + 19..),
        ];
        let writer = thread::spawn(move || {
            block_on(writer_cache.admit_committed("raced/object", "v1", writer_pieces))
        });

        let reader_cache = cache;
        let expected_read = expected.clone();
        let reader = thread::spawn(move || {
            let file = reader_cache.open("raced/object", "v1", len);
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
        assert_eq!(admitted.version_hint.get(), Some(staged.version().id()));
        drop(lease);
        assert_eq!(admitted.try_read_memory(0..len), Some(payload.clone()));
    });
}

impl TestStorage {
    fn size_probe_source() -> Arc<Self> {
        Self::new(|path, version, range| {
            assert_eq!(path, "file");
            let bytes = match version {
                Some("v2") => Bytes::from_static(b"abcdef"),
                None => Bytes::from_static(b"data"),
                _ => panic!("unexpected version {version:?}"),
            };
            assert_eq!(range, 0..bytes.len() as u64);
            Ok(Box::pin(stream::iter([Ok(bytes)])))
        })
    }

    async fn verify_known_size(&self, owner: &RemoteCache, reader: &RemoteCache) {
        let v1 = "v1".into();
        let v2 = "v2".into();
        let long = ObjectVersion::Tag("x".repeat(PathTable::MAX_ETAG_LEN + 1));
        assert_eq!(reader.known_size("file", &v1).await, None);
        owner
            .admit_committed("file", "v1", [Bytes::from_static(b"tag")])
            .await;
        for cache in [owner, reader] {
            assert_eq!(cache.known_size("file", &v1).await, Some(3));
            for version in [
                &v2,
                &ObjectVersion::Immutable,
                &ObjectVersion::Uncached,
                &long,
            ] {
                assert_eq!(cache.known_size("file", version).await, None);
            }
        }
        assert!(self.gets.lock().unwrap().is_empty());

        // A stale size here limits the first fetch to three bytes.
        let size = reader.known_size("file", &v2).await.unwrap_or(6);
        let file = reader.open("file", "v2", size);
        assert_eq!(file.read(0..3, None).await.unwrap(), "abc");
        assert_eq!(owner.known_size("file", &v2).await, Some(6));
        assert_eq!(reader.known_size("file", &v1).await, None);
        assert_eq!(
            reader.open("file", "v2", 6).read(0..6, None).await.unwrap(),
            "abcdef"
        );
        assert_eq!(self.gets.lock().unwrap().len(), 1);
        self.verify_size_namespaces(owner, reader).await;
    }

    async fn verify_size_namespaces(&self, owner: &RemoteCache, reader: &RemoteCache) {
        let empty = ObjectVersion::Tag(String::new());
        let immutable = ObjectVersion::Immutable;
        let uncached = ObjectVersion::Uncached;
        let before = self.gets.lock().unwrap().len();
        owner
            .admit_committed("file", "", [Bytes::from_static(b"xy")])
            .await;
        assert_eq!(reader.known_size("file", &empty).await, Some(2));
        assert_eq!(reader.known_size("file", &immutable).await, None);
        let file = reader.open("file", immutable.clone(), 4);
        assert_eq!(file.read(0..4, None).await.unwrap(), "data");
        for cache in [owner, reader] {
            assert_eq!(cache.known_size("file", &empty).await, Some(2));
            assert_eq!(cache.known_size("file", &immutable).await, Some(4));
            assert_eq!(cache.known_size("file", &uncached).await, None);
        }
        owner
            .admit_committed("file", immutable.clone(), [Bytes::from_static(b"data")])
            .await;
        assert_eq!(reader.known_size("file", &empty).await, None);
        assert_eq!(reader.known_size("file", &immutable).await, Some(4));
        owner.admit_committed("file", uncached, []).await;
        assert_eq!(reader.known_size("file", &immutable).await, None);
        assert_eq!(self.gets.lock().unwrap().len(), before + 1);
    }
}

#[test]
fn known_size_matches_the_version_in_each_namespace() {
    #[cfg(feature = "shuttle")]
    use shuttle::future::block_on;

    TestSchedule::once(|| {
        let source = TestStorage::size_probe_source();
        let cache = RemoteCache::builder(Arc::<TestStorage>::clone(&source))
            .with_memory_capacity(2 << 20)
            .build()
            .unwrap();
        block_on(source.verify_known_size(&cache, &cache));
    });
}

#[cfg(all(unix, not(feature = "shuttle")))]
#[test]
fn known_size_queries_the_shared_owner_for_the_requested_version() {
    let dir = tempfile::tempdir().unwrap();
    let source = TestStorage::size_probe_source();
    let build = || {
        source
            .disk_builder(&dir)
            .with_multiprocess_sharing()
            .build()
            .unwrap()
    };
    let owner = build();
    let client = build();
    assert!(client.inner.local_cache().is_none());
    let connection = client.inner.cache_store().owner_connection().unwrap();
    let tag = "x".repeat(PathTable::MAX_ETAG_LEN);
    block_on(owner.admit_committed("limit", tag.clone(), [Bytes::from_static(b"x")]));
    assert_eq!(
        block_on(client.known_size("limit", &tag.clone().into())),
        Some(1)
    );
    let before = connection.socket_bytes().0;
    let over_limit = ObjectVersion::Tag(tag + "x");
    assert_eq!(block_on(client.known_size("limit", &over_limit)), None);
    assert_eq!(connection.socket_bytes().0, before);
    block_on(source.verify_known_size(&owner, &client));
}

#[cfg(all(unix, not(feature = "shuttle")))]
#[test]
fn shared_immutable_commit_replaces_old_disk_bytes_across_takeover() {
    let dir = tempfile::tempdir().unwrap();
    let source = TestStorage::bytes(Bytes::from_static(b"NEW!"));
    let build = || {
        source
            .disk_builder(&dir)
            .with_multiprocess_sharing()
            .with_placement_policy(|sizes| FixedPlacementPolicy::new(sizes, Admit::Disk))
            .build()
            .unwrap()
    };
    let owner = build();
    let client = build();
    let connection = client.inner.cache_store.owner_connection().unwrap();
    let version = ObjectVersion::Immutable;
    block_on(owner.admit_committed("file", version.clone(), [Bytes::from_static(b"OLD!")]));
    let local = owner.inner.local_cache().unwrap();
    local.wait_for_disk_writes();
    assert_eq!(block_on(owner.known_size("file", &version)), Some(4));

    let file =
        block_on(client.admit_committed("file", version.clone(), [Bytes::from_static(b"NEW!")]));
    assert_eq!(block_on(owner.known_size("file", &version)), None);
    assert_eq!(block_on(file.read(0..4, None)).unwrap(), "NEW!");
    local.wait_for_disk_writes();
    block_on(owner.shutdown()).unwrap();
    drop(owner);
    while !connection.owner_gone() {
        std::thread::yield_now();
    }
    assert_eq!(block_on(client.known_size("file", &version)), Some(4));
    assert!(client.inner.local_cache().is_some());
    assert_eq!(block_on(file.read(0..4, None)).unwrap(), "NEW!");
    assert_eq!(source.get_count(), 1);
}

#[cfg(all(unix, not(feature = "shuttle")))]
#[test]
fn shared_commits_keep_only_matching_tagged_blocks() {
    let dir = tempfile::tempdir().unwrap();
    let data = Bytes::from_static(b"NEW!");
    let source = TestStorage::bytes(data.clone());
    let build = || {
        source
            .disk_builder(&dir)
            .with_multiprocess_sharing()
            .with_placement_policy(|sizes| FixedPlacementPolicy::new(sizes, Admit::Memory))
            .build()
            .unwrap()
    };
    let owner = build();
    let client = build();
    assert!(client.inner.local_cache().is_none());
    let v1 = ObjectVersion::from("v1");
    let immutable = ObjectVersion::Immutable;
    let limit = "p".repeat(PathTable::MAX_PATH_LEN);
    let long_tag = "t".repeat(PathTable::MAX_ETAG_LEN + 1);
    for (path, version, bytes) in [
        ("same", v1.clone(), data.clone()),
        ("changed", "v2".into(), data.clone()),
        ("empty", v1.clone(), Bytes::new()),
        ("uncached", ObjectVersion::Uncached, data.clone()),
        ("immutable", immutable.clone(), data.clone()),
        (&limit, immutable.clone(), data.clone()),
        ("long-tag", long_tag.into(), data.clone()),
    ] {
        let keep = version == v1 && bytes.len() == 4;
        let old = if keep {
            data.clone()
        } else {
            Bytes::from_static(b"OLD!")
        };
        block_on(owner.admit_committed(path, v1.clone(), [old]));
        if path.len() < PathTable::MAX_PATH_LEN {
            let other = owner.open(path, immutable.clone(), 4);
            assert_eq!(block_on(other.read(0..4, None)).unwrap(), data);
            assert_eq!(block_on(owner.known_size(path, &immutable)), Some(4));
        }
        assert_eq!(block_on(owner.known_size(path, &v1)), Some(4));
        let before = source.get_count();
        let file = block_on(client.admit_committed(path, version, [bytes.clone()]));
        assert_eq!(file.size(), bytes.len() as u64);
        assert_eq!(
            block_on(owner.known_size(path, &v1)),
            keep.then_some(4),
            "{path}"
        );
        assert_eq!(block_on(owner.known_size(path, &immutable)), None, "{path}");
        if !bytes.is_empty() {
            assert_eq!(block_on(file.read(0..4, None)).unwrap(), bytes);
        }
        assert_eq!(
            source.get_count() - before,
            usize::from(!keep && !bytes.is_empty()),
            "{path}"
        );
    }
}

#[cfg(all(unix, not(feature = "shuttle")))]
#[test]
fn remote_shutdown_flushes_a_lost_oversized_abort_to_the_successor() {
    use crate::cache::cache_stores::CacheStoreFetch;

    let dir = tempfile::tempdir().unwrap();
    let source = TestStorage::bytes(Bytes::new());
    let build = || {
        source
            .disk_builder(&dir)
            .with_multiprocess_sharing()
            .build()
            .unwrap()
    };
    let owner = build();
    let client = build();
    let store = &client.inner.cache_store;
    let connection = store.owner_connection().unwrap();
    let policy = FetchRuns::default();
    let round = block_on(store.start_read(b"file", "v1", 4, 0..4, None, &policy))
        .unwrap()
        .unwrap();
    let mut work = block_on(round.plan_gets()).unwrap();
    let mut fetch = work.fetches.pop().unwrap();
    drop(owner);
    while !connection.owner_gone() {
        std::thread::yield_now();
    }
    block_on(fetch.abort_oversized(true));
    drop(fetch);
    drop(work);
    let role = store.shared_role().unwrap();
    assert!(role.unconfirmed_generation().is_some());

    let successor = build();
    let version = ObjectVersion::from("v1");
    block_on(successor.admit_committed("file", version.clone(), [Bytes::from_static(b"OLD!")]));
    assert_eq!(block_on(successor.known_size("file", &version)), Some(4));
    block_on(client.shutdown()).unwrap();
    assert!(role.unconfirmed_generation().is_none());
    assert_eq!(block_on(successor.known_size("file", &version)), None);
}
