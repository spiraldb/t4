#[cfg(feature = "simulation")]
use std::sync::atomic::AtomicBool;
use std::sync::mpsc;

use super::*;
use crate::cache::policy::IoPhase;

#[test]
fn read_ranges_future_stays_small() {
    let cache = TestStorage::versioned_table().builder().build().unwrap();
    let file = cache.open("file", "v1", 4);
    let size = size_of_val(&file.read_ranges(&[0..1, 2..3], None));
    assert!(
        size <= 128,
        "RemoteFile::read_ranges future occupies {size} bytes"
    );
}

#[test]
fn immutable_and_versioned_reads_use_distinct_keys() {
    let source = TestStorage::versioned_table();
    let builder = source.builder();
    assert!(format!("{builder:?}").starts_with("CacheBuilder"));
    let cache = builder.build().unwrap();
    assert!(format!("{cache:?}").starts_with("RemoteCache"));
    let immutable = cache.open("file", ObjectVersion::Immutable, 4);
    assert_eq!(immutable.path(), "file");
    assert_eq!(immutable.object_version().as_tag(), None);
    assert_eq!(immutable.size(), 4);
    assert!(format!("{immutable:?}").contains("RemoteFile"));
    let empty = cache.open("file", String::new(), 4);
    let nul = cache.open("file", "\0", 4);
    let v1 = cache.open("file", "v1", 4);
    let empty_path_immutable = cache.open("", ObjectVersion::Immutable, 4);
    let empty_path_versioned = cache.open("", String::new(), 4);
    assert_eq!(source.get_count(), 0);
    assert!(block_on(immutable.read(4..5, None)).is_err());
    for (file, expected) in [
        (&immutable, "abcd"),
        (&empty, "efgh"),
        (&nul, "mnop"),
        (&v1, "ijkl"),
        (&empty_path_immutable, "qrst"),
        (&empty_path_versioned, "uvwx"),
    ] {
        assert_eq!(file.try_read_memory(0..4), None);
        assert_eq!(block_on(file.read(0..4, None)).unwrap(), expected);
        assert_eq!(file.try_read_memory(1..9).unwrap(), &expected[1..]);
        assert_eq!(block_on(file.read(0..4, None)).unwrap(), expected);
    }
    assert_eq!(immutable.try_read_memory(0..4).unwrap(), "abcd");
    assert_eq!(
        source.recorded_versions(),
        [
            ("file".into(), None),
            ("file".into(), Some(String::new())),
            ("file".into(), Some("\0".into())),
            ("file".into(), Some("v1".into())),
            (String::new(), None),
            (String::new(), Some(String::new())),
        ]
    );
    assert!(block_on(cache.open("file", "unknown", 4).read(0..4, None)).is_err());

    block_on(cache.invalidate(""));
    assert!(empty_path_immutable.try_read_memory(0..4).is_none());
    assert!(empty_path_versioned.try_read_memory(0..4).is_none());
    assert_eq!(immutable.try_read_memory(0..4).unwrap(), "abcd");
}

#[test]
fn uncached_reads_fetch_each_bounded_range_without_a_tag() {
    let next = AtomicUsize::new(1);
    let source = TestStorage::new(move |path, version, range| {
        assert_eq!(path, "live");
        assert_eq!(version, None);
        assert_eq!(range, 13..5000);
        let byte = next.fetch_add(1, Ordering::Relaxed) as u8;
        Ok(Box::pin(stream::iter([Ok(Bytes::from(vec![
            byte;
            5000 - 13
        ]))])))
    });
    let cache = source.builder().build().unwrap();
    let opened = cache.open("live", ObjectVersion::Uncached, 5000);
    let admitted = block_on(cache.admit_committed(
        "live",
        ObjectVersion::Uncached,
        [
            Bytes::from(vec![0; 13]),
            Bytes::new(),
            Bytes::from(vec![0; 4987]),
        ],
    ));
    assert_eq!(source.get_count(), 0);
    for file in [opened, admitted] {
        assert_eq!(file.size(), 5000);
        assert_eq!(file.object_version(), &ObjectVersion::Uncached);
        assert_eq!(file.object_version().as_tag(), None);
        assert!(block_on(file.read(5000..5001, None)).is_err());
        for intent in [None, Some(ReadIntent::Warm)] {
            assert!(file.try_read_memory(13..5000).is_none());
            let expected = (source.get_count() + 1) as u8;
            let bytes = block_on(file.read(13..6000, intent)).unwrap();
            assert_eq!(bytes.as_ref(), vec![expected; 4987]);
            assert_eq!(bytes.as_ptr() as usize % crate::PAGE_SIZE, 13);
        }
    }
    assert_eq!(source.get_count(), 4);
    assert_eq!(cache.inner.local_cache().unwrap().tracked_paths_len(), 0);
}

#[test]
fn admit_committed_primes_the_hint_and_overwrites_retire_it() {
    let source = TestStorage::new(|_, _, _| Err("unexpected GET".into()));
    let cache = source.builder().build().unwrap();
    let admit = |tag: &str, bytes: &'static [u8]| {
        block_on(cache.admit_committed("file", tag, [Bytes::from_static(bytes)]))
    };
    let unread_payload = admit("v0", b"pre");
    assert!(unread_payload.version_hint.get().is_some());

    let first = admit("v1", b"old");
    assert_eq!(unread_payload.try_read_memory(0..3), None);
    assert_eq!(unread_payload.version_hint.get(), None);
    let first_id = first.version_hint.get().expect("v1 hint before any read");
    assert_eq!(first.try_read_memory(0..3).unwrap(), "old");
    assert_eq!(block_on(first.read(0..3, None)).unwrap(), "old");

    let second = admit("v2", b"new");
    let second_id = second.version_hint.get().expect("v2 hint before any read");
    assert_ne!(first_id, second_id);
    assert_eq!(first.try_read_memory(0..3), None);
    assert_eq!(first.version_hint.get(), None);
    assert_eq!(block_on(second.read(0..3, None)).unwrap(), "new");
    assert_eq!(second.try_read_memory(0..3).unwrap(), "new");

    let pieces = std::iter::repeat_n(
        Bytes::from_static(b"x"),
        AdmittedPieces::MAX_ADMITTED_PIECES + 1,
    );
    let metadata = block_on(cache.admit_committed("file", "v3", pieces));
    assert!(metadata.version_hint.get().is_some());
    assert_eq!(second.try_read_memory(0..3), None);

    let fourth = admit("v4", b"after");
    assert_eq!(metadata.try_read_memory(0..1), None);
    assert_eq!(metadata.version_hint.get(), None);
    assert_eq!(fourth.try_read_memory(0..5).unwrap(), "after");
    assert_eq!(source.get_count(), 0);
}

#[cfg(unix)]
#[test]
fn custom_placement_bypasses_cold_reads_without_a_version_id() {
    use crate::cache::cache_stores::ReadFallback;
    use crate::cache::policy::ClockPolicy;

    let source = TestStorage::new(|_, _, _| Err("unexpected GET".into()));
    let clock = source.builder().with_placement_policy(|sizes| {
        ClockPolicy::new(sizes.memory_chunks(), sizes.disk_chunks()).with_bypass_below(64 << 10)
    });
    let fixed = source
        .builder()
        .with_placement_policy(|sizes| FixedPlacementPolicy::new(sizes, Admit::Bypass));
    for (builder, bypass_warm) in [(clock, false), (fixed, true)] {
        let cache = builder.build().unwrap();
        let store = cache.inner.cache_store();
        let local = store.local_cache().unwrap();
        let next = local.next_version_id();
        let reads = FetchRuns::default();
        for intent in [None, Some(ReadIntent::Warm)] {
            let range = 137..137 + 4096;
            let start =
                block_on(store.start_read(b"file", "v1", 1 << 20, range.clone(), intent, &reads))
                    .unwrap();
            if intent.is_none() || bypass_warm {
                assert!(matches!(start, Err(ReadFallback::Bypass(r)) if r == range));
                assert_eq!(local.next_version_id(), next);
            } else {
                assert!(start.is_ok());
                assert_eq!(local.next_version_id(), next + 1);
            }
        }
    }
}

#[test]
fn bypassed_scan_preserves_hot_paths_in_a_bounded_cache() {
    let data = Bytes::from(vec![0x31; 1 << 20]);
    let size = data.len() as u64;
    let source = TestStorage::bytes(data.clone());
    let cache = source
        .builder()
        .with_memory_capacity(4 << 20)
        .with_bypass_below(16 * 1024)
        .with_max_tracked_paths(4)
        .build()
        .unwrap();
    let hot = ["hot_0", "hot_1"].map(|path| cache.open(path, "v1", size));
    for file in &hot {
        assert_eq!(block_on(file.read(0..size, None)).unwrap(), data);
    }
    for i in 0..16 {
        let file = cache.open(format!("cold_{i}"), "v1", size);
        assert_eq!(
            block_on(file.read(0..512, None)).unwrap(),
            data.slice(..512)
        );
        assert_eq!(
            block_on(cache.known_size(file.path(), file.object_version())),
            None
        );
    }
    assert_eq!(source.get_count(), 18);
    let stats = cache.stats();
    assert_eq!(stats.tracked_paths(), 2);
    assert_eq!(stats.remote_gets(), 18);
    assert_eq!(stats.remote_bytes_read(), 2 * size + 16 * 512);
    for file in hot {
        assert_eq!(file.try_read_memory(0..size).unwrap(), data);
        assert_eq!(block_on(file.read(0..size, None)).unwrap(), data);
    }
    assert_eq!(source.get_count(), 18);
}

#[test]
fn bypassed_version_preserves_the_resident_version() {
    let size = 1 << 20;
    let source = TestStorage::new(move |path, version, range| {
        assert_eq!(path, "data.parquet");
        let bytes = match version {
            Some("v1") => {
                assert_eq!(range, 0..size);
                Bytes::from(vec![1; size as usize])
            }
            Some("v2") => {
                assert_eq!(range, 0..512);
                Bytes::from(vec![2; 512])
            }
            _ => return Err("unexpected version".into()),
        };
        Ok(Box::pin(stream::iter([Ok(bytes)])))
    });
    let cache = source
        .builder()
        .with_bypass_below(16 * 1024)
        .build()
        .unwrap();
    let v1 = cache.open("data.parquet", "v1", size);
    let original = block_on(v1.read(0..size, None)).unwrap();
    let v2 = cache.open("data.parquet", "v2", size);
    assert_eq!(block_on(v2.read(0..512, None)).unwrap(), vec![2; 512]);
    assert_eq!(v1.try_read_memory(0..size).unwrap(), original);
    assert_eq!(
        block_on(cache.known_size(v1.path(), v1.object_version())),
        Some(size)
    );
    assert_eq!(
        block_on(cache.known_size(v2.path(), v2.object_version())),
        None
    );
    assert_eq!(source.get_count(), 2);
}

#[cfg(unix)]
#[test]
fn cold_bypass_skips_version_ids_and_preserves_disk_hits() {
    for (shared, intent, threshold) in [
        (false, None, 1024),
        (true, None, 1024),
        (false, Some(ReadIntent::Bypass), 0),
        (true, Some(ReadIntent::Bypass), 0),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let size = 4096;
        let source = TestStorage::bytes(Bytes::from(vec![2; size]));
        let disk = Bytes::from(vec![1; size]);
        {
            let seed = source
                .disk_builder(&dir)
                .with_placement_policy(|sizes| FixedPlacementPolicy::new(sizes, Admit::Disk))
                .build()
                .unwrap();
            for path in ["a", "b"] {
                block_on(seed.admit_committed(path, "v1", [disk.clone()]));
            }
            block_on(seed.shutdown()).unwrap();
        }
        let build = || {
            let builder = source
                .disk_builder(&dir)
                .with_max_tracked_paths(1)
                .with_bypass_below(threshold);
            if shared {
                builder.with_multiprocess_sharing()
            } else {
                builder
            }
            .build()
            .unwrap()
        };
        let owner = build();
        let client = shared.then(build);
        let reader = client.as_ref().unwrap_or(&owner);
        assert_eq!(reader.inner.local_cache().is_none(), shared);
        let cache = owner.inner.local_cache().unwrap();
        let next = cache.next_version_id();
        let cold = reader.open("cold", "v1", size as u64);
        for _ in 0..4 {
            assert_eq!(
                block_on(cold.read(4000..5000, intent)).unwrap(),
                vec![2; 96]
            );
        }
        assert_eq!(cache.next_version_id(), next);
        // Replay omits a. Each subsequent adoption evicts the other path.
        assert_eq!(cache.known_size(b"a", Some("v1")), None);
        for path in ["b", "a", "b"] {
            let file = reader.open(path, "v1", size as u64);
            assert_eq!(
                block_on(file.read(0..512, intent)).unwrap(),
                disk.slice(..512)
            );
            if intent == Some(ReadIntent::Bypass) {
                assert_eq!(
                    block_on(file.read(0..512, intent)).unwrap(),
                    disk.slice(..512)
                );
                assert_eq!(owner.stats().memory_used_bytes(), 0);
            }
        }
        assert_eq!(source.get_count(), 4);
        assert_eq!(cache.next_version_id(), next);
        if let Some(client) = client {
            block_on(client.shutdown()).unwrap();
        }
        block_on(owner.shutdown()).unwrap();
    }
}

#[cfg(unix)]
#[test]
fn bypass_reuses_both_tiers_and_fetches_only_the_cold_tail() {
    let dir = tempfile::tempdir().unwrap();
    let mib = crate::cache::BLOCK_SIZE_U64;
    let data = Bytes::from((0..3 * mib).map(|i| (i % 251) as u8).collect::<Vec<_>>());
    let source = TestStorage::bytes(data.clone());
    // Seed one disk block without a race with the eviction writer.
    {
        let seed = source
            .disk_builder(&dir)
            .with_memory_capacity(0)
            .build()
            .unwrap();
        let file = seed.open("mixed", "v1", 3 * mib);
        block_on(file.read(0..1, None)).unwrap();
        block_on(seed.shutdown()).unwrap();
    }
    let build = || {
        source
            .disk_builder(&dir)
            .with_multiprocess_sharing()
            .build()
            .unwrap()
    };
    let owner = build();
    let client = build();
    let file = owner.open("mixed", "v1", 3 * mib);
    block_on(file.read(mib..mib + 1, Some(ReadIntent::Warm))).unwrap();
    assert_eq!(owner.stats().disk_used_bytes(), mib);
    assert_eq!(file.try_read_memory(0..1), None);
    let end = 2 * mib + 17;
    let intent = Some(ReadIntent::Bypass);
    for reader in [&client, &owner] {
        let handle = reader.open("mixed", "v1", 3 * mib);
        let bytes = block_on(handle.read(13..end, intent)).unwrap();
        assert_eq!(bytes, data.slice(13..end as usize));
        assert_eq!(bytes.as_ptr() as usize % crate::PAGE_SIZE, 13);
        let ranges = [mib + 13..end, 13..41];
        let parts = block_on(handle.read_ranges(&ranges, intent)).unwrap();
        assert_eq!(parts.len(), ranges.len());
        for (part, range) in parts.iter().zip(ranges) {
            assert_eq!(part, &data.slice(range.start as usize..range.end as usize));
            assert_eq!(part.as_ptr() as usize % crate::PAGE_SIZE, 13);
        }
        assert_eq!(file.try_read_memory(0..1), None);
        assert!(file.try_read_memory(mib..mib + 1).is_some());
        assert_eq!(owner.stats().disk_used_bytes(), mib);
    }
    let gets = source.gets.lock().unwrap();
    assert_eq!(gets.len(), 6);
    for get in &gets[2..] {
        assert_eq!(get.range, 2 * mib..end);
        assert_eq!(get.version.as_deref(), Some("v1"));
    }
}

#[cfg(unix)]
#[test]
fn bypassed_shared_read_preserves_the_disk_version_across_restart() {
    let dir = tempfile::tempdir().unwrap();
    let original = Bytes::from(vec![1; 1 << 20]);
    let size = original.len() as u64;
    let source = TestStorage::bytes(Bytes::from(vec![2; original.len()]));
    let path = "data.parquet";
    {
        let cache = source
            .disk_builder(&dir)
            .with_placement_policy(|sizes| FixedPlacementPolicy::new(sizes, Admit::Disk))
            .build()
            .unwrap();
        block_on(cache.admit_committed(path, "v1", [original.clone()]));
        block_on(cache.shutdown()).unwrap();
    }
    let build = || {
        source
            .disk_builder(&dir)
            .with_bypass_below(16 * 1024)
            .with_multiprocess_sharing()
            .build()
            .unwrap()
    };
    {
        let owner = build();
        let client = build();
        assert!(client.inner.cache_store().owner_connection().is_some());
        let v2 = client.open(path, "v2", size);
        assert_eq!(block_on(v2.read(0..512, None)).unwrap(), vec![2; 512]);
        assert_eq!(block_on(client.known_size(path, &"v1".into())), Some(size));
        assert_eq!(block_on(owner.known_size(path, &"v2".into())), None);
        block_on(client.shutdown()).unwrap();
        block_on(owner.shutdown()).unwrap();
    }
    let reopened = build();
    let v1 = reopened.open(path, "v1", size);
    assert_eq!(block_on(v1.read(0..size, None)).unwrap(), original);
    assert_eq!(source.recorded_ranges(), [(path.into(), 0..512)]);
}

#[test]
fn failed_stale_read_preserves_warm_newer_version() {
    let v2 = Bytes::from(vec![0x22u8; 200]);
    let v2_for_source = v2.clone();
    let source = TestStorage::new(move |_, version, range| {
        if version != Some("v2") {
            return Err("version mismatch".into());
        }
        let slice = v2_for_source.slice(range.start as usize..range.end as usize);
        Ok(Box::pin(stream::iter([Ok(slice)])))
    });
    let cache = RemoteCache::builder(Arc::clone(&source) as Arc<dyn RemoteStorage>)
        .with_memory_capacity(2 << 20)
        .build()
        .unwrap();

    let rf_v2 = cache.open("obj", "v2", 200);
    assert_eq!(block_on(rf_v2.read(0..200, None)).unwrap(), v2);
    assert_eq!(source.get_count(), 1);

    let rf_v1 = cache.open("obj", "v1", 100);
    assert!(block_on(rf_v1.read(0..50, None)).is_err());
    assert_eq!(source.get_count(), 2);

    assert_eq!(rf_v2.try_read_memory(0..200), Some(v2.clone()));
    assert_eq!(block_on(rf_v2.read(0..200, None)).unwrap(), v2);
    assert_eq!(source.get_count(), 2);
}

#[cfg(unix)]
#[test]
fn shared_cache_preserves_immutable_keys_across_restart() {
    let dir = tempfile::tempdir().unwrap();
    let source = TestStorage::versioned_table();
    let build = || {
        source
            .disk_builder(&dir)
            .with_multiprocess_sharing()
            .with_placement_policy(|sizes| FixedPlacementPolicy::new(sizes, Admit::Disk))
            .build()
            .unwrap()
    };
    let cases = [
        ("file", ObjectVersion::Immutable, "abcd"),
        ("file", "".into(), "efgh"),
        ("other", ObjectVersion::Immutable, "1234"),
        ("other", "\0".into(), "5678"),
        ("", ObjectVersion::Immutable, "qrst"),
        ("", "".into(), "uvwx"),
    ];
    {
        let owner = build();
        let client = build();
        let connection = client.inner.cache_store().owner_connection().unwrap();
        for (path, version, expected) in &cases {
            assert_eq!(
                block_on(client.open(*path, version.clone(), 4).read(0..4, None)).unwrap(),
                *expected
            );
        }
        assert!(connection.socket_bytes().0 > 0);
        let store = owner.inner.cache_store();
        let cache = store.local_cache().unwrap();
        cache.wait_for_disk_writes();
        assert_eq!(cache.waiting_reads(), 0);
        assert_eq!(owner.stats().mode(), crate::CacheMode::SharedOwner);
        assert_eq!(client.stats().mode(), crate::CacheMode::SharedClient);
        assert_eq!(client.stats().remote_gets(), cases.len() as u64);
    }
    let again = build();
    assert_eq!(again.stats().tracked_paths(), cases.len());
    assert_eq!(
        again.stats().disk_used_bytes(),
        cases.len() as u64 * crate::cache::BLOCK_SIZE_U64
    );
    for (path, version, expected) in &cases {
        assert_eq!(
            block_on(again.open(*path, version.clone(), 4).read(0..4, None)).unwrap(),
            *expected
        );
    }
    assert_eq!(source.get_count(), cases.len());

    // An uncached commit on the owner retires only this path in both namespaces.
    block_on(again.admit_committed(
        "file",
        ObjectVersion::Uncached,
        [Bytes::from_static(b"abcd")],
    ));
    block_on(again.shutdown()).unwrap();
    drop(again);
    let reopened = build();
    for (path, version, expected) in cases {
        let file = reopened.open(path, version, 4);
        let before = source.get_count();
        assert_eq!(block_on(file.read(0..4, None)).unwrap(), expected);
        assert_eq!(source.get_count() - before, usize::from(path == "file"));
    }
}

#[test]
fn reads_preserve_page_offset_alignment_on_cached_and_fallback_paths() {
    let data = Bytes::from((0u32..8192).map(|i| (i % 251) as u8).collect::<Vec<_>>());
    let source = TestStorage::bytes(data.clone());
    let cache = RemoteCache::builder(Arc::<TestStorage>::clone(&source))
        .with_memory_capacity(4 << 20)
        .build()
        .unwrap();
    let offset = 13u64;
    let range = offset..5000;
    let expected = data.slice(range.start as usize..range.end as usize);

    // Cached immutable path: cold miss, warm hit, and try_read_memory.
    let cached = cache.open("aligned", ObjectVersion::Immutable, data.len() as u64);
    let cold = block_on(cached.read(range.clone(), None)).unwrap();
    assert_eq!(cold, expected);
    assert_eq!(cold.as_ptr() as usize % crate::PAGE_SIZE, offset as usize);
    let warm = block_on(cached.read(range.clone(), None)).unwrap();
    assert_eq!(warm, expected);
    assert_eq!(warm.as_ptr() as usize % crate::PAGE_SIZE, offset as usize);
    let mem = cached.try_read_memory(range.clone()).unwrap();
    assert_eq!(mem, expected);
    assert_eq!(mem.as_ptr() as usize % crate::PAGE_SIZE, offset as usize);
    assert_eq!(source.get_count(), 1);

    // 1024-byte immutable path exceeds the 1023-byte limit and falls back cleanly.
    let long_path = "a".repeat(1024);
    let uncacheable = cache.open(
        long_path.clone(),
        ObjectVersion::Immutable,
        data.len() as u64,
    );
    let fallback = block_on(uncacheable.read(range.clone(), None)).unwrap();
    assert_eq!(fallback, expected);
    assert_eq!(
        fallback.as_ptr() as usize % crate::PAGE_SIZE,
        offset as usize
    );
    assert_eq!(uncacheable.try_read_memory(range.clone()), None);
    assert_eq!(source.get_count(), 2);

    // Same 1024-byte path WITH a version still caches.
    let versioned_long = cache.open(long_path, "v1", data.len() as u64);
    let first = block_on(versioned_long.read(range.clone(), None)).unwrap();
    assert_eq!(first, expected);
    assert_eq!(first.as_ptr() as usize % crate::PAGE_SIZE, offset as usize);
    assert_eq!(
        versioned_long.try_read_memory(range.clone()),
        Some(expected.clone())
    );
    assert_eq!(source.get_count(), 3);

    // Admit::Bypass path also preserves page-offset alignment.
    let bypass_cache = RemoteCache::builder(Arc::<TestStorage>::clone(&source))
        .with_memory_capacity(4 << 20)
        .with_placement_policy(|sizes| FixedPlacementPolicy::new(sizes, Admit::Bypass))
        .build()
        .unwrap();
    let bypassed = bypass_cache.open("bypassed", ObjectVersion::Immutable, data.len() as u64);
    let bytes = block_on(bypassed.read(range, None)).unwrap();
    assert_eq!(bytes, expected);
    assert_eq!(bytes.as_ptr() as usize % crate::PAGE_SIZE, offset as usize);
    assert_eq!(source.get_count(), 4);
}

#[test]
fn short_and_oversized_remote_bodies_fail_fast() {
    let polls = Arc::new(AtomicUsize::new(0));
    let chunks = Arc::new(Mutex::new(vec![Bytes::from_static(b"ab")]));
    let source = TestStorage::scripted_chunks(Arc::clone(&chunks), Arc::clone(&polls));
    let cache = RemoteCache::builder(source)
        .with_memory_capacity(4 << 20)
        .build()
        .unwrap();
    // An immutable path over 1023 bytes forces a direct GET.
    let file = cache.open("x".repeat(1024), ObjectVersion::Immutable, 4);
    assert!(block_on(file.read(0..4, None)).is_err());
    assert_eq!(polls.load(Ordering::Relaxed), 1);
    assert_eq!(cache.stats().remote_bytes_read(), 2);

    // Oversized first chunk must fail without polling the trailing chunk.
    polls.store(0, Ordering::Relaxed);
    *chunks.lock().unwrap() = vec![
        Bytes::from_static(b"abcde"),
        Bytes::from_static(b"never-polled"),
    ];
    assert!(block_on(file.read(0..4, None)).is_err());
    assert_eq!(polls.load(Ordering::Relaxed), 1);
    assert_eq!(cache.stats().remote_gets(), 2);
    assert_eq!(cache.stats().remote_bytes_read(), 7);
}

struct RecordingPlacement {
    inner: FixedPlacementPolicy,
    paths: Arc<Mutex<Vec<Vec<u8>>>>,
}

impl PlacementPolicy for RecordingPlacement {
    fn on_memory_hit(&self, chunk: ChunkId, read: &BlockRead<'_>) {
        self.paths.lock().unwrap().push(read.path().to_vec());
        self.inner.on_memory_hit(chunk, read);
    }

    fn on_disk_hit(&self, chunk: ChunkId, read: &BlockRead<'_>) -> DiskHit {
        self.paths.lock().unwrap().push(read.path().to_vec());
        self.inner.on_disk_hit(chunk, read)
    }

    fn on_remote_read(&self, read: &BlockRead<'_>) -> Admit {
        self.paths.lock().unwrap().push(read.path().to_vec());
        self.inner.on_remote_read(read)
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

struct RecordingReads {
    inner: FetchRuns,
    plan_paths: Arc<Mutex<Vec<Vec<u8>>>>,
    io_paths: Arc<Mutex<Vec<Vec<u8>>>>,
}

impl ReadPolicy for RecordingReads {
    fn plan(&self, read: &LocatedRead<'_>) -> ReadPlan {
        self.plan_paths.lock().unwrap().push(read.path().to_vec());
        self.inner.plan(read)
    }

    fn on_io(&self, event: &IoEvent<'_>) {
        if let Io::Get { path, .. } = event.io() {
            self.io_paths.lock().unwrap().push(path.to_vec());
        }
        self.inner.on_io(event);
    }
}

#[test]
fn policies_observe_unprefixed_path_for_immutable_files() {
    let data = Bytes::from_static(b"hello world");
    let source = TestStorage::bytes(data.clone());
    let placement_paths = Arc::new(Mutex::new(Vec::new()));
    let plan_paths = Arc::new(Mutex::new(Vec::new()));
    let io_paths = Arc::new(Mutex::new(Vec::new()));
    let cache = RemoteCache::builder(source)
        .with_memory_capacity(4 << 20)
        .with_placement_policy({
            let paths = Arc::clone(&placement_paths);
            move |sizes| RecordingPlacement {
                inner: FixedPlacementPolicy::new(sizes, Admit::Memory),
                paths,
            }
        })
        .with_read_policy(RecordingReads {
            inner: FetchRuns::default(),
            plan_paths: Arc::clone(&plan_paths),
            io_paths: Arc::clone(&io_paths),
        })
        .build()
        .unwrap();

    let file = cache.open(
        "dir/file.parquet",
        ObjectVersion::Immutable,
        data.len() as u64,
    );
    assert_eq!(
        block_on(file.read(0..data.len() as u64, None)).unwrap(),
        data
    );
    // Second read exercises on_hit path as well.
    assert_eq!(
        block_on(file.read(0..data.len() as u64, None)).unwrap(),
        data
    );

    let expected = b"dir/file.parquet".to_vec();
    let placement = placement_paths.lock().unwrap();
    assert!(!placement.is_empty());
    assert!(placement.iter().all(|path| path == &expected));
    let plans = plan_paths.lock().unwrap();
    assert!(!plans.is_empty());
    assert!(plans.iter().all(|path| path == &expected));
    let ios = io_paths.lock().unwrap();
    assert!(!ios.is_empty());
    assert!(ios.iter().all(|path| path == &expected));
}

#[test]
fn discarded_multi_piece_waiter_receives_aligned_bytes_from_single_get() {
    let mib = crate::cache::BLOCK_SIZE_U64;
    let data = Bytes::from((0..mib).map(|i| (i % 251) as u8).collect::<Vec<_>>());
    let (first_landed_tx, first_landed_rx) = mpsc::channel();
    let (release_tx, release_rx) = mpsc::channel();
    let source = TestStorage::multi_piece_gated(data.clone(), (first_landed_tx, release_rx));
    let cache = RemoteCache::builder(Arc::<TestStorage>::clone(&source))
        .with_memory_capacity(4 << 20)
        .with_placement_policy(|sizes| FixedPlacementPolicy::new(sizes, Admit::Discard))
        .build()
        .unwrap();

    let first_file = cache.open("discarded", "v1", mib);
    let first_handle = std::thread::spawn(move || block_on(first_file.read(0..10, None)));

    // Piece 1 has landed into Landing::Passing; now join a waiter needing bytes across all pieces.
    first_landed_rx.recv().unwrap();
    let waiter_offset = 4109u64;
    let waiter_range = waiter_offset..mib;
    let waiter_file = cache.open("discarded", "v1", mib);
    let waiter_range_for_thread = waiter_range.clone();
    let waiter_handle =
        std::thread::spawn(move || block_on(waiter_file.read(waiter_range_for_thread, None)));

    let store = cache.inner.cache_store();
    let owned = store.local_cache().unwrap();
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
    while owned.waiting_reads() == 0 {
        assert!(
            std::time::Instant::now() < deadline,
            "timed out waiting for discarded waiter to join in-flight fetch"
        );
        std::thread::yield_now();
    }
    release_tx.send(()).unwrap();

    let first = first_handle.join().unwrap().unwrap();
    let waiter = waiter_handle.join().unwrap().unwrap();
    assert_eq!(first, data.slice(0..10));
    assert_eq!(first.as_ptr() as usize % crate::PAGE_SIZE, 0);
    assert_eq!(
        waiter,
        data.slice(waiter_range.start as usize..waiter_range.end as usize)
    );
    assert_eq!(
        waiter.as_ptr() as usize % crate::PAGE_SIZE,
        (waiter_offset % crate::PAGE_SIZE_U64) as usize
    );
    assert_eq!(source.get_count(), 1);

    // Discarded blocks are never cached: a subsequent read issues a new GET.
    let again = cache.open("discarded", "v1", mib);
    assert_eq!(
        block_on(again.read(0..10, None)).unwrap(),
        data.slice(0..10)
    );
    assert_eq!(source.get_count(), 2);
}

#[test]
fn bounded_remote_cache_validates_zero_and_caps_tracked_paths() {
    let data = Bytes::from_static(b"0123456789abcdef");
    let source = TestStorage::bytes(data.clone());

    let zero_builder = RemoteCache::builder(Arc::<TestStorage>::clone(&source))
        .with_memory_capacity(4 << 20)
        .with_max_tracked_paths(0);
    assert!(format!("{zero_builder:?}").contains("max_tracked_paths: Some(0)"));
    assert!(matches!(
        zero_builder.build(),
        Err(crate::Error::InvalidArgument(
            "max tracked paths must be > 0"
        ))
    ));

    let default_cache = RemoteCache::builder(Arc::<TestStorage>::clone(&source))
        .with_memory_capacity(4 << 20)
        .build()
        .unwrap();
    assert_eq!(
        default_cache
            .inner
            .cache_store()
            .local_cache()
            .unwrap()
            .tracked_paths_capacity(),
        PathTable::DEFAULT_MIN_CAPACITY
    );

    let cache = RemoteCache::builder(source)
        .with_memory_capacity(4 << 20)
        .with_max_tracked_paths(3)
        .build()
        .unwrap();
    let store = cache.inner.cache_store();
    let owned = store.local_cache().unwrap();
    assert_eq!(owned.tracked_paths_capacity(), 3);

    for i in 0..20 {
        let file = cache.open(format!("obj-{i}"), "v1", data.len() as u64);
        assert_eq!(block_on(file.read(0..16, None)).unwrap(), data);
        assert!(owned.tracked_paths_len() <= 3);
    }
}

#[cfg(unix)]
#[test]
fn shared_client_shutdown_disconnects_cleanly_while_owner_flushes_log() {
    let mib = crate::cache::BLOCK_SIZE_U64;
    let dir = tempfile::tempdir().unwrap();
    let cache_path = dir.path().join("shared.cache");
    let log_path = dir.path().join("shared.log");
    let data = Bytes::from(vec![0x7Cu8; mib as usize]);
    let source = TestStorage::bytes(data.clone());

    let build = || {
        RemoteCache::builder(Arc::<TestStorage>::clone(&source))
            .with_memory_capacity(mib)
            .with_disk_file(&cache_path, 4 * mib)
            .with_log_file(&log_path)
            .with_direct_io(false)
            .with_multiprocess_sharing()
            .with_placement_policy(|sizes| FixedPlacementPolicy::new(sizes, Admit::Disk))
            .build()
            .unwrap()
    };

    let owner = build();
    let client = build();

    let cf = client.open("shared-obj", "v1", mib);
    assert_eq!(
        block_on(cf.read(0..4096, None)).unwrap(),
        data.slice(0..4096)
    );

    block_on(client.shutdown()).expect("shared client shutdown disconnects cleanly");

    let len_before = std::fs::metadata(&log_path).unwrap().len();
    block_on(owner.shutdown()).unwrap();
    let len_after = std::fs::metadata(&log_path).unwrap().len();
    assert!(
        len_after > len_before,
        "owner shutdown must flush pending persistence log entries ({len_before} -> {len_after})"
    );
}

#[test]
fn custom_reads_exclude_explicit_race_settings() {
    let source = TestStorage::bytes(Bytes::new());
    let custom = || source.builder().with_read_policy(FetchRuns::default());
    for builder in [
        custom().with_straggler_quantile(None),
        custom().with_straggler_quantile(Some(0.9)),
        custom().with_footer_racing(true),
    ] {
        assert!(matches!(
            builder.build(),
            Err(crate::Error::InvalidArgument(
                "with_read_policy cannot be combined with straggler quantile or footer racing"
            ))
        ));
    }
    custom().with_footer_racing(false).build().unwrap();
}

#[test]
fn only_a_timer_enables_the_default_late_race() {
    use crate::cache::policy::BlockSource;
    use crate::cache::policy::RaceStragglers;

    let source = TestStorage::bytes(Bytes::new());
    let read = LocatedRead::new(b"f", 4, 0..4, None, 0, &[BlockSource::Remote]);
    let plan =
        |builder: CacheBuilder<RemoteCache>| builder.build().unwrap().inner.reads.plan(&read);
    assert_eq!(plan(source.builder()), FetchRuns::default().plan(&read));
    let timed = source
        .builder()
        .with_sleep(|_| Box::pin(std::future::pending()));
    assert_eq!(
        plan(timed).gets()[0].late_race(),
        Some(RaceStragglers::START)
    );
}

#[derive(Clone, Default)]
struct GetEvents(Arc<Mutex<Vec<(u8, IoPhase)>>>);

impl ReadPolicy for GetEvents {
    fn plan(&self, read: &LocatedRead<'_>) -> ReadPlan {
        FetchRuns::default().plan(read)
    }

    fn on_io(&self, event: &IoEvent<'_>) {
        if let Io::Get { racer, .. } = event.io() {
            self.0.lock().unwrap().push((*racer, event.phase()));
        }
    }
}

#[test]
fn direct_reads_hold_the_byte_budget_until_the_body_ends() {
    use futures_util::StreamExt;

    use crate::cache::policy::IoPhase::*;

    let source = TestStorage::new(|_, _, range| match range.start {
        0 => Ok(stream::iter([Ok(Bytes::from_static(b"a"))])
            .chain(stream::pending())
            .boxed()),
        4 => Ok(stream::iter([Ok(Bytes::from_static(b"efgh"))]).boxed()),
        8 => Ok(stream::iter([Err("body failed".into())]).boxed()),
        _ => Ok(stream::empty().boxed()),
    });
    let events = GetEvents::default();
    let cache = source
        .builder()
        .with_read_policy(events.clone())
        .with_network_bytes_in_flight(4)
        .build()
        .unwrap();
    let file = cache.open("x".repeat(1025), ObjectVersion::Immutable, 16);
    let mut first = Box::pin(file.read(0..4, None));
    let mut second = Box::pin(file.read(4..8, None));
    let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
    assert!(first.as_mut().poll(&mut cx).is_pending());
    assert!(second.as_mut().poll(&mut cx).is_pending());
    assert_eq!(source.get_count(), 1);
    drop(first);
    let bytes = block_on(second).unwrap();
    assert_eq!(bytes, "efgh");
    assert_eq!(bytes.as_ptr() as usize % crate::PAGE_SIZE, 4);
    assert!(block_on(file.read(8..12, None)).is_err());
    assert!(block_on(file.read(12..16, None)).is_err());
    assert_eq!(source.get_count(), 4);
    let events = events.0.lock().unwrap();
    assert!(
        matches!(
            events.as_slice(),
            [
                (0, Started),
                (0, Answered { .. }),
                (0, Cancelled { .. }),
                (0, Started),
                (0, Answered { .. }),
                (0, Finished { bytes: 4, .. }),
                (0, Landed { .. }),
                (0, Started),
                (0, Answered { .. }),
                (0, Failed { .. }),
                (0, Started),
                (0, Answered { .. }),
                (0, Failed { .. }),
            ]
        ),
        "{events:?}"
    );
}

#[cfg(feature = "simulation")]
#[test]
fn a_direct_get_needs_a_full_window_without_progress_to_free_its_budget() {
    use std::time::Duration;

    use futures_util::StreamExt;

    use crate::cache::policy::IoPhase;

    let sim = crate::sim::Simulation::new(12);
    let window = Duration::from_secs(1);
    let clock = sim.clone();
    let source = TestStorage::new(move |_, _, range| {
        if range.start == 0 {
            let clock = clock.clone();
            return Ok(stream::once(async move {
                clock.sleep(window / 2).await;
                Ok(Bytes::from_static(b"a"))
            })
            .chain(stream::pending())
            .boxed());
        }
        Ok(stream::iter([Ok(Bytes::from_static(b"cd"))]).boxed())
    });
    let events = GetEvents::default();
    let cache = source
        .builder()
        .with_simulation(&sim)
        .with_network_bytes_in_flight(2)
        .with_in_flight_wait_timeout(window)
        .with_read_policy(events.clone())
        .build()
        .unwrap();
    let file = cache.open("x".repeat(1025), ObjectVersion::Immutable, 4);
    let mut first = std::pin::pin!(file.read(0..2, None));
    let mut next = std::pin::pin!(file.read(2..4, None));
    let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
    assert!(first.as_mut().poll(&mut cx).is_pending());
    assert!(next.as_mut().poll(&mut cx).is_pending());
    sim.advance_time(window / 2);
    assert!(first.as_mut().poll(&mut cx).is_pending());
    sim.advance_time(window / 2);
    assert!(next.as_mut().poll(&mut cx).is_pending());
    sim.advance_time(window);
    assert!(
        matches!(next.as_mut().poll(&mut cx), std::task::Poll::Ready(Ok(bytes)) if bytes == "cd")
    );
    assert!(
        matches!(events.0.lock().unwrap().last(), Some((0, IoPhase::Landed { waited, .. })) if *waited == window * 2)
    );
}

#[test]
fn a_late_winner_reports_the_outcome_of_its_block_writes() {
    use std::num::NonZeroU8;
    use std::time::Duration;

    use crate::cache::FileVersionId;
    use crate::cache::cache_stores::CacheStoreFetch;
    use crate::cache::cache_stores::FileVersionKey;
    use crate::cache::cache_stores::VersionIdSource;
    use crate::cache::policy::IoPhase::*;

    #[derive(Clone, Copy)]
    enum Stop {
        RejectPiece,
        RejectFinish,
        StallPiece,
        StallFinish,
    }

    impl CacheStoreFetch for Stop {
        fn range(&self) -> Range<u64> {
            0..4
        }
        fn file(&self) -> FileVersionKey {
            FileVersionKey::new(VersionIdSource::OwnCache, FileVersionId::new(1))
        }
        fn race(&self) -> NonZeroU8 {
            NonZeroU8::MIN
        }
        fn late_race(&self) -> Option<Duration> {
            Some(Duration::ZERO)
        }
        async fn land(&mut self, piece: Bytes) -> crate::Result<()> {
            assert_eq!(piece, "abcd");
            match self {
                Self::RejectPiece => Err(crate::Error::RangeOutOfBounds),
                Self::StallPiece => std::future::pending().await,
                _ => Ok(()),
            }
        }
        async fn finish(self) -> crate::Result<()> {
            match self {
                Self::RejectFinish => Err(crate::Error::RangeOutOfBounds),
                Self::StallFinish => std::future::pending().await,
                _ => unreachable!(),
            }
        }
    }

    for stop in [
        Stop::RejectPiece,
        Stop::RejectFinish,
        Stop::StallPiece,
        Stop::StallFinish,
    ] {
        let source = TestStorage::stall_first(Bytes::from_static(b"abcd"), Arc::default());
        let events = GetEvents::default();
        let cache = source
            .builder()
            .with_read_policy(events.clone())
            .with_sleep(|_| panic!("the deadline already passed"))
            .build()
            .unwrap();
        let file = cache.open("f", ObjectVersion::Immutable, 4);
        let mut fetch = Box::pin(cache.inner.network.fetch(&file, stop));
        let mut cx = std::task::Context::from_waker(futures_util::task::noop_waker_ref());
        let result = fetch.as_mut().poll(&mut cx);
        let stalls = matches!(stop, Stop::StallPiece | Stop::StallFinish);
        assert_eq!(result.is_pending(), stalls);
        assert!(!matches!(result, std::task::Poll::Ready(Ok(()))));
        drop(fetch);
        let phases: Vec<_> = events
            .0
            .lock()
            .unwrap()
            .iter()
            .filter_map(|&(racer, phase)| (racer == 1).then_some(phase))
            .collect();
        assert!(
            matches!(phases.as_slice(), [Started, Answered { .. }, Cancelled { .. }] if stalls)
                || matches!(phases.as_slice(), [Started, Answered { .. }, Failed { .. }] if !stalls),
            "{phases:?}"
        );
        assert_eq!(cache.inner.network.bytes_in_flight(), 0);
    }
}

#[cfg(feature = "simulation")]
#[test]
fn healthy_large_gets_survive_a_footer_burst_and_both_sizes_race_on_stalls() {
    use std::time::Duration;

    use crate::cache::policy::RaceStragglers;

    let sim = crate::sim::Simulation::new(9);
    let large = 4 << 20;
    let small = 4096;
    let data = Bytes::from(vec![7; large]);
    let clock = sim.clone();
    let stall = Arc::new(AtomicBool::new(false));
    let stall_next = Arc::clone(&stall);
    let source = TestStorage::new(move |_, _, range| {
        clock.advance_time(Duration::from_millis(30));
        if stall_next.swap(false, Ordering::Relaxed) {
            return Ok(Box::pin(stream::pending()));
        }
        let bytes = data.slice(range.start as usize..range.end as usize);
        let clock = clock.clone();
        Ok(Box::pin(stream::once(async move {
            if bytes.len() == large {
                clock.sleep(Duration::from_millis(80)).await;
            }
            Ok(bytes)
        })))
    });
    let cache = source
        .builder()
        .with_simulation(&sim)
        .with_read_policy(RaceStragglers::default())
        .with_placement_policy(|sizes| FixedPlacementPolicy::new(sizes, Admit::Discard))
        .build()
        .unwrap();
    let footer = cache.open("footer", ObjectVersion::Immutable, small);
    let body = cache.open("body", ObjectVersion::Immutable, large as u64);
    let mut cx = std::task::Context::from_waker(futures_util::task::noop_waker_ref());
    let healthy = |cx: &mut std::task::Context<'_>| {
        let mut read = std::pin::pin!(body.read(0..body.size(), None));
        assert!(read.as_mut().poll(cx).is_pending());
        sim.advance_time(Duration::from_millis(80));
        assert!(matches!(
            read.as_mut().poll(cx),
            std::task::Poll::Ready(Ok(_))
        ));
    };
    for _ in 0..RaceStragglers::HEARD {
        healthy(&mut cx);
    }
    for _ in 0..RaceStragglers::HEARD {
        block_on(footer.read(0..small, None)).unwrap();
    }
    healthy(&mut cx);
    assert_eq!(source.get_count(), 2 * RaceStragglers::HEARD + 1);

    for (file, delay_us) in [(&footer, 30_078), (&body, 110_000)] {
        stall.store(true, Ordering::Relaxed);
        let before = source.get_count();
        let deadline = sim.now() + Duration::from_micros(delay_us);
        let mut read = std::pin::pin!(file.read(0..file.size(), None));
        assert!(read.as_mut().poll(&mut cx).is_pending());
        assert_eq!(sim.next_timer_deadline(), Some(deadline));
        assert_eq!(source.get_count(), before + 1);
        sim.advance_time(deadline - sim.now());
        let mut result = read.as_mut().poll(&mut cx);
        assert_eq!(source.get_count(), before + 2);
        if result.is_pending() {
            sim.advance_time(Duration::from_millis(80));
            result = read.as_mut().poll(&mut cx);
        }
        assert!(matches!(result, std::task::Poll::Ready(Ok(_))));
    }
}

#[cfg(feature = "simulation")]
#[test]
fn streaming_late_racer_keeps_hung_primary_place_unfrozen() {
    use std::time::Duration;

    use futures_util::StreamExt;

    use crate::cache::policy::IoEvent;
    use crate::cache::policy::LocatedRead;
    use crate::cache::policy::PlannedGet;
    use crate::cache::policy::ReadPlan;
    use crate::cache::policy::ReadPolicy;

    struct QuickLateRace;
    impl ReadPolicy for QuickLateRace {
        fn plan(&self, read: &LocatedRead<'_>) -> ReadPlan {
            ReadPlan::new(vec![
                PlannedGet::once(read.blocks()).with_late_race(Duration::from_millis(10)),
            ])
        }
        fn on_io(&self, _: &IoEvent<'_>) {}
    }

    let sim = crate::sim::Simulation::new(11);
    let mib = crate::cache::BLOCK_SIZE_U64;
    let half = (mib / 2) as usize;
    let data = Bytes::from(vec![9; mib as usize]);
    let clock = sim.clone();
    let calls = Arc::new(AtomicUsize::new(0));
    let call_count = Arc::clone(&calls);
    let source_data = data.clone();
    let source = TestStorage::new(move |path, _, range| {
        let n = call_count.fetch_add(1, Ordering::Relaxed);
        if path == "a" && n == 0 {
            // Primary racer 0 hangs indefinitely without delivering body bytes.
            return Ok(Box::pin(stream::pending()));
        }
        let bytes = source_data.slice(range.start as usize..range.end as usize);
        if path == "a" {
            // Late racer 1 streams two 512 KiB chunks at +15 ms and +45 ms.
            let first = bytes.slice(..half);
            let second = bytes.slice(half..);
            let c1 = clock.clone();
            let c2 = clock.clone();
            return Ok(Box::pin(
                stream::once(async move {
                    c1.sleep(Duration::from_millis(15)).await;
                    Ok(first)
                })
                .chain(stream::once(async move {
                    c2.sleep(Duration::from_millis(30)).await;
                    Ok(second)
                })),
            ));
        }
        Ok(Box::pin(stream::once(async move { Ok(bytes) })))
    });

    let cache = source
        .builder()
        .with_simulation(&sim)
        .with_network_bytes_in_flight(mib)
        .with_in_flight_wait_timeout(Duration::from_millis(40))
        .with_read_policy(QuickLateRace)
        .build()
        .unwrap();

    let file_a = cache.open("a", "v1", mib);
    let file_b = cache.open("b", "v1", mib);
    let mut cx = std::task::Context::from_waker(futures_util::task::noop_waker_ref());

    // t = 0 ms: `a` starts racer 0 (1 MiB in flight) and schedules its 10 ms late-race timer.
    let mut read_a = std::pin::pin!(file_a.read(0..mib, None));
    assert!(read_a.as_mut().poll(&mut cx).is_pending());
    assert_eq!(source.get_count(), 1);

    // t = 5 ms: `b` queues behind `a` and starts its 40 ms stall window [5 ms, 45 ms].
    sim.advance_time(Duration::from_millis(5));
    let mut read_b = std::pin::pin!(file_b.read(0..mib, None));
    assert!(read_b.as_mut().poll(&mut cx).is_pending());

    // t = 10 ms: `a`'s late racer fires (GET #2).
    sim.advance_time(Duration::from_millis(5));
    assert!(read_a.as_mut().poll(&mut cx).is_pending());
    assert_eq!(source.get_count(), 2);

    // t = 25 ms: late racer streams its first 512 KiB chunk, recording progress on `a`'s place.
    sim.advance_time(Duration::from_millis(15));
    assert!(read_a.as_mut().poll(&mut cx).is_pending());

    // t = 45 ms: `b`'s 40 ms stall timer fires; because `a`'s late racer streamed at 25 ms,
    // `a` must NOT be frozen as stalled and `b` must remain queued under the 1 MiB cap.
    sim.advance_time(Duration::from_millis(20));
    assert!(read_b.as_mut().poll(&mut cx).is_pending());
    assert_eq!(cache.inner.network.stalled_bytes_in_flight(), 0);
    assert_eq!(cache.inner.network.bytes_in_flight(), mib);
    assert_eq!(source.get_count(), 2);

    // t = 55 ms: late racer finishes `a`, releasing the 1 MiB permit and admitting `b`.
    sim.advance_time(Duration::from_millis(10));
    assert!(matches!(
        read_a.as_mut().poll(&mut cx),
        std::task::Poll::Ready(Ok(got)) if got == data
    ));
    assert!(matches!(
        read_b.as_mut().poll(&mut cx),
        std::task::Poll::Ready(Ok(got)) if got == data
    ));
    assert_eq!(cache.inner.network.bytes_in_flight(), 0);
    assert_eq!(cache.inner.network.stalled_bytes_in_flight(), 0);
    assert_eq!(cache.stats().remote_gets(), 3);
    assert_eq!(cache.stats().remote_bytes_read(), 2 * mib);
}
