use super::*;

#[test]
fn eviction_counters_cover_drops_demotions_and_disk_replacement() {
    // The same byte selects memory, a live victim, and demotion when disk exists.
    // The next byte value selects direct disk admission instead.
    for (disk, byte) in [(false, 36), (true, 36), (true, 37)] {
        if disk && !cfg!(unix) {
            continue;
        }
        let (stats, pickable) = scripted_reads(u64::from(disk), vec![byte], &[0, 1, 2, 3, 4], 0);
        // No path retires and no block returns. Each admission either survives or costs one eviction.
        pickable.check_single_pass(stats);
    }
}

#[cfg(unix)]
#[test]
fn disk_replacement_then_memory_admission_costs_one_eviction() {
    for (disk_blocks, script, reads) in [
        (1, vec![37, 37, 37, 37, 36], &[0, 1, 0][..]),
        (2, vec![37, 37, 37, 37, 0, 36, 36, 36], &[0, 1, 2, 0, 1, 2]),
    ] {
        let (stats, _) = scripted_reads(disk_blocks, script, reads, disk_blocks as usize + 1);
        assert_eq!(stats.remote_gets(), disk_blocks + 2);
        assert_eq!(stats.memory_used_bytes(), BLOCK_SIZE);
        assert_eq!(stats.evicted_blocks(), 1);
    }
}

fn scripted_reads(
    disk_blocks: u64,
    script: Vec<u8>,
    reads: &[u64],
    disk_fills: usize,
) -> (t4::CacheStats, Arc<PickableChunks>) {
    let spec = RemoteHandleSpec {
        path: "pressure".into(),
        version: ObjectVersion::Immutable,
        content: RemoteContent::new(1, 5 * BLOCK_SIZE),
    };
    let counters = Arc::new(CacheCounters::default());
    let pickable = Arc::new(PickableChunks::default());
    let policy = Arc::clone(&pickable);
    let builder = RemoteCache::builder(Arc::new(ActorSource {
        origin: VersionedRemoteSource::new(std::slice::from_ref(&spec), vec![2]),
        counters: Arc::clone(&counters),
    }))
    .with_memory_capacity(BLOCK_SIZE)
    .with_placement_policy(move |sizes| {
        ScriptedPolicy::new(sizes, script, policy, SpillMode::Never)
    });
    #[cfg(unix)]
    let dir = tempfile::tempdir().unwrap();
    #[cfg(unix)]
    let builder = if disk_blocks > 0 {
        builder
            .with_disk_file(dir.path().join("cache"), disk_blocks * BLOCK_SIZE)
            .with_direct_io(false)
            .with_disk_queue_depth(1)
    } else {
        builder
    };
    let cache = builder.build().unwrap();
    assert_eq!(
        cache.stats().disk_capacity_bytes(),
        disk_blocks * BLOCK_SIZE
    );
    let file = cache.open(spec.path, spec.version, spec.content.size());
    for (step, &index) in reads.iter().enumerate() {
        let start = index * BLOCK_SIZE;
        drop(block_on(file.read(start..start + 1, None)).unwrap());
        // Wait for the initial disk fills and replacement before the repeat reads.
        if step < disk_fills {
            pickable.wait_for_disk_blocks(step + 1);
        }
        counters.check(|| cache.stats(), Some(&pickable));
    }
    block_on(cache.shutdown()).unwrap();
    counters.check(|| cache.stats(), Some(&pickable));
    (cache.stats(), pickable)
}

#[test]
fn committed_writes_retire_the_opposite_namespace_in_both_directions() {
    block_on(async {
        for path in ["alpha", "dir/\0part.parquet", &"p".repeat(1023)] {
            let source = VersionedRemoteSource::new(&[], vec![]);
            let cache = RemoteCache::builder(source)
                .with_memory_capacity(4 * BLOCK_SIZE)
                .build()
                .unwrap();
            let immutable = cache
                .admit_committed(path, ObjectVersion::Immutable, [Bytes::from_static(b"I")])
                .await;
            for version in ["", "v3"] {
                let versioned = cache
                    .admit_committed(path, version, [Bytes::from_static(b"V")])
                    .await;
                assert!(immutable.try_read_memory(0..1).is_none());
                assert_eq!(versioned.try_read_memory(0..1).unwrap().as_ref(), b"V");
                cache
                    .admit_committed(path, ObjectVersion::Immutable, [Bytes::from_static(b"I")])
                    .await;
                assert!(versioned.try_read_memory(0..1).is_none());
                assert_eq!(immutable.try_read_memory(0..1).unwrap().as_ref(), b"I");
                let metadata = cache
                    .admit_committed(path, "overflow", RemoteContent::overflow_pieces())
                    .await;
                assert!(metadata.try_read_memory(0..1).is_none());
                assert!(versioned.try_read_memory(0..1).is_none());
                assert!(immutable.try_read_memory(0..1).is_none());
            }
        }
    });
}

#[cfg(unix)]
#[test]
fn uncached_reads_preserve_the_immutable_replay_probe() {
    block_on(async {
        let dir = tempfile::tempdir().unwrap();
        let source = VersionedRemoteSource::new(&[], vec![]);
        let old = RemoteContent::new(1, 64);
        let new = RemoteContent::new(2, 64);
        source.register("beta".into(), &ObjectVersion::Immutable, old);
        {
            let cache = source.open_logged_cache(&dir);
            let file = cache.open("beta", ObjectVersion::Immutable, old.size());
            assert_eq!(
                file.read(0..1, None).await.unwrap().as_ref(),
                old.bytes(0..1)
            );
            cache.shutdown().await.unwrap();
        }
        {
            let cache = source.open_logged_cache(&dir);
            source.register("beta".into(), &ObjectVersion::Uncached, new);
            let bytes = Bytes::from(new.bytes(0..new.size()));
            let direct = cache
                .admit_committed("beta", ObjectVersion::Uncached, [bytes])
                .await;
            assert_eq!(
                direct.read(0..1, None).await.unwrap().as_ref(),
                new.bytes(0..1)
            );
            assert_eq!(source.retired().len(), 1);
            cache.shutdown().await.unwrap();
        }
        let cache = source.open_logged_cache(&dir);
        source.check_retired(&cache).await;
        assert_eq!(source.get_count(), 3);
        assert!(source.retired().is_empty());
    });
}

#[cfg(unix)]
#[test]
fn a_canceled_beta_fetch_preserves_alphas_replay_probe_with_the_same_tag() {
    block_on(async {
        let dir = tempfile::tempdir().unwrap();
        let source = VersionedRemoteSource::new(&[], vec![1]);
        let old = RemoteContent::new(1, 64);
        let new = RemoteContent::new(2, 64);
        for path in ["alpha", "beta"] {
            source.register(path.into(), &"v1".into(), old);
        }
        let alpha = |cache: &RemoteCache| cache.open("alpha", "v1", old.size());
        {
            let cache = source.open_logged_cache(&dir);
            alpha(&cache).read(0..1, None).await.unwrap();
            cache.shutdown().await.unwrap();
        }
        {
            let cache = source.open_logged_cache(&dir);
            // First prove that the log can supply alpha without a second GET.
            let bytes = alpha(&cache).read(0..1, None).await.unwrap();
            assert_eq!(bytes.as_ref(), old.bytes(0..1));
            assert_eq!(source.get_count(), 1);
            for path in ["alpha", "beta"] {
                let version = ObjectVersion::from("v2");
                source.register(path.into(), &version, new);
                let bytes = Bytes::from(new.bytes(0..new.size()));
                cache.admit_committed(path, version, [bytes]).await;
            }
            assert_eq!(source.retired().len(), 2);
            let beta = cache.open("beta", "v1", old.size());
            {
                let mut read = pin!(beta.read(0..1, None));
                assert!(
                    read.as_mut()
                        .poll(&mut Context::from_waker(Waker::noop()))
                        .is_pending()
                );
            }
            assert_eq!(source.get_count(), 2);
            cache.shutdown().await.unwrap();
        }
        let cache = source.open_logged_cache(&dir);
        let pending = source.retired();
        assert_eq!(pending.len(), 1);
        assert_eq!(pending[0].path, "alpha");
        assert_eq!(pending[0].version.as_tag(), Some("v1"));
        source.check_retired(&cache).await;
        assert_eq!(source.get_count(), 3);
    });
}

#[cfg(unix)]
#[test]
fn metadata_only_commit_retires_a_logged_version_across_restart() {
    block_on(async {
        let dir = tempfile::tempdir().unwrap();
        let source = VersionedRemoteSource::new(&[], vec![0]);
        source.register("alpha".into(), &"".into(), RemoteContent::new(42, 17));
        let old = |cache: &RemoteCache| cache.open("alpha", String::new(), 17);
        {
            let cache = source.open_logged_cache(&dir);
            old(&cache).read(0..17, None).await.unwrap();
            cache.shutdown().await.unwrap();
        }
        {
            let cache = source.open_logged_cache(&dir);
            let file = old(&cache);
            let expected = file.read(0..17, None).await.unwrap();
            assert_eq!(source.get_count(), 1);
            assert_eq!(expected.as_ref(), ObjectContent::new(42, 17).whole_bytes());
            let pieces = RemoteContent::overflow_pieces();
            let new = cache.admit_committed("alpha", "v3", pieces).await;
            assert!(new.try_read_memory(0..1).is_none());
            assert!(file.try_read_memory(0..1).is_none());
            cache.shutdown().await.unwrap();
        }
        let cache = source.open_logged_cache(&dir);
        let bytes = old(&cache).read(0..17, None).await.unwrap();
        assert_eq!(source.get_count(), 2);
        assert_eq!(bytes.as_ref(), ObjectContent::new(42, 17).whole_bytes());
    });
}
