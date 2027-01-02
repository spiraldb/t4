//! Focused checks for metadata provenance and version retirement.

use super::*;

#[test]
fn metadata_provenance_distinguishes_verified_and_write_through_listed_sequences() {
    // 1. Direct state-machine transitions.
    let mut tracker = MetadataProvenance::new(None);
    assert_eq!(tracker.get(ObjectName::First), ObjectProvenance::Absent);

    tracker.open_listed(ObjectName::First, "v1".into());
    assert!(tracker.is_listed(ObjectName::First, "v1"));

    // Store observation upgrades Listed -> Verified; later open_listed keeps Verified even for
    // another ETag (mirroring KnownFiles::remember_listed).
    tracker.observe_verified(ObjectName::First, "v1".into());
    assert_eq!(
        tracker.get(ObjectName::First),
        ObjectProvenance::Verified("v1".into())
    );
    assert!(!tracker.is_listed(ObjectName::First, "v1"));
    for tag in ["v1", "v0"] {
        tracker.open_listed(ObjectName::First, tag.into());
        assert_eq!(
            tracker.get(ObjectName::First),
            ObjectProvenance::Verified("v1".into())
        );
    }

    // Local mutation resets provenance to Absent so a subsequent open_listed installs Listed.
    tracker.invalidate(ObjectName::First);
    assert_eq!(tracker.get(ObjectName::First), ObjectProvenance::Absent);
    tracker.open_listed(ObjectName::First, "v2".into());
    assert!(tracker.is_listed(ObjectName::First, "v2"));

    // Capacity-1 FIFO eviction: inserting Second evicts First back to Absent.
    let mut cap1 = MetadataProvenance::new(Some(1));
    cap1.observe_verified(ObjectName::First, "v1".into());
    cap1.observe_verified(ObjectName::Second, "s1".into());
    assert_eq!(cap1.get(ObjectName::First), ObjectProvenance::Absent);
    cap1.open_listed(ObjectName::First, "v1".into());
    assert!(cap1.is_listed(ObjectName::First, "v1"));
    assert_eq!(cap1.get(ObjectName::Second), ObjectProvenance::Absent);

    let mut cached = CachedStore::new(CacheShape {
        bypass_below: 0,
        merged_up_to: 4 * BLOCK_SIZE,
        footer_racing: false,
        intent: None,
        zero_copy_min_bytes: 0,
        memory_blocks: 2,
        disk_blocks: Some(2),
        disk_write_through: false,
        write_through_limit: Some(64 << 20),
        max_tracked_paths: None,
    });
    block_on(async {
        let name = ObjectName::First;
        let mut previous = None;
        for verified in [true, false] {
            let size = ByteCount {
                blocks: 0,
                extra: 100,
            };
            cached
                .write(&Write::Put {
                    name,
                    size,
                    mode: WriteMode::Overwrite,
                })
                .await;
            let tag = cached.stored(name).await.unwrap().e_tag.unwrap();
            assert_ne!(previous.as_ref(), Some(&tag));
            assert_eq!(cached.provenance.get(name), ObjectProvenance::Absent);
            if verified {
                cached
                    .compare_get(name, ReadRange::Whole, false, None, None)
                    .await;
                assert_eq!(
                    cached.provenance.get(name),
                    ObjectProvenance::Verified(tag.clone())
                );
                cached.compare_listing(Listing::Recursive, false).await;
            }
            cached
                .compare(&Read::OpenListed {
                    name,
                    hint: OpenListedHint::Current,
                })
                .await;
            let expected = if verified {
                ObjectProvenance::Verified(tag.clone())
            } else {
                ObjectProvenance::Listed(Some(tag.clone()))
            };
            assert_eq!(cached.provenance.get(name), expected);
            assert_eq!(cached.provenance.is_listed(name, &tag), !verified);
            let condition = Some(ReadCondition::Match(ETags::Current));
            cached
                .compare_get(name, ReadRange::Whole, false, condition, None)
                .await;
            previous = Some(tag);
        }
    });
}

#[test]
fn listing_replays_fifo_watermarks_at_capacity_one_followed_by_open_listed() {
    let paths = [
        Path::from("table/part-0"),
        Path::from("table/part-1"),
        Path::from("table/part-2"),
    ];
    let shape = CacheShape {
        bypass_below: 0,
        merged_up_to: 4 * BLOCK_SIZE,
        footer_racing: false,
        intent: None,
        zero_copy_min_bytes: 0,
        memory_blocks: 2,
        disk_write_through: false,
        disk_blocks: None,
        write_through_limit: Some(64 << 20),
        max_tracked_paths: Some(1),
    };

    for preseed_listed_first in [false, true] {
        for item_count in [2usize, 3] {
            // The second entry survives. The first is evicted and the watermark skips the third.
            let non_verified_idx = if item_count == 3 { 2 } else { 0 };
            for probe_idx in [1usize, non_verified_idx] {
                let dir = tempfile::tempdir().expect("tempdir");
                let store = Arc::new(RecordedStore::default());
                let cache = shape.build(&store, dir.path());
                let mut provenance = MetadataProvenance::new(Some(1));

                block_on(async {
                    // Write the probe last to keep its block warm.
                    let mut put_order: Vec<usize> =
                        (0..item_count).filter(|&idx| idx != probe_idx).collect();
                    put_order.push(probe_idx);

                    let mut expected_attrs = vec![Attributes::new(); item_count];
                    for idx in put_order {
                        let attrs = CachedStore::attributes((idx + 1) as u64);
                        let payload =
                            Bytes::from(ObjectContent::new((idx + 1) as u64, 128).whole_bytes());
                        cache
                            .put_opts(&paths[idx], payload.into(), attrs.clone().into())
                            .await
                            .unwrap();
                        expected_attrs[idx] = attrs;
                    }

                    if preseed_listed_first {
                        let first_meta = store.memory.head(&paths[0]).await.unwrap();
                        let first_etag = first_meta.e_tag.clone().unwrap();
                        drop(cache.open_listed(first_meta));
                        provenance.open_listed_path(paths[0].clone(), Some(first_etag));
                    }

                    let listed: Vec<ObjectMeta> = cache.list(None).try_collect().await.unwrap();
                    assert_eq!(listed.len(), item_count);
                    provenance.observe_listing(&listed);

                    for (index, meta) in listed.iter().enumerate() {
                        let expected = if index == 1 {
                            ObjectProvenance::Verified(meta.e_tag.clone().unwrap())
                        } else {
                            ObjectProvenance::Absent
                        };
                        assert_eq!(provenance.get_path(&meta.location), expected);
                    }
                    let probe_meta = &listed[probe_idx];
                    let probe_etag = probe_meta.e_tag.clone().unwrap();
                    let _handle = cache.open_listed(probe_meta.clone());
                    provenance
                        .open_listed_path(probe_meta.location.clone(), probe_meta.e_tag.clone());

                    store.gets.lock().unwrap().clear();
                    let got = cache
                        .get_opts(
                            &probe_meta.location,
                            GetOptions {
                                if_match: Some(probe_etag.clone()),
                                ..GetOptions::default()
                            },
                        )
                        .await
                        .unwrap();

                    let asked = store.gets.lock().unwrap();
                    let path = &probe_meta.location;
                    let listed_hint = probe_idx != 1;
                    assert_eq!(provenance.is_listed_path(path, &probe_etag), listed_hint);
                    let expected = if listed_hint {
                        Attributes::new()
                    } else {
                        expected_attrs[1].clone()
                    };
                    assert_eq!(got.attributes, expected);
                    if listed_hint {
                        assert!(asked.is_empty());
                    } else {
                        assert!(asked.iter().any(|event| event.path == *path));
                    }
                });
            }
        }
    }
}

#[test]
fn retired_versions_stay_retired_across_graceful_and_drop_restarts_and_cancellations() {
    for graceful_shutdown in [true, false] {
        let shape = CacheShape {
            bypass_below: 0,
            merged_up_to: 4 * BLOCK_SIZE,
            footer_racing: false,
            intent: None,
            zero_copy_min_bytes: 0,
            memory_blocks: 2,
            disk_write_through: true,
            disk_blocks: Some(4),
            write_through_limit: Some(64 << 20),
            max_tracked_paths: Some(2),
        };
        let mut cached = CachedStore::new(shape);
        let size = ByteCount {
            blocks: 1,
            extra: 100,
        };

        block_on(async {
            let name = ObjectName::First;
            for key in [name, ObjectName::Second] {
                cached
                    .compare_get(key, ReadRange::Whole, false, None, None)
                    .await;
            }
            cached
                .write(&Write::Put {
                    name,
                    size,
                    mode: WriteMode::Overwrite,
                })
                .await;
            cached
                .write(&Write::Delete {
                    name: ObjectName::Second,
                })
                .await;
            for polls in 0..=3 {
                cached
                    .compare_get(name, ReadRange::Whole, false, None, Some(polls))
                    .await;
                let parts = vec![ByteCount {
                    blocks: 0,
                    extra: PAGE_SIZE,
                }];
                let target = CancelTarget::PutMultipart { name, parts };
                cached.cancel(&CancelOp { target, polls }).await;
            }
            cached.apply(&Step::Restart { graceful_shutdown }).await;
            assert_eq!(cached.retired_versions.len(), 3);
            for name in ObjectName::ALL {
                cached
                    .compare(&Read::OpenListed {
                        name,
                        hint: OpenListedHint::Superseded,
                    })
                    .await;
            }
            for slot in 0..2 {
                cached.exercise_handle(slot, 0..100).await;
            }
        });
        cached.assert_at_rest();
    }
}

#[test]
fn timestamp_only_not_modified_requires_a_fresh_observation_after_external_overwrite() {
    use object_store::Result;

    #[derive(Debug, Default)]
    struct TimestampStore {
        inner: RecordedStore,
        replacement: std::sync::OnceLock<ObjectMeta>,
    }

    impl fmt::Display for TimestampStore {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            self.inner.fmt(f)
        }
    }

    #[async_trait]
    impl ObjectStore for TimestampStore {
        async fn get_opts(&self, path: &Path, mut options: GetOptions) -> Result<GetResult> {
            let Some(meta) = self.replacement.get() else {
                return self.inner.get_opts(path, options).await;
            };
            assert_eq!(path, &meta.location);
            options.check_preconditions(meta)?;
            options.if_modified_since = None;
            options.if_unmodified_since = None;
            let mut result = self.inner.get_opts(path, options).await?;
            assert_eq!(result.meta.e_tag, meta.e_tag);
            result.meta.last_modified = meta.last_modified;
            Ok(result)
        }

        async fn put_opts(
            &self,
            path: &Path,
            data: PutPayload,
            options: PutOptions,
        ) -> Result<PutResult> {
            self.inner.put_opts(path, data, options).await
        }

        async fn put_multipart_opts(
            &self,
            path: &Path,
            options: PutMultipartOptions,
        ) -> Result<Box<dyn MultipartUpload>> {
            self.inner.put_multipart_opts(path, options).await
        }

        fn delete_stream(
            &self,
            paths: BoxStream<'static, Result<Path>>,
        ) -> BoxStream<'static, Result<Path>> {
            self.inner.delete_stream(paths)
        }

        fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, Result<ObjectMeta>> {
            self.inner.list(prefix)
        }

        async fn list_with_delimiter(&self, prefix: Option<&Path>) -> Result<ListResult> {
            self.inner.list_with_delimiter(prefix).await
        }

        async fn copy_opts(&self, from: &Path, to: &Path, options: CopyOptions) -> Result<()> {
            self.inner.copy_opts(from, to, options).await
        }
    }

    block_on(async {
        let path = ObjectName::First.path();
        for rollback in [Duration::ZERO, Duration::from_secs(1)] {
            let store = Arc::new(TimestampStore::default());
            let cache = T4Caching::builder(Arc::<TimestampStore>::clone(&store))
                .with_memory_capacity(2 * BLOCK_SIZE)
                .build()
                .unwrap();
            store.put(&path, "old".into()).await.unwrap();
            let initial = cache.get(&path).await.unwrap();
            let old = initial.meta.clone();
            assert_eq!(initial.bytes().await.unwrap(), "old");
            assert_eq!(cache.known_size(&path).await, Some(old.size));

            let attributes = CachedStore::attributes(1);
            store
                .put_opts(&path, "new".into(), attributes.clone().into())
                .await
                .unwrap();
            let mut current = store.inner.memory.head(&path).await.unwrap();
            assert_ne!(current.e_tag, old.e_tag);
            current.last_modified = old.last_modified - rollback;
            store.replacement.set(current.clone()).unwrap();

            let options = GetOptions::new().with_if_modified_since(Some(old.last_modified));
            assert!(matches!(
                cache.get_opts(&path, options).await,
                Err(Error::NotModified { .. })
            ));
            assert_eq!(cache.known_size(&path).await, None);

            store.inner.gets.lock().unwrap().clear();
            let got = cache.get(&path).await.unwrap();
            assert_eq!(got.meta, current);
            assert_eq!(got.attributes, attributes);
            assert_eq!(got.bytes().await.unwrap(), "new");
            let observations = store.inner.gets.lock().unwrap();
            assert!(
                observations
                    .iter()
                    .any(|get| get.observed_etag == current.e_tag)
            );
        }
    });
}

#[test]
fn conditional_errors_preserve_verified_metadata_only_for_one_strong_tag() {
    let mut cached = CachedStore::new(CacheShape {
        bypass_below: 0,
        merged_up_to: 4 * BLOCK_SIZE,
        footer_racing: false,
        intent: None,
        zero_copy_min_bytes: 0,
        memory_blocks: 1,
        disk_blocks: None,
        disk_write_through: false,
        write_through_limit: None,
        max_tracked_paths: None,
    });
    block_on(async {
        let name = ObjectName::Second;
        for (condition, keep) in [
            (ReadCondition::UnmodifiedSince(Date::BeforeLastWrite), false),
            (ReadCondition::NoneMatch(ETags::Any), false),
            (ReadCondition::NoneMatch(ETags::SupersededOrCurrent), false),
            (ReadCondition::NoneMatch(ETags::Current), true),
            (ReadCondition::Match(ETags::Superseded), true),
        ] {
            cached
                .compare_get(name, ReadRange::Whole, false, None, None)
                .await;
            cached
                .compare_get(name, ReadRange::Whole, false, Some(condition), None)
                .await;
            assert_eq!(cached.provenance.e_tag(name).is_some(), keep);
            assert_eq!(
                cached.cache().known_size(&name.path()).await.is_some(),
                keep
            );
            cached
                .compare(&Read::OpenListed {
                    name,
                    hint: OpenListedHint::WrongSizeSameETag,
                })
                .await;
        }
    });
}

#[test]
fn weak_range_reads_publish_only_accepted_metadata() {
    let mut cached = CachedStore::new(CacheShape {
        bypass_below: 0,
        merged_up_to: 0,
        footer_racing: false,
        intent: None,
        zero_copy_min_bytes: 0,
        memory_blocks: 1,
        disk_blocks: None,
        disk_write_through: false,
        write_through_limit: None,
        max_tracked_paths: None,
    });
    block_on(async {
        let name = ObjectName::First;
        let count = |extra| ByteCount { blocks: 0, extra };
        let overwrite = |extra| Write::Put {
            name,
            size: count(extra),
            mode: WriteMode::Overwrite,
        };
        cached.write(&overwrite(64)).await;
        let tag = cached.stored(name).await.unwrap().e_tag.unwrap();
        assert!(tag.starts_with("W/"));
        let open = |hint| Read::OpenListed { name, hint };
        cached.compare(&open(OpenListedHint::Current)).await;
        cached.compare_listing(Listing::Recursive, false).await;
        let span = ByteSpan {
            start: count(0),
            len: count(1),
            selector: 0,
        };
        cached.compare_get_ranges(name, &[span], None).await;
        assert!(!cached.provenance.entries[&name.path()].has_attributes);
        cached
            .compare_get(name, ReadRange::Whole, true, None, None)
            .await;
        assert!(cached.provenance.entries[&name.path()].has_attributes);

        // Both handles name the same weak tag. Only the second owns the new LIST slot.
        cached.write(&overwrite(8)).await;
        cached.compare(&open(OpenListedHint::Superseded)).await;
        cached.exercise_handle(0, 0..64).await;
        assert!(cached.provenance.is_listed(name, &tag));
        cached.exercise_handle(1, 0..64).await;
        assert_eq!(cached.provenance.get(name), ObjectProvenance::Absent);
        cached
            .compare_get(name, ReadRange::Whole, true, None, None)
            .await;
    });
    cached.assert_at_rest();
}

#[test]
fn invalidate_all_detaches_weak_handles_from_later_listed_entries() {
    let mut cached = CachedStore::new(CacheShape {
        bypass_below: 0,
        merged_up_to: 0,
        footer_racing: false,
        intent: None,
        zero_copy_min_bytes: 0,
        memory_blocks: 1,
        disk_blocks: None,
        disk_write_through: false,
        write_through_limit: None,
        max_tracked_paths: Some(2),
    });
    block_on(async {
        let name = ObjectName::First;
        let put = |extra| Write::Put {
            name,
            size: ByteCount { blocks: 0, extra },
            mode: WriteMode::Overwrite,
        };
        cached.write(&put(64)).await;
        cached
            .compare(&Read::OpenListed {
                name,
                hint: OpenListedHint::Current,
            })
            .await;
        let old = cached.provenance.listed_generation(name).unwrap();
        cached.write(&Write::InvalidateAll).await;
        cached.write(&put(8)).await;
        cached
            .compare(&Read::OpenListed {
                name,
                hint: OpenListedHint::Superseded,
            })
            .await;
        let new = cached.provenance.listed_generation(name).unwrap();
        cached.exercise_handle(0, 0..64).await;
        assert_eq!(cached.provenance.listed_generation(name), Some(new));
        assert!(new > old);
    });
    cached.assert_at_rest();
}
