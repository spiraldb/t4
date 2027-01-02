#[cfg(test)]
use object_store::PutMultipartOptions;

use super::race_store::RequestMarker;
use super::*;

impl<I: CacheInspector> EquivalenceHarness<I> {
    pub(super) async fn race(
        &mut self,
        file: FileName,
        content: ObjectContent,
        observe: Op,
        after_commit: bool,
    ) {
        if after_commit && matches!(observe, Op::List { .. }) && self.store.lists_without_tags() {
            self.race_untagged_rewrite(file, content).await;
            return;
        }
        // Establish a single pre-write version even after an external mutation.
        if !self.model.file(file).stale().is_empty() {
            self.conditional(file, &ByteRange::Full, true, false, true)
                .await;
        }
        let path = StoreAdapter::path(file);
        let cache = self.cache();
        let mut opts = RaceStore::put_options(after_commit);
        opts.extensions.insert(RequestMarker::new(&path));
        let write = cache.put_opts(&path, StoreAdapter::payload(content), opts);
        let mut siblings = Vec::new();
        let mut parts = Vec::new();
        let observation = async {
            match &observe {
                Op::GetRanges { spans, .. } => {
                    let meta = self.store.snapshot(&path).await?;
                    parts = self.race_ranges(file, &meta, content, spans).await?;
                    Ok((meta, None))
                }
                Op::Get(_) => {
                    let result = cache.get_opts(&path, GetOptions::default()).await?;
                    let meta = result.meta.clone();
                    Ok((meta, Some(result.bytes().await?)))
                }
                Op::Head { .. } => cache.head(&path).await.map(|meta| (meta, None)),
                Op::List { .. } => {
                    // Capture the full identity before LIST can yield to the writer.
                    let snapshot = self.store.snapshot(&path).await;
                    let listed: Vec<ObjectMeta> = cache.list(None).try_collect().await?;
                    let mut target = None;
                    for (index, meta) in listed.into_iter().enumerate() {
                        if meta.location == path {
                            assert!(target.replace(meta).is_none());
                        } else {
                            siblings.push((index, meta));
                        }
                    }
                    let expected = snapshot.as_ref().ok().cloned().map(|mut meta| {
                        if self.store.lists_without_tags() {
                            meta.e_tag = None;
                        }
                        meta
                    });
                    assert_eq!(target, expected);
                    Ok((snapshot?, None))
                }
                Op::OpenListedHint { .. } => {
                    let hint = self.store.snapshot(&path).await?;
                    let handle = cache.open_listed(hint.clone());
                    self.assert_cached_meta(file, handle.meta(), &hint);
                    let size = hint.size;
                    let bytes = if size == 0 {
                        Bytes::new()
                    } else {
                        handle.read(0..size, None).await?
                    };
                    Ok((hint, Some(bytes)))
                }
                _ => unreachable!(),
            }
        };
        let all = content.id().is_multiple_of(2);
        let invalidate = async {
            if all {
                cache.invalidate_all().await;
            } else {
                cache.invalidate(&path).await;
            }
        };
        let race = join(write, join(observation, invalidate));
        let (result, (observed, ())) = self.store.with_paused_reads(race).await;
        for part in parts {
            self.retain_short(&part);
        }
        // Check the answer before invalidation clears the previous LIST timestamp.
        let new_tag = result.unwrap().e_tag.unwrap();
        self.check_observation(file, content, &new_tag, observed);
        if all {
            self.model.invalidate_all();
        } else {
            self.model.invalidate(file);
        }
        if matches!(observe, Op::List { .. }) {
            let mut expected: Vec<_> = self.store.list(None).try_collect().await.unwrap();
            expected.retain(|meta| meta.location != path);
            assert_eq!(siblings.len(), expected.len());
            for ((index, meta), expected) in siblings.into_iter().zip(expected) {
                assert_eq!(meta, expected);
                if all {
                    self.observe_list_entry(index, &meta);
                } else {
                    // A sibling can share the target's epoch stripe and miss the LIST update.
                    let sibling = FileName::from_path_str(meta.location.as_ref()).unwrap();
                    self.model.mark_observed(sibling);
                    if meta.e_tag.is_none() {
                        self.model.mark_omitted_tag(sibling);
                    }
                }
            }
        }
        self.model.write_through(file, Some(content));
        let committed = self.store.snapshot(&path).await.unwrap();
        StoreAdapter::bind_commit(&mut self.model, file, &committed);
        let head = self.cache().head(&path).await.unwrap();
        assert_eq!(head.e_tag.as_ref(), Some(&new_tag));
        assert_eq!(head.size, content.size());
        let read = ReadRequest::new(file, ByteRange::Full);
        let answer = PathReadResult::read(&read, self.cache(), 0).await;
        assert_eq!(answer.observed_etag(), Some(new_tag.as_str()));
        self.check_answer(&read, &answer);
        self.retire_after_read(&read, &answer);
    }

    // Three consecutive commits can share one second. LIST then looks like a duplicate
    // of A even though the origin already serves B. The fourth commit can cross a second.
    async fn race_untagged_rewrite(&mut self, file: FileName, content: ObjectContent) {
        let path = StoreAdapter::path(file);
        let size = content.size().clamp(1, PAGE_SIZE);
        let a = ObjectContent::new((content.id() & 1) | (size << 1), size);
        let b = ObjectContent::new(a.id() ^ 1, size);
        let cache = self.cache().clone();
        cache.invalidate(&path).await;
        let first = self.store.put_content(&path, a).await;
        self.model.write_through(file, Some(a));
        StoreAdapter::bind_commit(&mut self.model, file, &first);
        assert_eq!(cache.head(&path).await.unwrap(), first);
        self.observe_open(file, &first);

        let mut opts = RaceStore::put_options(true);
        opts.extensions.insert(WriteIdentity::Content);
        let mut rewrite = pin!(cache.put_opts(&path, StoreAdapter::payload(a), opts));
        assert!(Self::poll_budget(rewrite.as_mut(), 1).is_none());
        let current = self.overwrite_and_list(file, b).await;
        assert_ne!(first.e_tag, current.e_tag);
        assert_eq!(rewrite.await.unwrap().e_tag, first.e_tag);
        assert_eq!(
            cache.known_size(&path).await,
            None,
            "admitted the superseded rewrite of A"
        );
        assert_eq!(cache.head(&path).await.unwrap(), current);
        self.observe_open(file, &current);
        let answer = cache.get(&path).await.unwrap();
        assert_eq!(answer.meta, current);
        let expected = b.whole_bytes();
        assert_eq!(answer.bytes().await.unwrap(), expected);
        let handle = cache.open(&path).await.unwrap();
        assert_eq!(handle.meta(), &current);
        assert_eq!(handle.read(0..size, None).await.unwrap(), expected);

        // A later untagged LIST must exclude B from bytes-only reads if the second changed.
        let reverted = self.overwrite_and_list(file, a).await;
        assert_eq!(reverted.e_tag, first.e_tag);
        let read = ReadRequest::new(file, ByteRange::Bounded(0..size));
        let answer = PathReadResult::read(&read, &cache, 0).await;
        self.check_answer(&read, &answer);
        self.retire_after_read(&read, &answer);
    }

    async fn overwrite_and_list(&mut self, file: FileName, content: ObjectContent) -> ObjectMeta {
        let current = self
            .store
            .put_content(&StoreAdapter::path(file), content)
            .await;
        self.model.write_behind(file, Some(content));
        StoreAdapter::bind_commit(&mut self.model, file, &current);
        let listed: Vec<_> = self.cache().list(None).try_collect().await.unwrap();
        let mut target = current.clone();
        target.e_tag = None;
        assert!(listed.contains(&target));
        for (index, meta) in listed.iter().enumerate() {
            self.observe_list_entry(index, meta);
        }
        current
    }

    fn check_observation(
        &mut self,
        file: FileName,
        content: ObjectContent,
        new_tag: &str,
        observed: object_store::Result<(ObjectMeta, Option<Bytes>)>,
    ) {
        match observed {
            Ok((meta, bytes)) => {
                StoreAdapter::assert_meta_second(&self.model, file, &meta);
                let version = if meta.e_tag.as_deref() == Some(new_tag) {
                    content
                } else {
                    let state = self.model.file(file);
                    assert_eq!(meta.e_tag.as_deref(), state.current_etag());
                    assert_eq!(meta.version.as_deref(), state.current_version());
                    state.current().unwrap()
                };
                assert_eq!(meta.size, version.size());
                if let Some(bytes) = bytes {
                    assert_same_bytes(&bytes, &version.whole_bytes());
                    self.retain_short(&bytes);
                }
            }
            Err(object_store::Error::NotFound { .. }) => {
                assert!(self.model.file(file).current().is_none())
            }
            Err(error) => panic!("unexpected race error: {error:?}"),
        }
    }

    async fn race_ranges(
        &self,
        file: FileName,
        before: &ObjectMeta,
        content: ObjectContent,
        spans: &[Range<u64>],
    ) -> object_store::Result<Vec<Bytes>> {
        let state = self.model.file(file);
        let candidates = || state.current().into_iter().chain([content]);
        match self.cache().get_ranges(&before.location, spans).await {
            Ok(parts) => {
                assert_eq!(parts.len(), spans.len());
                assert!(
                    candidates()
                        .any(|v| v.size() > 0 && parts.iter().all(|part| *part == v.bytes(0..1)))
                );
                return Ok(parts);
            }
            Err(object_store::Error::Generic {
                store: "retry HEAD",
                source,
            }) => {
                assert_eq!(state.current_version(), Some(source.to_string().as_str()));
            }
            Err(error) if store_error_kind!(&error) == StoreErrorKind::InvalidRange => {
                assert!(candidates().any(|v| v.size() == 0));
            }
            Err(error) => return Err(error),
        }
        Ok(Vec::new())
    }
}

#[cfg(test)]
impl<I: CacheInspector> EquivalenceHarness<I> {
    async fn stage_multipart(
        cache: &T4Caching,
        path: &Path,
        content: ObjectContent,
    ) -> Box<dyn object_store::MultipartUpload> {
        let mut opts = PutMultipartOptions::default();
        opts.extensions.insert(RequestMarker::new(path));
        let mut upload = cache.put_multipart_opts(path, opts).await.unwrap();
        upload
            .put_part(StoreAdapter::payload(content))
            .await
            .unwrap();
        upload
    }

    // Pause completion after B commits. The origin can revert to A before LIST.
    #[allow(dead_code, reason = "The fuzz crate also includes this module.")]
    pub(in super::super) async fn check_revert(size: u64, multipart: bool) {
        let store = Arc::new(RaceStore::default());
        let cache = T4Caching::builder(Arc::<RaceStore>::clone(&store))
            .with_memory_capacity(4 * BLOCK_SIZE)
            .with_write_through(64 << 20)
            .build()
            .unwrap();
        let file = FileName::new(0);
        let path = StoreAdapter::path(file);
        let mut model = ReferenceStore::new();
        let a = model.next_content(t4_models::FileSize::new(size));
        let b = model.next_content(t4_models::FileSize::new(size));
        let external = |content| store.put_content(&path, content);
        let first = external(a).await;
        model.write_through(file, Some(a));
        StoreAdapter::bind_commit(&mut model, file, &first);
        let old = cache.head(&path).await.unwrap();
        model.observe_open(file, size, old.e_tag.as_deref(), None);
        let marker = RequestMarker::new(&path);
        let mut upload = if multipart {
            Some(Self::stage_multipart(&cache, &path, b).await)
        } else {
            None
        };
        let mut write = pin!(async {
            if let Some(upload) = &mut upload {
                upload.complete().await
            } else {
                let mut opts = RaceStore::put_options(true);
                opts.extensions.insert(marker);
                opts.extensions.insert(WriteIdentity::Content);
                cache.put_opts(&path, StoreAdapter::payload(b), opts).await
            }
        });
        assert!(Self::poll_budget(write.as_mut(), 1).is_none());
        if !multipart {
            let middle = store.head(&path).await.unwrap();
            model.write_behind(file, Some(b));
            StoreAdapter::bind_commit(&mut model, file, &middle);
            let reverted = external(a).await;
            assert_eq!(first.e_tag, reverted.e_tag);
            model.write_behind(file, Some(a));
            StoreAdapter::bind_commit(&mut model, file, &reverted);
        }
        store.omit_list_tag();
        let listed = cache.list(None).try_next().await.unwrap().unwrap();
        assert!(listed.e_tag.is_none());
        assert_eq!(
            listed.last_modified.timestamp(),
            old.last_modified.timestamp()
        );
        model.observe_untagged_list(file, true);
        store.expect_recheck();
        let committed = write.await.unwrap().e_tag.unwrap();
        store.assert_rechecked();
        if multipart {
            model.write_through(file, Some(b));
            let meta = store.snapshot(&path).await.unwrap();
            assert_eq!(meta.e_tag.as_ref(), Some(&committed));
            StoreAdapter::bind_commit(&mut model, file, &meta);
        } else {
            let mut hint = listed;
            hint.e_tag = Some(committed);
            assert!(
                cache.open_listed(hint).try_read_memory(0..size).is_none(),
                "untagged LIST admitted the superseded B after A -> B -> A"
            );
        }
        let read = ReadRequest::new(file, ByteRange::Full);
        let answer = PathReadResult::read(&read, &cache, 0).await;
        assert_eq!(answer.observed_etag(), model.file(file).current_etag());
        answer.check(&model, &read, true);

        if !multipart {
            Self::check_new_second(&store, &cache, &mut model, b, &old).await;
        }
    }

    // The fourth commit advances the clock by five seconds. LIST omits its tag.
    async fn check_new_second(
        store: &RaceStore,
        cache: &T4Caching,
        model: &mut ReferenceStore,
        b: ObjectContent,
        old: &ObjectMeta,
    ) {
        let file = FileName::new(0);
        let path = &old.location;
        let current = store.put_content(path, b).await;
        model.write_behind(file, Some(b));
        StoreAdapter::bind_commit(model, file, &current);
        let latest = cache.list(None).try_next().await.unwrap().unwrap();
        assert!(latest.e_tag.is_none());
        assert!(latest.last_modified.timestamp() > old.last_modified.timestamp());
        model.observe_untagged_list(file, true);
        let head = cache.head(path).await.unwrap();
        assert_eq!(head, current);
        model.observe_open(file, b.size(), head.e_tag.as_deref(), None);
        let read = ReadRequest::new(file, ByteRange::Full);
        PathReadResult::read(&read, cache, 0)
            .await
            .check(model, &read, true);
    }
}
