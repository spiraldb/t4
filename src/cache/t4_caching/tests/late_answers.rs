#![expect(
    clippy::unwrap_in_result,
    reason = "An unexpected result fails the scenario."
)]
//! Which of a store's answers the cache keeps when one comes late. An e_tag can't always tell them
//! apart: S3 can give the same content the same e_tag, and some stores give none.

use object_store::Attribute;
use object_store::Attributes;

use super::*;
use crate::cache::t4_caching::known_files::KnownFiles;
use crate::io::test_schedule::TestSchedule;

#[derive(Clone, Debug)]
struct Version {
    meta: ObjectMeta,
    encoding: &'static str,
    data: Bytes,
}

impl Version {
    fn new(id: &str, e_tag: Option<&str>, encoding: &'static str, fill: u8) -> Self {
        Self {
            meta: ObjectMeta {
                location: OneFileStore::path(),
                last_modified: std::time::UNIX_EPOCH.into(),
                size: 100,
                e_tag: e_tag.map(str::to_owned),
                version: Some(id.to_owned()),
            },
            encoding,
            data: file_bytes(100, fill),
        }
    }
}

type AnswerHook = Box<dyn FnOnce() + Send>;

type ReadHook = Box<dyn FnOnce() -> object_store::Result<()> + Send>;

type DeleteInputs = BoxStream<'static, object_store::Result<Path>>;

/// Holds one version of one file, `a`.
#[derive(Default)]
struct OneFileStore {
    current: Arc<Mutex<Option<Version>>>,
    fail_deletes: Arc<AtomicBool>,
    pause_deletes: Arc<AtomicBool>,
    retained_deletes: Arc<Mutex<Option<DeleteInputs>>>,
    asked: Mutex<Vec<Asked>>,
    /// Runs once the next get or HEAD is answered, before the cache has the answer.
    answered: Mutex<Option<AnswerHook>>,
    /// Each get or HEAD takes one hook before it reads `current`.
    before_answer: Mutex<VecDeque<ReadHook>>,
}

impl OneFileStore {
    fn path() -> Path {
        Path::from("a")
    }

    fn hold(&self, version: Option<&Version>) {
        *self.current.lock().unwrap() = version.cloned();
    }

    fn set_fail_deletes(&self, fail: bool) {
        self.fail_deletes.store(fail, Ordering::Relaxed);
    }

    fn pause_next_delete(&self) {
        self.pause_deletes.store(true, Ordering::Relaxed);
    }

    fn release_retained_deletes(&self) {
        *self.retained_deletes.lock().unwrap() = None;
    }

    fn take_asked(&self) -> Vec<Asked> {
        std::mem::take(&mut self.asked.lock().unwrap())
    }

    fn once_answered(&self, hook: impl FnOnce() + Send + 'static) {
        *self.answered.lock().unwrap() = Some(Box::new(hook));
    }

    fn before_answer(&self, hook: impl FnOnce() -> object_store::Result<()> + Send + 'static) {
        self.before_answer.lock().unwrap().push_back(Box::new(hook));
    }

    fn answer(&self, options: &GetOptions) -> object_store::Result<GetResult> {
        let current = self.current.lock().unwrap().clone();
        let path = Self::path().to_string();
        let Some(Version {
            meta,
            encoding,
            data,
        }) = current
        else {
            let source = "deleted".into();
            return Err(object_store::Error::NotFound { path, source });
        };
        // Fails as a store does.
        options.check_preconditions(&meta)?;
        let range = match &options.range {
            Some(range) => range.as_range(meta.size).unwrap(),
            None => 0..meta.size,
        };
        let body = data.slice(range.start as usize..range.end as usize);
        Ok(GetResult {
            payload: GetResultPayload::Stream(stream::once(async { Ok(body) }).boxed()),
            meta,
            range,
            attributes: Attributes::from_iter([(Attribute::ContentEncoding, encoding)]),
            extensions: Extensions::new(),
        })
    }

    fn listed(&self) -> Vec<ObjectMeta> {
        let current = self.current.lock().unwrap();
        current.iter().map(|version| version.meta.clone()).collect()
    }
}

impl fmt::Debug for OneFileStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("OneFileStore").finish_non_exhaustive()
    }
}

impl fmt::Display for OneFileStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("one file")
    }
}

#[async_trait]
impl ObjectStore for OneFileStore {
    /// Written by `hold`: the cache only needs to see a write pass.
    async fn put_opts(
        &self,
        _: &Path,
        _: PutPayload,
        _: PutOptions,
    ) -> object_store::Result<PutResult> {
        Ok(PutResult {
            e_tag: None,
            version: None,
            extensions: Extensions::new(),
        })
    }

    async fn put_multipart_opts(
        &self,
        _: &Path,
        _: PutMultipartOptions,
    ) -> object_store::Result<Box<dyn MultipartUpload>> {
        unreachable!("the test does not request this operation")
    }

    async fn get_opts(&self, _: &Path, options: GetOptions) -> object_store::Result<GetResult> {
        self.asked.lock().unwrap().push(if options.head {
            Asked::Head
        } else {
            Asked::Get(options.range.clone())
        });
        let before = self.before_answer.lock().unwrap().pop_front();
        if let Some(hook) = before {
            hook()?;
        }
        let answer = self.answer(&options);
        let hook = self.answered.lock().unwrap().take();
        if let Some(hook) = hook {
            hook();
        }
        answer
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, object_store::Result<Path>>,
    ) -> BoxStream<'static, object_store::Result<Path>> {
        *self.retained_deletes.lock().unwrap() = Some(locations);
        let retained = Arc::clone(&self.retained_deletes);
        let current = Arc::clone(&self.current);
        let fail = Arc::clone(&self.fail_deletes);
        let pause = Arc::clone(&self.pause_deletes);
        stream::unfold((), move |()| {
            let retained = Arc::clone(&retained);
            let current = Arc::clone(&current);
            let fail = Arc::clone(&fail);
            let pause = Arc::clone(&pause);
            async move {
                let next = {
                    let mut guard = retained.lock().unwrap();
                    guard.as_mut()?.next().now_or_never().flatten()?
                };
                let path = match next {
                    Ok(path) => path,
                    Err(err) => return Some((Err(err), ())),
                };
                if pause.swap(false, Ordering::Relaxed) {
                    let mut yielded = false;
                    poll_fn(|_| {
                        if yielded {
                            Poll::Ready(())
                        } else {
                            yielded = true;
                            Poll::Pending
                        }
                    })
                    .await;
                }
                if path == Self::path() {
                    *current.lock().unwrap() = None;
                }
                let result = if fail.load(Ordering::Relaxed) {
                    Err(object_store::Error::Generic {
                        store: "one file",
                        source: "delete failed after removing".into(),
                    })
                } else {
                    Ok(path)
                };
                Some((result, ()))
            }
        })
        .boxed()
    }

    fn list(&self, _: Option<&Path>) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        stream::iter(self.listed().into_iter().map(Ok)).boxed()
    }

    async fn list_with_delimiter(&self, _: Option<&Path>) -> object_store::Result<ListResult> {
        Ok(ListResult {
            objects: self.listed(),
            common_prefixes: Vec::new(),
            extensions: Extensions::new(),
        })
    }

    async fn copy_opts(&self, _: &Path, _: &Path, _: CopyOptions) -> object_store::Result<()> {
        unreachable!("the test does not request this operation")
    }
}

/// A cache that tracks one path, so that opening another forgets `a`'s metadata.
fn cached() -> (CacheDirectory, T4Caching, Arc<OneFileStore>) {
    let dir = CacheDirectory::new();
    let store = Arc::new(OneFileStore::default());
    let builder = T4Caching::builder(Arc::clone(&store) as Arc<dyn ObjectStore>)
        .with_memory_capacity(4 * MIB)
        .with_max_tracked_paths(1);
    let cache = dir.holding(builder).build().unwrap();
    (dir, cache, store)
}

fn list(cache: &T4Caching) {
    let listed = cache.list(None).try_collect::<Vec<_>>().now_or_never();
    listed.expect("listed at once").unwrap();
}

fn forget(cache: &T4Caching) {
    let mut other = Version::new("other", Some("other"), "gzip", 0).meta;
    other.location = Path::from("b");
    cache.open_listed(other);
}

/// The version and encoding answered, and the body: a HEAD has none.
fn read(cache: &T4Caching, head: bool) -> (Option<String>, Attributes, Bytes) {
    let options = GetOptions::new().with_head(head);
    let answer = block_on(cache.get_opts(&OneFileStore::path(), options)).unwrap();
    let (version, attributes) = (answer.meta.version.clone(), answer.attributes.clone());
    let body = block_on(answer.into_stream().try_collect::<Vec<_>>()).unwrap();
    (version, attributes, body.into_iter().flatten().collect())
}

fn answer_of(version: &Version, head: bool) -> (Option<String>, Attributes, Bytes) {
    let body = if head {
        Bytes::new()
    } else {
        version.data.clone()
    };
    let attributes = Attributes::from_iter([(Attribute::ContentEncoding, version.encoding)]);
    (version.meta.version.clone(), attributes, body)
}

#[test]
fn verified_if_match_body_fetches_attributes_after_list() {
    TestSchedule::once(|| {
        let (_dir, cache, store) = cached();
        let version = Version::new("1", Some("tag"), "gzip", 1);
        store.hold(Some(&version));
        // Keep the bytes, then replace the metadata with a LIST answer without attributes.
        read(&cache, false);
        forget(&cache);
        list(&cache);
        let path = OneFileStore::path();
        store.take_asked();

        let options = GetOptions::new().with_if_match(Some("tag"));
        let answer = block_on(cache.get_opts(&path, options)).unwrap();
        assert_eq!(answer.attributes, answer_of(&version, false).1);
        assert_eq!(block_on(answer.bytes()).unwrap(), version.data);
        assert_eq!(store.take_asked(), [Asked::Head]);
    });
}

#[test]
fn a_late_head_does_not_replace_a_listing_made_since_it_was_sent() {
    TestSchedule::once(|| {
        let (_dir, cache, store) = cached();
        let old = Version::new("1", Some("old"), "gzip", 1);
        let new = Version::new("2", Some("new"), "zstd", 2);
        let new_again = Version::new("3", Some("new"), "zstd", 2);

        store.hold(Some(&old));
        read(&cache, false);
        forget(&cache);
        store.hold(Some(&new));
        list(&cache);

        store.hold(Some(&old));
        let (meanwhile, behind, listed) = (cache.clone(), Arc::clone(&store), new_again.clone());
        store.once_answered(move || {
            forget(&meanwhile);
            behind.hold(Some(&listed));
            list(&meanwhile);
        });
        assert_eq!(read(&cache, true), answer_of(&old, true), "its own answer");
        assert_eq!(read(&cache, false), answer_of(&new_again, false));
    });
}

#[test]
fn a_late_first_head_does_not_replace_a_listing_of_the_same_e_tag_or_none() {
    TestSchedule::once(|| {
        for e_tag in [None, Some("same")] {
            let (_dir, cache, store) = cached();
            let old = Version::new("1", e_tag, "gzip", 1);
            let new = Version::new("2", e_tag, "zstd", 1);
            store.hold(Some(&old));
            let (meanwhile, behind, listed) = (cache.clone(), Arc::clone(&store), new.clone());
            store.once_answered(move || {
                behind.hold(Some(&listed));
                list(&meanwhile);
            });
            read(&cache, true);
            assert_eq!(read(&cache, true), answer_of(&new, true), "{e_tag:?}");
        }
    });
}

#[test]
fn metadata_and_attributes_are_of_one_answer_when_the_same_bytes_are_written_again() {
    TestSchedule::once(|| {
        for (listed, forgotten) in [(true, false), (true, true), (false, false), (false, true)] {
            let (_dir, cache, store) = cached();
            let old = Version::new("1", Some("same"), "gzip", 1);
            let new = Version::new("2", Some("same"), "zstd", 1);
            store.hold(Some(&old));
            if listed {
                list(&cache);
            } else {
                read(&cache, true);
            }
            store.hold(Some(&new));
            if forgotten {
                let meanwhile = cache.clone();
                store.once_answered(move || forget(&meanwhile));
            }
            for _ in 0..2 {
                let answer = read(&cache, false);
                assert_eq!(answer, answer_of(&new, false), "{listed} {forgotten}");
            }
        }
    });
}

#[test]
fn a_late_head_that_finds_no_file_does_not_forget_one_written_since() {
    TestSchedule::once(|| {
        let (_dir, cache, store) = cached();
        let written = Version::new("2", Some("new"), "zstd", 2);
        store.hold(Some(&Version::new("1", Some("old"), "gzip", 1)));
        list(&cache);
        store.hold(None);
        let (meanwhile, behind, holds) = (cache.clone(), Arc::clone(&store), written.clone());
        store.once_answered(move || {
            let path = OneFileStore::path();
            let write = meanwhile.put(&path, PutPayload::new()).now_or_never();
            write.expect("written at once").unwrap();
            behind.hold(Some(&holds));
            let head = meanwhile.head(&path).now_or_never();
            head.expect("answered at once").unwrap();
        });
        let late = block_on(cache.head(&OneFileStore::path())).unwrap_err();
        assert!(matches!(late, object_store::Error::NotFound { .. }));
        store.take_asked();
        assert_eq!(read(&cache, true), answer_of(&written, true));
        assert_eq!(store.take_asked(), [Asked::Head]);
        assert_eq!(read(&cache, false), answer_of(&written, false));
    });
}

#[test]
fn a_head_that_finds_the_file_changed_is_kept_whatever_else_is_written_meanwhile() {
    TestSchedule::once(|| {
        let (_dir, cache, store) = cached();
        let old = Version::new("1", Some("old"), "gzip", 1);
        let new = Version::new("2", Some("new"), "zstd", 2);
        store.hold(Some(&old));
        read(&cache, false);
        forget(&cache);
        list(&cache);

        store.hold(Some(&new));
        let meanwhile = cache.clone();
        store.once_answered(move || {
            let other = Path::from("b");
            let write = meanwhile.put(&other, PutPayload::new()).now_or_never();
            write.expect("written at once").unwrap();
        });
        assert_eq!(read(&cache, true), answer_of(&new, true));
        let bytes = block_on(cache.get_ranges(&OneFileStore::path(), &[0..50, 50..100])).unwrap();
        assert_eq!(bytes.concat(), new.data);
    });
}

#[test]
fn a_late_head_is_not_kept_once_a_newer_answer_was_forgotten() {
    TestSchedule::once(|| {
        let (_dir, cache, store) = cached();
        let old = Version::new("1", Some("old"), "gzip", 1);
        let new = Version::new("2", Some("new"), "zstd", 2);
        store.hold(Some(&old));
        read(&cache, false);
        forget(&cache);
        list(&cache);

        let (meanwhile, behind, changed) = (cache.clone(), Arc::clone(&store), new.clone());
        store.once_answered(move || {
            behind.hold(Some(&changed));
            let head = version_coherence::independent_head(&meanwhile, &OneFileStore::path())
                .now_or_never();
            assert_eq!(head.expect("answered at once"), changed.meta);
            forget(&meanwhile);
        });
        assert_eq!(read(&cache, true), answer_of(&old, true), "its own answer");
        let bytes = block_on(cache.get_ranges(&OneFileStore::path(), &[0..50, 50..100])).unwrap();
        assert_eq!(bytes.concat(), new.data);
    });
}

#[test]
fn a_forwarded_read_that_finds_the_file_changed_is_kept() {
    TestSchedule::once(|| {
        let if_match = GetOptions::new().with_if_match(Some("new"));
        let if_none_match = GetOptions::new().with_if_none_match(Some("old"));
        for (e_tags, options) in [
            ([Some("old"), Some("new")], if_match),
            ([Some("old"), Some("new")], if_none_match),
            ([None, None], GetOptions::new()),
        ] {
            let (_dir, cache, store) = cached();
            let old = Version::new("1", e_tags[0], "gzip", 1);
            let new = Version::new("2", e_tags[1], "zstd", 2);
            store.hold(Some(&old));
            read(&cache, false);

            store.hold(Some(&new));
            let case = format!("{options:?}");
            let answer = block_on(cache.get_opts(&OneFileStore::path(), options)).unwrap();
            assert_eq!(answer.meta, new.meta);
            store.take_asked();
            assert_eq!(read(&cache, true), answer_of(&new, true), "{case}");
            assert_eq!(store.take_asked(), [], "{case}");
            assert_eq!(read(&cache, false), answer_of(&new, false), "{case}");
        }
    });
}

#[test]
fn a_read_of_bytes_alone_that_finds_the_file_changed_is_kept() {
    TestSchedule::once(|| {
        for by_handle in [false, true] {
            let (_dir, cache, store) = cached();
            let old = Version::new("1", None, "gzip", 1);
            let new = Version::new("2", None, "zstd", 2);
            store.hold(Some(&old));
            let path = OneFileStore::path();
            let handle = block_on(cache.open(&path)).unwrap();

            store.hold(Some(&new));
            let bytes = if by_handle {
                block_on(handle.read(0..100, None)).unwrap()
            } else {
                let ranges = block_on(cache.get_ranges(&path, &[0..50, 50..100])).unwrap();
                ranges.concat().into()
            };
            assert_eq!(bytes, new.data);
            assert_eq!(read(&cache, true), answer_of(&new, true), "{by_handle}");
        }
    });
}

#[test]
fn a_condition_that_rules_out_the_version_kept_forgets_it() {
    TestSchedule::once(|| {
        let if_none_match = |e_tags| GetOptions::new().with_if_none_match(Some(e_tags));
        let if_match = |e_tags| GetOptions::new().with_if_match(Some(e_tags));
        let both = if_match("new").with_if_none_match(Some("old, new"));
        for (options, changed, keep) in [
            (both, true, false),
            (if_none_match("new"), true, false),
            (if_match("old, other"), true, false),
            (if_none_match("old"), false, true),
            (if_none_match("other, old"), false, false),
            (if_none_match("*"), false, false),
            (if_match("other"), false, true),
        ] {
            let (_dir, cache, store) = cached();
            let old = Version::new("1", Some("old"), "gzip", 1);
            let new = Version::new("2", Some("new"), "zstd", 2);
            store.hold(Some(&old));
            read(&cache, false);
            let held = if changed { &new } else { &old };
            store.hold(Some(held));

            let case = format!("{options:?}");
            block_on(cache.get_opts(&OneFileStore::path(), options)).unwrap_err();
            store.take_asked();
            assert_eq!(read(&cache, false), answer_of(held, false), "{case}");
            assert_eq!(store.take_asked().is_empty(), keep, "{case}");
        }
    });
}

#[test]
fn a_rejected_range_answer_cannot_supply_attributes_to_a_later_head() {
    TestSchedule::once(|| {
        for through_handle in [false, true] {
            let (_dir, cache, store) = cached();
            let old = Version::new("1", Some("same"), "gzip", 1);
            let new = Version::new("2", Some("same"), "zstd", 1);
            let path = OneFileStore::path();
            store.hold(Some(&old));
            list(&cache);
            let handle = block_on(cache.open(&path)).unwrap();

            let meanwhile = cache.clone();
            let behind = Arc::clone(&store);
            let changed = new.clone();
            store.once_answered(move || {
                behind.hold(Some(&changed));
                let options = GetOptions::new().with_if_match(Some("other"));
                let result = block_on(meanwhile.get_opts(&OneFileStore::path(), options));
                assert!(matches!(
                    result,
                    Err(object_store::Error::Precondition { .. })
                ));
            });
            if through_handle {
                assert_eq!(block_on(handle.read(0..16, None)).unwrap()[0], 1);
            } else {
                assert_eq!(read(&cache, false), answer_of(&old, false));
            }
            assert_eq!(read(&cache, true), answer_of(&new, true));
        }
    });
}

#[test]
fn a_read_opened_by_listing_tells_its_own_answer_after_one_kept_through_a_write() {
    TestSchedule::once(|| {
        let (dir, _, store) = cached();
        let builder = T4Caching::builder(Arc::clone(&store) as Arc<dyn ObjectStore>)
            .with_memory_capacity(4 * MIB)
            .with_placement_policy(|sizes| FixedPlacementPolicy::new(sizes, Admit::Bypass));
        let cache = dir.holding(builder).build().unwrap();
        let old = Version::new("1", Some("same"), "gzip", 1);
        let new = Version::new("2", Some("same"), "zstd", 1);
        store.hold(Some(&old));
        cache.open_listed(old.meta.clone());
        let meanwhile = cache.clone();
        store.once_answered(move || {
            let other = Path::from("b");
            let write = meanwhile.put(&other, PutPayload::new()).now_or_never();
            write.expect("written at once").unwrap();
        });
        for version in [&old, &new] {
            store.hold(Some(version));
            let options = GetOptions::new().with_if_match(Some("same"));
            let answer = block_on(cache.get_opts(&OneFileStore::path(), options)).unwrap();
            assert_eq!(answer.meta, version.meta);
            assert_eq!(answer.attributes, answer_of(version, true).1);
        }
    });
}

#[test]
fn a_handle_kept_through_many_changes_does_not_hold_every_answer_since() {
    TestSchedule::once(|| {
        let (dir, _, store) = cached();
        let builder = T4Caching::builder(Arc::clone(&store) as Arc<dyn ObjectStore>)
            .with_memory_capacity(4 * MIB)
            .with_placement_policy(|sizes| FixedPlacementPolicy::new(sizes, Admit::Bypass));
        let cache = dir.holding(builder).build().unwrap();
        store.hold(Some(&Version::new("0", Some("same"), "gzip", 1)));
        let handle = block_on(cache.open(&OneFileStore::path())).unwrap();
        for id in 1..=4_096 {
            store.hold(Some(&Version::new(
                &id.to_string(),
                Some("same"),
                "gzip",
                1,
            )));
            block_on(cache.get_range(&OneFileStore::path(), 0..100)).unwrap();
        }
        // Were each answer held by the one before, this would overflow the stack.
        drop(handle);
    });
}

#[test]
fn delete_stream_output_error_and_cancellation_forget_repopulated_entries() {
    TestSchedule::once(|| {
        let (_dir, cache, store) = cached();
        let old = Version::new("1", Some("old"), "gzip", 1);
        let path = OneFileStore::path();
        store.hold(Some(&old));
        store.set_fail_deletes(true);
        store.pause_next_delete();

        let inputs = stream::iter([Ok(path.clone()), Ok(path.clone())]).boxed();
        let mut deleting = cache.delete_stream(inputs);

        // 1. Input `a` is consumed, then a read repopulates `KnownFiles` before the output `Err`.
        assert!(deleting.next().now_or_never().is_none());
        read(&cache, false);
        assert!(deleting.next().now_or_never().unwrap().unwrap().is_err());
        assert!(matches!(
            block_on(cache.head(&path)),
            Err(object_store::Error::NotFound { .. })
        ));

        // 2. Second `a` is consumed, repopulated, and deleted, then the caller drops `deleting`
        // while `OneFileStore` still retains the input stream.
        store.hold(Some(&old));
        store.pause_next_delete();
        assert!(deleting.next().now_or_never().is_none());
        read(&cache, false);
        store.hold(None);
        drop(deleting);
        assert!(matches!(
            block_on(cache.head(&path)),
            Err(object_store::Error::NotFound { .. })
        ));
        store.release_retained_deletes();
    });
}

fn assert_deleted(cache: &T4Caching, store: &OneFileStore) {
    assert!(matches!(
        block_on(cache.head(&OneFileStore::path())),
        Err(object_store::Error::NotFound { .. })
    ));
    assert_eq!(store.take_asked(), [Asked::Head]);
}

fn transient() -> object_store::Error {
    object_store::Error::Generic {
        store: "one file",
        source: "transient read failure".into(),
    }
}

fn reject_condition(cache: &T4Caching) {
    let options = GetOptions::new().with_if_match(Some("missing"));
    assert!(matches!(
        block_on(cache.get_opts(&OneFileStore::path(), options)),
        Err(object_store::Error::Precondition { .. })
    ));
    assert_eq!(cache.known_files_len(), 0);
}

fn write_colliding_path(cache: &T4Caching) {
    let stripe = KnownFiles::stripe_of(&OneFileStore::path());
    let other = (0..)
        .map(|n| Path::from(format!("collision-{n}")))
        .find(|path| KnownFiles::stripe_of(path) == stripe)
        .unwrap();
    block_on(cache.put(&other, PutPayload::new())).unwrap();
}

fn fail_extent(handle: &FileHandle, store: &OneFileStore) {
    let mut short = Version::new("short", None, "gzip", 2);
    short.meta.size = 50;
    store.hold(Some(&short));
    assert!(matches!(
        block_on(handle.read(0..100, None)),
        Err(object_store::Error::Precondition { .. })
    ));
}

#[test]
fn detached_handles_cannot_forget_a_later_admission_of_the_same_version() {
    TestSchedule::once(|| {
        let (_dir, cache, store) = cached();
        let old = Version::new("v1", None, "gzip", 1);
        let path = &old.meta.location;
        store.hold(Some(&old));
        let meanwhile = cache.clone();
        store.once_answered(move || reject_condition(&meanwhile));
        let rejected = block_on(cache.open(path)).unwrap();
        assert_eq!(cache.known_files_len(), 0);
        assert_eq!(block_on(cache.head(path)).unwrap(), old.meta);
        let hint = cache.open_listed(old.meta.clone());
        for detached in [rejected, hint] {
            fail_extent(&detached, &store);
            assert_eq!(block_on(cache.head(path)).unwrap(), old.meta);

            // A detached failure must also leave a cold HEAD free to publish.
            forget(&cache);
            store.hold(Some(&old));
            let behind = Arc::clone(&store);
            store.once_answered(move || fail_extent(&detached, &behind));
            assert_eq!(block_on(cache.head(path)).unwrap(), old.meta);
            store.take_asked();
            assert_eq!(block_on(cache.head(path)).unwrap(), old.meta);
            assert!(store.take_asked().is_empty());
        }
    });
}

#[test]
fn only_a_version_id_connects_untagged_handles_across_an_invalidation() {
    TestSchedule::once(|| {
        for (before, after) in [
            (None, None),
            (Some("v1"), None),
            (None, Some("v1")),
            (Some("v1"), Some("v2")),
            (Some("v1"), Some("v1")),
        ] {
            let (_dir, cache, store) = cached();
            let mut old = Version::new("v1", None, "gzip", 1);
            old.meta.version = before.map(str::to_owned);
            let path = &old.meta.location;
            store.hold(Some(&old));
            let handle = block_on(cache.open(path)).unwrap();
            reject_condition(&cache);
            let mut current = old.clone();
            current.meta.version = after.map(str::to_owned);
            store.hold(Some(&current));
            assert_eq!(block_on(cache.head(path)).unwrap(), current.meta);
            fail_extent(&handle, &store);
            let keep = before.is_none() || before != after;
            assert_eq!(
                cache.known_files_len(),
                usize::from(keep),
                "{before:?} -> {after:?}"
            );
            store.take_asked();
            assert_eq!(block_on(cache.head(path)).unwrap() == current.meta, keep);
            assert_eq!(store.take_asked().is_empty(), keep);
        }
    });
}

#[test]
fn an_unversioned_refresh_does_not_let_a_failed_handle_forget_a_distinct_version() {
    TestSchedule::once(|| {
        let (_dir, cache, store) = cached();
        let old = Version::new("v1", None, "gzip", 1);
        let mut unversioned = old.clone();
        unversioned.meta.version = None;
        let new = Version::new("v2", None, "zstd", 2);
        let path = &old.meta.location;
        store.hold(Some(&old));
        let handle = block_on(cache.open(path)).unwrap();

        let refresh = |version: &Version| {
            store.hold(Some(version));
            let options = GetOptions::new()
                .with_head(true)
                .with_if_none_match(Some("other"));
            assert_eq!(
                block_on(cache.get_opts(path, options)).unwrap().meta,
                version.meta
            );
        };
        refresh(&unversioned);
        let intermediate = block_on(cache.open(path)).unwrap();
        assert_eq!(intermediate.meta(), &unversioned.meta);
        refresh(&new);
        assert_eq!(store.take_asked(), [Asked::Head, Asked::Head, Asked::Head]);

        fail_extent(&handle, &store);
        assert_eq!(block_on(cache.head(path)).unwrap(), new.meta);
        assert_eq!(store.take_asked(), [bounded(0..100)]);

        // The unversioned handle still shares the current entry's lineage.
        fail_extent(&intermediate, &store);
        assert_eq!(cache.known_files_len(), 0);
    });
}

#[test]
fn a_stripe_collision_does_not_detach_an_unversioned_handle() {
    TestSchedule::once(|| {
        for upgrade in [false, true] {
            let (_dir, cache, store) = cached();
            let mut old = Version::new("old", None, "gzip", 1);
            old.meta.version = None;
            let path = &old.meta.location;
            store.hold(Some(&old));
            if upgrade {
                list(&cache);
            }
            let handle = block_on(cache.open(path)).unwrap();
            write_colliding_path(&cache);
            if upgrade {
                assert_eq!(block_on(cache.head(path)).unwrap(), old.meta);
            }
            assert_eq!(store.take_asked(), [Asked::Head]);
            fail_extent(&handle, &store);
            assert_eq!(cache.known_files_len(), 0, "upgrade={upgrade}");
        }
    });
}

#[test]
fn a_failed_old_handle_does_not_detach_a_new_listed_handle() {
    TestSchedule::once(|| {
        let (_dir, cache, store) = cached();
        let mut old = Version::new("v1", None, "gzip", 1);
        store.hold(Some(&old));
        let handle = block_on(cache.open(&old.meta.location)).unwrap();
        forget(&cache);
        old.meta.version = None;
        let replacement = cache.open_listed(old.meta);
        fail_extent(&handle, &store);
        assert_eq!(cache.known_files_len(), 1);
        fail_extent(&replacement, &store);
        assert_eq!(cache.known_files_len(), 0);
    });
}

#[test]
fn terminal_span_error_forgets_the_same_version_after_head() {
    TestSchedule::once(|| {
        for retry_head in [false, true] {
            for evict in [false, true] {
                for tag in [None, Some(r#"W/"old""#)] {
                    let (_dir, cache, store) = cached();
                    let path = OneFileStore::path();
                    let old = Version::new("v1", tag, "gzip", 1);
                    store.hold(Some(&old));
                    list(&cache);
                    let meanwhile = cache.clone();
                    let behind = Arc::clone(&store);
                    store.before_answer(move || {
                        if evict {
                            forget(&meanwhile);
                        }
                        assert_eq!(read(&meanwhile, true), answer_of(&old, true));
                        behind.hold(None);
                        if retry_head {
                            // The span sees NotFound. Only the retry HEAD fails transiently.
                            behind.before_answer(|| Err(transient()));
                            Ok(())
                        } else {
                            Err(transient())
                        }
                    });
                    let result = block_on(cache.get_ranges(&path, &[0..50, 50..100]));
                    assert!(matches!(result, Err(object_store::Error::Generic { .. })));
                    let mut expected = vec![bounded(0..100), Asked::Head];
                    if retry_head {
                        expected.push(Asked::Head);
                    }
                    assert_eq!(store.take_asked(), expected);
                    assert_deleted(&cache, &store);
                }
            }
        }
    });
}

#[test]
fn final_span_not_found_forgets_the_same_version_after_fifo_eviction() {
    TestSchedule::once(|| {
        let (_dir, cache, store) = cached();
        let path = OneFileStore::path();
        let old = Version::new("v1", None, "gzip", 1);
        store.hold(Some(&old));
        list(&cache);
        for _ in 0..2 {
            store.before_answer(|| {
                Err(object_store::Error::NotFound {
                    path: OneFileStore::path().to_string(),
                    source: "missing span".into(),
                })
            });
            store.before_answer(|| Ok(())); // The retry HEAD succeeds.
        }
        let meanwhile = cache.clone();
        let behind = Arc::clone(&store);
        store.before_answer(move || {
            forget(&meanwhile);
            assert_eq!(read(&meanwhile, true), answer_of(&old, true));
            behind.hold(None);
            Ok(())
        });
        let result = block_on(cache.get_ranges(&path, &[0..50, 50..100]));
        assert!(matches!(result, Err(object_store::Error::NotFound { .. })));
        assert_eq!(
            store.take_asked(),
            [
                bounded(0..100),
                Asked::Head,
                bounded(0..100),
                Asked::Head,
                bounded(0..100),
                Asked::Head
            ]
        );
        assert_deleted(&cache, &store);
    });
}

#[test]
fn untagged_extent_mismatch_requires_a_version_match_only_after_fifo_eviction() {
    TestSchedule::once(|| {
        for evict in [false, true] {
            for omit_version in [false, true] {
                let (_dir, cache, store) = cached();
                let path = OneFileStore::path();
                let old = Version::new("v1", None, "gzip", 1);
                let mut listed = old.clone();
                if omit_version {
                    listed.meta.version = None;
                }
                if evict {
                    store.hold(Some(&old));
                } else {
                    store.hold(Some(&listed));
                    list(&cache);
                }
                let handle = block_on(cache.open(&path)).unwrap();
                if evict {
                    forget(&cache);
                }
                if evict && omit_version {
                    store.hold(Some(&listed));
                    list(&cache);
                } else {
                    store.hold(Some(&old));
                    assert_eq!(read(&cache, true), answer_of(&old, true));
                }
                store.take_asked();
                fail_extent(&handle, &store);
                assert_eq!(store.take_asked(), [bounded(0..100)]);
                store.hold(None);
                // Without a version, only an in-place upgrade connects the two snapshots.
                assert_eq!(cache.known_files_len(), usize::from(evict && omit_version));
                assert_deleted(&cache, &store);
            }
        }
    });
}

#[test]
fn untagged_extent_mismatch_fences_a_cold_head_after_fifo_eviction() {
    TestSchedule::once(|| {
        for insert_hint in [false, true] {
            let (_dir, cache, store) = cached();
            let path = OneFileStore::path();
            let old = Version::new("v1", None, "gzip", 1);
            store.hold(Some(&old));
            list(&cache);
            let handle = block_on(cache.open(&path)).unwrap();
            forget(&cache);

            write_colliding_path(&cache);
            // The cold HEAD starts after the collision. Its answer must not refill the slot.
            let meanwhile = cache.clone();
            let behind = Arc::clone(&store);
            store.once_answered(move || {
                let mut short = Version::new("v2", None, "gzip", 2);
                short.meta.size = 50;
                if insert_hint {
                    meanwhile.open_listed(short.meta.clone());
                }
                behind.hold(Some(&short));
                assert!(matches!(
                    block_on(handle.read(0..100, None)),
                    Err(object_store::Error::Precondition { .. })
                ));
                behind.hold(None);
            });
            assert_eq!(block_on(cache.head(&path)).unwrap(), old.meta);
            assert_eq!(store.take_asked(), [Asked::Head, bounded(0..100)]);
            assert_deleted(&cache, &store);
        }
    });
}

#[test]
fn late_span_error_preserves_a_distinct_untagged_version_with_the_same_size_and_time() {
    TestSchedule::once(|| {
        let (_dir, cache, store) = cached();
        let path = OneFileStore::path();
        let old = Version::new("v1", None, "gzip", 1);
        let new = Version::new("v2", None, "zstd", 2);
        store.hold(Some(&old));
        list(&cache);
        let meanwhile = cache.clone();
        let behind = Arc::clone(&store);
        let replacement = new.clone();
        store.before_answer(move || {
            behind.hold(Some(&replacement));
            assert_eq!(read(&meanwhile, true), answer_of(&replacement, true));
            Err(transient())
        });
        let result = block_on(cache.get_ranges(&path, &[0..50, 50..100]));
        assert!(matches!(result, Err(object_store::Error::Generic { .. })));
        assert_eq!(store.take_asked(), [bounded(0..100), Asked::Head]);
        assert_eq!(block_on(cache.head(&path)).unwrap(), new.meta);
        assert!(store.take_asked().is_empty());
    });
}

#[test]
fn unversioned_span_not_found_retires_a_list_entry_upgraded_by_head() {
    TestSchedule::once(|| {
        for tag in [None, Some(r#"W/"old""#)] {
            let (_dir, cache, store) = cached();
            let path = OneFileStore::path();
            let mut old = Version::new("old", tag, "gzip", 1);
            old.meta.version = None;
            store.hold(Some(&old));
            list(&cache);
            let meanwhile = cache.clone();
            let behind = Arc::clone(&store);
            store.before_answer(move || {
                assert_eq!(
                    block_on(meanwhile.head(&old.meta.location)).unwrap(),
                    old.meta
                );
                behind.hold(None);
                Ok(())
            });
            let late = block_on(cache.get_ranges(&path, &[0..50, 50..100]));
            assert!(matches!(late, Err(object_store::Error::NotFound { .. })));
            assert_eq!(store.take_asked(), [bounded(0..100), Asked::Head]);
            assert!(matches!(
                block_on(cache.head(&path)),
                Err(object_store::Error::NotFound { .. })
            ));
            assert_eq!(store.take_asked(), [Asked::Head]);
        }
    });
}

#[test]
fn a_late_not_found_evicts_a_verified_entry_without_an_intervening_local_write() {
    TestSchedule::once(|| {
        for write_other_path in [false, true] {
            let (_dir, cache, store) = cached();
            let old = Version::new("old", Some("old"), "gzip", 1);
            store.hold(Some(&old));
            list(&cache);
            let meanwhile = cache.clone();
            let behind = Arc::clone(&store);
            store.before_answer(move || {
                forget(&meanwhile);
                if write_other_path {
                    let other = Path::from("b");
                    meanwhile
                        .put(&other, PutPayload::new())
                        .now_or_never()
                        .expect("written at once")
                        .unwrap();
                }
                assert_eq!(read(&meanwhile, false), answer_of(&old, false));
                behind.hold(None);
                Ok(())
            });
            let late = block_on(cache.head(&OneFileStore::path())).unwrap_err();
            assert!(matches!(late, object_store::Error::NotFound { .. }));
            assert!(matches!(
                block_on(cache.head(&OneFileStore::path())),
                Err(object_store::Error::NotFound { .. })
            ));
            assert!(matches!(
                block_on(cache.get_opts(&OneFileStore::path(), GetOptions::new())),
                Err(object_store::Error::NotFound { .. })
            ));
        }
    });
}

#[test]
fn one_delete_result_respects_the_inner_buffer_limit() {
    use super::super::known_files::InFlightDeletes;
    TestSchedule::once(|| {
        let (_dir, cache, _) = t4_caching();
        let known = Arc::new(KnownFiles::new(
            NonZeroUsize::MIN,
            Arc::downgrade(&cache.cache_store()),
        ));
        let pulls = Arc::new(AtomicUsize::new(0));
        let count = Arc::clone(&pulls);
        let input = stream::iter((0..32).map(move |n| {
            count.fetch_add(1, Ordering::Relaxed);
            Ok(Path::from(n.to_string()))
        }))
        .boxed();
        let mut deletes = InFlightDeletes::wrap_stream(&known, input, |paths| {
            paths.map(std::future::ready).buffered(10).boxed()
        });
        assert_eq!(block_on(deletes.next()).unwrap().unwrap(), Path::from("0"));
        assert_eq!(pulls.load(Ordering::Relaxed), 10);
    });
}

#[test]
fn rollback_handle_observes_newest_attributes() {
    TestSchedule::once(|| {
        let (_dir, cache, store) = cached();
        let a = Version::new("1", Some("same"), "gzip", 1);
        let b = Version::new("2", Some("same"), "zstd", 1);
        let path = OneFileStore::path();
        store.hold(Some(&a));
        let handle = block_on(cache.open(&path)).unwrap();

        store.hold(Some(&b));
        let options = GetOptions::new()
            .with_head(true)
            .with_if_match(Some("same"));
        let answer = block_on(cache.get_opts(&path, options)).unwrap();
        assert_eq!(answer.meta, b.meta);
        assert_eq!(read(&cache, true), answer_of(&b, true));

        store.hold(Some(&a));
        assert_eq!(block_on(handle.read(0..16, None)).unwrap()[0], 1);
        assert_eq!(read(&cache, true), answer_of(&a, true));
    });
}
