use object_store::Attribute;
use object_store::Attributes;

use super::*;
use crate::io::test_schedule::TestSchedule;

fn csv(encoding: &'static str) -> Attributes {
    Attributes::from_iter([
        (Attribute::ContentType, "text/csv"),
        (Attribute::ContentEncoding, encoding),
        (Attribute::Metadata("owner".into()), "tests"),
    ])
}

fn put_with(store: &dyn ObjectStore, path: &Path, data: &Bytes, attributes: Attributes) {
    block_on(store.put_opts(path, data.clone().into(), attributes.into())).unwrap();
}

fn read(store: &T4Caching, path: &Path, options: GetOptions) -> (Attributes, Bytes) {
    let answer = block_on(store.get_opts(path, options)).unwrap();
    let attributes = answer.attributes.clone();
    let bytes = block_on(answer.bytes()).unwrap();
    if let Some(cache) = store.cache_store().local_cache() {
        cache.wait_for_disk_writes();
    }
    (attributes, bytes)
}

/// Without the body: a HEAD has none to read.
fn attributes_of(store: &T4Caching, path: &Path, options: GetOptions) -> Attributes {
    block_on(store.get_opts(path, options)).unwrap().attributes
}

fn matching(meta: &ObjectMeta) -> GetOptions {
    GetOptions::new().with_if_match(meta.e_tag.clone())
}

fn list(store: &T4Caching) {
    block_on(store.list(None).try_collect::<Vec<_>>()).unwrap();
}

#[test]
fn reads_answer_the_stores_attributes_for_the_requests_they_sent_already() {
    TestSchedule::check(|| {
        let (_dir, store, inner) = t4_caching();
        let path = Path::from("a");
        let data = file_bytes(100, 1);
        put_with(inner.as_ref(), &path, &data, csv("gzip"));

        let unlisted = read(&store, &path, GetOptions::default());
        assert_eq!(unlisted, (csv("gzip"), data));
        assert_eq!(inner.take_asked(), [Asked::Head, bounded(0..100)]);

        let meta = block_on(store.head(&path)).unwrap();
        for options in [
            GetOptions::default(),
            GetOptions::new().with_range(Some(10..20)),
            GetOptions::new().with_head(true),
            matching(&meta),
        ] {
            assert_eq!(attributes_of(&store, &path, options), csv("gzip"));
        }
        assert_eq!(inner.take_asked(), [], "warm");
    });
}

#[test]
fn a_listed_files_get_tells_its_attributes_and_a_head_does_where_none_is_sent() {
    TestSchedule::check(|| {
        let (_dir, store, inner) = t4_caching();
        let (read_first, headed_first) = (Path::from("a"), Path::from("b"));
        let data = file_bytes(100, 1);
        for path in [&read_first, &headed_first] {
            put_with(inner.as_ref(), path, &data, csv("gzip"));
        }
        list(&store);

        for asked in [vec![bounded(0..100)], vec![]] {
            let (attributes, _) = read(&store, &read_first, GetOptions::default());
            assert_eq!(attributes, csv("gzip"));
            assert_eq!(inner.take_asked(), asked);
        }
        for asked in [vec![Asked::Head], vec![]] {
            let head = GetOptions::new().with_head(true);
            let attributes = attributes_of(&store, &headed_first, head);
            assert_eq!(attributes, csv("gzip"));
            assert_eq!(inner.take_asked(), asked);
        }
        list(&store);
        let (attributes, _) = read(&store, &read_first, GetOptions::default());
        assert_eq!(attributes, csv("gzip"));
        assert_eq!(inner.take_asked(), [], "a later listing forgets none");
    });
}

/// The disk tier keeps blocks, not attributes.
#[test]
fn after_a_restart_a_listed_file_costs_one_head_and_an_opened_one_nothing() {
    TestSchedule::check(|| {
        let dir = CacheDirectory::new();
        let inner = Arc::new(CountingStore::default());
        let build = || {
            dir.builder(&inner)
                .with_placement_policy(|sizes| FixedPlacementPolicy::new(sizes, Admit::Disk))
                .build()
                .unwrap()
        };
        let path = Path::from("a");
        let data = file_bytes(100, 1);
        put_with(inner.as_ref(), &path, &data, csv("gzip"));
        let meta = block_on(inner.head(&path)).unwrap();

        let store = build();
        store.open_listed(meta.clone());
        inner.take_asked();
        for asked in [vec![bounded(0..100)], vec![]] {
            let cold_then_warm = read(&store, &path, matching(&meta));
            assert_eq!(cold_then_warm, (csv("gzip"), data.clone()));
            assert_eq!(inner.take_asked(), asked);
        }
        drop(store);

        let store = build();
        store.open_listed(meta.clone());
        let opened = read(&store, &path, matching(&meta));
        assert_eq!(opened, (Attributes::default(), data.clone()));
        assert_eq!(inner.take_asked(), []);

        list(&store);
        let ranges = block_on(store.get_ranges(&path, &[0..10, 90..100])).unwrap();
        assert_eq!(ranges, [data.slice(0..10), data.slice(90..100)]);
        assert_eq!(inner.take_asked(), [], "bytes alone need no attributes");
        for asked in [vec![Asked::Head], vec![]] {
            let listed = read(&store, &path, GetOptions::default());
            assert_eq!(listed, (csv("gzip"), data.clone()));
            assert_eq!(inner.take_asked(), asked);
        }
    });
}

#[test]
fn a_write_through_the_cache_replaces_the_attributes() {
    TestSchedule::check(|| {
        let path = Path::from("a");
        let data = file_bytes(100, 1);
        for (write_through, asked) in [
            (0, vec![Asked::Head, bounded(0..100)]),
            (MIB, vec![Asked::Head]),
        ] {
            let dir = CacheDirectory::new();
            let inner = Arc::new(CountingStore::default());
            let store = dir
                .builder(&inner)
                .with_write_through_limit(write_through)
                .build()
                .unwrap();
            for encoding in ["gzip", "zstd"] {
                put_with(&store, &path, &data, csv(encoding));
                let written = read(&store, &path, GetOptions::default());
                assert_eq!(written, (csv(encoding), data.clone()));
                assert_eq!(inner.take_asked(), asked);
            }
        }
    });
}

/// The HEAD for a listed file's attributes finds another version: its attributes are not those of
/// the bytes cached.
#[test]
fn attributes_and_bytes_are_of_one_version_when_the_file_changed_behind_the_cache() {
    TestSchedule::check(|| {
        let path = Path::from("a");
        let (old, new) = (file_bytes(100, 1), file_bytes(100, 2));
        for if_match in [false, true] {
            let dir = CacheDirectory::new();
            let inner = Arc::new(CountingStore::default());
            let build = || {
                dir.builder(&inner)
                    .with_placement_policy(|sizes| FixedPlacementPolicy::new(sizes, Admit::Disk))
                    .build()
                    .unwrap()
            };
            put_with(inner.as_ref(), &path, &old, csv("gzip"));
            let meta = block_on(inner.head(&path)).unwrap();
            read(&build(), &path, GetOptions::default());

            let store = build();
            list(&store);
            put_with(inner.as_ref(), &path, &new, csv("zstd"));
            inner.take_asked();
            if if_match {
                let error = block_on(store.get_opts(&path, matching(&meta))).unwrap_err();
                assert!(matches!(error, object_store::Error::Precondition { .. }));
            } else {
                let changed = read(&store, &path, GetOptions::default());
                assert_eq!(changed, (csv("zstd"), new.clone()));
            }
            assert_eq!(inner.take_asked(), [Asked::Head, Asked::Get(None)]);
        }
    });
}

#[test]
fn a_head_of_a_listed_file_answers_with_the_version_the_store_holds_and_keeps_it() {
    TestSchedule::check(|| {
        let (_dir, store, inner) = t4_caching();
        let path = Path::from("a");
        put_with(inner.as_ref(), &path, &file_bytes(100, 1), csv("gzip"));
        list(&store);
        put_with(inner.as_ref(), &path, &file_bytes(100, 2), csv("zstd"));
        let stored = block_on(inner.head(&path)).unwrap();
        inner.take_asked();
        for asked in [vec![Asked::Head], vec![]] {
            let options = GetOptions::new().with_head(true);
            let head = block_on(store.get_opts(&path, options)).unwrap();
            assert_eq!((head.attributes, head.meta), (csv("zstd"), stored.clone()));
            assert_eq!(inner.take_asked(), asked);
        }
    });
}

/// What a GET told is its reader's, though the cache forgets it meanwhile.
#[test]
fn a_read_keeps_the_attributes_of_its_own_get() {
    TestSchedule::check(|| {
        let data = file_bytes(100, 1);
        let path = Path::from("a");
        for opened in [true, false] {
            for evicted in [true, false] {
                let dir = CacheDirectory::new();
                let inner = Arc::new(CountingStore::default());
                let store = dir
                    .builder(&inner)
                    .with_max_tracked_paths(1)
                    .build()
                    .unwrap();
                put_with(inner.as_ref(), &path, &data, csv("gzip"));
                let meta = block_on(inner.head(&path)).unwrap();
                let options = if opened {
                    store.open_listed(meta.clone());
                    matching(&meta)
                } else {
                    list(&store);
                    GetOptions::default()
                };
                let meanwhile = store.clone();
                let mut unrelated = meta.clone();
                unrelated.location = Path::from("b");
                inner.next_body(move |body| {
                    if evicted {
                        stream::once(async move {
                            meanwhile.open_listed(unrelated);
                            Ok(body)
                        })
                        .boxed()
                    } else {
                        let write = meanwhile
                            .put(&unrelated.location, PutPayload::new())
                            .now_or_never();
                        write.expect("written at once").unwrap();
                        stream::once(async move { Ok(body) }).boxed()
                    }
                });
                inner.take_asked();
                let case = format!("opened={opened}, evicted={evicted}");
                let answer = read(&store, &path, options.clone());
                assert_eq!(answer, (csv("gzip"), data.clone()), "{case}");
                assert_eq!(inner.take_asked(), [bounded(0..100)], "{case}");
                if evicted {
                    continue;
                }
                if opened {
                    store.open_listed(meta);
                }
                let again = read(&store, &path, options);
                assert_eq!(again, (csv("gzip"), data.clone()), "{case}");
                assert_eq!(inner.take_asked(), [], "{case}");
            }
        }
    });
}

#[test]
fn an_answer_sent_before_a_listing_does_not_take_the_place_of_a_newer_version_it_named() {
    TestSchedule::check(|| {
        let dir = CacheDirectory::new();
        let inner = Arc::new(CountingStore::default());
        let store = dir
            .builder(&inner)
            .with_max_tracked_paths(1)
            .build()
            .unwrap();
        let path = Path::from("a");
        let (old, new) = (file_bytes(100, 1), file_bytes(100, 2));
        put_with(inner.as_ref(), &path, &old, csv("gzip"));
        let opened = block_on(store.open(&path)).unwrap();
        let mut unrelated = opened.meta().clone();
        unrelated.location = Path::from("b");
        store.open_listed(unrelated);

        let (meanwhile, behind, changed) = (store.clone(), Arc::clone(&inner), new.clone());
        inner.next_body(move |body| {
            let change = async {
                let path = Path::from("a");
                let attributes = csv("zstd").into();
                behind.put_opts(&path, changed.into(), attributes).await?;
                meanwhile.list(None).try_collect::<Vec<_>>().await
            };
            change.now_or_never().expect("done at once").unwrap();
            stream::once(async move { Ok(body) }).boxed()
        });
        assert_eq!(block_on(opened.read(0..100, None)).unwrap(), old);
        let listed = read(&store, &path, GetOptions::default());
        assert_eq!(listed, (csv("zstd"), new));
    });
}

#[test]
fn metadata_probes_keep_the_request_extensions() {
    TestSchedule::check(|| {
        let (_dir, store, inner) = t4_caching();
        let cold = Path::from("cold");
        let listed = Path::from("listed");
        for path in [&cold, &listed] {
            put(inner.as_ref(), path, &file_bytes(32, 1));
        }
        let probes = Arc::new(Mutex::new(Vec::new()));
        let seen = Arc::clone(&probes);
        inner.on_get(move |origin, path, options| {
            if options.head {
                seen.lock()
                    .unwrap()
                    .push(options.extensions.get::<u32>().copied());
            }
            origin.get_opts(path, options)
        });
        let request = |id: u32| {
            let mut extensions = Extensions::new();
            extensions.insert(id);
            GetOptions::new().with_extensions(extensions)
        };
        read(&store, &cold, request(1));
        list(&store);
        attributes_of(&store, &listed, request(2).with_head(true));
        read(&store, &cold, request(3).with_range(Some(30..40)));
        assert_eq!(*probes.lock().unwrap(), [Some(1), Some(2), Some(3)]);
    });
}
