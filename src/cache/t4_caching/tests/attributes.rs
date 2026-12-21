use object_store::{Attribute, Attributes};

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
    if let Some(cache) = store.cache_store().owned() {
        cache.wait_for_disk_writes();
    }
    (attributes, bytes)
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
        assert_eq!(unlisted, (csv("gzip"), data.clone()));
        assert_eq!(inner.take_asked(), [Asked::Head, bounded(0..100)]);

        let meta = block_on(store.head(&path)).unwrap();
        for options in [
            GetOptions::default(),
            GetOptions::new().with_range(Some(10..20)),
            GetOptions::new().with_head(true),
            matching(&meta),
        ] {
            assert_eq!(read(&store, &path, options).0, csv("gzip"));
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
            let (attributes, _) = read(&store, &headed_first, GetOptions::new().with_head(true));
            assert_eq!(attributes, csv("gzip"));
            assert_eq!(inner.take_asked(), asked);
        }
        list(&store);
        read(&store, &read_first, GetOptions::default());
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
        let (_dir, store, inner) = t4_caching();
        let path = Path::from("a");
        let data = file_bytes(100, 1);
        for encoding in ["gzip", "zstd"] {
            put_with(&store, &path, &data, csv(encoding));
            let written = read(&store, &path, GetOptions::default());
            assert_eq!(written, (csv(encoding), data.clone()));
        }
        assert!(!inner.take_asked().is_empty());
    });
}

/// The HEAD for a listed file's attributes finds another version: its attributes are not those of
/// the bytes cached.
#[test]
fn attributes_and_bytes_are_of_one_version_when_the_file_changed_behind_the_cache() {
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
        let (old, new) = (file_bytes(100, 1), file_bytes(100, 2));
        put_with(inner.as_ref(), &path, &old, csv("gzip"));
        read(&build(), &path, GetOptions::default());

        let store = build();
        list(&store);
        put_with(inner.as_ref(), &path, &new, csv("zstd"));
        for _ in 0..2 {
            let changed = read(&store, &path, GetOptions::default());
            assert_eq!(changed, (csv("zstd"), new.clone()));
        }

        list(&store);
        let head = block_on(store.get_opts(&path, GetOptions::new().with_head(true))).unwrap();
        assert_eq!(head.attributes, csv("zstd"));
        assert_eq!(head.meta, block_on(inner.head(&path)).unwrap());
    });
}
