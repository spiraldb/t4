use std::collections::{HashMap, HashSet};

use futures_util::future::BoxFuture;

use super::*;
use crate::cache::cache_stores::{CacheStore, ReadRound};
use crate::cache::policy::ReadPolicy;
use crate::cache::storage::ForgetCondition;
use crate::io::error::Result as CacheResult;
use crate::io::sync::atomic::AtomicU64;
use crate::io::test_schedule::TestSchedule;

/// Wraps a [`CacheStore`] to count `forget_matching` calls without altering cache behavior.
struct CountingForgetStore {
    inner: Arc<dyn CacheStore>,
    forget_calls: AtomicUsize,
}

impl CountingForgetStore {
    fn new(inner: Arc<dyn CacheStore>) -> Arc<Self> {
        Arc::new(Self {
            inner,
            forget_calls: AtomicUsize::new(0),
        })
    }

    fn forget_calls(&self) -> usize {
        self.forget_calls.load(Ordering::Acquire)
    }

    fn take_forget_calls(&self) -> usize {
        self.forget_calls.swap(0, Ordering::AcqRel)
    }
}

impl CacheStore for CountingForgetStore {
    fn try_read_resident_block(
        &self,
        path: &[u8],
        e_tag: &str,
        size: u64,
        range: Range<u64>,
        intent: Option<ReadIntent>,
    ) -> Option<Bytes> {
        self.inner
            .try_read_resident_block(path, e_tag, size, range, intent)
    }

    fn start_read<'s>(
        &'s self,
        path: &'s [u8],
        e_tag: &'s str,
        size: u64,
        range: Range<u64>,
        intent: Option<ReadIntent>,
        reads: &'s dyn ReadPolicy,
    ) -> BoxFuture<'s, CacheResult<Option<Box<dyn ReadRound<'s> + 's>>>> {
        self.inner
            .start_read(path, e_tag, size, range, intent, reads)
    }

    fn try_read_memory(
        &self,
        path: &[u8],
        e_tag: &str,
        size: u64,
        range: Range<u64>,
    ) -> Option<Bytes> {
        self.inner.try_read_memory(path, e_tag, size, range)
    }

    fn admit_written<'s>(
        &'s self,
        path: &'s [u8],
        e_tag: &'s str,
        size: u64,
        pieces: &'s [Bytes],
    ) -> BoxFuture<'s, ()> {
        self.inner.admit_written(path, e_tag, size, pieces)
    }

    fn known_size<'s>(&'s self, path: &'s [u8]) -> BoxFuture<'s, Option<u64>> {
        self.inner.known_size(path)
    }

    fn forget_matching(&self, path: &[u8], condition: &ForgetCondition) {
        self.forget_calls.fetch_add(1, Ordering::AcqRel);
        self.inner.forget_matching(path, condition);
    }

    fn population_epoch(&self) -> u64 {
        self.inner.population_epoch()
    }

    fn shutdown(&self) -> BoxFuture<'_, CacheResult<()>> {
        self.inner.shutdown()
    }
}

#[derive(Clone, Copy, Debug)]
enum DeleteAction {
    DeleteOk,
    DeleteThenErr,
    FailWithoutDelete,
    NotSupportedWithoutDelete,
}

/// Composable [`CountingStore`] wrapper for scripting untagged metadata, pre/post-commit `put`
/// pausing/ETag collisions, timestamp shifts, and per-path `delete_stream` outcomes without
/// duplicating [`ObjectStore`] forwarding boilerplate.
#[derive(Debug)]
struct ScriptedBackendStore {
    inner: Arc<CountingStore>,
    untagged: Mutex<HashSet<Path>>,
    pre_commit_gate: Mutex<Option<(mpsc::Sender<()>, mpsc::Receiver<()>)>>,
    post_commit_gate: Mutex<Option<(mpsc::Sender<()>, mpsc::Receiver<()>)>>,
    fixed_e_tag: Mutex<Option<String>>,
    timestamp_bump_secs: AtomicU64,
    default_delete: Mutex<Option<DeleteAction>>,
    delete_overrides: Mutex<HashMap<Path, DeleteAction>>,
    max_batch_len: Arc<AtomicUsize>,
    batch_calls: AtomicUsize,
}

impl ScriptedBackendStore {
    fn new(inner: Arc<CountingStore>) -> Arc<Self> {
        Arc::new(Self {
            inner,
            untagged: Mutex::new(HashSet::new()),
            pre_commit_gate: Mutex::new(None),
            post_commit_gate: Mutex::new(None),
            fixed_e_tag: Mutex::new(None),
            timestamp_bump_secs: AtomicU64::new(0),
            default_delete: Mutex::new(None),
            delete_overrides: Mutex::new(HashMap::new()),
            max_batch_len: Arc::new(AtomicUsize::new(0)),
            batch_calls: AtomicUsize::new(0),
        })
    }

    fn with_default_delete(inner: Arc<CountingStore>, action: DeleteAction) -> Arc<Self> {
        let store = Self::new(inner);
        *store.default_delete.lock().unwrap() = Some(action);
        store
    }

    fn set_untagged(&self, path: Path, is_untagged: bool) {
        let mut guard = self.untagged.lock().unwrap();
        if is_untagged {
            guard.insert(path);
        } else {
            guard.remove(&path);
        }
    }

    fn gate_next_put_before_commit(&self) -> (mpsc::Receiver<()>, mpsc::Sender<()>) {
        let (entered_tx, entered_rx) = mpsc::channel();
        let (release_tx, release_rx) = mpsc::channel();
        *self.pre_commit_gate.lock().unwrap() = Some((entered_tx, release_rx));
        (entered_rx, release_tx)
    }

    fn gate_next_put_after_commit(&self) -> (mpsc::Receiver<()>, mpsc::Sender<()>) {
        let (committed_tx, committed_rx) = mpsc::channel();
        let (release_tx, release_rx) = mpsc::channel();
        *self.post_commit_gate.lock().unwrap() = Some((committed_tx, release_rx));
        (committed_rx, release_tx)
    }

    fn set_fixed_e_tag(&self, e_tag: Option<&str>) {
        *self.fixed_e_tag.lock().unwrap() = e_tag.map(str::to_owned);
    }

    fn set_timestamp_bump_secs(&self, secs: u64) {
        self.timestamp_bump_secs.store(secs, Ordering::Release);
    }

    fn set_delete_action(&self, path: Path, action: DeleteAction) {
        self.delete_overrides.lock().unwrap().insert(path, action);
    }

    fn max_batch_len(&self) -> usize {
        self.max_batch_len.load(Ordering::Acquire)
    }

    fn batch_calls(&self) -> usize {
        self.batch_calls.load(Ordering::Acquire)
    }

    fn rewrite_meta(&self, mut meta: ObjectMeta, is_untagged: bool) -> ObjectMeta {
        if is_untagged {
            meta.e_tag = None;
        } else if let Some(fixed) = self.fixed_e_tag.lock().unwrap().clone() {
            meta.e_tag = Some(fixed);
        }
        let bump = self.timestamp_bump_secs.load(Ordering::Acquire);
        if bump > 0 {
            meta.last_modified += std::time::Duration::from_secs(bump);
        }
        meta
    }
}

impl fmt::Display for ScriptedBackendStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "scripted-backend {}", self.inner)
    }
}

#[async_trait]
impl ObjectStore for ScriptedBackendStore {
    async fn put_opts(
        &self,
        location: &Path,
        payload: PutPayload,
        opts: PutOptions,
    ) -> object_store::Result<PutResult> {
        let pre_gate = self.pre_commit_gate.lock().unwrap().take();
        if let Some((entered_tx, release_rx)) = pre_gate {
            let _ = entered_tx.send(());
            let _ = release_rx.recv();
        }
        let gate = self.post_commit_gate.lock().unwrap().take();
        let mut result = self.inner.put_opts(location, payload, opts).await?;
        if self.untagged.lock().unwrap().contains(location) {
            result.e_tag = None;
        } else if let Some(fixed) = self.fixed_e_tag.lock().unwrap().clone() {
            result.e_tag = Some(fixed);
        }
        if let Some((committed_tx, release_rx)) = gate {
            let _ = committed_tx.send(());
            let _ = release_rx.recv();
        }
        Ok(result)
    }

    async fn put_multipart_opts(
        &self,
        location: &Path,
        opts: PutMultipartOptions,
    ) -> object_store::Result<Box<dyn MultipartUpload>> {
        self.inner.put_multipart_opts(location, opts).await
    }

    async fn get_opts(
        &self,
        location: &Path,
        mut options: GetOptions,
    ) -> object_store::Result<GetResult> {
        let is_untagged = self.untagged.lock().unwrap().contains(location);
        if !is_untagged
            && let Some(fixed) = self.fixed_e_tag.lock().unwrap().clone()
            && options.if_match.as_deref() == Some(fixed.as_str())
        {
            options.if_match = None;
        }
        let mut result = self.inner.get_opts(location, options).await?;
        result.meta = self.rewrite_meta(result.meta, is_untagged);
        Ok(result)
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, object_store::Result<Path>>,
    ) -> BoxStream<'static, object_store::Result<Path>> {
        let Some(default_action) = *self.default_delete.lock().unwrap() else {
            return self.inner.delete_stream(locations);
        };
        self.batch_calls.fetch_add(1, Ordering::AcqRel);
        let store = Arc::clone(&self.inner);
        let overrides = self.delete_overrides.lock().unwrap().clone();
        let seen_in_batch = Arc::new(AtomicUsize::new(0));
        let max_batch_len = Arc::clone(&self.max_batch_len);
        locations
            .then(move |item| {
                let store = Arc::clone(&store);
                let overrides = overrides.clone();
                let count = seen_in_batch.fetch_add(1, Ordering::AcqRel) + 1;
                max_batch_len.fetch_max(count, Ordering::AcqRel);
                async move {
                    let path = item?;
                    let action = overrides.get(&path).copied().unwrap_or(default_action);
                    match action {
                        DeleteAction::DeleteOk => {
                            store.delete(&path).await?;
                            Ok(path)
                        }
                        DeleteAction::DeleteThenErr => {
                            let _ = store.delete(&path).await;
                            Err(object_store::Error::Generic {
                                store: "scripted-delete",
                                source: format!("delete ack failed for {path}").into(),
                            })
                        }
                        DeleteAction::FailWithoutDelete => Err(object_store::Error::Generic {
                            store: "scripted-delete",
                            source: format!("delete rejected for {path}").into(),
                        }),
                        DeleteAction::NotSupportedWithoutDelete => {
                            Err(object_store::Error::NotSupported {
                                source: format!("delete unsupported for {path}").into(),
                            })
                        }
                    }
                }
            })
            .boxed()
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        let untagged = self.untagged.lock().unwrap().clone();
        let bump = self.timestamp_bump_secs.load(Ordering::Acquire);
        self.inner
            .list(prefix)
            .map(move |item| {
                item.map(|mut meta| {
                    if untagged.contains(&meta.location) {
                        meta.e_tag = None;
                    }
                    if bump > 0 {
                        meta.last_modified += std::time::Duration::from_secs(bump);
                    }
                    meta
                })
            })
            .boxed()
    }

    fn list_with_offset(
        &self,
        prefix: Option<&Path>,
        offset: &Path,
    ) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        let untagged = self.untagged.lock().unwrap().clone();
        self.inner
            .list_with_offset(prefix, offset)
            .map(move |item| {
                item.map(|mut meta| {
                    if untagged.contains(&meta.location) {
                        meta.e_tag = None;
                    }
                    meta
                })
            })
            .boxed()
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> object_store::Result<ListResult> {
        let mut listed = self.inner.list_with_delimiter(prefix).await?;
        let untagged = self.untagged.lock().unwrap().clone();
        for meta in &mut listed.objects {
            if untagged.contains(&meta.location) {
                meta.e_tag = None;
            }
        }
        Ok(listed)
    }

    async fn copy_opts(
        &self,
        from: &Path,
        to: &Path,
        options: CopyOptions,
    ) -> object_store::Result<()> {
        self.inner.copy_opts(from, to, options).await
    }
}

#[test]
fn list_head_and_get_refresh_stale_verified_metadata_while_rejecting_older_observations() {
    TestSchedule::check(|| {
        let dir = CacheDirectory::new();
        let inner = Arc::new(CountingStore::default());
        let store = dir
            .builder(&inner)
            .with_max_tracked_paths(2)
            .with_direct_io(false)
            .build()
            .unwrap();

        let path = Path::from("refresh/target");
        let v1 = file_bytes(100, 1);
        let v2 = file_bytes(220, 2);
        let v3 = file_bytes(340, 3);
        let v4 = file_bytes(460, 4);
        let v5 = file_bytes(580, 5);
        let v6 = file_bytes(700, 6);

        // Seed v1 and cache `Verified(v1)` via `head`.
        put(inner.as_ref(), &path, &v1);
        let meta_v1 = block_on(store.head(&path)).unwrap();
        assert_eq!(meta_v1.size, 100);

        // 1. `LIST` (`list`, `list_with_delimiter`, `list_with_offset`) refreshes stale `Verified`.
        put(inner.as_ref(), &path, &v2);
        let meta_v2 = block_on(inner.head(&path)).unwrap();
        assert_ne!(meta_v1.e_tag, meta_v2.e_tag);
        // Before LIST, cached `head` still holds v1.
        assert_eq!(block_on(store.head(&path)).unwrap().e_tag, meta_v1.e_tag);

        let listed = block_on(store.list(None).try_collect::<Vec<_>>()).unwrap();
        assert_eq!(listed.len(), 1);
        inner.take_asked();
        assert_eq!(block_on(store.head(&path)).unwrap(), meta_v2);
        assert_eq!(inner.take_asked(), Vec::<Asked>::new());
        assert_eq!(get_range(&store, &path, 0..220), v2);

        // `list_with_delimiter` also refreshes stale `Verified`.
        put(inner.as_ref(), &path, &v3);
        let meta_v3 = block_on(inner.head(&path)).unwrap();
        block_on(store.list_with_delimiter(Some(&Path::from("refresh")))).unwrap();
        inner.take_asked();
        assert_eq!(block_on(store.head(&path)).unwrap(), meta_v3);
        assert_eq!(inner.take_asked(), Vec::<Asked>::new());

        // `list_with_offset` also refreshes stale `Verified`.
        let v3b = file_bytes(380, 31);
        put(inner.as_ref(), &path, &v3b);
        let meta_v3b = block_on(inner.head(&path)).unwrap();
        block_on(
            store
                .list_with_offset(None, &Path::from("refresh/a"))
                .try_collect::<Vec<_>>(),
        )
        .unwrap();
        inner.take_asked();
        assert_eq!(block_on(store.head(&path)).unwrap(), meta_v3b);
        assert_eq!(inner.take_asked(), Vec::<Asked>::new());

        // 2. Conditional `HEAD` (`get_opts` with `head: true, if_match`) refreshes stale `Verified`.
        put(inner.as_ref(), &path, &v4);
        let meta_v4 = block_on(inner.head(&path)).unwrap();
        let head_res = block_on(store.get_opts(
            &path,
            GetOptions {
                head: true,
                if_match: meta_v4.e_tag.clone(),
                ..GetOptions::default()
            },
        ))
        .unwrap();
        assert_eq!(head_res.meta, meta_v4);
        inner.take_asked();
        assert_eq!(block_on(store.head(&path)).unwrap(), meta_v4);
        assert_eq!(inner.take_asked(), Vec::<Asked>::new());

        // 3. `GET` refreshes stale `Verified` (both conditional `If-Match` GET and unconditional
        // `store.get` fallback when remote version moved forward).
        put(inner.as_ref(), &path, &v5);
        let meta_v5 = block_on(inner.head(&path)).unwrap();
        let got_v5 = block_on(async {
            store
                .get_opts(
                    &path,
                    GetOptions {
                        if_match: meta_v5.e_tag.clone(),
                        ..GetOptions::default()
                    },
                )
                .await?
                .bytes()
                .await
        })
        .unwrap();
        assert_eq!(got_v5, v5);
        inner.take_asked();
        assert_eq!(block_on(store.head(&path)).unwrap(), meta_v5);
        assert_eq!(inner.take_asked(), Vec::<Asked>::new());

        // Unconditional `store.get` when `Verified(v5)` is cold in RAM and remote already holds v6:
        // `read_cached` gets `Precondition`, falls back to `forward_get`, and caches `Verified(v6)`.
        put(inner.as_ref(), &path, &v6);
        let meta_v6 = block_on(inner.head(&path)).unwrap();
        let got_v6 = block_on(async { store.get(&path).await?.bytes().await }).unwrap();
        assert_eq!(got_v6, v6);
        inner.take_asked();
        assert_eq!(block_on(store.head(&path)).unwrap(), meta_v6);
        assert_eq!(inner.take_asked(), Vec::<Asked>::new());

        // 4. Slow `HEAD` started *before* a newer observation does NOT clobber the newer state,
        // both when the newer `Verified` entry remains resident and when it was FIFO-evicted.
        let evict_1 = Path::from("evict-1");
        let evict_2 = Path::from("evict-2");
        put(inner.as_ref(), &evict_1, &file_bytes(32, 41));
        put(inner.as_ref(), &evict_2, &file_bytes(32, 42));
        block_on(store.head(&evict_1)).unwrap();
        block_on(store.head(&evict_2)).unwrap(); // `path` evicted from capacity-2 `KnownFiles`

        // (a) Newer `Verified` still resident when slow `HEAD` finishes:
        let (captured_rx, release_tx) = inner.gate_next_meta();
        let slow_store = store.clone();
        let slow_path = path.clone();
        let slow_head = thread::spawn(move || block_on(slow_store.head(&slow_path)).unwrap());
        captured_rx.recv().unwrap();

        let v7 = file_bytes(820, 7);
        put(inner.as_ref(), &path, &v7);
        let meta_v7 = block_on(inner.head(&path)).unwrap();
        // Newer observation via LIST caches `Verified(v7)` at `since_list > since_slow_head`.
        block_on(store.list(None).try_collect::<Vec<_>>()).unwrap();
        release_tx.send(()).unwrap();
        let _ = slow_head.join().unwrap();

        inner.take_asked();
        assert_eq!(block_on(store.head(&path)).unwrap(), meta_v7);
        assert_eq!(inner.take_asked(), Vec::<Asked>::new());

        // (b) Newer `Verified` inserted AND FIFO-evicted before slow `HEAD` finishes:
        block_on(store.head(&evict_1)).unwrap();
        block_on(store.head(&evict_2)).unwrap(); // evict `path`
        let (captured_rx, release_tx) = inner.gate_next_meta();
        let slow_store = store.clone();
        let slow_path = path.clone();
        let slow_head = thread::spawn(move || block_on(slow_store.head(&slow_path)).unwrap());
        captured_rx.recv().unwrap();

        let v8 = file_bytes(940, 8);
        put(inner.as_ref(), &path, &v8);
        let meta_v8 = block_on(inner.head(&path)).unwrap();
        // Insert `Verified(v8)` via delimiter LIST, then evict it via `evict_1` + `evict_2`.
        block_on(store.list_with_delimiter(Some(&Path::from("refresh")))).unwrap();
        block_on(store.head(&evict_1)).unwrap();
        block_on(store.head(&evict_2)).unwrap();

        release_tx.send(()).unwrap();
        let _ = slow_head.join().unwrap();

        // Slow `HEAD` (`v7`, `since < max_evicted_verified_at`) must not regress `path` to `v7`.
        assert_eq!(block_on(store.head(&path)).unwrap(), meta_v8);
        assert_eq!(get_range(&store, &path, 0..940), v8);
    });
}

#[test]
fn untagged_entries_are_never_cached_and_never_suppress_tagged_sibling_refreshes() {
    TestSchedule::once(|| {
        let dir = CacheDirectory::new();
        let counting = Arc::new(CountingStore::default());
        let untagged_store = ScriptedBackendStore::new(Arc::clone(&counting));
        let store = dir
            .holding(T4Caching::builder(
                Arc::clone(&untagged_store) as Arc<dyn ObjectStore>
            ))
            .with_memory_capacity(2 * MIB)
            .with_max_tracked_paths(2)
            .build()
            .unwrap();

        let untagged_before = Path::from("00-untagged");
        let untagged_mid = Path::from("10-untagged");
        let tagged = Path::from("50-tagged");
        let untagged_after = Path::from("99-untagged");

        for p in [&untagged_before, &untagged_mid, &untagged_after] {
            untagged_store.set_untagged(p.clone(), true);
            put(counting.as_ref(), p, &file_bytes(128, 10));
        }

        // 1. Untagged `HEAD` is never returned as cached metadata by `KnownFiles` (it records only
        // a plain-epoch `KnownEntry::Untagged` sentinel so older in-flight tagged HEADs cannot
        // install stale metadata).
        counting.take_asked();
        let m1 = block_on(store.head(&untagged_before)).unwrap();
        let m2 = block_on(store.head(&untagged_before)).unwrap();
        assert_eq!(m1.e_tag, None);
        assert_eq!(m2.e_tag, None);
        assert_eq!(store.known_files_len(), 1);
        assert_eq!(counting.take_asked(), [Asked::Head, Asked::Head]);

        // Untagged `open_listed` on a fresh path also bypasses caching without inserting into
        // `KnownFiles`.
        let mut uncached_listed = m1;
        uncached_listed.location = Path::from("untagged-listed");
        let _ = store.open_listed(uncached_listed);
        assert_eq!(store.known_files_len(), 1);

        // 2. Cache `Verified(v1)` for `tagged`, then update `tagged` externally to `v2` and run
        // `list` / `list_with_delimiter` across multiple untagged siblings (> capacity).
        let v1 = file_bytes(256, 21);
        let v2 = file_bytes(512, 22);
        let v3 = file_bytes(768, 23);
        put(counting.as_ref(), &tagged, &v1);
        let meta_v1 = block_on(store.head(&tagged)).unwrap();
        assert!(meta_v1.e_tag.is_some());
        assert_eq!(store.known_files_len(), 2);

        put(counting.as_ref(), &tagged, &v2);
        let meta_v2 = block_on(counting.head(&tagged)).unwrap();
        assert_ne!(meta_v1.e_tag, meta_v2.e_tag);

        let listed = block_on(store.list(None).try_collect::<Vec<_>>()).unwrap();
        assert_eq!(listed.len(), 4);
        assert_eq!(
            store.known_files_len(),
            1,
            "untagged LIST siblings must not evict cached Verified metadata"
        );
        counting.take_asked();
        assert_eq!(block_on(store.head(&tagged)).unwrap(), meta_v2);
        assert_eq!(counting.take_asked(), Vec::<Asked>::new());

        // Repeat with `list_with_delimiter` after another external update `v2 -> v3`.
        put(counting.as_ref(), &tagged, &v3);
        let meta_v3 = block_on(counting.head(&tagged)).unwrap();
        block_on(store.list_with_delimiter(None)).unwrap();
        counting.take_asked();
        assert_eq!(block_on(store.head(&tagged)).unwrap(), meta_v3);
        assert_eq!(counting.take_asked(), Vec::<Asked>::new());

        // If a previously cached tagged path transitions to untagged (`e_tag: None`), observing
        // it removes the stale `Verified` entry (and retires `PathTable`) without poisoning
        // refreshes on another tagged path.
        assert_eq!(get_range(&store, &tagged, 0..64), v3.slice(0..64));
        assert_eq!(block_on(store.known_size(&tagged)), Some(v3.len() as u64));
        let tagged_2 = Path::from("60-tagged");
        put(counting.as_ref(), &tagged_2, &v1);
        let _ = block_on(store.head(&tagged_2)).unwrap();
        assert_eq!(store.known_files_len(), 2);

        untagged_store.set_untagged(tagged.clone(), true);
        put(counting.as_ref(), &tagged_2, &v2);
        let meta_2_v2 = block_on(counting.head(&tagged_2)).unwrap();
        block_on(store.list(None).try_collect::<Vec<_>>()).unwrap();

        assert_eq!(store.known_files_len(), 1);
        assert_eq!(block_on(store.known_size(&tagged)), None);
        counting.take_asked();
        assert_eq!(block_on(store.head(&tagged_2)).unwrap(), meta_2_v2);
        assert_eq!(counting.take_asked(), Vec::<Asked>::new());
        assert_eq!(block_on(store.head(&tagged)).unwrap().e_tag, None);
        assert_eq!(counting.take_asked(), [Asked::Head]);

        // 3. Cold untagged `HEAD` at `t=2` prevents an in-flight tagged `HEAD` from `t=1` from
        // caching stale tagged metadata.
        let cold_race = Path::from("cold-tagged-then-untagged");
        put(counting.as_ref(), &cold_race, &v1);
        let (captured_rx, release_tx) = counting.gate_next_meta();
        let slow_store = store.clone();
        let slow_path = cold_race.clone();
        let slow_head = thread::spawn(move || block_on(slow_store.head(&slow_path)).unwrap());
        captured_rx.recv().unwrap();

        untagged_store.set_untagged(cold_race.clone(), true);
        assert_eq!(block_on(store.head(&cold_race)).unwrap().e_tag, None);

        release_tx.send(()).unwrap();
        assert!(slow_head.join().unwrap().e_tag.is_some());

        counting.take_asked();
        assert_eq!(block_on(store.head(&cold_race)).unwrap().e_tag, None);
        assert_eq!(counting.take_asked(), [Asked::Head]);
    });
}

#[test]
fn unrelated_puts_past_max_tracked_paths_preserve_open_listed_caching_and_write_through() {
    TestSchedule::check(|| {
        // 1. `with_max_tracked_paths(8)` + 72 writes to other paths never permanently disables
        // caching on `open_listed`.
        let dir = CacheDirectory::new();
        let inner = Arc::new(CountingStore::default());
        let store = dir
            .holding(T4Caching::builder(
                Arc::clone(&inner) as Arc<dyn ObjectStore>
            ))
            .with_memory_capacity(4 * MIB)
            .with_max_tracked_paths(8)
            .build()
            .unwrap();

        let target = Path::from("catalog/immutable.parquet");
        let target_bytes = file_bytes(8192, 55);
        put(inner.as_ref(), &target, &target_bytes);
        let target_meta = block_on(inner.head(&target)).unwrap();

        // Warm `target` in RAM, then perform 72 local puts + 16 HEADs on unrelated paths so
        // `target` is evicted from `KnownFiles` and `WriteState` has churned 9x past capacity (8).
        let warm_handle = store.open_listed(target_meta.clone());
        assert_eq!(
            block_on(warm_handle.read(0..128, None)).unwrap(),
            target_bytes.slice(0..128)
        );
        let churn_payload = file_bytes(512, 7);
        for i in 0..72usize {
            let other = Path::from(format!("churn/write-{i:03}"));
            block_on(store.put(&other, churn_payload.clone().into())).unwrap();
            if i >= 56 {
                let _ = block_on(store.head(&other)).unwrap();
            }
        }

        // `open_listed(target_meta)` must NOT set `bypass_cache`: hits RAM with 0 HEADs & 0 GETs!
        inner.take_asked();
        let listed_after_churn = store.open_listed(target_meta.clone());
        assert_eq!(
            listed_after_churn.try_read_memory(0..128),
            Some(target_bytes.slice(0..128))
        );
        assert_eq!(
            block_on(listed_after_churn.read(128..256, None)).unwrap(),
            target_bytes.slice(128..256)
        );
        assert_eq!(inner.take_asked(), Vec::<Asked>::new());

        // Cold unwritten path opened via `open_listed` after 72+ writes also caches its block on
        // first read and serves subsequent handles from RAM.
        let cold = Path::from("catalog/cold.parquet");
        let cold_bytes = file_bytes(8192, 66);
        put(inner.as_ref(), &cold, &cold_bytes);
        let cold_meta = block_on(inner.head(&cold)).unwrap();
        inner.take_asked();
        let cold_h1 = store.open_listed(cold_meta.clone());
        assert_eq!(
            block_on(cold_h1.read(0..64, None)).unwrap(),
            cold_bytes.slice(0..64)
        );
        assert_eq!(inner.take_asked(), [bounded(0..8192)]);
        let cold_h2 = store.open_listed(cold_meta);
        assert_eq!(
            cold_h2.try_read_memory(64..128),
            Some(cold_bytes.slice(64..128))
        );
        assert_eq!(inner.take_asked(), Vec::<Asked>::new());

        // 2. Concurrent `put`s to unrelated paths neither block `with_write_through` admission
        // nor set `bypass_cache` on `open_listed`.
        let wt_inner = Arc::new(CountingStore::default());
        let gated = ScriptedBackendStore::new(Arc::clone(&wt_inner));
        let wt_store = dir
            .holding(T4Caching::builder(
                Arc::clone(&gated) as Arc<dyn ObjectStore>
            ))
            .with_memory_capacity(16 * MIB)
            .with_max_tracked_paths(8)
            .with_write_through()
            .build()
            .unwrap();

        let listed_path = Path::from("listed-unwritten");
        let listed_bytes = file_bytes(4096, 77);
        put(wt_inner.as_ref(), &listed_path, &listed_bytes);
        let listed_meta = block_on(wt_inner.head(&listed_path)).unwrap();
        assert_eq!(
            block_on(wt_store.open_listed(listed_meta.clone()).read(0..64, None)).unwrap(),
            listed_bytes.slice(0..64)
        );

        let wt_path = Path::from("wt-target");
        let wt_bytes = file_bytes(64 * 1024, 88);
        let (committed_rx, release_tx) = gated.gate_next_put_after_commit();
        let writer_store = wt_store.clone();
        let writer_path = wt_path.clone();
        let writer_data = wt_bytes.clone();
        let writer = thread::spawn(move || {
            block_on(writer_store.put(&writer_path, writer_data.into())).unwrap();
        });
        committed_rx.recv().unwrap();

        // While `wt_path`'s `put` is in flight, execute unrelated `put`s and check `open_listed`.
        for i in 0..4usize {
            let other = Path::from(format!("unrelated-{i}"));
            block_on(wt_store.put(&other, file_bytes(4096, i as u8 + 1).into())).unwrap();
        }
        for i in 0..8usize {
            let evictor = Path::from(format!("evictor-{i}"));
            put(wt_inner.as_ref(), &evictor, &file_bytes(64, 9));
            let _ = block_on(wt_store.head(&evictor)).unwrap();
        }
        wt_inner.take_asked();
        let handle = wt_store.open_listed(listed_meta);
        assert_eq!(
            handle.try_read_memory(0..64),
            Some(listed_bytes.slice(0..64))
        );
        assert_eq!(wt_inner.take_asked(), Vec::<Asked>::new());

        release_tx.send(()).unwrap();
        writer.join().unwrap();

        // `wt_path` must have been admitted to `CacheStore`: 1 HEAD and 0 body GETs!
        assert_eq!(
            block_on(wt_store.known_size(&wt_path)),
            Some(wt_bytes.len() as u64)
        );
        wt_inner.take_asked();
        let got = block_on(async { wt_store.get(&wt_path).await?.bytes().await }).unwrap();
        assert_eq!(got, wt_bytes);
        assert_eq!(wt_inner.take_asked(), [Asked::Head]);
    });
}

#[test]
fn reordered_concurrent_put_responses_do_not_admit_stale_bytes_over_newer_write() {
    TestSchedule::check(|| {
        for fixed_etag in [None, Some("colliding-etag")] {
            let dir = CacheDirectory::new();
            let inner = Arc::new(CountingStore::default());
            let gated = ScriptedBackendStore::new(Arc::clone(&inner));
            gated.set_fixed_e_tag(fixed_etag);
            let store = dir
                .holding(T4Caching::builder(
                    Arc::clone(&gated) as Arc<dyn ObjectStore>
                ))
                .with_memory_capacity(4 * MIB)
                .with_write_through()
                .build()
                .unwrap();

            let path = Path::from("same-path-race");
            let bytes_a = file_bytes(64 * 1024, 0xAA);
            let bytes_b = if fixed_etag.is_some() {
                // Same size + same ETag proves `Write A` skipped `admit_written` outright.
                file_bytes(64 * 1024, 0xBB)
            } else {
                file_bytes(128 * 1024, 0xBB)
            };

            // Write A commits remotely first, then stalls before returning `PutResult`.
            let (a_committed_rx, release_a_tx) = gated.gate_next_put_after_commit();
            let store_a = store.clone();
            let path_a = path.clone();
            let data_a = bytes_a.clone();
            let write_a = thread::spawn(move || {
                block_on(store_a.put(&path_a, data_a.into())).unwrap();
            });
            a_committed_rx.recv().unwrap();

            // Write B commits remotely second (overwriting A on the store) and finishes first.
            block_on(store.put(&path, bytes_b.clone().into())).unwrap();
            assert_eq!(
                block_on(store.known_size(&path)),
                Some(bytes_b.len() as u64)
            );
            let _ = block_on(store.head(&path)).unwrap();

            // Write A finishes late after overlapping Write B: conservative invalidation retires
            // `PathTable` (since remote commit order between overlapping puts is ambiguous) and
            // never admits Write A's superseded payload, so subsequent reads fetch B cleanly.
            release_a_tx.send(()).unwrap();
            write_a.join().unwrap();

            assert_eq!(
                block_on(store.known_size(&path)),
                None,
                "fixed_etag={fixed_etag:?}: overlapping puts must retire uncertain admission"
            );
            inner.take_asked();
            let got = block_on(async { store.get(&path).await?.bytes().await }).unwrap();
            assert_eq!(got, bytes_b, "fixed_etag={fixed_etag:?}");
            assert_eq!(
                inner.take_asked(),
                [Asked::Head, bounded(0..bytes_b.len() as u64)],
                "fixed_etag={fixed_etag:?}: read after overlapping puts refetches winning body"
            );
        }
    });
}

#[test]
fn delete_stream_over_thousand_failing_deletes_bounds_memory_and_invalidates() {
    TestSchedule::once(|| {
        // (a) 1,200 failing backend deletes keep buffered/retained paths <= 256 and invalidate
        // deleted paths.
        let dir = CacheDirectory::new();
        let counting = Arc::new(CountingStore::default());
        let scripted = ScriptedBackendStore::with_default_delete(
            Arc::clone(&counting),
            DeleteAction::FailWithoutDelete,
        );
        let store = dir
            .holding(T4Caching::builder(
                Arc::clone(&scripted) as Arc<dyn ObjectStore>
            ))
            .with_memory_capacity(4 * MIB)
            .with_max_tracked_paths(16)
            .build()
            .unwrap();

        let deleted_targets = [
            Path::from("fail-stream/0000"),
            Path::from("fail-stream/0511"),
            Path::from("fail-stream/1199"),
        ];
        let mut target_metas = Vec::new();
        let payload = file_bytes(2048, 33);
        for (idx, target) in deleted_targets.iter().enumerate() {
            put(counting.as_ref(), target, &payload);
            assert_eq!(get_range(&store, target, 0..64), payload.slice(0..64));
            target_metas.push(block_on(store.head(target)).unwrap());
            // Test both `DeleteOk` and `DeleteThenErr` (remote delete succeeded before Err).
            let action = if idx % 2 == 0 {
                DeleteAction::DeleteThenErr
            } else {
                DeleteAction::DeleteOk
            };
            scripted.set_delete_action(target.clone(), action);
        }

        let in_flight = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let max_in_flight = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let in_flight_in = Arc::clone(&in_flight);
        let max_in_flight_in = Arc::clone(&max_in_flight);
        let total = 1_200usize;
        let input = stream::iter((0..total).map(|i| Ok(Path::from(format!("fail-stream/{i:04}")))))
            .inspect(move |_| {
                let cur = in_flight_in.fetch_add(1, std::sync::atomic::Ordering::AcqRel) + 1;
                max_in_flight_in.fetch_max(cur, std::sync::atomic::Ordering::AcqRel);
            })
            .boxed();

        let mut out = store.delete_stream(input);
        let mut ok_count = 0usize;
        let mut err_count = 0usize;
        while let Some(res) = block_on(out.next()) {
            let prev = in_flight.fetch_sub(1, std::sync::atomic::Ordering::AcqRel);
            assert!(
                prev <= 256,
                "retained in-flight paths ({prev}) exceeded DELETE_STREAM_BATCH (256)"
            );
            match res {
                Ok(_) => ok_count += 1,
                Err(_) => err_count += 1,
            }
        }
        assert_eq!(ok_count + err_count, total);
        assert_eq!(ok_count, 1);
        assert!(store.known_files_len() <= 16);
        assert!(store.known_files_queue_len() <= 32);
        assert!(
            max_in_flight.load(std::sync::atomic::Ordering::Acquire) <= 256,
            "max retained paths = {}",
            max_in_flight.load(std::sync::atomic::Ordering::Acquire)
        );
        assert_eq!(scripted.batch_calls(), 5); // ceil(1200 / 256) == 5 bounded batches
        assert_eq!(scripted.max_batch_len(), 256);

        for target in &deleted_targets {
            assert!(matches!(
                block_on(store.head(target)),
                Err(object_store::Error::NotFound { .. })
            ));
            assert!(matches!(
                block_on(store.get(target)),
                Err(object_store::Error::NotFound { .. })
            ));
        }
        // Paths still within `WriteState`'s bounded window (`max_tracked_paths = 16`) also
        // bypass cached blocks on stale `open_listed`.
        assert!(matches!(
            block_on(
                store
                    .open_listed(target_metas.last().unwrap().clone())
                    .read(0..64, None)
            ),
            Err(object_store::Error::NotFound { .. })
        ));
    });
}

#[test]
fn delete_stream_input_and_buffered_backend_errors_never_serve_stale_reads() {
    TestSchedule::once(|| {
        // (b) `[Err(input_err), Ok(b)]` with a read of `b` in between never serves stale `b`
        // after `b` is deleted.
        {
            let (_dir, store, inner) = t4_caching();
            let path_b = Path::from("err-then-b");
            let b_bytes = file_bytes(4096, 44);
            put(inner.as_ref(), &path_b, &b_bytes);
            let meta_b = block_on(store.head(&path_b)).unwrap();
            assert_eq!(get_range(&store, &path_b, 0..64), b_bytes.slice(0..64));

            let input_err = object_store::Error::Generic {
                store: "input",
                source: "upstream listing error".into(),
            };
            let mut stream =
                store.delete_stream(stream::iter([Err(input_err), Ok(path_b.clone())]).boxed());

            // 1st item yields the input error without deleting `b` yet.
            assert!(block_on(stream.next()).unwrap().is_err());

            // Read `b` in between: `b` still exists on `inner`, re-populating `KnownFiles` + RAM.
            assert_eq!(get_range(&store, &path_b, 0..64), b_bytes.slice(0..64));
            assert_eq!(block_on(store.head(&path_b)).unwrap(), meta_b);

            // 2nd item deletes `b` and invalidates `KnownFiles`.
            assert_eq!(block_on(stream.next()).unwrap().unwrap(), path_b);
            assert!(block_on(stream.next()).is_none());

            assert!(matches!(
                block_on(store.head(&path_b)),
                Err(object_store::Error::NotFound { .. })
            ));
            assert!(matches!(
                block_on(store.get(&path_b)),
                Err(object_store::Error::NotFound { .. })
            ));
            assert!(matches!(
                block_on(store.open_listed(meta_b).read(0..64, None)),
                Err(object_store::Error::NotFound { .. })
            ));
        }

        // (c) >64 buffered paths where delete 1 errors, `b` (at index 80) is read/cached before
        // `b`'s delete executes, and `b` then deletes (both `Ok(b)` and `DeleteThenErr`) never
        // serves stale `b`.
        for b_outcome in [DeleteAction::DeleteOk, DeleteAction::DeleteThenErr] {
            let dir = CacheDirectory::new();
            let counting = Arc::new(CountingStore::default());
            let scripted = ScriptedBackendStore::with_default_delete(
                Arc::clone(&counting),
                DeleteAction::DeleteOk,
            );
            let store = dir
                .holding(T4Caching::builder(
                    Arc::clone(&scripted) as Arc<dyn ObjectStore>
                ))
                .with_memory_capacity(4 * MIB)
                .build()
                .unwrap();

            let paths: Vec<Path> = (0..100)
                .map(|i| Path::from(format!("buffered-batch/item-{i:03}")))
                .collect();
            let b_index = 80;
            let path_b = paths[b_index].clone();
            let b_bytes = file_bytes(4096, 91);
            for p in &paths {
                put(counting.as_ref(), p, &b_bytes);
            }
            let meta_b = block_on(counting.head(&path_b)).unwrap();

            // Item 0 fails immediately; items 1..100 are already buffered inside the 256-batch.
            scripted.set_delete_action(paths[0].clone(), DeleteAction::FailWithoutDelete);
            scripted.set_delete_action(path_b.clone(), b_outcome);

            let mut del_stream = store.delete_stream(stream::iter(paths.clone()).map(Ok).boxed());

            // Poll item 0 -> returns `Err` while `path_b` (index 80) has NOT deleted on `counting` yet.
            assert!(block_on(del_stream.next()).unwrap().is_err());

            // Read & cache `path_b` right now before its delete executes.
            assert_eq!(get_range(&store, &path_b, 0..64), b_bytes.slice(0..64));
            assert_eq!(block_on(store.head(&path_b)).unwrap(), meta_b);

            // Drain remaining 99 items in the batch so `path_b`'s delete (or error) executes.
            for (idx, expected) in paths.iter().enumerate().skip(1) {
                let res = block_on(del_stream.next()).unwrap();
                if idx == b_index && matches!(b_outcome, DeleteAction::DeleteThenErr) {
                    assert!(res.is_err());
                } else {
                    assert_eq!(&res.unwrap(), expected);
                }
            }
            assert!(block_on(del_stream.next()).is_none());

            // `path_b` must never serve stale metadata or cached bytes after deletion/error!
            assert!(
                matches!(
                    block_on(store.head(&path_b)),
                    Err(object_store::Error::NotFound { .. })
                ),
                "b_outcome={b_outcome:?}"
            );
            assert!(
                matches!(
                    block_on(store.get(&path_b)),
                    Err(object_store::Error::NotFound { .. })
                ),
                "b_outcome={b_outcome:?}"
            );
            assert!(
                matches!(
                    block_on(store.open_listed(meta_b).read(0..64, None)),
                    Err(object_store::Error::NotFound { .. })
                ),
                "b_outcome={b_outcome:?}"
            );
        }

        // Also verify dropping `delete_stream` mid-batch invalidates buffered sibling paths.
        {
            let (_dir, store, inner) = t4_caching();
            let paths: Vec<Path> = (0..80)
                .map(|i| Path::from(format!("dropped-batch/item-{i:02}")))
                .collect();
            let path_b = paths[70].clone();
            let b_bytes = file_bytes(1024, 99);
            for p in &paths {
                put(inner.as_ref(), p, &b_bytes);
            }
            let meta_b = block_on(store.head(&path_b)).unwrap();
            let mut del_stream = store.delete_stream(stream::iter(paths.clone()).map(Ok).boxed());
            let _ = block_on(del_stream.next()).unwrap().unwrap();
            // Re-populate `KnownFiles` for `path_b`, delete `path_b` remotely, then drop stream
            // mid-batch: `ForgetOnDrop` must invalidate `path_b`.
            let _ = block_on(store.head(&path_b));
            let _ = block_on(inner.delete(&path_b));
            drop(del_stream);
            assert!(matches!(
                block_on(store.head(&path_b)),
                Err(object_store::Error::NotFound { .. })
            ));
            assert!(matches!(
                block_on(store.open_listed(meta_b).read(0..64, None)),
                Err(object_store::Error::NotFound { .. })
            ));
        }
    });
}

#[test]
fn known_size_and_stale_reads_retire_across_mutations_cancellation_compaction_and_restart() {
    TestSchedule::check(|| {
        let dir = CacheDirectory::new();
        let counting = Arc::new(CountingStore::default());
        let scripted = ScriptedBackendStore::new(Arc::clone(&counting));

        let build = |write_through: bool, cap: usize| {
            let builder = dir
                .holding(T4Caching::builder(
                    Arc::clone(&scripted) as Arc<dyn ObjectStore>
                ))
                .with_memory_capacity(4 * MIB)
                .with_disk_file(dir.path().join("retire.cache"), 16 * MIB)
                .with_log_file(dir.log())
                .with_max_log_bytes(64)
                .with_max_tracked_paths(cap)
                .with_direct_io(false)
                .with_placement_policy(|sizes| FixedPlacementPolicy::new(sizes, Admit::Disk));
            if write_through {
                builder.with_write_through().build().unwrap()
            } else {
                builder.build().unwrap()
            }
        };

        let assert_stale_rejected = |store: &T4Caching, old_meta: &ObjectMeta| {
            let handle = store.open_listed(old_meta.clone());
            assert_eq!(handle.try_read_memory(0..64), None);
            assert!(matches!(
                block_on(handle.read(0..64, None)),
                Err(object_store::Error::Precondition { .. } | object_store::Error::NotFound { .. })
            ));
            let if_match = GetOptions {
                if_match: old_meta.e_tag.clone(),
                range: Some(GetRange::Bounded(0..64)),
                ..GetOptions::default()
            };
            assert!(matches!(
                block_on(store.get_opts(&old_meta.location, if_match)),
                Err(object_store::Error::Precondition { .. } | object_store::Error::NotFound { .. })
            ));
        };

        let p_put = Path::from("retire/put");
        let p_del = Path::from("retire/delete");
        let p_stream = Path::from("retire/delete-stream");
        let p_rename_src = Path::from("retire/rename-src");
        let p_rename_dst = Path::from("retire/rename-dst");
        let p_cancel = Path::from("retire/cancelled-put");
        let p_keep = Path::from("retire/keep-warm");

        let v1 = file_bytes(4096, 11);
        let v2 = file_bytes(8192, 22);
        let keep_bytes = file_bytes(6144, 77);

        let mut old_metas = Vec::new();
        for p in [
            &p_put,
            &p_del,
            &p_stream,
            &p_rename_src,
            &p_rename_dst,
            &p_cancel,
        ] {
            put(counting.as_ref(), p, &v1);
            old_metas.push(block_on(counting.head(p)).unwrap());
        }
        put(counting.as_ref(), &p_keep, &keep_bytes);
        let keep_meta = block_on(counting.head(&p_keep)).unwrap();

        // 1. Seed all 7 paths onto disk and into `LogBase` across an initial restart so
        // mutations exercise persistence tombstones against an existing `LogBase` + online
        // compaction + subsequent restart.
        {
            let seed = build(false, 16);
            for p in [
                &p_put,
                &p_del,
                &p_stream,
                &p_rename_src,
                &p_rename_dst,
                &p_cancel,
                &p_keep,
            ] {
                let _ = get_range(&seed, p, 0..64);
                assert!(block_on(seed.known_size(p)).is_some());
            }
            seed.cache_store().owned().unwrap().wait_for_disk_writes();
        }

        {
            let store = build(false, 16);
            for meta in &old_metas {
                assert_eq!(block_on(store.known_size(&meta.location)), Some(meta.size));
            }
            assert_eq!(block_on(store.known_size(&p_keep)), Some(keep_meta.size));

            // Non-write-through `put` immediately clears `known_size`.
            block_on(store.put(&p_put, v2.clone().into())).unwrap();
            assert_eq!(block_on(store.known_size(&p_put)), None);

            // `delete` immediately clears `known_size`.
            block_on(store.delete(&p_del)).unwrap();
            assert_eq!(block_on(store.known_size(&p_del)), None);

            // `delete_stream` immediately clears `known_size`.
            let deleted = block_on(
                store
                    .delete_stream(stream::iter([Ok(p_stream.clone())]).boxed())
                    .try_collect::<Vec<_>>(),
            )
            .unwrap();
            assert_eq!(deleted, vec![p_stream.clone()]);
            assert_eq!(block_on(store.known_size(&p_stream)), None);

            // `rename` immediately clears `known_size` on both source and destination.
            block_on(store.rename(&p_rename_src, &p_rename_dst)).unwrap();
            assert_eq!(block_on(store.known_size(&p_rename_src)), None);
            assert_eq!(block_on(store.known_size(&p_rename_dst)), None);

            // Cancelled `put` that already committed remotely retires `PathTable` before and on
            // drop.
            counting.ack_writes_late(true);
            {
                use std::pin::pin;
                use std::task::{Context, Waker};
                let mut fut = pin!(store.put(&p_cancel, v2.clone().into()));
                let mut cx = Context::from_waker(Waker::noop());
                assert!(fut.as_mut().poll(&mut cx).is_pending());
            }
            counting.ack_writes_late(false);
            assert_eq!(block_on(counting.head(&p_cancel)).unwrap().size, 8192);
            assert_eq!(block_on(store.known_size(&p_cancel)), None);

            // Trigger online compaction via a fresh disk block write (`max_log_bytes = 64`),
            // AND churn >16 other paths so `WriteState` and `KnownFiles` evict all 6 mutated paths.
            for i in 0..20usize {
                let churn = Path::from(format!("churn/evict-{i:02}"));
                block_on(store.put(&churn, file_bytes(512, i as u8).into())).unwrap();
                let _ = block_on(store.head(&churn)).unwrap();
            }
            let compactor = Path::from("retire/trigger-compaction");
            put(counting.as_ref(), &compactor, &file_bytes(1024, 99));
            assert_eq!(
                get_range(&store, &compactor, 0..64),
                file_bytes(1024, 99).slice(0..64)
            );
            store.cache_store().owned().unwrap().wait_for_disk_writes();

            for old_meta in &old_metas {
                assert_eq!(block_on(store.known_size(&old_meta.location)), None);
                assert_stale_rejected(&store, old_meta);
            }
            // Unmutated `p_keep` survived online compaction with 0 remote GETs!
            assert_eq!(block_on(store.known_size(&p_keep)), Some(keep_meta.size));
            counting.take_asked();
            assert_eq!(
                block_on(store.open_listed(keep_meta.clone()).read(0..64, None)).unwrap(),
                keep_bytes.slice(0..64)
            );
            assert_eq!(counting.take_asked(), Vec::<Asked>::new());
        }

        // 2. Reopen after restart (and test write-through `known_size == Some(new_size)`):
        // all 6 retired paths remain absent from `PathTable` and reject stale `open_listed` /
        // `If-Match`, while `p_keep` remains warm on disk and write-through `put` updates
        // `known_size` to `Some(new_size)`.
        let reopened = build(true, 32);
        for old_meta in &old_metas {
            assert_eq!(block_on(reopened.known_size(&old_meta.location)), None);
            assert_stale_rejected(&reopened, old_meta);
        }
        assert_eq!(block_on(reopened.known_size(&p_keep)), Some(keep_meta.size));
        counting.take_asked();
        assert_eq!(
            block_on(reopened.open_listed(keep_meta).read(0..64, None)).unwrap(),
            keep_bytes.slice(0..64)
        );
        assert_eq!(counting.take_asked(), Vec::<Asked>::new());

        let wt_new = file_bytes(12_345, 55);
        block_on(reopened.put(&p_put, wt_new.clone().into())).unwrap();
        assert_eq!(
            block_on(reopened.known_size(&p_put)),
            Some(wt_new.len() as u64)
        );
    });
}

#[test]
fn shared_mode_retires_owner_mutations_zero_byte_files_and_client_local_writes() {
    TestSchedule::check(|| {
        let dir = CacheDirectory::new();
        let inner = Arc::new(CountingStore::default());
        #[cfg(feature = "shuttle")]
        let transport = crate::cache::cache_stores::TestTransport::default();

        let build_shared = || {
            let builder = dir
                .holding(T4Caching::builder(
                    Arc::clone(&inner) as Arc<dyn ObjectStore>
                ))
                .with_memory_capacity(4 * MIB)
                .with_disk_file(dir.path().join("shared-forget.cache"), 12 * MIB)
                .with_log_file(dir.log())
                .with_max_tracked_paths(16)
                .with_direct_io(false)
                .with_multiprocess_sharing()
                .with_placement_policy(|sizes| FixedPlacementPolicy::new(sizes, Admit::Disk));
            #[cfg(feature = "shuttle")]
            let builder = builder.with_test_transport(transport.clone());
            builder.build().unwrap()
        };

        let p_owner_over = Path::from("shared/owner-overwrite");
        let p_owner_del = Path::from("shared/owner-delete");
        let p_owner_ren_src = Path::from("shared/owner-ren-src");
        let p_owner_ren_dst = Path::from("shared/owner-ren-dst");
        let p_zero_ext = Path::from("shared/zero-external");
        let p_zero_peer = Path::from("shared/zero-peer");
        let p_client_over = Path::from("shared/client-overwrite");
        let p_client_del = Path::from("shared/client-delete");
        let p_client_ren_src = Path::from("shared/client-ren-src");
        let p_client_ren_dst = Path::from("shared/client-ren-dst");
        let p_client_latch = Path::from("shared/client-latch");

        let old_bytes = file_bytes(4096, 10);
        let new_bytes = file_bytes(8192, 20);
        for p in [
            &p_owner_over,
            &p_owner_del,
            &p_owner_ren_src,
            &p_client_over,
            &p_client_del,
            &p_client_ren_src,
            &p_client_latch,
        ] {
            put(inner.as_ref(), p, &old_bytes);
        }
        put(inner.as_ref(), &p_zero_ext, &Bytes::new());
        put(inner.as_ref(), &p_zero_peer, &Bytes::new());

        let meta_owner_over = block_on(inner.head(&p_owner_over)).unwrap();
        let meta_owner_del = block_on(inner.head(&p_owner_del)).unwrap();
        let meta_owner_ren = block_on(inner.head(&p_owner_ren_src)).unwrap();
        let meta_zero_ext = block_on(inner.head(&p_zero_ext)).unwrap();
        let meta_zero_peer = block_on(inner.head(&p_zero_peer)).unwrap();
        let meta_client_latch = block_on(inner.head(&p_client_latch)).unwrap();
        assert_eq!(meta_zero_ext.size, 0);
        assert_eq!(meta_zero_peer.size, 0);

        // Seed owner's disk tier + `<log>` across a clean restart so owner-local retirements
        // must flush tombstones against a persisted `LogBase`.
        {
            let seed = build_shared();
            for p in [
                &p_owner_over,
                &p_owner_del,
                &p_owner_ren_src,
                &p_client_over,
                &p_client_del,
                &p_client_ren_src,
                &p_client_latch,
            ] {
                assert_eq!(get_range(&seed, p, 0..64), old_bytes.slice(0..64));
            }
            block_on(seed.shutdown()).unwrap();
        }

        let owner = build_shared();
        let client = build_shared();
        assert!(owner.cache_store().owned().is_some());
        assert!(client.cache_store().owner_connection().is_some());

        for p in [
            &p_owner_over,
            &p_owner_del,
            &p_owner_ren_src,
            &p_client_over,
            &p_client_latch,
        ] {
            assert_eq!(block_on(owner.known_size(p)), Some(4096));
            assert_eq!(block_on(client.known_size(p)), Some(4096));
        }

        // 1. Owner-local mutations retire `owner.known_size` (also observed via `client.known_size`)
        // and reject stale `open_listed` / `If-Match` immediately.
        block_on(owner.put(&p_owner_over, new_bytes.clone().into())).unwrap();
        block_on(owner.delete(&p_owner_del)).unwrap();
        block_on(owner.rename(&p_owner_ren_src, &p_owner_ren_dst)).unwrap();

        for p in [&p_owner_over, &p_owner_del, &p_owner_ren_src] {
            assert_eq!(block_on(owner.known_size(p)), None, "owner {p}");
            assert_eq!(block_on(client.known_size(p)), None, "client {p}");
        }
        for peer in [&owner, &client] {
            let stale = peer.open_listed(meta_owner_over.clone());
            assert_eq!(stale.try_read_memory(0..64), None);
            assert!(matches!(
                block_on(stale.read(0..64, None)),
                Err(object_store::Error::Precondition { .. })
            ));
            assert!(matches!(
                block_on(peer.get_opts(
                    &p_owner_over,
                    GetOptions {
                        if_match: meta_owner_over.e_tag.clone(),
                        range: Some(GetRange::Bounded(0..64)),
                        ..GetOptions::default()
                    },
                )),
                Err(object_store::Error::Precondition { .. })
            ));
            assert!(matches!(
                block_on(peer.open_listed(meta_owner_del.clone()).read(0..64, None)),
                Err(object_store::Error::NotFound { .. })
            ));
            assert!(matches!(
                block_on(peer.open_listed(meta_owner_ren.clone()).read(0..64, None)),
                Err(object_store::Error::NotFound { .. })
            ));
        }

        // 2. Shared 0-byte objects are never cached in `owner`'s `KnownFiles`, so neither an
        // external overwrite nor a peer (`client`) overwrite leaves `owner` serving stale 0 bytes.
        for (p_zero, meta_zero, via_client) in [
            (&p_zero_ext, &meta_zero_ext, false),
            (&p_zero_peer, &meta_zero_peer, true),
        ] {
            assert_eq!(block_on(owner.head(p_zero)).unwrap().size, 0);
            assert!(
                block_on(async { owner.get(p_zero).await?.bytes().await })
                    .unwrap()
                    .is_empty()
            );
            if via_client {
                block_on(client.put(p_zero, new_bytes.clone().into())).unwrap();
            } else {
                put(inner.as_ref(), p_zero, &new_bytes);
            }
            assert!(matches!(
                block_on(owner.get_opts(
                    p_zero,
                    GetOptions {
                        if_match: meta_zero.e_tag.clone(),
                        ..GetOptions::default()
                    },
                )),
                Err(object_store::Error::Precondition { .. })
            ));
            assert_eq!(
                block_on(owner.head(p_zero)).unwrap().size,
                new_bytes.len() as u64
            );
            assert_eq!(
                block_on(async { owner.get(p_zero).await?.bytes().await }).unwrap(),
                new_bytes
            );
        }

        // 3. Shared-client local mutations invalidate `client`'s own `KnownFiles` and arm
        // `WriteState::evicted_local_write` past `max_tracked_paths` so `client.open_listed(old)`
        // never serves stale blocks from the owner.
        assert_eq!(block_on(client.head(&p_client_over)).unwrap().size, 4096);
        assert_eq!(block_on(client.head(&p_client_del)).unwrap().size, 4096);
        block_on(client.put(&p_client_over, new_bytes.clone().into())).unwrap();
        block_on(client.delete(&p_client_del)).unwrap();
        block_on(client.rename(&p_client_ren_src, &p_client_ren_dst)).unwrap();

        // `client`'s `KnownFiles` was invalidated immediately: `head` / `get` observe the new
        // versions and deletions.
        assert_eq!(
            block_on(client.head(&p_client_over)).unwrap().size,
            new_bytes.len() as u64
        );
        assert_eq!(
            block_on(async { client.get(&p_client_over).await?.bytes().await }).unwrap(),
            new_bytes
        );
        assert!(matches!(
            block_on(client.head(&p_client_del)),
            Err(object_store::Error::NotFound { .. })
        ));
        assert!(matches!(
            block_on(client.get(&p_client_del)),
            Err(object_store::Error::NotFound { .. })
        ));
        assert!(matches!(
            block_on(client.head(&p_client_ren_src)),
            Err(object_store::Error::NotFound { .. })
        ));
        assert_eq!(
            block_on(async { client.get(&p_client_ren_dst).await?.bytes().await }).unwrap(),
            old_bytes
        );

        // Exceed `max_tracked_paths` (16) with additional local writes on `client` after writing
        // `p_client_latch`: even though `owner` still holds `p_client_latch`'s old 4096-byte
        // blocks, `evicted_local_write` forces `client.open_listed(meta_client_latch)` to bypass
        // cached blocks and fail `Precondition`.
        block_on(client.put(&p_client_latch, new_bytes.clone().into())).unwrap();
        for i in 0..20usize {
            let churn = Path::from(format!("shared/client-churn-{i}"));
            block_on(client.put(&churn, file_bytes(64, i as u8 + 1).into())).unwrap();
            let _ = block_on(client.head(&churn)).unwrap();
        }
        assert_eq!(block_on(owner.known_size(&p_client_latch)), Some(4096));
        for attempt in 0..2 {
            let stale_on_client = client.open_listed(meta_client_latch.clone());
            assert_eq!(
                stale_on_client.try_read_memory(0..64),
                None,
                "attempt {attempt}: evicted_local_write latch must stay active across retries"
            );
            assert!(
                matches!(
                    block_on(stale_on_client.read(0..64, None)),
                    Err(object_store::Error::Precondition { .. })
                ),
                "attempt {attempt}: stale open_listed must fail Precondition"
            );
            assert!(
                matches!(
                    block_on(client.get_opts(
                        &p_client_latch,
                        GetOptions {
                            if_match: meta_client_latch.e_tag.clone(),
                            range: Some(GetRange::Bounded(0..64)),
                            ..GetOptions::default()
                        },
                    )),
                    Err(object_store::Error::Precondition { .. })
                ),
                "attempt {attempt}: stale get_opts(if_match) must fail Precondition"
            );
        }

        // 4. Reopen after owner exit: owner-local retirements persisted in `<log>`.
        drop(client);
        drop(owner);
        let reopened = build_shared();
        assert!(reopened.cache_store().owned().is_some());
        for p in [&p_owner_over, &p_owner_del, &p_owner_ren_src] {
            assert_eq!(block_on(reopened.known_size(p)), None, "reopened {p}");
        }
        assert!(matches!(
            block_on(reopened.open_listed(meta_owner_over).read(0..64, None)),
            Err(object_store::Error::Precondition { .. })
        ));
        assert!(matches!(
            block_on(reopened.open_listed(meta_owner_del).read(0..64, None)),
            Err(object_store::Error::NotFound { .. })
        ));
        assert!(matches!(
            block_on(reopened.open_listed(meta_owner_ren).read(0..64, None)),
            Err(object_store::Error::NotFound { .. })
        ));
    });
}

#[test]
fn crash_sealed_shutdown_and_shared_owner_takeover_persist_forgotten_paths() {
    TestSchedule::once(|| {
        // 1. Abrupt crash (`abandon_persistence`) right after `put` does not resurrect the old
        // version from `<log>`.
        let dir = CacheDirectory::new();
        let inner = Arc::new(CountingStore::default());
        let build = || {
            dir.builder(&inner)
                .with_direct_io(false)
                .with_placement_policy(|sizes| FixedPlacementPolicy::new(sizes, Admit::Disk))
                .build()
                .unwrap()
        };
        let path = Path::from("target");
        put(inner.as_ref(), &path, &file_bytes(4096, 1));
        let old_meta = block_on(inner.head(&path)).unwrap();
        {
            let store = build();
            get_range(&store, &path, 0..16);
            block_on(store.shutdown()).unwrap();
        }
        {
            let store = build();
            assert_eq!(block_on(store.known_size(&path)), Some(4096));
            put(&store, &path, &file_bytes(8192, 2));
            assert_eq!(block_on(store.known_size(&path)), None);
            store.cache_store().owned().unwrap().abandon_persistence();
        }
        let reopened = build();
        assert_eq!(block_on(reopened.known_size(&path)), None);
        assert!(matches!(
            block_on(reopened.open_listed(old_meta).read(0..16, None)),
            Err(object_store::Error::Precondition { .. })
        ));

        // 2. Mutation after `shutdown()` (`AppendState::Sealed`) unlinks `<log>` rather than
        // leaving the pre-shutdown version replayable on the next build.
        let dir = CacheDirectory::new();
        let inner = Arc::new(CountingStore::default());
        let build = || {
            dir.builder(&inner)
                .with_direct_io(false)
                .with_placement_policy(|sizes| FixedPlacementPolicy::new(sizes, Admit::Disk))
                .build()
                .unwrap()
        };
        put(inner.as_ref(), &path, &file_bytes(4096, 1));
        let old_meta = block_on(inner.head(&path)).unwrap();
        {
            let store = build();
            get_range(&store, &path, 0..16);
            block_on(store.shutdown()).unwrap();
        }
        {
            let store = build();
            assert_eq!(block_on(store.known_size(&path)), Some(4096));
            block_on(store.shutdown()).unwrap();
            put(&store, &path, &file_bytes(8192, 2));
            assert_eq!(block_on(store.known_size(&path)), None);
        }
        let reopened = build();
        assert_eq!(block_on(reopened.known_size(&path)), None);
        assert!(matches!(
            block_on(reopened.open_listed(old_meta).read(0..16, None)),
            Err(object_store::Error::Precondition { .. })
        ));

        // 3. Shared owner `put` flushes the tombstone onto `<log>` immediately, so if the owner
        // crashes (`abandon_persistence`) while a client is attached and a third process takes
        // over ownership, `<log>` replay still retires the path.
        let dir = CacheDirectory::new();
        let inner = Arc::new(CountingStore::default());
        #[cfg(feature = "shuttle")]
        let transport = crate::cache::cache_stores::TestTransport::default();
        let build_shared = || {
            let builder = dir
                .builder(&inner)
                .with_direct_io(false)
                .with_multiprocess_sharing()
                .with_placement_policy(|sizes| FixedPlacementPolicy::new(sizes, Admit::Disk));
            #[cfg(feature = "shuttle")]
            let builder = builder.with_test_transport(transport.clone());
            builder.build().unwrap()
        };
        put(inner.as_ref(), &path, &file_bytes(4096, 1));
        let old_meta = block_on(inner.head(&path)).unwrap();
        {
            let owner = build_shared();
            get_range(&owner, &path, 0..16);
            block_on(owner.shutdown()).unwrap();
        }
        let _client;
        {
            let owner = build_shared();
            let client = build_shared();
            assert!(client.cache_store().owner_connection().is_some());
            assert_eq!(block_on(owner.known_size(&path)), Some(4096));
            put(&owner, &path, &file_bytes(8192, 2));
            assert_eq!(block_on(owner.known_size(&path)), None);
            owner.cache_store().owned().unwrap().abandon_persistence();
            _client = client;
        }
        let third_owner = build_shared();
        assert!(third_owner.cache_store().owned().is_some());
        assert_eq!(block_on(third_owner.known_size(&path)), None);
        assert!(matches!(
            block_on(third_owner.open_listed(old_meta).read(0..16, None)),
            Err(object_store::Error::Precondition { .. })
        ));
    });
}

#[test]
fn untagged_list_and_canceled_delete_block_older_in_flight_heads_and_preserve_order() {
    TestSchedule::check(|| {
        // 1. Cold untagged `LIST` blocks an older in-flight tagged `HEAD` from caching stale
        // 0-byte metadata.
        let inner = Arc::new(CountingStore::default());
        let backend = ScriptedBackendStore::new(Arc::clone(&inner));
        let store = T4Caching::builder(Arc::clone(&backend) as Arc<dyn ObjectStore>)
            .with_memory_capacity(4 * MIB)
            .build()
            .unwrap();
        let path = Path::from("target");
        put(inner.as_ref(), &path, &Bytes::new());
        let (captured, release) = inner.gate_next_meta();
        let head_store = store.clone();
        let head_path = path.clone();
        let head_thread = thread::spawn(move || block_on(head_store.head(&head_path)).unwrap());
        captured.recv().unwrap();

        put(inner.as_ref(), &path, &file_bytes(16, 1));
        backend.set_untagged(path.clone(), true);
        let listed = block_on(store.list(None).try_collect::<Vec<_>>()).unwrap();
        assert_eq!(listed[0].e_tag, None);
        assert_eq!(listed[0].size, 16);

        release.send(()).unwrap();
        head_thread.join().unwrap();

        let bytes = block_on(async { store.get(&path).await.unwrap().bytes().await.unwrap() });
        assert_eq!(bytes.len(), 16);

        // 2. Dropping a partially consumed `delete_stream` batch advances `WriteState` so an
        // in-flight `HEAD` started during the batch cannot install deleted 0-byte metadata.
        let (_dir, store, inner) = t4_caching();
        let first = Path::from("a");
        let second = Path::from("target");
        for item in [&first, &second] {
            put(inner.as_ref(), item, &Bytes::new());
        }
        let mut stream = store.delete_stream(stream::iter([Ok(first), Ok(second.clone())]).boxed());
        block_on(stream.next()).unwrap().unwrap();

        let (captured, release) = inner.gate_next_meta();
        let head_store = store.clone();
        let head_path = second.clone();
        let head_thread = thread::spawn(move || block_on(head_store.head(&head_path)).unwrap());
        captured.recv().unwrap();

        inner.ack_writes_late(true);
        assert!(stream.next().now_or_never().is_none());
        drop(stream);
        assert!(block_on(inner.head(&second)).is_err());

        release.send(()).unwrap();
        head_thread.join().unwrap();
        assert!(
            matches!(
                block_on(store.get(&second)),
                Err(object_store::Error::NotFound { .. })
            ),
            "deleted empty object must not return cached 0-byte body"
        );

        // 3. `delete_stream` preserves input ordering across interleaved `Ok` and `Err` items.
        let (_dir, store, inner) = t4_caching();
        let p1 = Path::from("first");
        let p2 = Path::from("third");
        put(inner.as_ref(), &p1, &Bytes::new());
        put(inner.as_ref(), &p2, &Bytes::new());
        let mut stream = store.delete_stream(
            stream::iter([
                Ok(p1.clone()),
                Err(object_store::Error::Generic {
                    store: "input",
                    source: "boom".into(),
                }),
                Ok(p2.clone()),
            ])
            .boxed(),
        );
        assert_eq!(block_on(stream.next()).unwrap().unwrap(), p1);
        assert!(block_on(stream.next()).unwrap().is_err());
        assert_eq!(block_on(stream.next()).unwrap().unwrap(), p2);
        assert!(block_on(stream.next()).is_none());
    });
}

#[test]
fn shared_peer_growth_and_rejected_sibling_create_never_mask_new_versions() {
    TestSchedule::once(|| {
        // 1. When a shared client overwrites an object with a larger body, `get_range` on a peer
        // holding cached smaller `KnownFiles` metadata forwards to the store and refreshes
        // `KnownFiles` rather than failing locally with `InvalidRange`.
        let dir = CacheDirectory::new();
        let inner = Arc::new(CountingStore::default());
        #[cfg(feature = "shuttle")]
        let transport = crate::cache::cache_stores::TestTransport::default();
        let build_shared = || {
            let builder = dir
                .builder(&inner)
                .with_direct_io(false)
                .with_multiprocess_sharing();
            #[cfg(feature = "shuttle")]
            let builder = builder.with_test_transport(transport.clone());
            builder.build().unwrap()
        };
        let owner = build_shared();
        let client = build_shared();
        assert!(client.cache_store().owner_connection().is_some());

        let path = Path::from("target");
        put(inner.as_ref(), &path, &file_bytes(32, 1));
        assert_eq!(block_on(owner.head(&path)).unwrap().size, 32);

        put(&client, &path, &file_bytes(64, 2));
        assert_eq!(
            block_on(owner.get_range(&path, 32..64)).unwrap(),
            file_bytes(64, 2).slice(32..64)
        );
        assert_eq!(block_on(owner.head(&path)).unwrap().size, 64);

        // 2. A rejected sibling `PutMode::Create` (`AlreadyExists`) while an earlier mutating
        // `put` is in flight must not suppress `PathTable` retirement when the mutating `put`
        // finishes.
        let dir = CacheDirectory::new();
        let inner = Arc::new(CountingStore::default());
        let store = dir
            .builder(&inner)
            .with_max_tracked_paths(1)
            .with_direct_io(false)
            .build()
            .unwrap();
        put(inner.as_ref(), &path, &file_bytes(64, 1));
        let old_meta = block_on(store.head(&path)).unwrap();
        get_range(&store, &path, 0..16);

        inner.ack_writes_late(true);
        let mut first = Box::pin(store.put(&path, file_bytes(128, 2).into()));
        assert!(first.as_mut().now_or_never().is_none());
        inner.ack_writes_late(false);

        assert!(matches!(
            block_on(store.put_opts(
                &path,
                Bytes::new().into(),
                object_store::PutMode::Create.into(),
            )),
            Err(object_store::Error::AlreadyExists { .. })
        ));
        block_on(first).unwrap();
        assert_eq!(block_on(inner.head(&path)).unwrap().size, 128);

        put(&store, &Path::from("other"), &Bytes::new());
        assert!(matches!(
            block_on(store.open_listed(old_meta).read(0..16, None)),
            Err(object_store::Error::Precondition { .. })
        ));
    });
}

#[test]
fn reversed_commit_order_partial_rename_not_found_handle_and_timestamp_refresh_stay_coherent() {
    TestSchedule::check(|| {
        // 1. Reversed remote commit order (A starts first, B commits + admits 64B first, HEAD
        // captures B, then A commits 128B): completing A advances the path epoch and retires B's
        // admission so neither the delayed HEAD nor B's staged blocks can serve 64B stale data.
        let inner = Arc::new(CountingStore::default());
        let scripted = ScriptedBackendStore::new(Arc::clone(&inner));
        let store = T4Caching::builder(Arc::clone(&scripted) as Arc<dyn ObjectStore>)
            .with_memory_capacity(4 * MIB)
            .with_write_through()
            .build()
            .unwrap();
        let path = Path::from("reversed-put");
        let (a_entered_rx, release_a_tx) = scripted.gate_next_put_before_commit();
        let store_a = store.clone();
        let path_a = path.clone();
        let put_a = thread::spawn(move || {
            block_on(store_a.put(&path_a, file_bytes(128, 0xAA).into())).unwrap();
        });
        a_entered_rx.recv().unwrap();

        block_on(store.put(&path, file_bytes(64, 0xBB).into())).unwrap();
        assert_eq!(block_on(store.known_size(&path)), Some(64));

        let (head_captured_rx, release_head_tx) = inner.gate_next_meta();
        let store_head = store.clone();
        let path_head = path.clone();
        let head_b = thread::spawn(move || block_on(store_head.head(&path_head)).unwrap());
        head_captured_rx.recv().unwrap();

        release_a_tx.send(()).unwrap();
        put_a.join().unwrap();

        release_head_tx.send(()).unwrap();
        let _ = head_b.join().unwrap();

        let read_bytes = block_on(async { store.get(&path).await.unwrap().bytes().await.unwrap() });
        assert_eq!(read_bytes, file_bytes(128, 0xAA));

        // 2. Partial default `rename_opts` (copy overwrites `to`, then deleting `from` fails with
        // `NotSupported`) still retires `to` from `PathTable`.
        let inner = Arc::new(CountingStore::default());
        let scripted =
            ScriptedBackendStore::with_default_delete(Arc::clone(&inner), DeleteAction::DeleteOk);
        let from = Path::from("rename-src");
        let to = Path::from("rename-dst");
        scripted.set_delete_action(from.clone(), DeleteAction::NotSupportedWithoutDelete);
        let store = T4Caching::builder(Arc::clone(&scripted) as Arc<dyn ObjectStore>)
            .with_memory_capacity(4 * MIB)
            .with_max_tracked_paths(1)
            .build()
            .unwrap();
        put(inner.as_ref(), &from, &file_bytes(64, 0x11));
        put(inner.as_ref(), &to, &file_bytes(64, 0x22));
        let old_to_meta = block_on(store.head(&to)).unwrap();
        assert_eq!(
            get_range(&store, &to, 0..16),
            file_bytes(64, 0x22).slice(0..16)
        );

        assert!(matches!(
            block_on(store.rename(&from, &to)),
            Err(object_store::Error::NotSupported { .. })
        ));
        put(&store, &Path::from("evict-write-state"), &Bytes::new());
        assert!(matches!(
            block_on(store.open_listed(old_to_meta).read(0..16, None)),
            Err(object_store::Error::Precondition { .. })
        ));

        // 3. Reading a retained `FileHandle` after deletion returns `NotFound` and retires the
        // phantom `PathTable` resolution so `known_size` stays `None`.
        let (_dir, store, inner) = t4_caching();
        let gone = Path::from("retained-handle-gone");
        put(inner.as_ref(), &gone, &file_bytes(4096, 0x33));
        let handle = block_on(store.open(&gone)).unwrap();
        block_on(store.delete(&gone)).unwrap();
        assert_eq!(block_on(store.known_size(&gone)), None);
        assert!(matches!(
            block_on(handle.read(0..64, None)),
            Err(object_store::Error::NotFound { .. })
        ));
        assert_eq!(block_on(store.known_size(&gone)), None);

        // 4. Equal `(e_tag, size)` with a newer `last_modified` refreshes `KnownFiles` metadata
        // while keeping compatible cached blocks warm (0 body GETs).
        let inner = Arc::new(CountingStore::default());
        let scripted = ScriptedBackendStore::new(Arc::clone(&inner));
        let store = T4Caching::builder(Arc::clone(&scripted) as Arc<dyn ObjectStore>)
            .with_memory_capacity(4 * MIB)
            .build()
            .unwrap();
        let touched = Path::from("same-etag-new-mtime");
        put(inner.as_ref(), &touched, &file_bytes(256, 0x44));
        let first_meta = block_on(store.head(&touched)).unwrap();
        assert_eq!(
            get_range(&store, &touched, 0..64),
            file_bytes(256, 0x44).slice(0..64)
        );

        scripted.set_timestamp_bump_secs(60);
        let listed = block_on(store.list(None).try_collect::<Vec<_>>()).unwrap();
        assert!(listed[0].last_modified > first_meta.last_modified);
        let refreshed_meta = block_on(store.head(&touched)).unwrap();
        assert_eq!(refreshed_meta.last_modified, listed[0].last_modified);
        inner.take_asked();
        assert_eq!(
            get_range(&store, &touched, 0..64),
            file_bytes(256, 0x44).slice(0..64)
        );
        assert_eq!(inner.take_asked(), Vec::<Asked>::new());
    });
}

#[cfg(not(feature = "shuttle"))]
#[test]
fn repeated_tombstones_stay_bounded() {
    // 1,000 overwrites of a persisted path with `max_log_bytes = 64` and zero `DiskWriter`
    // batches deduplicate tombstones so `<log>` never grows unboundedly.
    let dir = CacheDirectory::new();
    let inner = Arc::new(CountingStore::default());
    let path = Path::from("persisted-target");
    put(inner.as_ref(), &path, &file_bytes(4096, 1));
    let old_meta = block_on(inner.head(&path)).unwrap();
    {
        let store = dir
            .builder(&inner)
            .with_max_log_bytes(64)
            .with_direct_io(false)
            .with_placement_policy(|sizes| FixedPlacementPolicy::new(sizes, Admit::Disk))
            .build()
            .unwrap();
        get_range(&store, &path, 0..16);
        block_on(store.shutdown()).unwrap();
    }
    let base_len = std::fs::metadata(dir.log()).unwrap().len();
    {
        let store = dir
            .builder(&inner)
            .with_max_log_bytes(64)
            .with_direct_io(false)
            .with_placement_policy(|sizes| FixedPlacementPolicy::new(sizes, Admit::Memory))
            .build()
            .unwrap();
        for i in 0..1_000u32 {
            put(&store, &path, &file_bytes(64, (i & 0xff) as u8));
        }
        let after_len = std::fs::metadata(dir.log()).unwrap().len();
        assert!(
            after_len <= base_len + 128,
            "repeated tombstones must deduplicate: base={base_len}, after_1000={after_len}"
        );
        store.cache_store().owned().unwrap().abandon_persistence();
    }
    let reopened = dir
        .builder(&inner)
        .with_max_log_bytes(64)
        .with_direct_io(false)
        .build()
        .unwrap();
    assert_eq!(block_on(reopened.known_size(&path)), None);
    assert!(matches!(
        block_on(reopened.open_listed(old_meta).read(0..16, None)),
        Err(object_store::Error::Precondition { .. })
    ));
}

#[test]
fn conditional_update_evicted_refresh_and_stale_handle_retire_matching_versions() {
    TestSchedule::once(|| {
        // 1. Rejected `PutMode::Update(old_e_tag)` retires the conflicting cached version even
        // after an unrelated write evicts `WriteState`, while a rejected `PutMode::Update` with a
        // non-matching ETag preserves a still-valid cached version.
        let dir = CacheDirectory::new();
        let inner = Arc::new(CountingStore::default());
        let store = dir
            .builder(&inner)
            .with_max_tracked_paths(1)
            .with_direct_io(false)
            .with_placement_policy(|sizes| FixedPlacementPolicy::new(sizes, Admit::Disk))
            .build()
            .unwrap();
        let path = Path::from("cond-update");
        let old_bytes = file_bytes(64, 0x21);
        let new_bytes = file_bytes(128, 0x22);

        put(inner.as_ref(), &path, &old_bytes);
        let old_meta = block_on(store.head(&path)).unwrap();
        assert_eq!(get_range(&store, &path, 0..64), old_bytes);
        assert_eq!(block_on(store.known_size(&path)), Some(64));

        // Non-matching `PutMode::Update("wrong-etag")` against unchanged remote object keeps the
        // valid cached version warm in `PathTable`.
        let wrong_update = PutOptions {
            mode: object_store::PutMode::Update(object_store::UpdateVersion {
                e_tag: Some("wrong-etag".to_string()),
                version: None,
            }),
            ..PutOptions::default()
        };
        assert!(matches!(
            block_on(store.put_opts(&path, new_bytes.clone().into(), wrong_update)),
            Err(object_store::Error::Precondition { .. })
        ));
        assert_eq!(block_on(store.known_size(&path)), Some(64));
        inner.take_asked();
        assert_eq!(
            block_on(async { store.get(&path).await?.bytes().await }).unwrap(),
            old_bytes
        );
        assert_eq!(inner.take_asked(), [Asked::Head]);

        // External overwrite -> rejected `PutMode::Update(old_meta.e_tag)` -> one unrelated write
        // evicting `WriteState` -> `open_listed(old_meta)` and `If-Match(old)` must both fail.
        put(inner.as_ref(), &path, &new_bytes);
        let stale_update = PutOptions {
            mode: object_store::PutMode::Update(object_store::UpdateVersion {
                e_tag: old_meta.e_tag.clone(),
                version: None,
            }),
            ..PutOptions::default()
        };
        assert!(matches!(
            block_on(store.put_opts(&path, file_bytes(96, 0x23).into(), stale_update)),
            Err(object_store::Error::Precondition { .. })
        ));
        assert_eq!(block_on(store.known_size(&path)), None);
        put(
            &store,
            &Path::from("unrelated-after-reject"),
            &file_bytes(32, 0x24),
        );

        let listed_handle = store.open_listed(old_meta.clone());
        assert!(matches!(
            block_on(listed_handle.read(0..16, None)),
            Err(object_store::Error::Precondition { .. })
        ));
        store.open_listed(old_meta.clone());
        let if_match_old = GetOptions {
            if_match: old_meta.e_tag.clone(),
            ..GetOptions::default()
        };
        assert!(matches!(
            block_on(store.get_opts(&path, if_match_old)),
            Err(object_store::Error::Precondition { .. })
        ));

        // 2. Metadata refresh (`HEAD` and `LIST`) after `KnownFiles` eviction retires an older
        // `PathTable` version so a subsequent `KnownFiles` eviction + `If-Match(v1)` never hits.
        let store2 = dir
            .holding(T4Caching::builder(
                Arc::clone(&inner) as Arc<dyn ObjectStore>
            ))
            .with_memory_capacity(4 * MIB)
            .with_max_tracked_paths(2)
            .build()
            .unwrap();
        let refresh_dir = Path::from("evicted-refresh");
        let refresh_path = Path::from("evicted-refresh/obj");
        let filler_a = Path::from("filler-a");
        let filler_b = Path::from("filler-b");
        put(inner.as_ref(), &filler_a, &file_bytes(32, 1));
        put(inner.as_ref(), &filler_b, &file_bytes(32, 2));

        for use_list in [false, true] {
            put(inner.as_ref(), &refresh_path, &old_bytes);
            let v1_meta = block_on(store2.head(&refresh_path)).unwrap();
            assert_eq!(get_range(&store2, &refresh_path, 0..64), old_bytes);
            assert_eq!(block_on(store2.known_size(&refresh_path)), Some(64));

            // Evict `refresh_path` from `KnownFiles` without evicting it from `PathTable`.
            block_on(store2.head(&filler_a)).unwrap();
            block_on(store2.head(&filler_b)).unwrap();
            assert_eq!(block_on(store2.known_size(&refresh_path)), Some(64));

            // Externally overwrite with `v2` and observe `v2` while `KnownFiles` has no entry.
            put(inner.as_ref(), &refresh_path, &new_bytes);
            if use_list {
                block_on(store2.list(Some(&refresh_dir)).try_collect::<Vec<_>>()).unwrap();
            } else {
                let v2_meta = block_on(store2.head(&refresh_path)).unwrap();
                assert_eq!(v2_meta.size, 128);
            }
            assert_eq!(
                block_on(store2.known_size(&refresh_path)),
                None,
                "observing v2 after KnownFiles eviction must retire v1 from PathTable (list={use_list})"
            );

            // Evict `Verified(v2)` from `KnownFiles` again, reinstall `Listed(v1)`, and confirm
            // `If-Match(v1)` misses `PathTable` and fails with `Precondition`.
            block_on(store2.head(&filler_a)).unwrap();
            block_on(store2.head(&filler_b)).unwrap();
            store2.open_listed(v1_meta.clone());
            let opts = GetOptions {
                if_match: v1_meta.e_tag,
                ..GetOptions::default()
            };
            assert!(matches!(
                block_on(store2.get_opts(&refresh_path, opts)),
                Err(object_store::Error::Precondition { .. })
            ));
        }

        // 3. A retained stale `FileHandle` failing with `Precondition` after a newer version (128
        // bytes) is cached preserves `known_size == Some(128)` rather than overwriting it with 64.
        let handle_path = Path::from("retained-stale-handle");
        put(inner.as_ref(), &handle_path, &old_bytes);
        let stale_handle = block_on(store2.open(&handle_path)).unwrap();
        assert_eq!(stale_handle.meta().size, 64);

        put(&store2, &handle_path, &new_bytes);
        assert_eq!(get_range(&store2, &handle_path, 0..128), new_bytes);
        assert_eq!(block_on(store2.known_size(&handle_path)), Some(128));

        assert!(matches!(
            block_on(stale_handle.read(0..16, None)),
            Err(object_store::Error::Precondition { .. })
        ));
        assert_eq!(
            block_on(store2.known_size(&handle_path)),
            Some(128),
            "failed stale FileHandle read must not replace cached v2 known_size"
        );
        inner.take_asked();
        assert_eq!(get_range(&store2, &handle_path, 0..128), new_bytes);
        assert_eq!(inner.take_asked(), Vec::<Asked>::new());

        // Even if `Verified(v2)` was evicted from `KnownFiles` first, `stale_handle`'s failed
        // read retires its own failed ETag instead of leaving `known_size == Some(64)`.
        block_on(store2.head(&filler_a)).unwrap();
        block_on(store2.head(&filler_b)).unwrap();
        assert!(matches!(
            block_on(stale_handle.read(0..16, None)),
            Err(object_store::Error::Precondition { .. })
        ));
        assert_ne!(block_on(store2.known_size(&handle_path)), Some(64));
    });
}

#[cfg(not(feature = "shuttle"))]
#[test]
fn sealed_unwritable_and_replaced_logs_never_replay_stale_bytes() {
    use std::os::unix::fs::PermissionsExt;

    struct DirModeGuard<'a>(&'a std::path::Path);
    impl Drop for DirModeGuard<'_> {
        fn drop(&mut self) {
            let _ = std::fs::set_permissions(self.0, std::fs::Permissions::from_mode(0o755));
        }
    }

    let inner = Arc::new(CountingStore::default());

    // 1. Post-`shutdown()` mutations when the parent directory is read-only (`0555`) invalidate
    // via open descriptors so reopen starts cold, and mutations on unlogged paths preserve `<log>`.
    let ro_dir = CacheDirectory::new();
    let ro_path = Path::from("readonly-sealed");
    let kept_path = Path::from("sealed-preserved");
    put(inner.as_ref(), &ro_path, &file_bytes(4096, 0x41));
    put(inner.as_ref(), &kept_path, &file_bytes(4096, 0x42));
    let old_ro_meta = block_on(inner.head(&ro_path)).unwrap();
    {
        let store = ro_dir
            .builder(&inner)
            .with_direct_io(false)
            .with_placement_policy(|sizes| FixedPlacementPolicy::new(sizes, Admit::Disk))
            .build()
            .unwrap();
        get_range(&store, &kept_path, 0..64);
        block_on(store.shutdown()).unwrap();
        // Observing the unchanged `kept_path` after `shutdown()` (`holds_surviving_version`)
        // preserves the sealed log, while mutating `ro_path` in a read-only (`0555`) directory
        // invalidates via open descriptors so reopen starts cold.
        block_on(store.head(&kept_path)).unwrap();
    }
    {
        let store = ro_dir
            .builder(&inner)
            .with_direct_io(false)
            .with_placement_policy(|sizes| FixedPlacementPolicy::new(sizes, Admit::Disk))
            .build()
            .unwrap();
        assert_eq!(
            block_on(store.known_size(&kept_path)),
            Some(4096),
            "unchanged HEAD after shutdown must preserve sealed log"
        );
        get_range(&store, &ro_path, 0..64);
        block_on(store.shutdown()).unwrap();

        let _mode_guard = DirModeGuard(ro_dir.path());
        std::fs::set_permissions(ro_dir.path(), std::fs::Permissions::from_mode(0o555)).unwrap();
        put(&store, &ro_path, &file_bytes(4096, 0x43));
    }
    let reopened_ro = ro_dir
        .builder(&inner)
        .with_direct_io(false)
        .build()
        .unwrap();
    assert_eq!(block_on(reopened_ro.known_size(&ro_path)), None);
    assert!(matches!(
        block_on(reopened_ro.open_listed(old_ro_meta).read(0..16, None)),
        Err(object_store::Error::Precondition { .. })
    ));
    drop(reopened_ro);

    // 2. Descriptor-based invalidation never deletes or truncates an unrelated replacement file
    // placed at `dir.log()` after `shutdown()`.
    let repl_dir = CacheDirectory::new();
    let repl_path = Path::from("replaced-log-target");
    put(inner.as_ref(), &repl_path, &file_bytes(4096, 0x51));
    let old_repl_meta = block_on(inner.head(&repl_path)).unwrap();
    {
        let store = repl_dir
            .builder(&inner)
            .with_direct_io(false)
            .with_placement_policy(|sizes| FixedPlacementPolicy::new(sizes, Admit::Disk))
            .build()
            .unwrap();
        get_range(&store, &repl_path, 0..64);
        block_on(store.shutdown()).unwrap();

        std::fs::remove_file(repl_dir.log()).unwrap();
        std::fs::write(repl_dir.log(), b"sentinel-replacement-file").unwrap();
        put(&store, &repl_path, &file_bytes(4096, 0x52));
        assert_eq!(
            std::fs::read(repl_dir.log()).unwrap(),
            b"sentinel-replacement-file",
            "descriptor-based log invalidation must not unlink or truncate a replacement file"
        );
    }
    assert_eq!(
        std::fs::read(repl_dir.log()).unwrap(),
        b"sentinel-replacement-file"
    );
    let reopened_repl = repl_dir
        .builder(&inner)
        .with_direct_io(false)
        .build()
        .unwrap();
    assert_eq!(block_on(reopened_repl.known_size(&repl_path)), None);
    assert!(matches!(
        block_on(reopened_repl.open_listed(old_repl_meta).read(0..16, None)),
        Err(object_store::Error::Precondition { .. })
    ));
}

#[test]
fn persisted_v1_superseded_by_memory_only_v2_never_replays_v1() {
    #[derive(Clone, Copy, Debug)]
    enum ReopenMode {
        CleanShutdown,
        ShutdownBeforeRead,
        Crash,
        CrashAfterRejectedUpdate,
    }

    TestSchedule::once(|| {
        for mode in [
            ReopenMode::CleanShutdown,
            ReopenMode::ShutdownBeforeRead,
            ReopenMode::Crash,
            ReopenMode::CrashAfterRejectedUpdate,
        ] {
            let dir = CacheDirectory::new();
            let inner = Arc::new(CountingStore::default());
            let path = Path::from("superseded/target");
            let v1 = file_bytes(64, 0x11);
            let v2 = file_bytes(128, 0x22);

            put(inner.as_ref(), &path, &v1);
            let meta_v1 = block_on(inner.head(&path)).unwrap();

            // Persist `v1` (64 bytes) to disk + `<log>`.
            {
                let disk_store = dir
                    .builder(&inner)
                    .with_direct_io(false)
                    .with_placement_policy(|sizes| FixedPlacementPolicy::new(sizes, Admit::Disk))
                    .build()
                    .unwrap();
                assert_eq!(get_range(&disk_store, &path, 0..64), v1);
                block_on(disk_store.shutdown()).unwrap();
            }

            // Externally overwrite with `v2` (128 bytes).
            put(inner.as_ref(), &path, &v2);
            let meta_v2 = block_on(inner.head(&path)).unwrap();
            assert_ne!(meta_v1.e_tag, meta_v2.e_tag);

            // Reopen with `Admit::Memory` so `v2` is never admitted to disk, then read `v2` via
            // `open_listed(meta_v2).read(...)` (superseding persisted `v1` inside `record_path`).
            {
                let mem_store = dir
                    .builder(&inner)
                    .with_direct_io(false)
                    .with_placement_policy(|sizes| FixedPlacementPolicy::new(sizes, Admit::Memory))
                    .build()
                    .unwrap();
                assert_eq!(
                    block_on(mem_store.known_size(&path)),
                    Some(64),
                    "mode={mode:?}: persisted v1 must replay before superseding read"
                );

                if matches!(mode, ReopenMode::ShutdownBeforeRead) {
                    block_on(mem_store.shutdown()).unwrap();
                }

                let got =
                    block_on(mem_store.open_listed(meta_v2.clone()).read(0..128, None)).unwrap();
                assert_eq!(got, v2, "mode={mode:?}");
                assert_eq!(block_on(mem_store.known_size(&path)), Some(128));

                match mode {
                    ReopenMode::CleanShutdown => {
                        block_on(mem_store.shutdown()).unwrap();
                    }
                    ReopenMode::ShutdownBeforeRead => {}
                    ReopenMode::Crash => {
                        mem_store
                            .cache_store()
                            .owned()
                            .unwrap()
                            .abandon_persistence();
                    }
                    ReopenMode::CrashAfterRejectedUpdate => {
                        let stale_update = PutOptions {
                            mode: object_store::PutMode::Update(object_store::UpdateVersion {
                                e_tag: meta_v1.e_tag.clone(),
                                version: None,
                            }),
                            ..PutOptions::default()
                        };
                        assert!(matches!(
                            block_on(mem_store.put_opts(
                                &path,
                                file_bytes(96, 0x33).into(),
                                stale_update,
                            )),
                            Err(object_store::Error::Precondition { .. })
                        ));
                        mem_store
                            .cache_store()
                            .owned()
                            .unwrap()
                            .abandon_persistence();
                    }
                }
            }

            let reopened = dir
                .builder(&inner)
                .with_direct_io(false)
                .with_placement_policy(|sizes| FixedPlacementPolicy::new(sizes, Admit::Disk))
                .build()
                .unwrap();
            assert_eq!(
                block_on(reopened.known_size(&path)),
                None,
                "mode={mode:?}: superseded persisted v1 must not replay"
            );
            assert!(
                matches!(
                    block_on(reopened.open_listed(meta_v1).read(0..16, None)),
                    Err(object_store::Error::Precondition { .. })
                ),
                "mode={mode:?}: stale open_listed(v1) must fail Precondition after reopen"
            );
        }
    });
}

#[test]
fn if_match_wildcard_and_etag_list_refresh_and_retire_stale_versions() {
    TestSchedule::once(|| {
        let dir = CacheDirectory::new();
        let inner = Arc::new(CountingStore::default());
        let store = dir
            .holding(T4Caching::builder(
                Arc::clone(&inner) as Arc<dyn ObjectStore>
            ))
            .with_memory_capacity(8 * MIB)
            .with_max_tracked_paths(2)
            .build()
            .unwrap();

        let filler_a = Path::from("if-match/filler-a");
        let filler_b = Path::from("if-match/filler-b");
        put(inner.as_ref(), &filler_a, &file_bytes(32, 1));
        put(inner.as_ref(), &filler_b, &file_bytes(32, 2));
        let evict_known_files = || {
            block_on(store.head(&filler_a)).unwrap();
            block_on(store.head(&filler_b)).unwrap();
        };

        // 1. `If-Match: "*"` refreshes `KnownFiles` and retires `v1` from `PathTable` both via
        // cold-block `read_cached` fallback and via direct `forward_get` (conditional HEAD).
        {
            // (a) Non-head `get_opts(If-Match: "*")` on a 2-block object where block 0 of `v1` is
            // warm in RAM/PathTable and `v2` replaces it externally.
            let path = Path::from("if-match/wildcard-body");
            let v1 = file_bytes(2 * MIB, 0x11);
            let v2 = file_bytes(128, 0x22);
            put(inner.as_ref(), &path, &v1);
            let meta_v1 = block_on(store.head(&path)).unwrap();
            assert_eq!(get_range(&store, &path, 0..64), v1.slice(0..64));
            assert_eq!(block_on(store.known_size(&path)), Some(2 * MIB));

            put(inner.as_ref(), &path, &v2);
            let meta_v2 = block_on(inner.head(&path)).unwrap();
            let got = block_on(async {
                store
                    .get_opts(
                        &path,
                        GetOptions {
                            if_match: Some("*".to_string()),
                            ..GetOptions::default()
                        },
                    )
                    .await?
                    .bytes()
                    .await
            })
            .unwrap();
            assert_eq!(got, v2);
            assert_eq!(block_on(store.known_size(&path)), None);
            inner.take_asked();
            assert_eq!(block_on(store.head(&path)).unwrap(), meta_v2);
            assert_eq!(inner.take_asked(), Vec::<Asked>::new());
            assert_eq!(
                block_on(async { store.get(&path).await?.bytes().await }).unwrap(),
                v2
            );
            // Evict `Verified(v2)` from `KnownFiles` so `open_listed(meta_v1)` tests `PathTable`
            // directly and fails `Precondition`.
            evict_known_files();
            assert!(matches!(
                block_on(store.open_listed(meta_v1).read(0..16, None)),
                Err(object_store::Error::Precondition { .. })
            ));

            // (b) Conditional `HEAD` (`head: true, If-Match: "*"`) when `v1` is 100% warm in RAM
            // and `v2` has the same size: goes directly to `forward_get`, refreshes `KnownFiles`,
            // and retires `v1` from `PathTable`.
            let path_head = Path::from("if-match/wildcard-head");
            let v1_small = file_bytes(64, 0x31);
            let v2_small = file_bytes(64, 0x32);
            put(inner.as_ref(), &path_head, &v1_small);
            let meta_v1_small = block_on(store.head(&path_head)).unwrap();
            assert_eq!(get_range(&store, &path_head, 0..64), v1_small);
            assert_eq!(block_on(store.known_size(&path_head)), Some(64));

            put(inner.as_ref(), &path_head, &v2_small);
            let meta_v2_small = block_on(inner.head(&path_head)).unwrap();
            let head_res = block_on(store.get_opts(
                &path_head,
                GetOptions {
                    head: true,
                    if_match: Some("*".to_string()),
                    ..GetOptions::default()
                },
            ))
            .unwrap();
            assert_eq!(head_res.meta, meta_v2_small);
            assert_eq!(block_on(store.known_size(&path_head)), None);
            inner.take_asked();
            assert_eq!(block_on(store.head(&path_head)).unwrap(), meta_v2_small);
            assert_eq!(inner.take_asked(), Vec::<Asked>::new());
            assert_eq!(
                block_on(async { store.get(&path_head).await?.bytes().await }).unwrap(),
                v2_small
            );
            evict_known_files();
            assert!(matches!(
                block_on(store.open_listed(meta_v1_small).read(0..16, None)),
                Err(object_store::Error::Precondition { .. })
            ));

            // (c) Non-HEAD `get_opts(If-Match: "*")` when `v1` (64 bytes) is 100% resident in RAM
            // and `v2` replaces it externally with different bytes of the exact same 64-byte size:
            // must validate against the backend and return `v2` rather than serving resident `v1`.
            let path_resident = Path::from("if-match/wildcard-fully-resident");
            let v1_res = file_bytes(64, 0x35);
            let v2_res = file_bytes(64, 0x36);
            put(inner.as_ref(), &path_resident, &v1_res);
            let meta_v1_res = block_on(store.head(&path_resident)).unwrap();
            assert_eq!(get_range(&store, &path_resident, 0..64), v1_res);

            put(inner.as_ref(), &path_resident, &v2_res);
            let got_res = block_on(async {
                store
                    .get_opts(
                        &path_resident,
                        GetOptions {
                            if_match: Some("*".to_string()),
                            ..GetOptions::default()
                        },
                    )
                    .await?
                    .bytes()
                    .await
            })
            .unwrap();
            assert_eq!(got_res, v2_res);
            assert_eq!(block_on(store.known_size(&path_resident)), None);
            evict_known_files();
            assert!(matches!(
                block_on(store.open_listed(meta_v1_res).read(0..16, None)),
                Err(object_store::Error::Precondition { .. })
            ));
        }

        // 2. Comma-separated `If-Match` ETag list (`"other-tag", <v1_etag>`): fails with
        // `Precondition` and retires `v1` from BOTH `KnownFiles` and `PathTable` (for both
        // conditional `HEAD` and non-head `get_opts` even when `v1` is 100% resident in RAM and
        // `v2` has the exact same byte size), while a non-matching ETag list preserves a
        // still-valid cached version.
        for head_only in [false, true] {
            let path = Path::from(format!("if-match/list-head-{head_only}"));
            let v1 = file_bytes(64, 0x41);
            let v2 = file_bytes(64, 0x42);
            put(inner.as_ref(), &path, &v1);
            let meta_v1 = block_on(store.head(&path)).unwrap();
            let v1_etag = meta_v1.e_tag.clone().unwrap();
            assert_eq!(get_range(&store, &path, 0..64), v1);
            assert_eq!(block_on(store.known_size(&path)), Some(64));

            // Non-matching comma-separated list on unchanged `v1` fails `Precondition` without
            // retiring `v1` from `KnownFiles` or `PathTable`.
            assert!(matches!(
                block_on(store.get_opts(
                    &path,
                    GetOptions {
                        head: head_only,
                        if_match: Some("\"other-tag\", \"also-wrong\"".to_string()),
                        ..GetOptions::default()
                    },
                )),
                Err(object_store::Error::Precondition { .. })
            ));
            assert_eq!(block_on(store.known_size(&path)), Some(64));
            inner.take_asked();
            assert_eq!(
                block_on(async { store.get(&path).await?.bytes().await }).unwrap(),
                v1
            );
            assert_eq!(inner.take_asked(), Vec::<Asked>::new());

            // Externally overwrite with same-size `v2`, then send `If-Match: "other-tag", <v1_etag>`
            // with no range override while `v1` is 100% resident in RAM.
            put(inner.as_ref(), &path, &v2);
            let opts = GetOptions {
                head: head_only,
                if_match: Some(format!("\"other-tag\", {v1_etag}")),
                ..GetOptions::default()
            };
            assert!(
                matches!(
                    block_on(store.get_opts(&path, opts)),
                    Err(object_store::Error::Precondition { .. })
                ),
                "head_only={head_only}"
            );
            assert_eq!(
                block_on(store.known_size(&path)),
                None,
                "head_only={head_only}: matching ETag in list must retire v1 from PathTable"
            );
            assert_eq!(
                block_on(async { store.get(&path).await?.bytes().await }).unwrap(),
                v2,
                "head_only={head_only}: next ordinary get must observe v2"
            );
            evict_known_files();
            assert!(
                matches!(
                    block_on(store.open_listed(meta_v1).read(0..16, None)),
                    Err(object_store::Error::Precondition { .. })
                ),
                "head_only={head_only}: stale open_listed(v1) must fail Precondition"
            );
        }
    });
}

#[test]
fn delete_stream_failing_batch_stays_linear_and_invalidates_interleaved_reads() {
    TestSchedule::once(|| {
        let dir = CacheDirectory::new();
        let counting = Arc::new(CountingStore::default());
        let scripted = ScriptedBackendStore::with_default_delete(
            Arc::clone(&counting),
            DeleteAction::FailWithoutDelete,
        );
        let base = dir
            .holding(T4Caching::builder(
                Arc::clone(&scripted) as Arc<dyn ObjectStore>
            ))
            .with_memory_capacity(4 * MIB)
            .with_max_tracked_paths(16)
            .build()
            .unwrap();
        let forgets = CountingForgetStore::new(base.cache_store());
        let store = base.with_cache_store(Arc::clone(&forgets) as Arc<dyn CacheStore>);

        let paths: Vec<Path> = (0..256)
            .map(|i| Path::from(format!("linear-fail/{i:03}")))
            .collect();
        let payload = file_bytes(512, 0x61);
        for p in &paths {
            put(counting.as_ref(), p, &payload);
        }

        // 1. Pure 256-path all-failing batch with no interleaved observations: `resweep_if_observed`
        // performs zero mid-batch resweeps, keeping `forget_matching` calls at exactly `2 * 256`
        // (batch start + drop) instead of `O(256^2)` and `known_files_queue_len` bounded.
        forgets.take_forget_calls();
        let results = block_on(
            store
                .delete_stream(stream::iter(paths.clone()).map(Ok).boxed())
                .collect::<Vec<_>>(),
        );
        assert_eq!(results.len(), 256);
        assert!(results.iter().all(Result::is_err));
        assert_eq!(scripted.batch_calls(), 1);
        assert_eq!(scripted.max_batch_len(), 256);
        assert_eq!(
            forgets.take_forget_calls(),
            512,
            "256-error batch without interleaved activity must run in O(batch), not O(batch^2)"
        );
        assert_eq!(store.known_files_len(), 0);
        assert!(store.known_files_queue_len() <= store.known_files_capacity() * 2);

        // 2. Interleaved read mid-batch (before index 200 deletes with `DeleteThenErr`) advances
        // the observation clock so the very next error triggers one `resweep_if_observed`,
        // immediately invalidating the interleaved read while staying `O(batch)` overall.
        let target_idx = 200;
        let target = paths[target_idx].clone();
        let target_meta = block_on(counting.head(&target)).unwrap();
        scripted.set_delete_action(target.clone(), DeleteAction::DeleteThenErr);

        forgets.take_forget_calls();
        let mut del_stream = store.delete_stream(stream::iter(paths.clone()).map(Ok).boxed());

        for _ in 0..100 {
            assert!(block_on(del_stream.next()).unwrap().is_err());
        }
        assert_eq!(
            forgets.forget_calls(),
            256,
            "first 100 errors with no interleaved activity must not resweep"
        );

        // Interleaved read of `target` mid-batch re-populates `KnownFiles` and `PathTable`.
        assert_eq!(get_range(&store, &target, 0..64), payload.slice(0..64));
        assert_eq!(block_on(store.head(&target)).unwrap(), target_meta);
        assert_eq!(store.known_files_len(), 1);
        assert_eq!(block_on(store.known_size(&target)), Some(512));
        // `get_range` triggered 1 `UnlessVersion` check on `target`.
        assert_eq!(forgets.take_forget_calls(), 257);

        // The next error (index 100) observes the epoch bump and resweeps once immediately.
        assert!(block_on(del_stream.next()).unwrap().is_err());
        assert_eq!(forgets.take_forget_calls(), 256);
        assert_eq!(store.known_files_len(), 0);
        assert_eq!(block_on(store.known_size(&target)), None);

        // Errors 101..200 with no further observations stay O(1) each.
        for _ in 101..target_idx {
            assert!(block_on(del_stream.next()).unwrap().is_err());
        }
        assert_eq!(forgets.forget_calls(), 0);

        // Re-cache `target` right before index 200 executes `DeleteThenErr`; index 200's error
        // immediately retires `target` even before the remaining 55 items finish.
        assert_eq!(get_range(&store, &target, 0..64), payload.slice(0..64));
        assert_eq!(block_on(store.head(&target)).unwrap(), target_meta);
        assert_eq!(forgets.take_forget_calls(), 1);
        assert!(block_on(del_stream.next()).unwrap().is_err());
        assert_eq!(forgets.take_forget_calls(), 256);
        assert_eq!(store.known_files_len(), 0);
        assert_eq!(block_on(store.known_size(&target)), None);

        for _ in (target_idx + 1)..256 {
            assert!(block_on(del_stream.next()).unwrap().is_err());
        }
        assert_eq!(forgets.forget_calls(), 0);
        assert!(block_on(del_stream.next()).is_none());
        drop(del_stream);

        // Final `BatchForgetGuard::drop` performs one last linear sweep (256 calls).
        assert_eq!(forgets.take_forget_calls(), 256);
        assert_eq!(store.known_files_len(), 0);
        assert!(store.known_files_queue_len() <= store.known_files_capacity() * 2);
        assert!(matches!(
            block_on(store.head(&target)),
            Err(object_store::Error::NotFound { .. })
        ));
        assert!(matches!(
            block_on(store.get(&target)),
            Err(object_store::Error::NotFound { .. })
        ));
        assert!(matches!(
            block_on(store.open_listed(target_meta).read(0..64, None)),
            Err(object_store::Error::NotFound { .. })
        ));
    });
}

#[cfg(not(feature = "shuttle"))]
#[test]
fn failed_log_evicted_replacement_and_repeated_persisted_reads_stay_safe_and_bounded() {
    // 1. Failed `<log>` + `PathTable` eviction (`with_max_tracked_paths(1)`) + memory-only `v2`
    // replacement must invalidate the unwritable log so reopening cannot resurrect `v1`'s size or
    // bytes.
    let dir = CacheDirectory::new();
    let inner = Arc::new(CountingStore::default());
    let p1 = Path::from("evicted-failed-log/p1");
    let p2 = Path::from("evicted-failed-log/p2");
    let v1_bytes = file_bytes(4096, 0x31);
    let v2_bytes = file_bytes(8192, 0x32);
    let p2_bytes = file_bytes(4096, 0x33);
    put(inner.as_ref(), &p1, &v1_bytes);
    put(inner.as_ref(), &p2, &p2_bytes);
    let v1_meta = block_on(inner.head(&p1)).unwrap();

    {
        let store = dir
            .builder(&inner)
            .with_direct_io(false)
            .with_max_tracked_paths(1)
            .with_placement_policy(|sizes| FixedPlacementPolicy::new(sizes, Admit::Disk))
            .build()
            .unwrap();
        assert_eq!(get_range(&store, &p1, 0..64), v1_bytes.slice(0..64));
        block_on(store.shutdown()).unwrap();
    }
    {
        let store = dir
            .builder(&inner)
            .with_direct_io(false)
            .with_max_tracked_paths(1)
            .with_placement_policy(|sizes| FixedPlacementPolicy::new(sizes, Admit::Memory))
            .build()
            .unwrap();
        assert_eq!(block_on(store.known_size(&p1)), Some(4096));

        // Evict `p1` from `PathTable` (capacity 1) with `p2`, leaving `p2` pending in `<log>`.
        assert_eq!(get_range(&store, &p2, 0..64), p2_bytes.slice(0..64));
        assert_eq!(block_on(store.known_size(&p1)), None);

        // Transition `<log>` into `AppendState::Failed` while `p1@v1` is still intact on disk.
        let _writable = store
            .cache_store()
            .owned()
            .unwrap()
            .persistence_log()
            .unwrap()
            .fail_appends_with_read_only_fd()
            .unwrap();
        assert!(block_on(store.shutdown()).is_err());

        // Replace `p1` remotely with `v2` and resolve `p1@v2` in memory: `paths.has_evicted()` is
        // true while `superseded` is false, so `record_path_version` must invalidate the failed
        // log instead of leaving `p1@v1` replayable on reopen.
        put(inner.as_ref(), &p1, &v2_bytes);
        assert_eq!(get_range(&store, &p1, 0..64), v2_bytes.slice(0..64));
    }
    let reopened = dir
        .builder(&inner)
        .with_direct_io(false)
        .with_max_tracked_paths(1)
        .build()
        .unwrap();
    assert_eq!(block_on(reopened.known_size(&p1)), None);
    assert!(matches!(
        block_on(reopened.open_listed(v1_meta).read(0..64, None)),
        Err(object_store::Error::Precondition { .. })
    ));

    // 2. Alternating 256 reads of 2 unchanged persisted paths under `Admit::Discard`,
    // `with_max_tracked_paths(1)`, and `with_max_log_bytes(256)` must keep both `<log>` file size
    // and `known_versions` bounded via compaction and pending pruning.
    let dir = CacheDirectory::new();
    let inner = Arc::new(CountingStore::default());
    let a = Path::from("bounded-persisted/a");
    let b = Path::from("bounded-persisted/b");
    let a_bytes = file_bytes(4096, 0x41);
    let b_bytes = file_bytes(4096, 0x42);
    put(inner.as_ref(), &a, &a_bytes);
    put(inner.as_ref(), &b, &b_bytes);

    {
        let store = dir
            .builder(&inner)
            .with_direct_io(false)
            .with_placement_policy(|sizes| FixedPlacementPolicy::new(sizes, Admit::Disk))
            .build()
            .unwrap();
        assert_eq!(get_range(&store, &a, 0..64), a_bytes.slice(0..64));
        assert_eq!(get_range(&store, &b, 0..64), b_bytes.slice(0..64));
        block_on(store.shutdown()).unwrap();
    }
    {
        let store = dir
            .builder(&inner)
            .with_direct_io(false)
            .with_max_tracked_paths(1)
            .with_max_log_bytes(256)
            .with_placement_policy(|sizes| FixedPlacementPolicy::new(sizes, Admit::Discard))
            .build()
            .unwrap();
        for i in 0..256usize {
            let (path, expected) = if i % 2 == 0 {
                (&a, &a_bytes)
            } else {
                (&b, &b_bytes)
            };
            assert_eq!(get_range(&store, path, 0..64), expected.slice(0..64));
        }
        let log_len = std::fs::metadata(dir.log()).unwrap().len();
        let (_pending, known_versions) = store
            .cache_store()
            .owned()
            .unwrap()
            .persistence_log()
            .unwrap()
            .pending_metadata_counts();
        assert!(
            log_len < 2048,
            "<log> file size must stay bounded under repeated persisted reads, got {log_len}"
        );
        assert!(
            known_versions <= 128,
            "known_versions must stay bounded under repeated persisted reads, got {known_versions}"
        );
    }

    // 3. 256 cold `Admit::Discard` reads of distinct unpersisted objects must skip scanning
    // `append.pending` inside `PersistenceLog::forget_matching` (`pending_prune_scans() == 0`),
    // and deleting all 256 pending paths in one batch must defer pending cleanup to amortized
    // pruning (`<= 2` scans instead of 256 quadratic scans).
    let dir = CacheDirectory::new();
    let inner = Arc::new(CountingStore::default());
    let cold_paths: Vec<Path> = (0..256usize)
        .map(|i| Path::from(format!("cold-discard/{i:03}")))
        .collect();
    for (i, p) in cold_paths.iter().enumerate() {
        put(inner.as_ref(), p, &file_bytes(64, (i % 251) as u8));
    }
    let store = dir
        .builder(&inner)
        .with_direct_io(false)
        .with_placement_policy(|sizes| FixedPlacementPolicy::new(sizes, Admit::Discard))
        .build()
        .unwrap();
    for p in &cold_paths {
        assert_eq!(get_range(&store, p, 0..16).len(), 16);
    }
    let scans = store
        .cache_store()
        .owned()
        .unwrap()
        .persistence_log()
        .unwrap()
        .pending_prune_scans();
    assert_eq!(
        scans, 0,
        "256 cold Admit::Discard reads under default capacity must perform zero pending scans"
    );
    let del_results = block_on(
        store
            .delete_stream(stream::iter(cold_paths).map(Ok).boxed())
            .collect::<Vec<_>>(),
    );
    assert!(del_results.iter().all(Result::is_ok));
    let scans_after_batch_delete = store
        .cache_store()
        .owned()
        .unwrap()
        .persistence_log()
        .unwrap()
        .pending_prune_scans();
    assert!(
        scans_after_batch_delete <= 2,
        "deleting 256 pending paths in one batch must use amortized pruning (<= 2 scans), got {scans_after_batch_delete}"
    );
}

#[test]
fn delete_stream_alternating_ok_err_batch_stays_linear_and_retires_interleaved_read() {
    TestSchedule::once(|| {
        let dir = CacheDirectory::new();
        let counting = Arc::new(CountingStore::default());
        let scripted = ScriptedBackendStore::with_default_delete(
            Arc::clone(&counting),
            DeleteAction::FailWithoutDelete,
        );
        let base = dir
            .holding(T4Caching::builder(
                Arc::clone(&scripted) as Arc<dyn ObjectStore>
            ))
            .with_memory_capacity(4 * MIB)
            .with_max_tracked_paths(16)
            .build()
            .unwrap();
        let forgets = CountingForgetStore::new(base.cache_store());
        let store = base.with_cache_store(Arc::clone(&forgets) as Arc<dyn CacheStore>);

        let paths: Vec<Path> = (0..256)
            .map(|i| Path::from(format!("alternating-delete/{i:03}")))
            .collect();
        let payload = file_bytes(512, 0x71);
        for (idx, p) in paths.iter().enumerate() {
            put(counting.as_ref(), p, &payload);
            let action = if idx % 2 == 0 {
                DeleteAction::DeleteOk
            } else {
                DeleteAction::FailWithoutDelete
            };
            scripted.set_delete_action(p.clone(), action);
        }

        // 1. Alternating `[Ok, Err, Ok, Err, ...]` 256-path batch: `forget_single` on `Ok` items
        // must not bump the population counters, so `Err` items perform zero redundant resweeps
        // and total `forget_matching` calls stay linear (`< 1_024`) instead of quadratic (`33_408`).
        forgets.take_forget_calls();
        let results = block_on(
            store
                .delete_stream(stream::iter(paths.clone()).map(Ok).boxed())
                .collect::<Vec<_>>(),
        );
        assert_eq!(results.len(), 256);
        for (idx, res) in results.iter().enumerate() {
            if idx % 2 == 0 {
                assert!(res.is_ok(), "even index {idx} expected Ok");
            } else {
                assert!(res.is_err(), "odd index {idx} expected Err");
            }
        }
        let total_forgets = forgets.take_forget_calls();
        assert!(
            total_forgets < 1_024,
            "alternating 256-path Ok/Err batch must stay O(batch) (< 1_024), got {total_forgets}"
        );

        // 2. Re-populate and verify a mid-batch interleaved read before an error STILL bumps the
        // population counters and retires the newly cached entry on the very next error.
        for (idx, p) in paths.iter().enumerate() {
            put(counting.as_ref(), p, &payload);
            let action = if idx % 2 == 0 {
                DeleteAction::DeleteOk
            } else {
                DeleteAction::FailWithoutDelete
            };
            scripted.set_delete_action(p.clone(), action);
        }
        let target_idx = 151;
        let target = paths[target_idx].clone();
        let target_meta = block_on(counting.head(&target)).unwrap();
        scripted.set_delete_action(target.clone(), DeleteAction::DeleteThenErr);

        forgets.take_forget_calls();
        let mut del_stream = store.delete_stream(stream::iter(paths.clone()).map(Ok).boxed());
        for idx in 0..target_idx {
            let item = block_on(del_stream.next()).unwrap();
            if idx % 2 == 0 {
                assert!(item.is_ok());
            } else {
                assert!(item.is_err());
            }
        }
        // Only initial 256 sweep + 76 `Ok` `forget_single` calls so far.
        assert_eq!(forgets.take_forget_calls(), 256 + 76);

        // Interleaved read of `target` right before `target_idx` executes `DeleteThenErr`.
        assert_eq!(get_range(&store, &target, 0..64), payload.slice(0..64));
        assert_eq!(block_on(store.head(&target)).unwrap(), target_meta);
        assert_eq!(store.known_files_len(), 1);
        assert_eq!(block_on(store.known_size(&target)), Some(512));
        assert_eq!(forgets.take_forget_calls(), 1);

        // Next item (`target_idx`, `DeleteThenErr`) observes population and resweeps immediately.
        assert!(block_on(del_stream.next()).unwrap().is_err());
        assert_eq!(forgets.take_forget_calls(), 256);
        assert_eq!(store.known_files_len(), 0);
        assert_eq!(block_on(store.known_size(&target)), None);

        // Drain remaining items without extra resweeps.
        for idx in (target_idx + 1)..256 {
            let item = block_on(del_stream.next()).unwrap();
            if idx % 2 == 0 {
                assert!(item.is_ok());
            } else {
                assert!(item.is_err());
            }
        }
        assert!(block_on(del_stream.next()).is_none());
        drop(del_stream);
        assert_eq!(forgets.take_forget_calls(), 52 + 256);
        assert!(matches!(
            block_on(store.open_listed(target_meta).read(0..64, None)),
            Err(object_store::Error::NotFound { .. })
        ));
    });
}

#[test]
fn concurrent_head_racing_delete_batch_init_and_error_never_restores_deleted_metadata() {
    let scenario = || {
        let dir = CacheDirectory::new();
        let counting = Arc::new(CountingStore::default());
        let scripted = ScriptedBackendStore::with_default_delete(
            Arc::clone(&counting),
            DeleteAction::FailWithoutDelete,
        );
        let store = dir
            .holding(T4Caching::builder(
                Arc::clone(&scripted) as Arc<dyn ObjectStore>
            ))
            .with_memory_capacity(2 * MIB)
            .build()
            .unwrap();

        let target = Path::from("shuttle-head-vs-delete/target");
        let tail = Path::from("shuttle-head-vs-delete/tail");
        put(counting.as_ref(), &target, &Bytes::new());
        put(counting.as_ref(), &tail, &Bytes::new());
        scripted.set_delete_action(target.clone(), DeleteAction::DeleteThenErr);
        scripted.set_delete_action(tail.clone(), DeleteAction::FailWithoutDelete);

        let head_store = store.clone();
        let head_path = target.clone();
        let head_thread = crate::io::sync::thread::spawn(move || {
            let _ = block_on(head_store.head(&head_path));
        });

        let mut batch = store.delete_stream(stream::iter([target.clone(), tail]).map(Ok).boxed());
        assert!(block_on(batch.next()).unwrap().is_err());
        head_thread.join().unwrap();
        assert!(
            matches!(
                block_on(store.get(&target)),
                Err(object_store::Error::NotFound { .. })
            ),
            "deleted object must never return stale cached metadata while batch is still open"
        );
        assert!(block_on(batch.next()).unwrap().is_err());
        assert!(block_on(batch.next()).is_none());
    };
    #[cfg(feature = "shuttle")]
    shuttle::check_random_with_seed(scenario, 0x57bf_0283, 32);
    TestSchedule::check(scenario);
}

#[test]
fn multipart_complete_retry_retires_superseded_cached_version() {
    #[derive(Debug)]
    struct RetryableMultipartStore {
        inner: Arc<CountingStore>,
        fail_next_complete: Arc<AtomicBool>,
    }

    impl fmt::Display for RetryableMultipartStore {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            write!(f, "retryable-multipart {}", self.inner)
        }
    }

    #[derive(Debug)]
    struct RetryableUpload {
        inner: Box<dyn MultipartUpload>,
        fail_next_complete: Arc<AtomicBool>,
    }

    #[async_trait]
    impl MultipartUpload for RetryableUpload {
        fn put_part(&mut self, data: PutPayload) -> UploadPart {
            self.inner.put_part(data)
        }

        async fn complete(&mut self) -> object_store::Result<PutResult> {
            if self.fail_next_complete.swap(false, Ordering::AcqRel) {
                return Err(object_store::Error::Generic {
                    store: "retryable-multipart",
                    source: "transient complete failure before commit".into(),
                });
            }
            self.inner.complete().await
        }

        async fn abort(&mut self) -> object_store::Result<()> {
            self.inner.abort().await
        }
    }

    #[async_trait]
    impl ObjectStore for RetryableMultipartStore {
        async fn put_opts(
            &self,
            location: &Path,
            payload: PutPayload,
            opts: PutOptions,
        ) -> object_store::Result<PutResult> {
            self.inner.put_opts(location, payload, opts).await
        }

        async fn put_multipart_opts(
            &self,
            location: &Path,
            opts: PutMultipartOptions,
        ) -> object_store::Result<Box<dyn MultipartUpload>> {
            let upload = self.inner.put_multipart_opts(location, opts).await?;
            Ok(Box::new(RetryableUpload {
                inner: upload,
                fail_next_complete: Arc::clone(&self.fail_next_complete),
            }))
        }

        async fn get_opts(
            &self,
            location: &Path,
            options: GetOptions,
        ) -> object_store::Result<GetResult> {
            self.inner.get_opts(location, options).await
        }

        fn delete_stream(
            &self,
            locations: BoxStream<'static, object_store::Result<Path>>,
        ) -> BoxStream<'static, object_store::Result<Path>> {
            self.inner.delete_stream(locations)
        }

        fn list(
            &self,
            prefix: Option<&Path>,
        ) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
            self.inner.list(prefix)
        }

        async fn list_with_delimiter(
            &self,
            prefix: Option<&Path>,
        ) -> object_store::Result<ListResult> {
            self.inner.list_with_delimiter(prefix).await
        }

        async fn copy_opts(
            &self,
            from: &Path,
            to: &Path,
            options: CopyOptions,
        ) -> object_store::Result<()> {
            self.inner.copy_opts(from, to, options).await
        }
    }

    TestSchedule::once(|| {
        let dir = CacheDirectory::new();
        let counting = Arc::new(CountingStore::default());
        let backend = Arc::new(RetryableMultipartStore {
            inner: Arc::clone(&counting),
            fail_next_complete: Arc::new(AtomicBool::new(true)),
        });
        let store = dir
            .holding(T4Caching::builder(
                Arc::clone(&backend) as Arc<dyn ObjectStore>
            ))
            .with_memory_capacity(4 * MIB)
            .with_max_tracked_paths(1)
            .build()
            .unwrap();

        let path = Path::from("multipart-retry/target");
        let old_bytes = file_bytes(64, 0x11);
        let new_bytes = file_bytes(128, 0x22);
        put(counting.as_ref(), &path, &old_bytes);
        let old_meta = block_on(counting.head(&path)).unwrap();

        let mut upload = block_on(store.put_multipart(&path)).unwrap();
        block_on(upload.put_part(new_bytes.clone().into())).unwrap();

        // 1. First `complete()` fails transiently before backend commit.
        assert!(block_on(upload.complete()).is_err());

        // 2. Read old 64-byte object into cache (`KnownFiles` + `PathTable`).
        assert_eq!(get_range(&store, &path, 0..64), old_bytes);
        assert_eq!(block_on(store.known_size(&path)), Some(64));

        // 3. Retry `complete()` successfully (128 bytes); must retire old 64-byte version from
        // `PathTable` without admitting uncertain one-shot staging.
        block_on(upload.complete()).unwrap();
        assert_eq!(block_on(store.known_size(&path)), None);

        // 4. Write an unrelated path to evict `path`'s mutation epoch from capacity-1 `WriteState`.
        let other = Path::from("multipart-retry/other");
        block_on(store.put(&other, file_bytes(32, 0x33).into())).unwrap();

        // 5. Neither `open_listed(old_meta)` nor `get_opts(If-Match(old_etag))` may serve stale bytes.
        assert!(matches!(
            block_on(store.open_listed(old_meta.clone()).read(0..64, None)),
            Err(object_store::Error::Precondition { .. })
        ));
        assert!(matches!(
            block_on(store.get_opts(
                &path,
                GetOptions {
                    if_match: old_meta.e_tag,
                    ..GetOptions::default()
                },
            )),
            Err(object_store::Error::Precondition { .. })
        ));
        assert_eq!(
            block_on(async { store.get(&path).await?.bytes().await }).unwrap(),
            new_bytes
        );
    });
}
