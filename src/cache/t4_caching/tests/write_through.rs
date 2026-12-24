use std::future::Future;
use std::pin::pin;
use std::task::{Context, Waker};

use futures_util::future::{BoxFuture, try_join_all};
use object_store::PutMode;

use super::*;
use crate::cache::cache_stores::{CacheStore, ReadRound};
use crate::cache::policy::ReadPolicy;
use crate::cache::storage::FileVersion;
use crate::cache::t4_caching::write_staging::WriteStagingBudget;
use crate::io::error::Result as CacheResult;
use crate::io::test_schedule::TestSchedule;

/// Wraps [`CountingStore`] to let tests control individual `put_part` completion ordering and
/// scripted part failures.
#[derive(Debug)]
struct ScriptedMultipartStore {
    inner: Arc<CountingStore>,
    fail_part_index: AtomicUsize,
    delay_first_part_until_second: AtomicBool,
    first_part_gate: Mutex<Option<(mpsc::Sender<()>, mpsc::Receiver<()>)>>,
}

impl ScriptedMultipartStore {
    fn new(inner: Arc<CountingStore>) -> Arc<Self> {
        Arc::new(Self {
            inner,
            fail_part_index: AtomicUsize::new(usize::MAX),
            delay_first_part_until_second: AtomicBool::new(false),
            first_part_gate: Mutex::new(None),
        })
    }

    fn fail_part(&self, zero_based_index: usize) {
        self.fail_part_index
            .store(zero_based_index, Ordering::Release);
    }

    fn clear_fail_part(&self) {
        self.fail_part_index.store(usize::MAX, Ordering::Release);
    }

    fn delay_first_part_until_second(&self) {
        let (tx, rx) = mpsc::channel();
        *self.first_part_gate.lock().unwrap() = Some((tx, rx));
        self.delay_first_part_until_second
            .store(true, Ordering::Release);
    }
}

impl fmt::Display for ScriptedMultipartStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "scripted {}", self.inner)
    }
}

struct ScriptedUpload {
    upload: Box<dyn MultipartUpload>,
    next_part: usize,
    fail_part_index: usize,
    release_first: Option<mpsc::Sender<()>>,
    wait_for_second: Option<mpsc::Receiver<()>>,
}

impl fmt::Debug for ScriptedUpload {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ScriptedUpload")
            .field("next_part", &self.next_part)
            .finish_non_exhaustive()
    }
}

#[async_trait]
impl MultipartUpload for ScriptedUpload {
    fn put_part(&mut self, data: PutPayload) -> UploadPart {
        let index = self.next_part;
        self.next_part += 1;
        if index == self.fail_part_index {
            return Box::pin(async {
                Err(object_store::Error::Generic {
                    store: "scripted",
                    source: "injected part failure".into(),
                })
            });
        }
        let part = self.upload.put_part(data);
        if index == 0
            && let Some(wait_rx) = self.wait_for_second.take()
        {
            return Box::pin(async move {
                // Yield until part 1 has resolved so part 0 finishes after part 1.
                poll_fn(move |cx| match wait_rx.try_recv() {
                    Ok(()) | Err(mpsc::TryRecvError::Disconnected) => Poll::Ready(()),
                    Err(mpsc::TryRecvError::Empty) => {
                        cx.waker().wake_by_ref();
                        Poll::Pending
                    }
                })
                .await;
                part.await
            });
        }
        if index == 1
            && let Some(release_tx) = self.release_first.take()
        {
            return Box::pin(async move {
                let res = part.await;
                let _ = release_tx.send(());
                res
            });
        }
        part
    }

    async fn complete(&mut self) -> object_store::Result<PutResult> {
        self.upload.complete().await
    }

    async fn abort(&mut self) -> object_store::Result<()> {
        self.upload.abort().await
    }
}

#[async_trait]
impl ObjectStore for ScriptedMultipartStore {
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
        let fail_part_index = self.fail_part_index.load(Ordering::Acquire);
        let (release_first, wait_for_second) = if self
            .delay_first_part_until_second
            .swap(false, Ordering::AcqRel)
        {
            self.first_part_gate
                .lock()
                .unwrap()
                .take()
                .map_or((None, None), |(tx, rx)| (Some(tx), Some(rx)))
        } else {
            (None, None)
        };
        Ok(Box::new(ScriptedUpload {
            upload,
            next_part: 0,
            fail_part_index,
            release_first,
            wait_for_second,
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

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        self.inner.list(prefix)
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> object_store::Result<ListResult> {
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

/// Wraps a [`CacheStore`] so tests can deterministically suspend `admit_written_version` after
/// remote commit, or pause before/after inner block admission to test concurrent invalidations.
pub(super) struct SuspendingAdmitStore {
    inner: Arc<dyn CacheStore>,
    before_sync: Mutex<Option<Box<dyn FnOnce() + Send>>>,
    suspend_next: AtomicBool,
    gate: Mutex<Option<Arc<ManualGate>>>,
    after_gate: Mutex<Option<Arc<ManualGate>>>,
    entered: AtomicBool,
    after_entered: AtomicBool,
}

impl SuspendingAdmitStore {
    pub(super) fn new(inner: Arc<dyn CacheStore>) -> Arc<Self> {
        Arc::new(Self {
            inner,
            before_sync: Mutex::new(None),
            suspend_next: AtomicBool::new(false),
            gate: Mutex::new(None),
            after_gate: Mutex::new(None),
            entered: AtomicBool::new(false),
            after_entered: AtomicBool::new(false),
        })
    }

    fn arm_suspend(&self) {
        self.entered.store(false, Ordering::Release);
        self.after_entered.store(false, Ordering::Release);
        self.suspend_next.store(true, Ordering::Release);
    }

    pub(super) fn arm_split_gates(&self) -> (Arc<ManualGate>, Arc<ManualGate>) {
        let before = Arc::new(ManualGate::default());
        let after = Arc::new(ManualGate::default());
        self.entered.store(false, Ordering::Release);
        self.after_entered.store(false, Ordering::Release);
        *self.gate.lock().unwrap() = Some(Arc::clone(&before));
        *self.after_gate.lock().unwrap() = Some(Arc::clone(&after));
        (before, after)
    }

    pub(super) fn entered(&self) -> bool {
        self.entered.load(Ordering::Acquire)
    }

    pub(super) fn after_entered(&self) -> bool {
        self.after_entered.load(Ordering::Acquire)
    }
}

impl CacheStore for SuspendingAdmitStore {
    fn local_cache(&self) -> Option<&crate::cache::storage::ObjectCache> {
        self.inner.local_cache()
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

    fn admit_written_version<'s>(
        &'s self,
        path: &'s [u8],
        version: FileVersion,
        pieces: &'s [Bytes],
    ) -> BoxFuture<'s, ()> {
        if self.suspend_next.swap(false, Ordering::AcqRel) {
            return Box::pin(async move {
                self.entered.store(true, Ordering::Release);
                pending::<()>().await;
            });
        }
        let before_gate = self.gate.lock().unwrap().take();
        let after_gate = self.after_gate.lock().unwrap().take();
        if before_gate.is_some() || after_gate.is_some() {
            return Box::pin(async move {
                self.entered.store(true, Ordering::Release);
                if let Some(gate) = before_gate {
                    gate.wait().await;
                }
                self.inner
                    .admit_written_version(path, version, pieces)
                    .await;
                if let Some(gate) = after_gate {
                    self.after_entered.store(true, Ordering::Release);
                    gate.wait().await;
                }
            });
        }
        self.inner.admit_written_version(path, version, pieces)
    }

    fn known_size<'s>(&'s self, path: &'s [u8]) -> BoxFuture<'s, Option<u64>> {
        self.inner.known_size(path)
    }

    fn is_local_owner(&self) -> bool {
        self.inner.is_local_owner()
    }

    fn forget_path(&self, path: &[u8], scope: crate::cache::storage::PathRetirement<'_>) {
        self.inner.forget_path(path, scope);
    }

    fn forget_all_paths(&self) {
        self.inner.forget_all_paths();
    }

    fn sync_forgets(&self) -> BoxFuture<'_, ()> {
        if let Some(switch) = self.before_sync.lock().unwrap().take() {
            switch();
        }
        self.inner.sync_forgets()
    }

    fn shutdown(&self) -> BoxFuture<'_, crate::Result<()>> {
        self.inner.shutdown()
    }

    fn owned(&self) -> Option<&crate::cache::storage::ObjectCache> {
        self.inner.owned()
    }
}

#[test]
fn write_through_is_disabled_by_default() {
    TestSchedule::once(|| {
        let (_dir, store, inner) = t4_caching();
        let path = Path::from("default-off");
        let data = file_bytes(MIB, 1);

        put(&store, &path, &data);
        assert_eq!(store.staged_bytes(), 0);
        assert_eq!(store.staged_pieces(), 0);

        assert_eq!(get_range(&store, &path, 0..MIB), data);
        assert_eq!(inner.take_asked(), [Asked::Head, bounded(0..MIB)]);
    });
}

#[test]
fn put_and_put_opts_write_through_serves_with_one_head_and_zero_body_gets() {
    TestSchedule::once(|| {
        let dir = CacheDirectory::new();
        let inner = Arc::new(CountingStore::default());
        let store = dir.builder(&inner).with_write_through().build().unwrap();

        // 1. Single-block put.
        let single_path = Path::from("single");
        let single_data = file_bytes(64 * 1024, 2);
        put(&store, &single_path, &single_data);
        assert_eq!(store.staged_bytes(), 0);
        assert_eq!(store.staged_pieces(), 0);

        let expected_meta = block_on(inner.head(&single_path)).unwrap();
        inner.take_asked();

        let first = block_on(store.get(&single_path)).unwrap();
        assert_eq!(first.meta.last_modified, expected_meta.last_modified);
        assert_eq!(first.meta.e_tag, expected_meta.e_tag);
        let first_bytes = block_on(first.bytes()).unwrap();
        assert_eq!(first_bytes, single_data);
        assert!(agrees_with_its_offset(&first_bytes, 0));
        assert_eq!(inner.take_asked(), [Asked::Head]);

        let second = block_on(async { store.get(&single_path).await?.bytes().await }).unwrap();
        assert_eq!(second, single_data);
        assert_eq!(inner.take_asked(), Vec::<Asked>::new());

        // 2. Multi-block put_opts with multi-piece PutPayload.
        let multi_path = Path::from("multi");
        let multi_size = 2 * MIB + 137;
        let multi_data = file_bytes(multi_size, 3);
        let payload = PutPayload::from_iter([
            multi_data.slice(0..300 * 1024),
            Bytes::new(),
            multi_data.slice(300 * 1024..MIB as usize + 512),
            multi_data.slice(MIB as usize + 512..),
        ]);
        block_on(store.put_opts(&multi_path, payload, PutOptions::default())).unwrap();
        assert_eq!(store.staged_bytes(), 0);
        assert_eq!(store.staged_pieces(), 0);

        let expected_multi_meta = block_on(inner.head(&multi_path)).unwrap();
        inner.take_asked();

        let file = block_on(store.open(&multi_path)).unwrap();
        assert_eq!(file.meta().last_modified, expected_multi_meta.last_modified);
        let read_range = 137..multi_size;
        let read_bytes = block_on(file.read(read_range.clone(), None)).unwrap();
        assert_eq!(
            read_bytes,
            multi_data.slice(read_range.start as usize..read_range.end as usize)
        );
        assert!(agrees_with_its_offset(&read_bytes, read_range.start));
        assert_eq!(inner.take_asked(), [Asked::Head]);

        let mem_hit = file.try_read_memory(read_range.clone()).unwrap();
        assert_eq!(mem_hit, read_bytes);
        assert!(agrees_with_its_offset(&mem_hit, read_range.start));

        let second_multi = block_on(async { store.get(&multi_path).await?.bytes().await }).unwrap();
        assert_eq!(second_multi, multi_data);
        assert_eq!(inner.take_asked(), Vec::<Asked>::new());

        // 3. 0-byte put.
        let empty_path = Path::from("empty");
        block_on(store.put(&empty_path, PutPayload::new())).unwrap();
        assert_eq!(store.staged_bytes(), 0);
        assert_eq!(store.staged_pieces(), 0);

        let expected_empty_meta = block_on(inner.head(&empty_path)).unwrap();
        inner.take_asked();

        let got_empty = block_on(store.get(&empty_path)).unwrap();
        assert_eq!(
            got_empty.meta.last_modified,
            expected_empty_meta.last_modified
        );
        assert_eq!(got_empty.range, 0..0);
        assert!(block_on(got_empty.bytes()).unwrap().is_empty());
        assert_eq!(inner.take_asked(), [Asked::Head]);

        let second_empty = block_on(store.get(&empty_path)).unwrap();
        assert!(block_on(second_empty.bytes()).unwrap().is_empty());
        assert_eq!(inner.take_asked(), Vec::<Asked>::new());
    });
}

#[test]
fn put_multipart_write_through_spans_blocks_with_concurrent_out_of_order_parts() {
    TestSchedule::once(|| {
        let dir = CacheDirectory::new();
        let counting = Arc::new(CountingStore::default());
        let scripted = ScriptedMultipartStore::new(Arc::clone(&counting));
        scripted.delay_first_part_until_second();
        let store = dir
            .holding(T4Caching::builder(
                Arc::clone(&scripted) as Arc<dyn ObjectStore>
            ))
            .with_memory_capacity(4 * MIB)
            .with_disk_file(dir.path().join("cache"), 8 * MIB)
            .with_log_file(dir.path().join("cache.log"))
            .with_write_through()
            .build()
            .unwrap();

        let path = Path::from("multipart-spanning");
        let total = 2 * MIB + 400 * 1024;
        let data = file_bytes(total, 4);
        let p0_end = 300 * 1024;
        let p1_end = 1200 * 1024;
        let p2_end = 2 * MIB as usize + 200 * 1024;

        block_on(async {
            let mut upload = store.put_multipart(&path).await.unwrap();
            let f0 = upload.put_part(PutPayload::from_iter([
                data.slice(0..p0_end / 2),
                Bytes::new(),
                data.slice(p0_end / 2..p0_end),
            ]));
            let f1 = upload.put_part(data.slice(p0_end..p1_end).into());
            let f2 = upload.put_part(data.slice(p1_end..p2_end).into());
            let f3 = upload.put_part(data.slice(p2_end..).into());
            assert_eq!(store.staged_bytes(), total);
            try_join_all([f0, f1, f2, f3]).await.unwrap();
            upload.complete().await.unwrap();
        });

        assert_eq!(store.staged_bytes(), 0);
        assert_eq!(store.staged_pieces(), 0);

        let expected_meta = block_on(counting.head(&path)).unwrap();
        counting.take_asked();

        let first = block_on(store.get(&path)).unwrap();
        assert_eq!(first.meta.last_modified, expected_meta.last_modified);
        let first_bytes = block_on(first.bytes()).unwrap();
        assert_eq!(first_bytes, data);
        assert!(agrees_with_its_offset(&first_bytes, 0));
        assert_eq!(counting.take_asked(), [Asked::Head]);

        let second = block_on(async { store.get(&path).await?.bytes().await }).unwrap();
        assert_eq!(second, data);
        assert_eq!(counting.take_asked(), Vec::<Asked>::new());
    });
}

#[test]
fn rejected_conditional_put_does_not_overwrite_or_poison_cached_bytes() {
    TestSchedule::once(|| {
        let dir = CacheDirectory::new();
        let inner = Arc::new(CountingStore::default());
        let store = dir.builder(&inner).with_write_through().build().unwrap();
        let path = Path::from("conditional");

        let v1 = file_bytes(128 * 1024, 5);
        put(&store, &path, &v1);
        assert_eq!(get_range(&store, &path, 0..v1.len() as u64), v1);
        inner.take_asked();

        let v2 = file_bytes(128 * 1024, 6);
        let err = block_on(store.put_opts(
            &path,
            v2.into(),
            PutOptions {
                mode: PutMode::Create,
                ..Default::default()
            },
        ))
        .unwrap_err();
        assert!(
            matches!(err, object_store::Error::AlreadyExists { .. }),
            "expected AlreadyExists, got {err}"
        );
        assert_eq!(store.staged_bytes(), 0);
        assert_eq!(store.staged_pieces(), 0);

        // KnownFiles was conservatively invalidated, so the next read does 1 HEAD, finds v1 is
        // still current, and serves v1 from cache with 0 body GETs.
        let got = block_on(async { store.get(&path).await?.bytes().await }).unwrap();
        assert_eq!(got, v1);
        assert_eq!(inner.take_asked(), [Asked::Head]);

        // If an external writer replaces v1 with v2 and a `PutMode::Update(v1)` fails with
        // `Precondition`, the contradicted v1 ETag is retired from `PathTable` while any warm v2
        // blocks stay intact.
        let meta_v1 = block_on(inner.head(&path)).unwrap();
        put(inner.as_ref(), &path, &file_bytes(128 * 1024, 7));
        let err = block_on(store.put_opts(
            &path,
            file_bytes(128 * 1024, 8).into(),
            PutOptions {
                mode: PutMode::Update(object_store::UpdateVersion {
                    e_tag: meta_v1.e_tag.clone(),
                    version: None,
                }),
                ..Default::default()
            },
        ))
        .unwrap_err();
        assert!(matches!(err, object_store::Error::Precondition { .. }));
        let stale_handle = store.open_listed(meta_v1);
        assert_eq!(stale_handle.try_read_memory(0..64), None);
        assert!(matches!(
            block_on(stale_handle.read(0..64, None)),
            Err(object_store::Error::Precondition { .. })
        ));
    });
}

#[test]
fn failed_dropped_and_aborted_multipart_uploads_release_staging_budget() {
    TestSchedule::once(|| {
        let dir = CacheDirectory::new();
        let counting = Arc::new(CountingStore::default());
        let scripted = ScriptedMultipartStore::new(Arc::clone(&counting));
        let store = dir
            .holding(T4Caching::builder(
                Arc::clone(&scripted) as Arc<dyn ObjectStore>
            ))
            .with_memory_capacity(4 * MIB)
            .with_disk_file(dir.path().join("cache"), 8 * MIB)
            .with_log_file(dir.path().join("cache.log"))
            .with_write_through_limit(MIB)
            .build()
            .unwrap();

        let half = MIB / 2;
        let part_a = file_bytes(half, 7);
        let part_b = file_bytes(half, 8);
        let full = file_bytes(MIB, 9);

        // 1. Failed UploadPart immediately releases all staged bytes for the upload.
        scripted.fail_part(1);
        block_on(async {
            let mut upload = store
                .put_multipart(&Path::from("failed-part"))
                .await
                .unwrap();
            upload.put_part(part_a.clone().into()).await.unwrap();
            assert_eq!(store.staged_bytes(), half);
            assert!(upload.put_part(part_b.clone().into()).await.is_err());
            assert_eq!(store.staged_bytes(), 0);
            assert_eq!(store.staged_pieces(), 0);
        });
        scripted.clear_fail_part();

        let full_path = Path::from("full-after-fail");
        put(&store, &full_path, &full);
        counting.take_asked();
        assert_eq!(get_range(&store, &full_path, 0..MIB), full);
        assert_eq!(counting.take_asked(), [Asked::Head]);

        // 2. Dropped-unpolled UploadPart immediately poisons and releases staging budget.
        block_on(async {
            let mut upload = store
                .put_multipart(&Path::from("dropped-part"))
                .await
                .unwrap();
            let p1 = upload.put_part(part_a.clone().into());
            let p2 = upload.put_part(part_b.clone().into());
            assert_eq!(store.staged_bytes(), MIB);
            p1.await.unwrap();
            drop(p2);
            assert_eq!(store.staged_bytes(), 0);
            assert_eq!(store.staged_pieces(), 0);
            upload.complete().await.unwrap();
        });
        // Unpolled p2 poisoned staging, so complete() skipped write-through admission and
        // read-through fetched the committed object cleanly from the inner store.
        counting.take_asked();
        let expected_dropped = [part_a.as_ref(), part_b.as_ref()].concat();
        assert_eq!(
            block_on(async { store.get(&Path::from("dropped-part")).await?.bytes().await })
                .unwrap()
                .as_ref(),
            expected_dropped.as_slice()
        );
        assert_eq!(counting.take_asked(), [Asked::Head, bounded(0..MIB)]);

        let full_path_2 = Path::from("full-after-drop");
        put(&store, &full_path_2, &full);
        counting.take_asked();
        assert_eq!(get_range(&store, &full_path_2, 0..MIB), full);
        assert_eq!(counting.take_asked(), [Asked::Head]);

        // 3. Calling complete() while an UploadPart is still held unpolled refuses admission and
        //    releases staging budget immediately.
        block_on(async {
            let mut upload = store
                .put_multipart(&Path::from("unawaited-on-complete"))
                .await
                .unwrap();
            let held = upload.put_part(part_a.clone().into());
            assert_eq!(store.staged_bytes(), half);
            upload.complete().await.unwrap();
            assert_eq!(store.staged_bytes(), 0);
            assert_eq!(store.staged_pieces(), 0);
            drop(held);
            assert_eq!(store.staged_bytes(), 0);
            assert_eq!(store.staged_pieces(), 0);
        });

        // 4. abort() immediately releases staging budget before awaiting inner abort.
        block_on(async {
            let mut upload = store.put_multipart(&Path::from("aborted")).await.unwrap();
            upload.put_part(full.clone().into()).await.unwrap();
            assert_eq!(store.staged_bytes(), MIB);
            upload.abort().await.unwrap();
            assert_eq!(store.staged_bytes(), 0);
            assert_eq!(store.staged_pieces(), 0);
        });

        let full_path_3 = Path::from("full-after-abort");
        put(&store, &full_path_3, &full);
        counting.take_asked();
        assert_eq!(get_range(&store, &full_path_3, 0..MIB), full);
        assert_eq!(counting.take_asked(), [Asked::Head]);
    });
}

#[test]
fn aggregate_staging_limit_and_empty_part_flood() {
    TestSchedule::once(|| {
        let dir = CacheDirectory::new();
        let inner = Arc::new(CountingStore::default());
        let store = dir
            .builder(&inner)
            .with_write_through_limit(MIB)
            .build()
            .unwrap();
        let clone = store.clone();

        // 1. Exact limit single-buffer put fits cleanly inside `.with_write_through_limit(limit)`.
        let exact_path = Path::from("exact-limit");
        let exact_data = file_bytes(MIB, 10);
        put(&store, &exact_path, &exact_data);
        assert_eq!(store.staged_bytes(), 0);
        inner.take_asked();
        assert_eq!(get_range(&store, &exact_path, 0..MIB), exact_data);
        assert_eq!(inner.take_asked(), [Asked::Head]);

        // 2. Oversized put succeeds remotely and falls back cleanly to normal read-through.
        let over_path = Path::from("over-limit");
        let over_data = file_bytes(MIB + 1, 11);
        put(&store, &over_path, &over_data);
        assert_eq!(store.staged_bytes(), 0);
        inner.take_asked();
        assert_eq!(get_range(&store, &over_path, 0..MIB + 1), over_data);
        assert_eq!(inner.take_asked(), [Asked::Head, bounded(0..MIB + 1)]);

        // 3. Aggregate cap across concurrent multipart uploads on clones of T4Caching.
        let path_a = Path::from("concurrent-a");
        let path_b = Path::from("concurrent-b");
        let data_a = file_bytes(768 * 1024, 12);
        let data_b = file_bytes(512 * 1024, 13);
        block_on(async {
            let mut upload_a = store.put_multipart(&path_a).await.unwrap();
            let mut upload_b = clone.put_multipart(&path_b).await.unwrap();

            upload_a.put_part(data_a.clone().into()).await.unwrap();
            assert_eq!(store.staged_bytes(), 768 * 1024);

            // Upload B exceeds the shared 1 MiB aggregate cap: poisons B without disturbing A.
            upload_b.put_part(data_b.clone().into()).await.unwrap();
            assert_eq!(store.staged_bytes(), 768 * 1024);

            upload_b.complete().await.unwrap();
            assert_eq!(store.staged_bytes(), 768 * 1024);

            upload_a.complete().await.unwrap();
            assert_eq!(store.staged_bytes(), 0);
            assert_eq!(store.staged_pieces(), 0);
        });

        inner.take_asked();
        assert_eq!(get_range(&store, &path_a, 0..data_a.len() as u64), data_a);
        assert_eq!(inner.take_asked(), [Asked::Head]);

        assert_eq!(get_range(&store, &path_b, 0..data_b.len() as u64), data_b);
        assert_eq!(
            inner.take_asked(),
            [Asked::Head, bounded(0..data_b.len() as u64)]
        );

        // 4. 0-byte part flood (> MAX_STAGED_PIECES empty parts) hits piece cap cleanly without
        //    unbounded growth, releases staged bytes/pieces immediately, and completes remotely.
        let flood_path = Path::from("empty-part-flood");
        let prefix = file_bytes(64, 14);
        block_on(async {
            let mut upload = store.put_multipart(&flood_path).await.unwrap();
            upload.put_part(prefix.clone().into()).await.unwrap();
            assert_eq!(store.staged_bytes(), 64);
            assert_eq!(store.staged_pieces(), 1);

            for i in 1..WriteStagingBudget::MAX_STAGED_PIECES {
                upload.put_part(PutPayload::new()).await.unwrap();
                assert_eq!(store.staged_pieces(), i + 1);
            }
            // The next empty part crosses MAX_STAGED_PIECES, poisoning and releasing immediately.
            upload.put_part(PutPayload::new()).await.unwrap();
            assert_eq!(store.staged_bytes(), 0);
            assert_eq!(store.staged_pieces(), 0);

            for _ in 0..64 {
                upload
                    .put_part(PutPayload::from(Bytes::new()))
                    .await
                    .unwrap();
            }
            assert_eq!(store.staged_bytes(), 0);
            assert_eq!(store.staged_pieces(), 0);

            upload.complete().await.unwrap();
        });
        assert_eq!(store.staged_bytes(), 0);
        assert_eq!(store.staged_pieces(), 0);
        assert_eq!(get_range(&store, &flood_path, 0..64), prefix);
    });
}

#[test]
fn cancelling_put_opts_and_complete_mid_admit_written_invalidates_known_files() {
    TestSchedule::once(|| {
        let dir = CacheDirectory::new();
        let inner = Arc::new(CountingStore::default());
        let base = dir.builder(&inner).with_write_through().build().unwrap();
        let suspending = SuspendingAdmitStore::new(base.cache_store());
        let store = base.with_cache_store(Arc::clone(&suspending) as Arc<dyn CacheStore>);

        let path = Path::from("cancel-mid-admit");
        let v1 = file_bytes(64 * 1024, 15);
        let v2 = file_bytes(64 * 1024, 16);
        let v3 = file_bytes(64 * 1024, 17);

        // Warm KnownFiles and cache with v1.
        put(&store, &path, &v1);
        assert_eq!(get_range(&store, &path, 0..v1.len() as u64), v1);

        // 1. Cancel `put_opts` while `admit_written` is suspended.
        suspending.arm_suspend();
        {
            let mut fut = pin!(store.put_opts(&path, v2.clone().into(), PutOptions::default()));
            let mut cx = Context::from_waker(Waker::noop());
            assert!(fut.as_mut().poll(&mut cx).is_pending());
            assert!(suspending.entered());
            assert_eq!(store.staged_bytes(), v2.len() as u64);
            // KnownFiles was ALREADY invalidated before `admit_written.await` even while pending.
            assert_eq!(get_range(&store, &path, 0..v2.len() as u64), v2);
        }
        assert_eq!(store.staged_bytes(), 0);
        assert_eq!(store.staged_pieces(), 0);
        assert_eq!(get_range(&store, &path, 0..v2.len() as u64), v2);

        // 2. Cancel multipart `complete` while `admit_written` is suspended.
        let mut upload = block_on(store.put_multipart(&path)).unwrap();
        block_on(upload.put_part(v3.clone().into())).unwrap();
        suspending.arm_suspend();
        {
            let mut fut = pin!(upload.complete());
            let mut cx = Context::from_waker(Waker::noop());
            assert!(fut.as_mut().poll(&mut cx).is_pending());
            assert!(suspending.entered());
            assert_eq!(store.staged_bytes(), v3.len() as u64);
            assert_eq!(get_range(&store, &path, 0..v3.len() as u64), v3);
        }
        assert_eq!(store.staged_bytes(), 0);
        assert_eq!(store.staged_pieces(), 0);
        assert_eq!(get_range(&store, &path, 0..v3.len() as u64), v3);
    });
}

#[test]
fn out_of_order_admit_written_never_serves_stale_bytes_for_winning_etag() {
    TestSchedule::once(|| {
        let dir = CacheDirectory::new();
        let inner = Arc::new(CountingStore::default());
        let store = dir.builder(&inner).with_write_through().build().unwrap();
        let path = Path::from("out-of-order-admit");
        let data_a = file_bytes(128 * 1024, 18);
        let data_b = file_bytes(128 * 1024, 19);

        // Simulate PUT A committing first remotely, PUT B committing second (winning remotely),
        // then PUT B admitting before PUT A admits out of order.
        let res_a = block_on(inner.put(&path, data_a.clone().into())).unwrap();
        let res_b = block_on(inner.put(&path, data_b.clone().into())).unwrap();
        let etag_a = res_a.e_tag.as_deref().unwrap();
        let etag_b = res_b.e_tag.as_deref().unwrap();
        assert_ne!(etag_a, etag_b);

        block_on(store.cache_store().local_cache().unwrap().admit_written(
            path.as_ref().as_bytes(),
            etag_b,
            data_b.len() as u64,
            std::slice::from_ref(&data_b),
        ));
        block_on(store.cache_store().local_cache().unwrap().admit_written(
            path.as_ref().as_bytes(),
            etag_a,
            data_a.len() as u64,
            std::slice::from_ref(&data_a),
        ));

        // Reader fetches winning HEAD (etag_b) and must observe data_b, never data_a.
        let got = block_on(store.get(&path)).unwrap();
        assert_eq!(got.meta.e_tag.as_deref(), Some(etag_b));
        assert_eq!(block_on(got.bytes()).unwrap(), data_b);
    });
}

#[cfg(feature = "shuttle")]
#[test]
fn concurrent_puts_to_same_path_under_shuttle_never_serve_wrong_bytes() {
    TestSchedule::iterations(64, || {
        let dir = CacheDirectory::new();
        let inner = Arc::new(CountingStore::default());
        let store = dir.builder(&inner).with_write_through().build().unwrap();
        let path = Path::from("raced-put");
        let data_a = file_bytes(96 * 1024, 20);
        let data_b = file_bytes(144 * 1024, 21);

        let writer_a = {
            let store = store.clone();
            let path = path.clone();
            let data = data_a.clone();
            thread::spawn(move || {
                block_on(store.put(&path, data.into())).unwrap();
            })
        };
        let writer_b = {
            let store = store.clone();
            let path = path.clone();
            let data = data_b.clone();
            thread::spawn(move || {
                block_on(store.put(&path, data.into())).unwrap();
            })
        };
        let reader = {
            let store = store.clone();
            let path = path.clone();
            let expected_a = data_a.clone();
            let expected_b = data_b.clone();
            thread::spawn(move || {
                for _ in 0..3 {
                    if let Ok(got) = block_on(store.get(&path)) {
                        let bytes = block_on(got.bytes()).unwrap();
                        assert!(
                            bytes == expected_a || bytes == expected_b,
                            "concurrent reader observed corrupted bytes of length {}",
                            bytes.len()
                        );
                    }
                }
            })
        };

        writer_a.join().unwrap();
        writer_b.join().unwrap();
        reader.join().unwrap();

        assert_eq!(store.staged_bytes(), 0);
        assert_eq!(store.staged_pieces(), 0);

        let winning_meta = block_on(inner.head(&path)).unwrap();
        let winning_bytes = block_on(async { inner.get(&path).await?.bytes().await }).unwrap();
        let got = block_on(store.get(&path)).unwrap();
        assert_eq!(got.meta.e_tag, winning_meta.e_tag);
        assert_eq!(block_on(got.bytes()).unwrap(), winning_bytes);
    });
}

#[cfg(feature = "shuttle")]
#[test]
fn shared_cache_owner_admits_write_through_and_client_falls_back() {
    TestSchedule::check(|| {
        let dir = CacheDirectory::new();
        let inner = Arc::new(CountingStore::default());
        let transport = crate::cache::cache_stores::TestTransport::default();
        let owner = dir
            .builder(&inner)
            .with_test_transport(transport.clone())
            .with_multiprocess_sharing()
            .with_write_through()
            .build()
            .unwrap();
        let client = dir
            .builder(&inner)
            .with_test_transport(transport)
            .with_multiprocess_sharing()
            .with_write_through()
            .build()
            .unwrap();

        let owner_path = Path::from("shared-owner-wt");
        let owner_data = file_bytes(64 * 1024, 22);
        put(&owner, &owner_path, &owner_data);
        assert_eq!(owner.staged_bytes(), 0);
        inner.take_asked();
        assert_eq!(get_range(&owner, &owner_path, 0..64 * 1024), owner_data);
        assert_eq!(inner.take_asked(), [Asked::Head]);

        let client_path = Path::from("shared-client-wt");
        let client_data = file_bytes(64 * 1024, 23);
        put(&client, &client_path, &client_data);
        assert_eq!(client.staged_bytes(), 0);
        inner.take_asked();
        assert_eq!(get_range(&client, &client_path, 0..64 * 1024), client_data);
        assert_eq!(inner.take_asked(), [Asked::Head, bounded(0..64 * 1024)]);

        // Shared client skips multipart write-through staging completely while uploading parts.
        let client_mp_path = Path::from("shared-client-mp");
        block_on(async {
            let mut upload = client.put_multipart(&client_mp_path).await.unwrap();
            upload.put_part(client_data.clone().into()).await.unwrap();
            assert_eq!(client.staged_bytes(), 0);
            assert_eq!(client.staged_pieces(), 0);
            upload.complete().await.unwrap();
        });
        assert_eq!(client.staged_bytes(), 0);
    });
}

#[test]
fn retained_multipart_upload_does_not_hold_disk_cache_lock() {
    TestSchedule::once(|| {
        for enable_write_through in [false, true] {
            let dir = CacheDirectory::new();
            let inner = Arc::new(CountingStore::default());
            let build = || {
                let builder = dir.builder(&inner);
                if enable_write_through {
                    builder.with_write_through().build()
                } else {
                    builder.build()
                }
            };

            let store = build().unwrap();
            let mut completed_upload =
                block_on(store.put_multipart(&Path::from("retained-completed"))).unwrap();
            block_on(completed_upload.put_part(file_bytes(4096, 30).into())).unwrap();
            block_on(completed_upload.complete()).unwrap();

            let mut aborted_upload =
                block_on(store.put_multipart(&Path::from("retained-aborted"))).unwrap();
            block_on(aborted_upload.abort()).unwrap();

            let mut live_upload =
                block_on(store.put_multipart(&Path::from("retained-live"))).unwrap();
            block_on(live_upload.put_part(file_bytes(4096, 31).into())).unwrap();

            // Dropping the cache while retaining all three MultipartUpload boxes must release
            // the exclusive disk lock so a new cache instance can reopen immediately.
            drop(store);
            let reopened = build().expect("retained MultipartUpload must not hold disk lock");
            drop(reopened);
            drop((completed_upload, aborted_upload, live_upload));
        }
    });
}

#[test]
fn delayed_write_admission_fenced_by_not_found_failed_condition_and_newer_metadata() {
    use std::pin::pin;
    use std::task::{Context, Waker};

    TestSchedule::once(|| {
        let dir = CacheDirectory::new();
        let inner = Arc::new(CountingStore::default());
        let store = dir.builder(&inner).with_write_through().build().unwrap();

        // 1. External delete observed via 404 NotFound revokes the delayed PUT's admission ticket.
        {
            let path = Path::from("mc23-delete");
            let old = file_bytes(4096, 23);
            inner.ack_writes_late(true);
            let mut write = pin!(store.put(&path, old.into()));
            let mut cx = Context::from_waker(Waker::noop());
            assert!(write.as_mut().poll(&mut cx).is_pending());
            let old_meta = block_on(inner.head(&path)).unwrap();

            block_on(inner.delete(&path)).unwrap();
            assert!(matches!(
                block_on(store.head(&path)),
                Err(object_store::Error::NotFound { .. })
            ));

            inner.ack_writes_late(false);
            block_on(write).unwrap();

            let handle = store.open_listed(old_meta);
            assert_eq!(handle.try_read_memory(0..64), None);
            assert!(matches!(
                block_on(handle.read(0..64, None)),
                Err(object_store::Error::NotFound { .. })
            ));
        }

        // 2. External overwrite observed via 412 Precondition revokes the delayed PUT's ticket.
        {
            let path = Path::from("mc23-condition");
            let old = file_bytes(4096, 24);
            let new = file_bytes(4096, 25);
            inner.ack_writes_late(true);
            let mut write = pin!(store.put(&path, old.into()));
            let mut cx = Context::from_waker(Waker::noop());
            assert!(write.as_mut().poll(&mut cx).is_pending());
            let old_meta = block_on(inner.head(&path)).unwrap();

            put(inner.as_ref(), &path, &new);
            let rejected = block_on(store.get_opts(
                &path,
                GetOptions {
                    if_match: old_meta.e_tag.clone(),
                    range: Some(GetRange::Bounded(0..64)),
                    ..Default::default()
                },
            ));
            assert!(matches!(
                rejected,
                Err(object_store::Error::Precondition { .. })
            ));

            inner.ack_writes_late(false);
            block_on(write).unwrap();

            let handle = store.open_listed(old_meta);
            assert_eq!(handle.try_read_memory(0..64), None);
            assert!(matches!(
                block_on(handle.read(0..64, None)),
                Err(object_store::Error::Precondition { .. })
            ));
        }

        // 3. External overwrite observed via newer HEAD metadata revokes the delayed PUT's ticket
        //    so neither the new version is clobbered nor the old version resurrected in PathTable.
        {
            let path = Path::from("mc23-remember");
            let old = file_bytes(4096, 26);
            let new = file_bytes(4096, 27);
            inner.ack_writes_late(true);
            let mut write = pin!(store.put(&path, old.into()));
            let mut cx = Context::from_waker(Waker::noop());
            assert!(write.as_mut().poll(&mut cx).is_pending());
            let old_meta = block_on(inner.head(&path)).unwrap();

            put(inner.as_ref(), &path, &new);
            let new_meta = block_on(store.head(&path)).unwrap();
            assert_ne!(old_meta.e_tag, new_meta.e_tag);

            inner.ack_writes_late(false);
            block_on(write).unwrap();

            let stale_handle = store.open_listed(old_meta);
            assert_eq!(stale_handle.try_read_memory(0..64), None);
            assert!(matches!(
                block_on(stale_handle.read(0..64, None)),
                Err(object_store::Error::Precondition { .. })
            ));
            assert_eq!(
                block_on(store.open_listed(new_meta).read(0..64, None)).unwrap(),
                new.slice(0..64)
            );
        }
    });
}

#[test]
fn mc29_external_revert_to_matching_etag_during_write_admission_revokes_ticket() {
    let run = || {
        let dir = CacheDirectory::new();
        let inner = Arc::new(CountingStore::default());
        let store = Arc::new(
            dir.builder(&inner)
                .with_memory_capacity(16 * MIB)
                .with_direct_io(false)
                .with_write_through()
                .build()
                .unwrap(),
        );
        let path = Path::from("mc29");
        let v1 = file_bytes(8192, 0x11);
        let v2 = file_bytes(8192, 0x22);
        let first = block_on(inner.put(&path, v1.clone().into())).unwrap();
        let original = block_on(inner.head(&path)).unwrap();
        let reverted = Arc::new(AtomicBool::new(false));
        let reverted_hook = Arc::clone(&reverted);
        let first_tag = first.e_tag.unwrap();
        let original_time = original.last_modified;
        inner.on_get(move |mem, loc, opts| {
            let old_tag = first_tag.clone();
            let is_reverted = reverted_hook.load(Ordering::Acquire);
            Box::pin(async move {
                if !is_reverted {
                    return mem.get_opts(loc, opts).await;
                }
                let meta = ObjectMeta {
                    location: loc.clone(),
                    last_modified: original_time,
                    size: 8192,
                    e_tag: Some(old_tag.clone()),
                    version: None,
                };
                opts.check_preconditions(&meta)?;
                let stripped = GetOptions {
                    range: opts.range,
                    head: opts.head,
                    ..Default::default()
                };
                let mut answer = mem.get_opts(loc, stripped).await?;
                answer.meta.e_tag = Some(old_tag);
                answer.meta.last_modified = original_time;
                Ok(answer)
            })
        });

        // Warm `Verified(v1)` in `KnownFiles` and RAM.
        assert_eq!(get_range(&store, &path, 0..64), v1.slice(0..64));

        // Start write-through `put(v2)` paused right after remote commit (`ack_writes_late`).
        inner.ack_writes_late(true);
        let mut put_fut = pin!(store.put_opts(&path, v2.clone().into(), PutOptions::default()));
        let mut cx = Context::from_waker(Waker::noop());
        assert!(put_fut.as_mut().poll(&mut cx).is_pending());
        let v2_meta = block_on(inner.head(&path)).unwrap();
        assert_ne!(v2_meta.e_tag, original.e_tag);

        // External revert restores `v1` with its original content-based ETag and timestamp, and a
        // forwarded conditional GET observes `v1` while `put(v2)`'s admission is active
        // (`KnownFiles` already holds `Verified(v1)`, so `remember_answer` must NOT skip `writes`
        // and leave `put(v2)`'s ticket valid).
        block_on(inner.put(&path, v1.clone().into())).unwrap();
        reverted.store(true, Ordering::Release);
        let opts = GetOptions {
            if_none_match: Some("unrelated".to_owned()),
            ..Default::default()
        };
        let ans = block_on(store.get_opts(&path, opts)).unwrap();
        assert_eq!(block_on(ans.bytes()).unwrap(), v1);

        inner.ack_writes_late(false);
        let _ = block_on(put_fut).unwrap();

        let handle = store.open_listed(v2_meta);
        assert_eq!(
            handle.try_read_memory(0..64),
            None,
            "superseded v2 admission must never be published into PathTable"
        );
        assert!(matches!(
            block_on(handle.read(0..64, None)),
            Err(object_store::Error::Precondition { .. })
        ));
        assert_eq!(get_range(&store, &path, 0..64), v1.slice(0..64));
    };
    #[cfg(feature = "shuttle")]
    TestSchedule::iterations(64, run);
    #[cfg(not(feature = "shuttle"))]
    TestSchedule::once(run);
}

#[test]
fn reconnect_before_barrier_replays_forgets_to_the_new_owner() {
    use super::super::known_files::KnownFiles;
    TestSchedule::once(|| {
        let directory = Arc::new(CacheDirectory::new());
        let dir = Arc::clone(&directory);
        let inner = Arc::new(CountingStore::default());
        #[cfg(feature = "shuttle")]
        let transport = crate::cache::cache_stores::TestTransport::default();
        let build = move || {
            let builder = dir.builder(&inner).with_multiprocess_sharing();
            #[cfg(feature = "shuttle")]
            let builder = builder.with_test_transport(transport.clone());
            builder.build().unwrap()
        };
        let first = build();
        let client = build();
        let connection = client.cache_store().owner_connection().unwrap();
        let proxy = SuspendingAdmitStore::new(client.cache_store());
        let store: Arc<dyn CacheStore> = proxy.clone();
        let known = KnownFiles::new(std::num::NonZeroUsize::MIN, Arc::downgrade(&store));
        let (send, receive) = mpsc::channel();
        *proxy.before_sync.lock().unwrap() = Some(Box::new(move || {
            drop(first);
            wait_until(|| connection.owner_gone(), "old owner disconnects");
            let second = build();
            block_on(second.cache_store().local_cache().unwrap().admit_written(
                b"path",
                "v1",
                64,
                &[file_bytes(64, 101)],
            ));
            assert_eq!(block_on(second.known_size(&Path::from("path"))), Some(64));
            send.send(second).unwrap();
        }));
        known.forget_path(&Path::from("path"));
        block_on(known.sync_forgets());
        let second = receive.recv().unwrap();
        assert_eq!(block_on(second.known_size(&Path::from("path"))), None);
    });
}
