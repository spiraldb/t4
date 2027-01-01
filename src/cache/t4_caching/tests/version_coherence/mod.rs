use std::future::Future;
use std::future::ready;
use std::num::NonZeroU8;
use std::pin::pin;
use std::task::Context;
use std::task::Waker;

use object_store::Attribute;
use object_store::Attributes;
use object_store::CopyMode;
use object_store::CopyOptions;
use object_store::RenameOptions;
use object_store::RenameTargetMode;

use super::*;
#[cfg(feature = "shuttle")]
use crate::cache::cache_stores::TestTransport;
use crate::io::test_schedule::TestSchedule;

mod metadata;
mod ranges;
mod retirement;
mod sharing;

fn head(store: &dyn ObjectStore, path: &Path) -> ObjectMeta {
    block_on(store.head(path)).unwrap()
}

// These races need a second store answer before the test releases the first HEAD.
pub(super) async fn independent_head(store: &T4Caching, path: &Path) -> ObjectMeta {
    let mut options = GetOptions::new().with_head(true);
    options.extensions.insert(());
    store.get_opts(path, options).await.unwrap().meta
}

impl CountingStore {
    /// Pauses the next `get_opts` call that returns `NotFound` until the returned sender is sent
    /// to or dropped, signaling the receiver once the `NotFound` response is intercepted.
    fn pause_next_not_found(&self) -> (mpsc::Receiver<()>, mpsc::Sender<()>) {
        let ((entered_tx, entered_rx), (release_tx, release_rx)) =
            (mpsc::channel(), mpsc::channel::<()>());
        let entered = Arc::new(Mutex::new(Some(entered_tx)));
        let release = Arc::new(Mutex::new(Some(release_rx)));
        self.on_get(move |mem, loc, opts| {
            let (entered, release) = (Arc::clone(&entered), Arc::clone(&release));
            Box::pin(async move {
                let res = mem.get_opts(loc, opts).await;
                if matches!(res, Err(object_store::Error::NotFound { .. }))
                    && let Some(tx) = entered.lock().unwrap().take()
                {
                    let _ = tx.send(());
                    if let Some(rx) = release.lock().unwrap().take() {
                        let _ = rx.recv();
                    }
                }
                res
            })
        });
        (entered_rx, release_tx)
    }
}

fn if_match_opts(tag: Option<String>, range: Range<u64>) -> GetOptions {
    GetOptions {
        if_match: tag,
        range: Some(GetRange::Bounded(range)),
        ..GetOptions::default()
    }
}

fn precondition(loc: &Path, msg: &'static str) -> object_store::Error {
    object_store::Error::Precondition {
        path: loc.to_string(),
        source: msg.into(),
    }
}

fn assert_precondition<T>(res: object_store::Result<T>) {
    assert!(matches!(res, Err(object_store::Error::Precondition { .. })));
}

fn assert_not_found<T>(res: object_store::Result<T>) {
    assert!(matches!(res, Err(object_store::Error::NotFound { .. })));
}

fn assert_generic_err<T>(res: object_store::Result<T>) {
    assert!(matches!(res, Err(object_store::Error::Generic { .. })));
}

fn shared_pair() -> (CacheDirectory, Arc<CountingStore>, T4Caching, T4Caching) {
    shared_pair_with_transport(
        #[cfg(feature = "shuttle")]
        TestTransport::default(),
    )
}

fn shared_pair_with_transport(
    #[cfg(feature = "shuttle")] transport: TestTransport,
) -> (CacheDirectory, Arc<CountingStore>, T4Caching, T4Caching) {
    let dir = CacheDirectory::new();
    let inner = Arc::new(CountingStore::default());
    let build = |cap| {
        let builder = dir
            .builder(&inner)
            .with_max_tracked_paths(cap)
            .with_multiprocess_sharing();
        #[cfg(feature = "shuttle")]
        let builder = builder.with_test_transport(transport.clone());
        builder.build().unwrap()
    };
    let owner = build(4);
    let client = build(1);
    assert!(client.cache_store().owner_connection().is_some());
    (dir, inner, owner, client)
}
