use std::num::NonZeroU8;
use std::ops::Range;
use std::time::Duration;

use bytes::Bytes;
use futures_util::future::BoxFuture;

use super::FileVersionId;
use super::policy::{ReadIntent, ReadPolicy};
use super::storage::ObjectCache;
use crate::io::error::Result;

mod in_process;
#[cfg(unix)]
mod shared;

#[cfg(all(unix, feature = "__fuzz"))]
pub use shared::FuzzedFrame;
#[cfg(all(
    unix,
    feature = "shuttle",
    feature = "object-store",
    any(test, all(feature = "__fuzz", t4_simulated))
))]
pub(super) use shared::fuzzing;

#[cfg(unix)]
use in_process::InProcessRound;
pub(super) use in_process::{InProcessCacheStore, PlacementMaker, TierSettings};
#[cfg(all(
    unix,
    any(
        all(test, not(feature = "shuttle")),
        all(
            feature = "object-store",
            any(test, all(feature = "shuttle", t4_simulated))
        )
    )
))]
use shared::OwnerConnection;
#[cfg(unix)]
pub(super) use shared::SharedCacheStore;

pub(super) enum CacheStore {
    InProcess(InProcessCacheStore),
    #[cfg(unix)]
    Shared(SharedCacheStore),
}

impl CacheStore {
    /// Clone of the local `Arc<ObjectCache>` when owned unconditionally from open (`Some`
    /// in-process; `None` in shared mode where ownership can hand off and listener drop order
    /// precedes the store).
    #[inline]
    pub(super) fn direct_local_cache(&self) -> Option<crate::io::sync::Arc<ObjectCache>> {
        match self {
            Self::InProcess(store) => Some(store.cache_arc()),
            #[cfg(unix)]
            Self::Shared(_) => None,
        }
    }

    /// A shared client has no local cache until it takes ownership.
    #[inline]
    pub(super) fn local_cache(&self) -> Option<&ObjectCache> {
        match self {
            Self::InProcess(store) => Some(store.local_cache()),
            #[cfg(unix)]
            Self::Shared(store) => store.local_cache(),
        }
    }

    pub(super) fn start_read<'s>(
        &'s self,
        path: &'s [u8],
        e_tag: &'s str,
        size: u64,
        range: Range<u64>,
        intent: Option<ReadIntent>,
        reads: &'s dyn ReadPolicy,
    ) -> BoxFuture<'s, Result<Option<Box<dyn ReadRound<'s> + 's>>>> {
        match self {
            Self::InProcess(store) => store.start_read(path, e_tag, size, range, intent, reads),
            #[cfg(unix)]
            Self::Shared(store) => store.start_read(path, e_tag, size, range, intent, reads),
        }
    }

    #[cfg(feature = "object-store")]
    pub(super) async fn known_size(&self, path: &[u8]) -> Option<u64> {
        if let Some(cache) = self.local_cache() {
            return cache.known_size(path);
        }
        #[cfg(unix)]
        if let Self::Shared(store) = self {
            return store.known_size(path).await;
        }
        None
    }

    #[cfg(feature = "object-store")]
    pub(super) fn forget_path(
        &self,
        path: &[u8],
        scope: crate::cache::storage::PathRetirement<'_>,
    ) {
        match self {
            Self::InProcess(store) => store.local_cache().forget_path(path, scope),
            #[cfg(unix)]
            Self::Shared(store) => store.forget_path(path, scope),
        }
    }

    #[cfg(feature = "object-store")]
    pub(super) fn forget_all_paths(&self) {
        match self {
            Self::InProcess(store) => store.local_cache().forget_all_paths(),
            #[cfg(unix)]
            Self::Shared(store) => store.forget_all_paths(),
        }
    }

    /// Waits for the shared owner to apply queued client retirements.
    #[cfg(feature = "object-store")]
    pub(super) fn sync_forgets(&self) -> BoxFuture<'_, ()> {
        match self {
            Self::InProcess(_) => Box::pin(std::future::ready(())),
            #[cfg(unix)]
            Self::Shared(store) => Box::pin(store.sync_forgets()),
        }
    }

    pub(super) async fn shutdown(&self) -> Result<()> {
        match self {
            Self::InProcess(store) => store.local_cache().shutdown().await,
            #[cfg(unix)]
            Self::Shared(store) => store.shutdown().await,
        }
    }

    #[cfg(all(
        unix,
        any(test, all(feature = "shuttle", t4_simulated)),
        any(feature = "object-store", not(feature = "shuttle"))
    ))]
    pub(super) fn shared_role(&self) -> Option<&shared::CacheRole> {
        match self {
            Self::InProcess(_) => None,
            Self::Shared(store) => Some(store.role()),
        }
    }

    #[cfg(any(
        all(test, not(feature = "shuttle")),
        all(unix, test, feature = "object-store")
    ))]
    pub(super) fn owned(&self) -> Option<&ObjectCache> {
        self.local_cache()
    }

    #[cfg(feature = "object-store")]
    pub(super) fn has_unconfirmed_retirements(&self) -> bool {
        match self {
            Self::InProcess(_) => false,
            #[cfg(unix)]
            Self::Shared(store) => store.has_unconfirmed_retirements(),
        }
    }

    #[cfg(all(unix, test, feature = "shuttle", feature = "object-store"))]
    pub(super) fn unconfirmed_retirements(&self) -> usize {
        self.shared_role()
            .map_or(0, shared::CacheRole::unconfirmed_retirements)
    }

    #[cfg(all(
        unix,
        feature = "shuttle",
        feature = "object-store",
        any(test, t4_simulated)
    ))]
    pub(super) fn live_sessions(&self) -> usize {
        self.shared_role()
            .map_or(0, shared::CacheRole::live_sessions)
    }

    #[cfg(all(
        unix,
        any(test, all(feature = "shuttle", t4_simulated)),
        any(feature = "object-store", not(feature = "shuttle"))
    ))]
    pub(super) fn owner_connection(&self) -> Option<std::sync::Arc<OwnerConnection>> {
        self.shared_role()?.owner_connection()
    }
}

/// A pass over the blocks a read still lacks: hits taken, the rest fetched.
pub(super) trait ReadRound<'s>: Send {
    /// Plans the round's GETs with the read's policy and claims the blocks they fetch.
    fn plan_gets(self: Box<Self>) -> BoxFuture<'s, Result<RoundFetches<'s>>>;
}

impl<'s> dyn ReadRound<'s> + 's {
    fn boxed(round: impl ReadRound<'s> + 's) -> Box<Self> {
        Box::new(round)
    }
}

pub(super) struct RoundFetches<'s> {
    pub(super) fetches: Vec<Box<dyn CacheStoreFetch<'s> + 's>>,
    /// Success waits for the fetches and tier reads. Any error immediately aborts this
    /// read's in-flight GETs for the round. A shared owner can disconnect, or an
    /// in-process disk page read can fail.
    pub(super) ended: BoxFuture<'s, Result<BoxedRoundEnd<'s>>>,
}

impl<'s> RoundFetches<'s> {
    // Erase the concrete round and fetch types only at the network boundary.
    fn new<F, R, O>(
        fetches: impl IntoIterator<Item = F>,
        ended: impl Future<Output = Result<RoundEnd<R, O>>> + Send + 's,
    ) -> Self
    where
        F: CacheStoreFetch<'s> + 's,
        R: ReadRound<'s> + 's,
        O: ServedOutput + 's,
    {
        Self {
            fetches: fetches
                .into_iter()
                .map(|fetch| Box::new(fetch) as Box<dyn CacheStoreFetch<'s> + 's>)
                .collect(),
            ended: Box::pin(async move { Ok(ended.await?.boxed()) }),
        }
    }
}

pub(super) enum RoundEnd<Round, Output> {
    /// Blocks it waited for ended uncached: the read fetches them itself.
    Retry(Round),
    Served(Output),
}

impl<R, O> RoundEnd<R, O> {
    fn boxed<'s>(self) -> BoxedRoundEnd<'s>
    where
        R: ReadRound<'s> + 's,
        O: ServedOutput + 's,
    {
        match self {
            Self::Retry(round) => RoundEnd::Retry(<dyn ReadRound>::boxed(round)),
            Self::Served(output) => RoundEnd::Served(Box::new(output)),
        }
    }
}

type BoxedRoundEnd<'s> = RoundEnd<Box<dyn ReadRound<'s> + 's>, Box<dyn ServedOutput + 's>>;

/// Taken once the round's fetches are done: till then they may be landing in it.
pub(super) trait ServedOutput: Send {
    /// `None` if a read from disk is still writing the bytes, as after one failed.
    fn into_bytes(self: Box<Self>) -> Option<Bytes>;
}

pub(super) trait CacheStoreFetch<'s>: Send {
    fn range(&self) -> Range<u64>;

    fn file(&self) -> FileVersionKey;

    fn race(&self) -> NonZeroU8;

    fn late_race(&self) -> Option<Duration>;

    fn land(&mut self, piece: Bytes) -> BoxFuture<'_, Result<()>>;

    fn finish(self: Box<Self>) -> BoxFuture<'s, Result<()>>;
}

/// An id names a version only in the cache that gave it, and GETs under a gone owner may
/// still wait to go beside the next cache's (`doc/11-shared-mode.md`, decision 7).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub(super) struct FileVersionKey {
    source: VersionIdSource,
    id: FileVersionId,
}

impl FileVersionKey {
    pub(super) fn new(source: VersionIdSource, id: FileVersionId) -> Self {
        Self { source, id }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub(super) enum VersionIdSource {
    /// A process owns a cache once at most, and for good.
    OwnCache,
    #[cfg(unix)]
    Owner { connection: u64 },
}

#[cfg(all(unix, feature = "shuttle", any(test, t4_simulated)))]
pub(in crate::cache) use shared::TestTransport;
