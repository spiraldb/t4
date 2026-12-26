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

pub(super) trait CacheStore: Send + Sync {
    /// Clone of the local `Arc<ObjectCache>` when owned unconditionally from open (`Some`
    /// in-process; `None` in shared mode where ownership can hand off and listener drop order
    /// precedes the store).
    fn direct_local_cache(&self) -> Option<crate::io::sync::Arc<ObjectCache>> {
        None
    }

    /// The local `ObjectCache` when this process owns it directly (`Some` in-process and on the
    /// shared-mode owner; `None` on shared-mode clients).
    fn local_cache(&self) -> Option<&ObjectCache>;

    fn start_read<'s>(
        &'s self,
        path: &'s [u8],
        e_tag: &'s str,
        size: u64,
        range: Range<u64>,
        intent: Option<ReadIntent>,
        reads: &'s dyn ReadPolicy,
    ) -> BoxFuture<'s, Result<Option<Box<dyn ReadRound<'s> + 's>>>>;

    #[cfg(feature = "object-store")]
    fn known_size<'s>(&'s self, path: &'s [u8]) -> BoxFuture<'s, Option<u64>>;

    /// Retires matching entries for `path` from `PathTable` (locally or on the shared-mode owner).
    #[cfg(feature = "object-store")]
    fn forget_path(&self, path: &[u8], scope: crate::cache::storage::PathRetirement<'_>) {
        if let Some(cache) = self.local_cache() {
            cache.forget_path(path, scope);
        }
    }

    /// Retires every entry in `PathTable` (locally or on the shared-mode owner).
    #[cfg(feature = "object-store")]
    fn forget_all_paths(&self) {
        if let Some(cache) = self.local_cache() {
            cache.forget_all_paths();
        }
    }

    /// Waits for any queued one-way client path retirements to be applied by the live shared-mode
    /// owner (reconnecting and replaying first if the prior owner connection dropped).
    #[cfg(feature = "object-store")]
    fn sync_forgets(&self) -> BoxFuture<'_, ()> {
        Box::pin(std::future::ready(()))
    }

    fn shutdown(&self) -> BoxFuture<'_, Result<()>>;

    #[cfg(all(
        unix,
        any(test, all(feature = "shuttle", t4_simulated)),
        any(feature = "object-store", not(feature = "shuttle"))
    ))]
    fn shared_role(&self) -> Option<&shared::CacheRole> {
        None
    }
}

impl dyn CacheStore {
    #[cfg(any(
        all(test, not(feature = "shuttle")),
        all(unix, test, feature = "object-store")
    ))]
    pub(super) fn owned(&self) -> Option<&ObjectCache> {
        self.local_cache()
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

pub(super) type BoxedRoundEnd<'s> =
    RoundEnd<Box<dyn ReadRound<'s> + 's>, Box<dyn ServedOutput + 's>>;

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
