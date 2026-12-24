use std::num::NonZeroU8;
use std::ops::Range;
use std::time::Duration;

use bytes::Bytes;
use futures_util::future::BoxFuture;

use super::FileVersionId;
use super::policy::{ReadIntent, ReadPolicy};
#[cfg(feature = "object-store")]
use super::storage::FileVersion;
use super::storage::ObjectCache;
use crate::io::error::Result;

mod in_process;
#[cfg(unix)]
mod shared;

#[cfg(all(unix, feature = "__fuzz"))]
pub use shared::FuzzedFrame;
#[cfg(all(
    unix,
    feature = "__fuzz",
    feature = "shuttle",
    feature = "object-store",
    t4_simulated
))]
pub use shared::{FuzzedHello, FuzzedPath, FuzzedRead, FuzzedSession, FuzzedSpan, FuzzedStep};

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
    /// The local `ObjectCache` when this process owns it directly (`Some` in-process and on the
    /// shared-mode owner; `None` on shared-mode clients).
    fn local_cache(&self) -> Option<&ObjectCache> {
        None
    }

    /// Fast path for a read already resident in a single local memory chunk: no round, no futures, no copy.
    fn try_read_resident_block(
        &self,
        path: &[u8],
        e_tag: &str,
        size: u64,
        range: Range<u64>,
        intent: Option<ReadIntent>,
    ) -> Option<Bytes> {
        self.local_cache()?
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
    ) -> BoxFuture<'s, Result<Option<Box<dyn ReadRound<'s> + 's>>>>;

    fn try_read_memory(
        &self,
        path: &[u8],
        e_tag: &str,
        size: u64,
        range: Range<u64>,
    ) -> Option<Bytes> {
        self.local_cache()?
            .try_read_memory(path, e_tag, size, range)
    }

    /// Best-effort write-through admission for an object whose bytes are already committed
    /// remotely. Multiprocess shared-mode clients treat this as a best-effort no-op in v1.
    #[cfg(all(unix, test, feature = "object-store"))]
    fn admit_written<'s>(
        &'s self,
        path: &'s [u8],
        e_tag: &'s str,
        size: u64,
        pieces: &'s [Bytes],
    ) -> BoxFuture<'s, ()> {
        match self.local_cache() {
            Some(cache) => Box::pin(cache.admit_written(path, e_tag, size, pieces)),
            None => Box::pin(std::future::ready(())),
        }
    }

    #[cfg(feature = "object-store")]
    fn begin_write_admission(&self, path: &[u8]) -> Option<u64> {
        Some(self.local_cache()?.begin_write_admission(path))
    }

    #[cfg(feature = "object-store")]
    fn cancel_write_admission(&self, path: &[u8]) {
        if let Some(cache) = self.local_cache() {
            cache.cancel_write_admission(path);
        }
    }

    /// Resolves and publishes `path` in the local `PathTable` when `ticket` remains unrevoked
    /// before block admission begins. Returns `None` if revoked, uncacheable, or not a local owner.
    #[cfg(feature = "object-store")]
    fn begin_admit_written(
        &self,
        path: &[u8],
        e_tag: &str,
        size: u64,
        ticket: Option<u64>,
    ) -> Option<FileVersion> {
        self.local_cache()?
            .begin_admit_written(path, e_tag, size, ticket)
    }

    /// Admits committed bytes directly under a pre-resolved `version` without touching
    /// `PathTable` again.
    #[cfg(feature = "object-store")]
    fn admit_written_version<'s>(
        &'s self,
        path: &'s [u8],
        version: FileVersion,
        pieces: &'s [Bytes],
    ) -> BoxFuture<'s, ()> {
        match self.local_cache() {
            Some(cache) => Box::pin(cache.admit_written_version(path, version, pieces)),
            None => Box::pin(std::future::ready(())),
        }
    }

    #[cfg(feature = "object-store")]
    fn known_size<'s>(&'s self, path: &'s [u8]) -> BoxFuture<'s, Option<u64>>;

    /// Whether this store owns the local `PathTable` and accepts write-through admissions and
    /// local path retirement (true in-process and on the shared-mode owner; false on shared-mode
    /// clients).
    #[cfg(feature = "object-store")]
    fn is_local_owner(&self) -> bool {
        self.local_cache().is_some()
    }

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

    #[cfg(any(
        all(test, not(feature = "shuttle")),
        all(unix, test, feature = "object-store"),
        all(feature = "__fuzz", feature = "object-store")
    ))]
    fn owned(&self) -> Option<&ObjectCache> {
        self.local_cache()
    }

    #[cfg(all(unix, test, feature = "shuttle", feature = "object-store"))]
    fn unconfirmed_retirements(&self) -> usize {
        0
    }

    #[cfg(all(
        unix,
        feature = "shuttle",
        feature = "object-store",
        any(test, t4_simulated)
    ))]
    fn live_sessions(&self) -> usize {
        0
    }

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
    fn owner_connection(&self) -> Option<std::sync::Arc<OwnerConnection>> {
        None
    }
}

/// A pass over the blocks a read still lacks: hits taken, the rest fetched.
pub(super) trait ReadRound<'s>: Send {
    /// Plans the round's GETs with the read's policy and claims the blocks they fetch.
    fn plan_gets(self: Box<Self>) -> BoxFuture<'s, Result<RoundFetches<'s>>>;
}

pub(super) struct RoundFetches<'s> {
    pub(super) fetches: Vec<Box<dyn CacheStoreFetch<'s> + 's>>,
    /// Done once the fetches and the round's reads from the tiers are.
    pub(super) ended: BoxFuture<'s, Result<BoxedRoundEnd<'s>>>,
}

pub(super) enum RoundEnd<Round, Output> {
    /// Blocks it waited for ended uncached: the read fetches them itself.
    Retry(Round),
    Served(Output),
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
