use std::num::NonZeroU8;
use std::ops::Range;
use std::task::Context;
use std::task::Poll;
use std::time::Duration;

use bytes::Bytes;
use futures_util::future::BoxFuture;

use super::FileVersionId;
use super::policy::ReadIntent;
use super::policy::ReadPolicy;
use super::storage::FetchedBlocks;
use super::storage::ObjectCache;
use super::storage::PartialRead;
#[cfg(any(unix, feature = "object-store"))]
use crate::cache::storage::PathRetirement;
use crate::cache::storage::ReadSpans;
use crate::io::error::Result;
use crate::io::sync::Arc;

mod in_process;
#[cfg(unix)]
mod shared;

pub(super) use in_process::InProcessCacheStore;
use in_process::InProcessRound;
pub(super) use in_process::PlacementMaker;
pub(super) use in_process::TierSettings;
#[cfg(all(unix, feature = "__fuzz"))]
pub use shared::FuzzedFrame;
#[cfg(all(
    unix,
    any(test, all(feature = "__fuzz", feature = "shuttle", t4_simulated))
))]
use shared::OwnerConnection;
#[cfg(unix)]
pub(super) use shared::SharedCacheStore;
#[cfg(all(
    unix,
    feature = "shuttle",
    feature = "object-store",
    any(test, all(feature = "__fuzz", t4_simulated))
))]
pub(super) use shared::fuzzing;

/// An unavailable cache leaves the fallback to the adapter. A policy bypass
/// requires a direct GET with the same version pin and page offset.
#[derive(Debug)]
pub(super) enum ReadFallback<B = Range<u64>> {
    Uncacheable,
    Bypass(B),
}

pub(super) type ReadStart<R, B = Range<u64>> = std::result::Result<R, ReadFallback<B>>;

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
    pub(super) fn direct_local_cache(&self) -> Option<Arc<ObjectCache>> {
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

    #[cfg(all(test, unix, any(not(feature = "shuttle"), feature = "object-store")))]
    pub(super) async fn start_read<'s>(
        &'s self,
        path: &'s [u8],
        e_tag: &'s str,
        size: u64,
        range: Range<u64>,
        intent: Option<ReadIntent>,
        reads: &'s dyn ReadPolicy,
    ) -> Result<ReadStart<StoreRound<'s>>> {
        Ok(
            match self
                .start_read_ranges(
                    path,
                    e_tag,
                    size,
                    std::slice::from_ref(&range),
                    intent,
                    reads,
                )
                .await?
            {
                Ok(round) => Ok(round),
                Err(ReadFallback::Bypass(_)) => Err(ReadFallback::Bypass(range)),
                Err(ReadFallback::Uncacheable) => Err(ReadFallback::Uncacheable),
            },
        )
    }

    pub(super) async fn start_read_ranges<'s>(
        &'s self,
        path: &'s [u8],
        e_tag: &'s str,
        size: u64,
        ranges: &[Range<u64>],
        intent: Option<ReadIntent>,
        reads: &'s dyn ReadPolicy,
    ) -> Result<ReadStart<StoreRound<'s>, ReadSpans>> {
        match self {
            Self::InProcess(store) => Ok(store
                .start_read_ranges(path, e_tag, size, ranges, intent, reads)
                .map(StoreRound::InProcess)),
            #[cfg(unix)]
            Self::Shared(store) => {
                store
                    .start_read_ranges(path, e_tag, size, ranges, intent, reads)
                    .await
            }
        }
    }

    pub(super) async fn known_size(&self, path: &[u8], e_tag: Option<&str>) -> Option<u64> {
        if let Some(cache) = self.local_cache() {
            return cache.known_size(path, e_tag);
        }
        #[cfg(unix)]
        if let Self::Shared(store) = self {
            return store.known_size(path, e_tag).await;
        }
        None
    }

    #[cfg(any(unix, feature = "object-store"))]
    pub(super) fn forget_path(&self, path: &[u8], scope: PathRetirement<'_>) -> u64 {
        match self {
            Self::InProcess(store) => {
                store.local_cache().forget_path(path, scope);
                0
            }
            #[cfg(unix)]
            Self::Shared(store) => store.forget_path(path, scope),
        }
    }

    pub(super) fn forget_all_paths(&self) -> u64 {
        match self {
            Self::InProcess(store) => {
                store.local_cache().forget_all_paths();
                0
            }
            #[cfg(unix)]
            Self::Shared(store) => store.forget_all_paths(),
        }
    }

    /// Waits for the shared owner to apply queued client retirements.
    #[cfg(any(unix, feature = "object-store"))]
    pub(super) async fn sync_forgets(&self) {
        match self {
            Self::InProcess(_) => (),
            #[cfg(unix)]
            Self::Shared(store) => store.sync_forgets().await,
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
        any(test, all(feature = "__fuzz", feature = "shuttle", t4_simulated))
    ))]
    pub(super) fn shared_role(&self) -> Option<&shared::CacheRole> {
        match self {
            Self::InProcess(_) => None,
            Self::Shared(store) => Some(store.role()),
        }
    }

    #[cfg(feature = "object-store")]
    #[inline]
    pub(super) fn confirmed_generation(&self) -> u64 {
        match self {
            Self::InProcess(_) => 0,
            #[cfg(unix)]
            Self::Shared(store) => store.confirmed_generation(),
        }
    }

    #[cfg(all(unix, test, feature = "shuttle"))]
    pub(super) fn unconfirmed_retirements(&self) -> usize {
        self.shared_role()
            .map_or(0, shared::CacheRole::unconfirmed_retirements)
    }

    #[cfg(all(
        unix,
        feature = "shuttle",
        feature = "object-store",
        any(test, all(feature = "__fuzz", t4_simulated))
    ))]
    pub(super) fn live_sessions(&self) -> usize {
        self.shared_role()
            .map_or(0, shared::CacheRole::live_sessions)
    }

    #[cfg(all(
        unix,
        any(test, all(feature = "__fuzz", feature = "shuttle", t4_simulated))
    ))]
    pub(super) fn owner_connection(&self) -> Option<Arc<OwnerConnection>> {
        self.shared_role()?.owner_connection()
    }
}

/// A pass over the blocks a read still lacks: hits taken, the rest fetched.
#[cfg_attr(
    unix,
    expect(
        clippy::large_enum_variant,
        reason = "Each read owns one round. Inline storage avoids a heap allocation per pass."
    )
)]
pub(super) enum StoreRound<'s> {
    InProcess(InProcessRound<'s>),
    #[cfg(unix)]
    Client(shared::ClientRound<'s>),
}

impl<'s> StoreRound<'s> {
    /// Cache errors return `None` for fallback. Fetch errors reach the caller.
    #[expect(
        clippy::expect_used,
        reason = "The branch checks for exactly one fetch."
    )]
    pub(super) async fn drive<E, F>(
        mut self,
        fetch: impl Fn(StoreFetch<'s>) -> F,
    ) -> std::result::Result<Option<StoreOutput>, E>
    where
        F: Future<Output = std::result::Result<(), E>>,
    {
        loop {
            let Ok(RoundFetches { fetches, ended }) = self.plan_gets().await else {
                return Ok(None);
            };
            // Poll all active GETs before the tier work. Each sibling must run its
            // invalidations before the first error cancels stalled GETs.
            let ended = match fetches.len() {
                0 => ended.await,
                1 => {
                    let blocks = fetches.into_iter().next().expect("checked single fetch");
                    let mut get = std::pin::pin!(fetch(blocks));
                    let mut done = false;
                    Self::wait_for_fetches(ended, |cx| {
                        if !done && let Poll::Ready(res) = get.as_mut().poll(cx) {
                            res?;
                            done = true;
                        }
                        Ok(done)
                    })
                    .await?
                }
                _ => {
                    let mut fetches: Vec<_> = fetches
                        .into_iter()
                        .map(|blocks| Box::pin(fetch(blocks)))
                        .collect();
                    Self::wait_for_fetches(ended, |cx| {
                        let mut first_err = None;
                        fetches.retain_mut(|fetch| match fetch.as_mut().poll(cx) {
                            Poll::Ready(Ok(())) => false,
                            Poll::Ready(Err(err)) => {
                                first_err.get_or_insert(err);
                                false
                            }
                            Poll::Pending => true,
                        });
                        first_err.map_or(Ok(fetches.is_empty()), Err)
                    })
                    .await?
                }
            };
            match ended {
                Ok(RoundEnd::Retry(next)) => self = next,
                Ok(RoundEnd::Served(output)) => return Ok(Some(output)),
                Err(_) => return Ok(None),
            }
        }
    }

    async fn wait_for_fetches<End, E>(
        mut ended: BoxFuture<'_, Result<End>>,
        mut poll_fetches: impl FnMut(&mut Context<'_>) -> std::result::Result<bool, E>,
    ) -> std::result::Result<Result<End>, E> {
        let mut ended_ok = None;
        std::future::poll_fn(|cx| {
            let fetches_done = poll_fetches(cx)?;
            if ended_ok.is_none() {
                match ended.as_mut().poll(cx) {
                    Poll::Ready(Ok(end)) => ended_ok = Some(end),
                    // A cache error cancels outstanding GETs immediately.
                    Poll::Ready(Err(err)) => return Poll::Ready(Ok(Err(err))),
                    Poll::Pending => {}
                }
            }
            match ended_ok.take_if(|_| fetches_done) {
                Some(end) => Poll::Ready(Ok(Ok(end))),
                None => Poll::Pending,
            }
        })
        .await
    }

    pub(super) async fn plan_gets(self) -> Result<RoundFetches<'s>> {
        match self {
            Self::InProcess(round) => {
                let (fetches, fetching) = round.plan_gets_by_policy()?;
                Ok(RoundFetches {
                    fetches: fetches.into_iter().map(StoreFetch::InProcess).collect(),
                    ended: Box::pin(async move {
                        Ok(match fetching.ended().await? {
                            RoundEnd::Retry(round) => RoundEnd::Retry(Self::InProcess(round)),
                            RoundEnd::Served(output) => {
                                RoundEnd::Served(StoreOutput::InProcess(output))
                            }
                        })
                    }),
                })
            }
            #[cfg(unix)]
            Self::Client(round) => {
                let (fetches, ended) = round.plan_gets().await?;
                Ok(RoundFetches {
                    fetches: fetches.map(StoreFetch::Client).collect(),
                    ended: Box::pin(async move {
                        Ok(match ended.await? {
                            RoundEnd::Retry(round) => RoundEnd::Retry(Self::Client(round)),
                            RoundEnd::Served(output) => {
                                RoundEnd::Served(StoreOutput::Client(output))
                            }
                        })
                    }),
                })
            }
        }
    }
}

pub(super) enum StoreOutput {
    InProcess(PartialRead),
    #[cfg(unix)]
    Client(shared::ClientOutput),
}

impl StoreOutput {
    pub(super) fn into_ranges(self) -> Option<Vec<Bytes>> {
        match self {
            Self::InProcess(output) => output.into_ranges(),
            #[cfg(unix)]
            Self::Client(output) => output.into_ranges(),
        }
    }

    pub(super) fn into_bytes(self) -> Option<Bytes> {
        match self {
            Self::InProcess(output) => output.into_bytes(),
            #[cfg(unix)]
            Self::Client(output) => output.into_bytes(),
        }
    }
}

pub(super) enum StoreFetch<'s> {
    InProcess(FetchedBlocks<'s>),
    #[cfg(unix)]
    Client(shared::ClientFetch),
}

pub(super) struct RoundFetches<'s> {
    pub(super) fetches: Vec<StoreFetch<'s>>,
    /// Success waits for the fetches and tier reads. Any error immediately aborts this
    /// read's in-flight GETs for the round. A shared owner can disconnect, or an
    /// in-process disk page read can fail.
    pub(super) ended: BoxFuture<'s, Result<RoundEnd<StoreRound<'s>, StoreOutput>>>,
}

pub(super) enum RoundEnd<Round, Output> {
    /// Blocks it waited for ended uncached: the read fetches them itself.
    Retry(Round),
    Served(Output),
}

pub(super) trait CacheStoreFetch: Send {
    fn range(&self) -> Range<u64>;

    fn file(&self) -> FileVersionKey;

    fn race(&self) -> NonZeroU8;

    fn late_race(&self) -> Option<Duration>;

    fn land(&mut self, piece: Bytes) -> impl Future<Output = Result<()>> + Send;

    /// Invalidate the prefix if any part of this response could already be visible.
    fn abort_oversized(&mut self, _merged: bool) -> impl Future<Output = ()> + Send {
        std::future::ready(())
    }

    fn finish(self) -> impl Future<Output = Result<()>> + Send;
}

impl CacheStoreFetch for StoreFetch<'_> {
    fn range(&self) -> Range<u64> {
        match self {
            Self::InProcess(fetch) => fetch.range(),
            #[cfg(unix)]
            Self::Client(fetch) => fetch.range(),
        }
    }

    fn file(&self) -> FileVersionKey {
        match self {
            Self::InProcess(fetch) => FileVersionKey::new(VersionIdSource::OwnCache, fetch.file()),
            #[cfg(unix)]
            Self::Client(fetch) => fetch.file(),
        }
    }

    fn race(&self) -> NonZeroU8 {
        match self {
            Self::InProcess(fetch) => fetch.race(),
            #[cfg(unix)]
            Self::Client(fetch) => fetch.race(),
        }
    }

    fn late_race(&self) -> Option<Duration> {
        match self {
            Self::InProcess(fetch) => fetch.late_race(),
            #[cfg(unix)]
            Self::Client(fetch) => fetch.late_race(),
        }
    }

    async fn land(&mut self, piece: Bytes) -> Result<()> {
        match self {
            Self::InProcess(fetch) => fetch.land(piece).await,
            #[cfg(unix)]
            Self::Client(fetch) => fetch.land(piece).await,
        }
    }

    async fn abort_oversized(&mut self, merged: bool) {
        match self {
            Self::InProcess(fetch) => fetch.abort_oversized(merged),
            #[cfg(unix)]
            Self::Client(fetch) => fetch.abort_oversized(merged).await,
        }
    }

    async fn finish(self) -> Result<()> {
        match self {
            Self::InProcess(fetch) => fetch.finish().await,
            #[cfg(unix)]
            Self::Client(fetch) => fetch.finish().await,
        }
    }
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
