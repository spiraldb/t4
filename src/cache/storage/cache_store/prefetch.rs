use std::ops::Range;

use crate::cache::network::PrefetchGet;
use crate::cache::policy::{Admit, BlockRead, FetchRuns};
use crate::cache::storage::in_flight::FetchClaim;
use crate::cache::{BLOCK_SIZE_U64, BlockKey};
use crate::io::sync::Arc;

use super::{CacheableFile, FetchedBlocks, ObjectCache};

impl ObjectCache {
    /// The fetches that move `range` of `file` into the cache with no read asking for it
    /// (`doc/07-prefetch.md`, decision 1). Blocks a tier holds, a fetch is bringing, or the
    /// placement policy would not keep are left alone; the rest are claimed and fetched as a
    /// read's widened blocks are, a run of them in each GET, of [`FetchRuns::NORMAL_GET_MOST`]
    /// at most.
    pub(in crate::cache) fn prefetch(
        &self,
        file: &CacheableFile<'_>,
        range: Range<u64>,
    ) -> Vec<FetchedBlocks<'_>> {
        let size = file.version.size();
        let range = range.start.min(size)..range.end.min(size);
        let (Ok(first), Ok(end)) = (
            u32::try_from(range.start / BLOCK_SIZE_U64),
            u32::try_from(range.end.div_ceil(BLOCK_SIZE_U64)),
        ) else {
            return Vec::new();
        };
        let most = (FetchRuns::NORMAL_GET_MOST / BLOCK_SIZE_U64).max(1) as usize;
        let mut fetches = Vec::new();
        let mut run = PrefetchRun::default();
        for index in first..end {
            match self.claim_prefetched(file, &range, index, &run.get) {
                Some(claimed) => run.claims.push(claimed),
                None => fetches.extend(run.take(self, file)),
            }
            if run.claims.len() == most {
                fetches.extend(run.take(self, file));
            }
        }
        fetches.extend(run.take(self, file));
        fetches
    }

    fn claim_prefetched(
        &self,
        file: &CacheableFile<'_>,
        range: &Range<u64>,
        index: u32,
        get: &Arc<PrefetchGet>,
    ) -> Option<(u32, Admit, FetchClaim)> {
        let key = BlockKey::new(file.version.id(), index);
        if self.tiers.blocks.get(key).is_some() || self.in_flight.get(key).is_some() {
            return None;
        }
        let context = BlockRead::new(
            key,
            file.version.size(),
            range.clone(),
            file.path,
            None,
            false,
        );
        let admit = self.tiers.placement.on_remote_read(&context);
        if admit == Admit::Discard {
            return None;
        }
        let claim = self.in_flight.claim_for_prefetch(key, admit, get).ok()?;
        // A fetch may have cached the block since it was looked up.
        if let Some(cached) = self.tiers.blocks.get(key) {
            claim.ended(Some(cached));
            return None;
        }
        Some((index, admit, claim))
    }
}

/// Consecutive blocks claimed for one GET.
#[derive(Default)]
struct PrefetchRun {
    get: Arc<PrefetchGet>,
    claims: Vec<(u32, Admit, FetchClaim)>,
}

impl PrefetchRun {
    /// Its fetch, if it claimed a block; it starts again empty, with a GET of its own.
    fn take<'c>(
        &mut self,
        cache: &'c ObjectCache,
        file: &CacheableFile<'_>,
    ) -> Option<FetchedBlocks<'c>> {
        if self.claims.is_empty() {
            return None;
        }
        let PrefetchRun { get, claims } = std::mem::take(self);
        let first = claims[0].0;
        let claims = claims.into_iter().map(|(_, admit, claim)| (admit, claim));
        Some(cache.prefetched_blocks(file.version, first, get, claims.collect()))
    }
}
