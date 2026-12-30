use std::ops::Range;

use super::CacheableFile;
use crate::cache::policy::BlockSource;
use crate::cache::policy::LocatedRead;
use crate::cache::policy::ReadIntent;
use crate::cache::policy::ReadPlan;
use crate::cache::policy::ReadPolicy;

/// Data alone, so that a client's crosses the socket (`doc/11-shared-mode.md`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub(in crate::cache) struct LocatedRun {
    pub(super) first: u32,
    pub(super) asked: Range<u64>,
    pub(super) sources: Vec<BlockSource>,
}

#[cfg(unix)]
impl LocatedRun {
    pub(in crate::cache) fn new(first: u32, asked: Range<u64>, sources: Vec<BlockSource>) -> Self {
        Self {
            first,
            asked,
            sources,
        }
    }

    pub(in crate::cache) fn first(&self) -> u32 {
        self.first
    }

    pub(in crate::cache) fn asked(&self) -> Range<u64> {
        self.asked.clone()
    }

    pub(in crate::cache) fn sources(&self) -> &[BlockSource] {
        &self.sources
    }
}

impl LocatedRun {
    pub(super) fn has_target(&self, blocks: Range<u32>) -> bool {
        let offset =
            |index: u32| (index.saturating_sub(self.first) as usize).min(self.sources.len());
        self.sources[offset(blocks.start)..offset(blocks.end)]
            .iter()
            .any(|source| matches!(source, BlockSource::Remote | BlockSource::InFlight { .. }))
    }

    pub(in crate::cache) fn planned_by(
        &self,
        policy: &dyn ReadPolicy,
        file: &CacheableFile<'_>,
        intent: Option<ReadIntent>,
    ) -> ReadPlan {
        policy.plan(&self.located(file, intent))
    }

    pub(super) fn located<'r>(
        &'r self,
        file: &CacheableFile<'r>,
        intent: Option<ReadIntent>,
    ) -> LocatedRead<'r> {
        LocatedRead::new(
            file.path,
            file.version.size(),
            self.asked.clone(),
            intent,
            self.first,
            &self.sources,
        )
    }
}
