use std::time::Duration;

use super::LogReader;
use super::LogWriter;
use crate::cache::storage::cache_file_owner::CacheFileOwner;
use crate::io::file_system::FileIdentity;
use crate::io::file_system::OpenFile;

/// Creation times too: a file made again may reuse the inode. Owners too: a build of other files
/// may have written these since, claiming them first.
#[derive(Debug, PartialEq, Eq)]
pub(super) struct CacheLayout {
    chunks_per_file: u32,
    files: Vec<FileStamp>,
}

impl CacheLayout {
    pub(super) fn of(
        opened: &[OpenFile],
        owners: Option<&[CacheFileOwner]>,
        chunks_per_file: u32,
    ) -> Option<Self> {
        if let Some(owners) = owners {
            debug_assert_eq!(owners.len(), opened.len());
            if owners.len() != opened.len() {
                return None;
            }
        }
        let files = opened
            .iter()
            .enumerate()
            .map(|(i, file)| FileStamp::of(file, owners.map(|ids| ids[i])))
            .collect::<Option<_>>()?;
        Some(Self {
            chunks_per_file,
            files,
        })
    }

    pub(super) fn chunk_count(&self) -> Option<u32> {
        u32::try_from(self.files.len())
            .ok()?
            .checked_mul(self.chunks_per_file)
    }

    #[expect(
        clippy::cast_possible_truncation,
        reason = "The log format limits counts and lengths to u32."
    )]
    pub(super) fn encode(&self, out: &mut LogWriter) {
        out.u32(self.chunks_per_file);
        out.u32(self.files.len() as u32);
        for file in &self.files {
            out.u64(file.identity.device());
            out.u64(file.identity.inode());
            out.u64(file.created.as_secs());
            out.u32(file.created.subsec_nanos());
            out.raw(file.owner.id());
        }
    }

    pub(super) fn decode(input: &mut LogReader<'_>) -> Option<Self> {
        let chunks_per_file = input.u32()?;
        let files = (0..input.u32()?)
            .map(|_| {
                let identity = FileIdentity::new(input.u64()?, input.u64()?);
                let (seconds, nanos) = (input.u64()?, input.u32()?);
                // A nanosecond count past a second would carry, and could overflow.
                let created = (nanos < 1_000_000_000).then(|| Duration::new(seconds, nanos))?;
                let owner = CacheFileOwner::new(input.take(16)?.try_into().ok()?);
                Some(FileStamp {
                    identity,
                    created,
                    owner,
                })
            })
            .collect::<Option<_>>()?;
        Some(Self {
            chunks_per_file,
            files,
        })
    }
}

#[cfg(all(unix, feature = "__fuzz"))]
impl CacheLayout {
    pub(super) fn fuzzed(chunks_per_file: u32) -> Self {
        let file = FileStamp {
            identity: FileIdentity::new(0, 0),
            created: Duration::ZERO,
            owner: CacheFileOwner::new([1; 16]),
        };
        Self {
            chunks_per_file,
            files: vec![file],
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct FileStamp {
    identity: FileIdentity,
    created: Duration,
    owner: CacheFileOwner,
}

impl FileStamp {
    fn of(file: &OpenFile, owner: Option<CacheFileOwner>) -> Option<Self> {
        let identity = file.identity().ok()?;
        let created = file.created()?;
        let owner = match owner {
            Some(owner) => owner,
            None => CacheFileOwner::of(file).ok()??,
        };
        Some(Self {
            identity,
            created,
            owner,
        })
    }
}
