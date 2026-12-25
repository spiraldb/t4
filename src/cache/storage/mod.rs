mod cache_store;
mod chunks;
mod disk;
mod in_flight;
mod index;
mod memory;
mod persistence;

#[cfg(all(feature = "__fuzz", feature = "object-store"))]
pub use cache_store::VersionBytes;
#[cfg(all(unix, feature = "__fuzz"))]
pub use cache_store::{FuzzedLogBase, FuzzedLogEntry, FuzzedLogRecords, FuzzedVersion};

pub(in crate::cache) use disk::{CacheFiles, DiskFile};

#[cfg(unix)]
pub(in crate::cache) use cache_store::LocatedRun;
pub(in crate::cache) use cache_store::{
    CacheableFile, FetchedBlocks, HeldRun, ObjectCache, PartialRead, ProvisionalRead, TierWork,
};
#[cfg(unix)]
pub(in crate::cache) use in_flight::WaitDeadline;
pub(in crate::cache) use in_flight::WaitTimer;
#[cfg(unix)]
pub(in crate::cache) use index::PathRetirementScope;
#[cfg(feature = "object-store")]
pub(in crate::cache) use index::{ActiveVersion, AdmissionGate, AdmissionTickets};
pub(in crate::cache) use index::{FileVersion, PathRetirement, PathTable, VersionHint};
pub(in crate::cache) use persistence::PersistenceLog;

#[cfg(any(all(test, feature = "shuttle"), feature = "__fuzz"))]
pub(in crate::cache) use cache_store::AtRestError;
