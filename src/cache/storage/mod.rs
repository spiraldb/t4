mod cache_file_owner;
mod cache_store;
mod chunks;
mod disk;
mod in_flight;
mod index;
mod memory;
mod persistence;
#[cfg(any(feature = "object-store", all(loom, test)))]
mod write_admission;

#[cfg(all(unix, feature = "__fuzz"))]
pub use cache_store::{FuzzedLogBase, FuzzedLogEntry, FuzzedLogRecords, FuzzedVersion};
#[cfg(all(feature = "__fuzz", feature = "object-store"))]
pub use disk::VersionBytes;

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
pub(in crate::cache) use index::{FileVersion, PathRetirement, PathTable, VersionHint};
#[cfg(feature = "object-store")]
pub(in crate::cache) use write_admission::{AdmissionGate, AdmissionTickets};

#[cfg(all(unix, test, feature = "object-store", feature = "shuttle"))]
pub(in crate::cache) use cache_store::AtRestError;
