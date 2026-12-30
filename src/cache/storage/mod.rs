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

#[cfg(all(unix, test, feature = "object-store", feature = "shuttle"))]
pub(in crate::cache) use cache_store::AtRestError;
pub(in crate::cache) use cache_store::CacheableFile;
pub(in crate::cache) use cache_store::FetchedBlocks;
#[cfg(all(unix, feature = "__fuzz"))]
pub use cache_store::FuzzedLogBase;
#[cfg(all(unix, feature = "__fuzz"))]
pub use cache_store::FuzzedLogEntry;
#[cfg(all(unix, feature = "__fuzz"))]
pub use cache_store::FuzzedLogRecords;
#[cfg(all(unix, feature = "__fuzz"))]
pub use cache_store::FuzzedVersion;
pub(in crate::cache) use cache_store::HeldRun;
#[cfg(unix)]
pub(in crate::cache) use cache_store::LocatedRun;
pub(in crate::cache) use cache_store::ObjectCache;
pub(in crate::cache) use cache_store::PartialRead;
pub(in crate::cache) use cache_store::ProvisionalRead;
pub(in crate::cache) use cache_store::TierWork;
pub(in crate::cache) use disk::CacheFiles;
pub(in crate::cache) use disk::DiskFile;
#[cfg(all(feature = "__fuzz", feature = "object-store"))]
pub use disk::VersionBytes;
#[cfg(unix)]
pub(in crate::cache) use in_flight::WaitDeadline;
pub(in crate::cache) use in_flight::WaitTimer;
pub(in crate::cache) use index::FileVersion;
pub(in crate::cache) use index::PathRetirement;
#[cfg(unix)]
pub(in crate::cache) use index::PathRetirementScope;
pub(in crate::cache) use index::PathTable;
pub(in crate::cache) use index::VersionHint;
#[cfg(feature = "object-store")]
pub(in crate::cache) use write_admission::AdmissionGate;
#[cfg(feature = "object-store")]
pub(in crate::cache) use write_admission::AdmissionTickets;
