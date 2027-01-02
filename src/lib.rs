//! `t4`: a cache for object stores, in memory and optionally on a local NVMe drive.
//! Use [`RemoteCache`] for a range source or `T4Caching` with the `object-store` feature.

#![deny(missing_docs)]
// The loop in FreeChunks::word_with_a_free_chunk uses a Verus attribute on an expression.
#![cfg_attr(verus_only, feature(proc_macro_hygiene))]

#[cfg(all(verus_only, not(feature = "verus")))]
compile_error!("Enable the verus feature with cargo verus focus --features verus.");

mod cache;
mod io;
#[cfg(feature = "simulation")]
pub mod sim;

#[cfg(all(test, any(unix, feature = "simulation", feature = "shuttle")))]
use std::num::NonZeroU32;

pub use cache::CacheBuilder;
pub use cache::CacheMode;
pub use cache::CacheStats;
#[cfg(feature = "object-store")]
pub use cache::FileHandle;
pub use cache::ObjectVersion;
pub use cache::ReadIntent;
pub use cache::RemoteByteStream;
pub use cache::RemoteCache;
pub use cache::RemoteError;
pub use cache::RemoteFile;
pub use cache::RemoteResult;
pub use cache::RemoteStorage;
#[cfg(feature = "object-store")]
pub use cache::T4Caching;
pub use io::error::Error;
pub use io::error::Result;
#[cfg(verus_only)]
use vstd::prelude::*;

/// This module provides custom block placement policies for [`CacheBuilder::with_placement_policy`].
///
/// The `unstable-placement-policy` feature exposes this API without SemVer guarantees.
/// The API can change in minor releases.
#[cfg(feature = "unstable-placement-policy")]
pub mod policy {
    pub use crate::cache::policy::Admit;
    pub use crate::cache::policy::BlockKey;
    pub use crate::cache::policy::BlockRead;
    pub use crate::cache::policy::BlockWrite;
    pub use crate::cache::policy::ChunkId;
    pub use crate::cache::policy::ClockPolicy;
    pub use crate::cache::policy::DiskHit;
    pub use crate::cache::policy::FileVersionId;
    pub use crate::cache::policy::MemoryVictim;
    pub use crate::cache::policy::PlacementPolicy;
    pub use crate::cache::policy::Tier;
    pub use crate::cache::policy::TierSizes;
    pub use crate::cache::policy::VictimAction;
}

#[cfg(feature = "__internal")]
#[doc(hidden)]
pub mod __internal {
    pub const PAGE_SIZE: usize = crate::PAGE_SIZE;
    pub const PAGE_SIZE_U64: u64 = crate::PAGE_SIZE_U64;

    #[doc(hidden)]
    pub use crate::cache::policy;
}

#[cfg(all(unix, feature = "__fuzz"))]
#[doc(hidden)]
pub mod __fuzz {
    pub use crate::cache::FuzzedFrame;
    /// Built with `--cfg t4_simulated` alone: the owner and its clients run on shuttle.
    #[cfg(all(feature = "shuttle", feature = "object-store", t4_simulated))]
    pub use crate::cache::FuzzedHello;
    pub use crate::cache::FuzzedLogBase;
    pub use crate::cache::FuzzedLogEntry;
    pub use crate::cache::FuzzedLogRecords;
    /// Built with `--cfg t4_simulated` alone: the owner and its clients run on shuttle.
    #[cfg(all(feature = "shuttle", feature = "object-store", t4_simulated))]
    pub use crate::cache::FuzzedPath;
    /// Built with `--cfg t4_simulated` alone: the owner and its clients run on shuttle.
    #[cfg(all(feature = "shuttle", feature = "object-store", t4_simulated))]
    pub use crate::cache::FuzzedRead;
    /// Built with `--cfg t4_simulated` alone: the owner and its clients run on shuttle.
    #[cfg(all(feature = "shuttle", feature = "object-store", t4_simulated))]
    pub use crate::cache::FuzzedSession;
    /// Built with `--cfg t4_simulated` alone: the owner and its clients run on shuttle.
    #[cfg(all(feature = "shuttle", feature = "object-store", t4_simulated))]
    pub use crate::cache::FuzzedSpan;
    /// Built with `--cfg t4_simulated` alone: the owner and its clients run on shuttle.
    #[cfg(all(feature = "shuttle", feature = "object-store", t4_simulated))]
    pub use crate::cache::FuzzedStep;
    pub use crate::cache::FuzzedVersion;
    #[cfg(all(feature = "shuttle", feature = "object-store", t4_simulated))]
    pub use crate::cache::ScenarioRead;
    #[cfg(all(feature = "shuttle", feature = "object-store", t4_simulated))]
    pub use crate::cache::SharedOperation;
    #[cfg(all(feature = "shuttle", feature = "object-store", t4_simulated))]
    pub use crate::cache::SharedScenario;
    #[cfg(all(feature = "shuttle", feature = "object-store", t4_simulated))]
    pub use crate::cache::SharedSettings;
}

/// Defines the 4 KiB size of a cache page in bytes.
#[cfg_attr(verus_only, verus_verify)]
const PAGE_SIZE: usize = 4096;

#[cfg(any(test, verus_only))]
#[cfg_attr(verus_only, verus_verify)]
#[expect(
    clippy::cast_possible_truncation,
    reason = "The fixed page and block sizes fit the destination type."
)]
const PAGE_SIZE_U32: u32 = PAGE_SIZE as u32;

/// Defines the 4 KiB size of a cache page in bytes as a `u64`.
#[cfg_attr(verus_only, verus_verify)]
const PAGE_SIZE_U64: u64 = PAGE_SIZE as u64;

#[cfg(all(test, any(unix, feature = "simulation", feature = "shuttle")))]
const PAGE_SIZE_NZ_U32: NonZeroU32 = match NonZeroU32::new(PAGE_SIZE_U32) {
    Some(value) => value,
    None => panic!("PAGE_SIZE must be non-zero"),
};
