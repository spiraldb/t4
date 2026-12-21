//! `t4`: a cache for object stores, in memory and optionally on a local NVMe drive.
//! Use [`RemoteCache`] for a range source or `T4Caching` with the `object-store` feature.

// The loop in FreeChunks::word_with_a_free_chunk uses a Verus attribute on an expression.
#![cfg_attr(verus_only, feature(proc_macro_hygiene))]

#[cfg(all(verus_only, not(feature = "verus")))]
compile_error!("Enable the verus feature with cargo verus focus --features verus.");

mod cache;
mod io;
#[cfg(feature = "simulation")]
pub mod sim;

use std::num::NonZeroU32;

#[cfg(verus_only)]
use vstd::prelude::*;

pub use cache::{
    CacheBuilder, RemoteByteStream, RemoteCache, RemoteCacheBuilder, RemoteError, RemoteFile,
    RemoteResult, RemoteStorage, policy,
};
#[cfg(feature = "object-store")]
pub use cache::{FileHandle, T4Caching, T4CachingBuilder};
pub use io::error::{Error, Result};

#[cfg(feature = "__bench")]
#[doc(hidden)]
pub mod __bench {
    pub use crate::io::aligned_buf::AlignedBuf;
    pub use crate::io::file_system::OpenFile;
    pub use crate::io::io_task::{FilePosition, PageWrite};
    pub use crate::io::io_worker::IoWorker;
}

#[cfg(all(unix, feature = "__fuzz"))]
#[doc(hidden)]
pub mod __fuzz {
    pub use crate::cache::{
        FuzzedFrame, FuzzedLogBase, FuzzedLogEntry, FuzzedLogRecords, FuzzedVersion,
    };
    /// Built with `--cfg t4_simulated` alone: the owner and its clients run on shuttle.
    #[cfg(all(feature = "shuttle", feature = "object-store", t4_simulated))]
    pub use crate::cache::{
        FuzzedHello, FuzzedPath, FuzzedRead, FuzzedSession, FuzzedSpan, FuzzedStep,
    };
    #[cfg(all(feature = "shuttle", feature = "object-store", t4_simulated))]
    pub use crate::cache::{ScenarioRead, SharedOperation, SharedScenario, SharedSettings};
}

#[cfg_attr(verus_only, verus_verify)]
pub const PAGE_SIZE: usize = 4096;

#[cfg_attr(verus_only, verus_verify)]
pub const PAGE_SIZE_U32: u32 = PAGE_SIZE as u32;

#[cfg_attr(verus_only, verus_verify)]
pub const PAGE_SIZE_U64: u64 = PAGE_SIZE as u64;

pub const PAGE_SIZE_NZ_U32: NonZeroU32 = match NonZeroU32::new(PAGE_SIZE_U32) {
    Some(value) => value,
    None => panic!("PAGE_SIZE must be non-zero"),
};
