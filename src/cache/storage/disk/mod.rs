mod cache_files;
#[cfg(all(
    feature = "object-store",
    any(all(unix, test, feature = "shuttle"), feature = "__fuzz")
))]
pub use cache_files::VersionBytes;
mod disk_chunks;
mod headroom;

pub(super) use cache_files::DiskBatchHeadroom;
pub(in crate::cache) use cache_files::{CacheFiles, DiskFile};
pub(super) use disk_chunks::{DiskChunkReader, DiskChunkWriter};
