//! What the disk tier's files and log live on: the OS's file system, or in a simulated
//! build an in-memory disk the test owns. Every operation the cache makes on its disk goes
//! through a `FileSystem` or an `OpenFile` it opened.

#[cfg(not(all(feature = "shuttle", any(test, t4_simulated))))]
mod os;

#[cfg(any(
    feature = "simulation",
    all(feature = "shuttle", any(test, t4_simulated))
))]
mod simulated;

#[cfg(feature = "simulation")]
pub(crate) use simulated::InMemoryDisk;
#[cfg(all(
    feature = "simulation",
    any(test, feature = "unstable-sim", feature = "__verify")
))]
pub(crate) use simulated::LogAppendFault;
#[cfg(any(
    feature = "simulation",
    all(feature = "shuttle", any(test, t4_simulated))
))]
pub(crate) use simulated::OpenFile as SimOpenFile;
#[cfg(feature = "simulation")]
pub(crate) use simulated::SimHost;

cfg_if::cfg_if! {
    if #[cfg(all(feature = "shuttle", any(test, t4_simulated)))] {
        pub(crate) use simulated::FileSystem;
        pub(crate) use simulated::OpenFile;
        #[cfg(test)]
        pub(crate) use simulated::WritePause;
    } else if #[cfg(feature = "simulation")] {
        mod dispatch {
            #[cfg(unix)]
            use std::os::fd::{AsFd, BorrowedFd};
            use std::fmt;
            use std::io;
            use std::path::{Path, PathBuf};
            use std::sync::{Arc, Mutex};
            use std::time::Duration;

            use super::{FileIdentity, InMemoryDisk, SimHost, SimOpenFile, os, simulated};
            use crate::io::error::Result;

            macro_rules! dispatch_methods {
                ($inner:ident {
                    $(
                        $(#[$meta:meta])*
                        $vis:vis fn $name:ident(&self $(, $arg:ident : $arg_ty:ty)*) -> $ret:ty $(=> $wrap:ident)?;
                    )*
                }) => {
                    $(
                        $(#[$meta])*
                        $vis fn $name(&self $(, $arg : $arg_ty)*) -> $ret {
                            match &self.0 {
                                $inner::Os(inner) => dispatch_methods!(@wrap inner.$name($($arg),*), $($wrap, Os)?),
                                $inner::Sim(inner) => dispatch_methods!(@wrap inner.$name($($arg),*), $($wrap, Sim)?),
                            }
                        }
                    )*
                };
                (@wrap $expr:expr,) => { $expr };
                (@wrap $expr:expr, open_file, Os) => { $expr.map(OpenFile::from_os) };
                (@wrap $expr:expr, open_file, Sim) => { $expr.map(OpenFile::from_sim) };
            }

            #[derive(Clone)]
            pub(crate) struct FileSystem(FileSystemInner);

            #[derive(Clone)]
            enum FileSystemInner {
                Os(os::FileSystem),
                Sim(simulated::FileSystem),
            }

            impl Default for FileSystem {
                fn default() -> Self {
                    Self(FileSystemInner::Os(os::FileSystem::default()))
                }
            }

            impl FileSystem {
                pub(crate) fn with_host(disk: Arc<Mutex<InMemoryDisk>>, host: Arc<dyn SimHost>) -> Self {
                    Self(FileSystemInner::Sim(simulated::FileSystem::with_host(
                        disk, host,
                    )))
                }

                dispatch_methods!(FileSystemInner {
                    pub(crate) fn open_cache_file(&self, path: &Path, direct_io: bool) -> Result<OpenFile> => open_file;
                    #[cfg(unix)]
                    pub(crate) fn open_existing(&self, path: &Path, writable: bool) -> io::Result<OpenFile> => open_file;
                    pub(crate) fn write_and_open_read_append(&self, path: &Path, bytes: &[u8]) -> io::Result<OpenFile> => open_file;
                    pub(crate) fn resolve_path(&self, path: &Path) -> io::Result<PathBuf>;
                    pub(crate) fn file_identity(&self, path: &Path) -> io::Result<FileIdentity>;
                    pub(crate) fn followed_file_identity(&self, path: &Path) -> io::Result<FileIdentity>;
                    pub(crate) fn path_identities(&self, path: &Path) -> io::Result<(FileIdentity, Option<FileIdentity>)>;
                    pub(crate) fn read(&self, path: &Path) -> io::Result<Vec<u8>>;
                    pub(crate) fn remove(&self, path: &Path) -> io::Result<()>;
                    #[cfg(all(unix, any(test, feature = "__fuzz")))]
                    pub(crate) fn write(&self, path: &Path, bytes: &[u8]) -> io::Result<()>;
                    pub(crate) fn rename(&self, from: &Path, to: &Path) -> io::Result<()>;
                    pub(crate) fn boot_id(&self) -> io::Result<String>;
                    pub(crate) fn unique_id(&self) -> io::Result<[u8; 16]>;
                });
            }

            pub(crate) struct OpenFile(OpenFileInner);

            enum OpenFileInner {
                Os(os::OpenFile),
                Sim(SimOpenFile),
            }

            impl fmt::Debug for OpenFile {
                fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                    match &self.0 {
                        OpenFileInner::Os(file) => fmt::Debug::fmt(file, f),
                        OpenFileInner::Sim(file) => fmt::Debug::fmt(file, f),
                    }
                }
            }

            impl OpenFile {
                fn from_os(file: os::OpenFile) -> Self {
                    Self(OpenFileInner::Os(file))
                }

                fn from_sim(file: SimOpenFile) -> Self {
                    Self(OpenFileInner::Sim(file))
                }

                pub(crate) fn is_simulated(&self) -> bool {
                    matches!(self.0, OpenFileInner::Sim(_))
                }

                pub(crate) fn into_sim(self) -> std::result::Result<SimOpenFile, Self> {
                    match self.0 {
                        OpenFileInner::Sim(file) => Ok(file),
                        other => Err(Self(other)),
                    }
                }

                dispatch_methods!(OpenFileInner {
                    #[cfg_attr(not(unix), allow(dead_code))]
                    pub(crate) fn is_direct_io(&self) -> bool;
                    pub(crate) fn try_lock(&self) -> Result<()>;
                    #[cfg(unix)]
                    pub(crate) fn unlock(&self) -> io::Result<()>;
                    pub(crate) fn size(&self) -> io::Result<u64>;
                    pub(crate) fn set_size(&self, size: u64) -> io::Result<()>;
                    pub(crate) fn identity(&self) -> io::Result<FileIdentity>;
                    pub(crate) fn created(&self) -> Option<Duration>;
                    pub(crate) fn read_at(&self, buf: &mut [u8], offset: u64) -> io::Result<usize>;
                    pub(crate) fn write_at(&self, bytes: &[u8], offset: u64) -> io::Result<usize>;
                    pub(crate) fn append(&self, bytes: &[u8]) -> io::Result<()>;
                    pub(crate) fn overwrites_allocate_blocks(&self) -> bool;
                    pub(crate) fn free_bytes(&self) -> io::Result<u64>;
                    pub(crate) fn try_clone(&self) -> io::Result<Self> => open_file;
                    #[cfg(unix)]
                    pub(crate) fn is_writable(&self) -> io::Result<bool>;
                });
            }

            impl From<std::fs::File> for OpenFile {
                fn from(file: std::fs::File) -> Self {
                    Self::from_os(os::OpenFile::from(file))
                }
            }

            #[cfg(unix)]
            #[expect(clippy::panic, reason = "A simulated file has no OS descriptor.")]
            impl AsFd for OpenFile {
                fn as_fd(&self) -> BorrowedFd<'_> {
                    match &self.0 {
                        OpenFileInner::Os(file) => file.as_fd(),
                        OpenFileInner::Sim(_) => {
                            panic!("simulated OpenFile has no OS file descriptor")
                        }
                    }
                }
            }
        }

        pub(crate) use dispatch::FileSystem;
        pub(crate) use dispatch::OpenFile;
    } else {
        pub(crate) use os::FileSystem;
        pub(crate) use os::OpenFile;
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct FileIdentity {
    device: u64,
    inode: u64,
}

impl FileIdentity {
    pub(crate) fn new(device: u64, inode: u64) -> Self {
        Self { device, inode }
    }

    pub(crate) fn device(self) -> u64 {
        self.device
    }

    pub(crate) fn inode(self) -> u64 {
        self.inode
    }
}

/// The last worker handle and the worker thread share the file locks.
/// A fatal drain retains this guard until process exit if a write lacks a completion.
///
/// An explicit unlock avoids a delay after close. Linux `io-wq` can publish a CQE
/// before `fput`. A concurrent fork can also retain a descriptor until `CLOEXEC`.
#[derive(Default)]
pub(super) struct UnlockOnDrop {
    #[cfg(all(unix, not(all(feature = "shuttle", any(test, t4_simulated)))))]
    files: Vec<OpenFile>,
}

impl UnlockOnDrop {
    #[cfg(any(unix, all(feature = "shuttle", any(test, t4_simulated))))]
    pub(super) fn share(files: &[OpenFile]) -> std::io::Result<Self> {
        #[cfg(all(unix, not(all(feature = "shuttle", any(test, t4_simulated)))))]
        let files = files
            .iter()
            .map(OpenFile::try_clone)
            .collect::<std::io::Result<Vec<_>>>()?;
        #[cfg(not(all(unix, not(all(feature = "shuttle", any(test, t4_simulated))))))]
        let _ = files;
        Ok(Self {
            #[cfg(all(unix, not(all(feature = "shuttle", any(test, t4_simulated)))))]
            files,
        })
    }
}

impl Drop for UnlockOnDrop {
    fn drop(&mut self) {
        #[cfg(all(unix, not(all(feature = "shuttle", any(test, t4_simulated)))))]
        for file in &self.files {
            drop(file.unlock());
        }
    }
}
