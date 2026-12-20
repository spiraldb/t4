//! What the disk tier's files and log live on: the OS's file system, or in a simulated
//! build an in-memory disk the test owns. Every operation the cache makes on its disk goes
//! through a `FileSystem` or an `OpenFile` it opened.

#[cfg(not(feature = "simulation"))]
cfg_if::cfg_if! {
    if #[cfg(all(feature = "shuttle", any(test, t4_simulated)))] {
        mod simulated;
        pub use simulated::OpenFile;
        pub(crate) use simulated::FileSystem;
        #[cfg(test)]
        pub(crate) use simulated::WritePause;
    } else {
        mod os;
        pub use os::OpenFile;
        pub(crate) use os::FileSystem;
    }
}

#[cfg(all(
    feature = "simulation",
    not(all(feature = "shuttle", any(test, t4_simulated)))
))]
mod os;
#[cfg(all(feature = "simulation", feature = "shuttle", any(test, t4_simulated)))]
mod simulated;

#[cfg(feature = "simulation")]
mod dispatch {
    use std::fmt;
    use std::io;
    use std::path::Path;
    use std::time::Duration;

    use super::FileIdentity;
    use crate::io::error::Result;
    use crate::sim::{SimFileSystem, SimOpenFile};

    cfg_if::cfg_if! {
        if #[cfg(all(feature = "shuttle", any(test, t4_simulated)))] {
            use super::simulated as base;
            #[cfg(test)]
            pub(crate) use base::WritePause;
        } else {
            use super::os as base;
        }
    }

    #[derive(Clone)]
    pub(crate) struct FileSystem(FileSystemInner);

    #[derive(Clone)]
    enum FileSystemInner {
        Default(base::FileSystem),
        Sim(SimFileSystem),
    }

    impl Default for FileSystem {
        fn default() -> Self {
            Self(FileSystemInner::Default(base::FileSystem::default()))
        }
    }

    impl FileSystem {
        pub(crate) fn from_sim(sim: SimFileSystem) -> Self {
            Self(FileSystemInner::Sim(sim))
        }

        pub(crate) fn open_cache_file(&self, path: &Path, direct_io: bool) -> Result<OpenFile> {
            match &self.0 {
                FileSystemInner::Default(fs) => fs
                    .open_cache_file(path, direct_io)
                    .map(OpenFile::from_default),
                FileSystemInner::Sim(fs) => {
                    fs.open_cache_file(path, direct_io).map(OpenFile::from_sim)
                }
            }
        }

        #[cfg(any(unix, all(feature = "shuttle", any(test, t4_simulated))))]
        pub(crate) fn open_existing(&self, path: &Path, writable: bool) -> io::Result<OpenFile> {
            match &self.0 {
                FileSystemInner::Default(fs) => {
                    fs.open_existing(path, writable).map(OpenFile::from_default)
                }
                FileSystemInner::Sim(fs) => {
                    fs.open_existing(path, writable).map(OpenFile::from_sim)
                }
            }
        }

        pub(crate) fn open_to_append(&self, path: &Path) -> io::Result<OpenFile> {
            match &self.0 {
                FileSystemInner::Default(fs) => fs.open_to_append(path).map(OpenFile::from_default),
                FileSystemInner::Sim(fs) => fs.open_to_append(path).map(OpenFile::from_sim),
            }
        }

        pub(crate) fn read(&self, path: &Path) -> io::Result<Vec<u8>> {
            match &self.0 {
                FileSystemInner::Default(fs) => fs.read(path),
                FileSystemInner::Sim(fs) => fs.read(path),
            }
        }

        pub(crate) fn remove(&self, path: &Path) -> io::Result<()> {
            match &self.0 {
                FileSystemInner::Default(fs) => fs.remove(path),
                FileSystemInner::Sim(fs) => fs.remove(path),
            }
        }

        pub(crate) fn write(&self, path: &Path, bytes: &[u8]) -> io::Result<()> {
            match &self.0 {
                FileSystemInner::Default(fs) => fs.write(path, bytes),
                FileSystemInner::Sim(fs) => fs.write(path, bytes),
            }
        }

        pub(crate) fn rename(&self, from: &Path, to: &Path) -> io::Result<()> {
            match &self.0 {
                FileSystemInner::Default(fs) => fs.rename(from, to),
                FileSystemInner::Sim(fs) => fs.rename(from, to),
            }
        }

        pub(crate) fn boot_id(&self) -> io::Result<String> {
            match &self.0 {
                FileSystemInner::Default(fs) => fs.boot_id(),
                FileSystemInner::Sim(fs) => fs.boot_id(),
            }
        }

        pub(crate) fn unique_id(&self) -> io::Result<[u8; 16]> {
            match &self.0 {
                FileSystemInner::Default(fs) => fs.unique_id(),
                FileSystemInner::Sim(fs) => fs.unique_id(),
            }
        }

        #[cfg(all(
            unix,
            test,
            feature = "object-store",
            feature = "shuttle",
            any(test, t4_simulated)
        ))]
        pub(crate) fn link(&self, existing: &Path, link: &Path) -> io::Result<()> {
            match &self.0 {
                FileSystemInner::Default(fs) => fs.link(existing, link),
                FileSystemInner::Sim(_) => Err(io::ErrorKind::Unsupported.into()),
            }
        }

        #[cfg(all(test, feature = "shuttle"))]
        pub(crate) fn allocated(&self, path: &Path) -> io::Result<u64> {
            match &self.0 {
                FileSystemInner::Default(fs) => fs.allocated(path),
                FileSystemInner::Sim(_) => Err(io::ErrorKind::Unsupported.into()),
            }
        }
    }

    pub struct OpenFile(OpenFileInner);

    enum OpenFileInner {
        Default(base::OpenFile),
        Sim(SimOpenFile),
    }

    impl fmt::Debug for OpenFile {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            match &self.0 {
                OpenFileInner::Default(file) => fmt::Debug::fmt(file, f),
                OpenFileInner::Sim(file) => fmt::Debug::fmt(file, f),
            }
        }
    }

    impl OpenFile {
        fn from_default(file: base::OpenFile) -> Self {
            Self(OpenFileInner::Default(file))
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

        pub(crate) fn try_lock(&self) -> Result<()> {
            match &self.0 {
                OpenFileInner::Default(file) => file.try_lock(),
                OpenFileInner::Sim(file) => file.try_lock(),
            }
        }

        #[cfg(all(unix, not(all(feature = "shuttle", any(test, t4_simulated)))))]
        pub(crate) fn unlock(&self) -> io::Result<()> {
            match &self.0 {
                OpenFileInner::Default(file) => file.unlock(),
                OpenFileInner::Sim(file) => file.unlock(),
            }
        }

        pub(crate) fn size(&self) -> io::Result<u64> {
            match &self.0 {
                OpenFileInner::Default(file) => file.size(),
                OpenFileInner::Sim(file) => file.size(),
            }
        }

        pub(crate) fn set_size(&self, size: u64) -> io::Result<()> {
            match &self.0 {
                OpenFileInner::Default(file) => file.set_size(size),
                OpenFileInner::Sim(file) => file.set_size(size),
            }
        }

        pub(crate) fn identity(&self) -> io::Result<FileIdentity> {
            match &self.0 {
                OpenFileInner::Default(file) => file.identity(),
                OpenFileInner::Sim(file) => file.identity(),
            }
        }

        pub(crate) fn created(&self) -> Option<Duration> {
            match &self.0 {
                OpenFileInner::Default(file) => file.created(),
                OpenFileInner::Sim(file) => file.created(),
            }
        }

        pub(crate) fn read_at(&self, buf: &mut [u8], offset: u64) -> io::Result<usize> {
            match &self.0 {
                OpenFileInner::Default(file) => file.read_at(buf, offset),
                OpenFileInner::Sim(file) => file.read_at(buf, offset),
            }
        }

        #[cfg(all(feature = "shuttle", any(test, t4_simulated)))]
        pub(in crate::io) fn read_at_uninit(
            &self,
            buf: &mut [std::mem::MaybeUninit<u8>],
            offset: u64,
        ) -> io::Result<usize> {
            match &self.0 {
                OpenFileInner::Default(file) => file.read_at_uninit(buf, offset),
                OpenFileInner::Sim(file) => file.read_at_uninit_capped(buf, offset, buf.len()),
            }
        }

        pub(crate) fn write_at(&self, bytes: &[u8], offset: u64) -> io::Result<usize> {
            match &self.0 {
                OpenFileInner::Default(file) => file.write_at(bytes, offset),
                OpenFileInner::Sim(file) => file.write_at(bytes, offset),
            }
        }

        pub(crate) fn append(&self, bytes: &[u8]) -> io::Result<()> {
            match &self.0 {
                OpenFileInner::Default(file) => file.append(bytes),
                OpenFileInner::Sim(file) => file.append(bytes),
            }
        }

        pub(crate) fn free_bytes(&self) -> io::Result<u64> {
            match &self.0 {
                OpenFileInner::Default(file) => file.free_bytes(),
                OpenFileInner::Sim(file) => file.free_bytes(),
            }
        }

        pub(crate) fn try_clone(&self) -> io::Result<Self> {
            match &self.0 {
                OpenFileInner::Default(file) => file.try_clone().map(Self::from_default),
                OpenFileInner::Sim(file) => file.try_clone().map(Self::from_sim),
            }
        }

        #[cfg(unix)]
        pub(crate) fn is_writable(&self) -> io::Result<bool> {
            match &self.0 {
                OpenFileInner::Default(file) => file.is_writable(),
                OpenFileInner::Sim(file) => file.is_writable(),
            }
        }

        #[cfg(all(test, feature = "shuttle"))]
        pub(crate) fn pausing_next_write(&self) -> WritePause {
            match &self.0 {
                OpenFileInner::Default(file) => file.pausing_next_write(),
                OpenFileInner::Sim(_) => panic!("WritePause is only for shuttle unit tests"),
            }
        }
    }

    #[cfg(not(all(feature = "shuttle", any(test, t4_simulated))))]
    impl From<std::fs::File> for OpenFile {
        fn from(file: std::fs::File) -> Self {
            Self::from_default(base::OpenFile::from(file))
        }
    }

    #[cfg(not(all(feature = "shuttle", any(test, t4_simulated))))]
    impl From<OpenFile> for std::fs::File {
        fn from(file: OpenFile) -> Self {
            match file.0 {
                OpenFileInner::Default(file) => std::fs::File::from(file),
                OpenFileInner::Sim(_) => panic!("cannot convert simulated OpenFile to OS File"),
            }
        }
    }

    #[cfg(all(unix, not(all(feature = "shuttle", any(test, t4_simulated)))))]
    impl std::os::fd::AsFd for OpenFile {
        fn as_fd(&self) -> std::os::fd::BorrowedFd<'_> {
            match &self.0 {
                OpenFileInner::Default(file) => file.as_fd(),
                OpenFileInner::Sim(_) => panic!("simulated OpenFile has no OS file descriptor"),
            }
        }
    }
}

#[cfg(feature = "simulation")]
pub(crate) use dispatch::FileSystem;
#[cfg(feature = "simulation")]
pub use dispatch::OpenFile;
#[cfg(all(feature = "simulation", feature = "shuttle", test))]
pub(crate) use dispatch::WritePause;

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
