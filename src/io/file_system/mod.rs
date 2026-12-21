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
    use std::path::{Path, PathBuf};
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

        pub(crate) fn write_and_open_read_append(
            &self,
            path: &Path,
            bytes: &[u8],
        ) -> io::Result<OpenFile> {
            match &self.0 {
                FileSystemInner::Default(fs) => fs
                    .write_and_open_read_append(path, bytes)
                    .map(OpenFile::from_default),
                FileSystemInner::Sim(fs) => fs
                    .write_and_open_read_append(path, bytes)
                    .map(OpenFile::from_sim),
            }
        }

        pub(crate) fn resolve_path(&self, path: &Path) -> io::Result<PathBuf> {
            match &self.0 {
                FileSystemInner::Default(fs) => fs.resolve_path(path),
                FileSystemInner::Sim(fs) => fs.resolve_path(path),
            }
        }

        pub(crate) fn file_identity(&self, path: &Path) -> io::Result<FileIdentity> {
            match &self.0 {
                FileSystemInner::Default(fs) => fs.file_identity(path),
                FileSystemInner::Sim(fs) => fs.file_identity(path),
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

        #[cfg(all(unix, any(feature = "__fuzz", all(test, not(feature = "shuttle")))))]
        pub(crate) fn write(&self, path: &Path, bytes: &[u8]) -> io::Result<()> {
            match &self.0 {
                FileSystemInner::Default(fs) => fs.write(path, bytes),
                FileSystemInner::Sim(fs) => fs.write(path, bytes),
            }
        }

        #[cfg(all(test, feature = "shuttle"))]
        pub(crate) fn fail_writes_to(&self, path: &Path) {
            match &self.0 {
                FileSystemInner::Default(fs) => fs.fail_writes_to(path),
                FileSystemInner::Sim(_) => panic!("fail_writes_to is only for shuttle unit tests"),
            }
        }

        #[cfg(all(unix, test, feature = "object-store", feature = "shuttle"))]
        pub(crate) fn allow_writes_to(&self, path: &Path) {
            match &self.0 {
                FileSystemInner::Default(fs) => fs.allow_writes_to(path),
                FileSystemInner::Sim(_) => {
                    panic!("allow_writes_to is only for shuttle unit tests")
                }
            }
        }

        #[cfg(all(test, feature = "shuttle"))]
        pub(crate) fn fail_data_writes_to(&self, path: &Path) {
            match &self.0 {
                FileSystemInner::Default(fs) => fs.fail_data_writes_to(path),
                FileSystemInner::Sim(_) => {
                    panic!("fail_data_writes_to is only for shuttle unit tests")
                }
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

#[cfg(any(
    feature = "simulation",
    all(feature = "shuttle", any(test, t4_simulated))
))]
#[derive(Default)]
pub(crate) struct SparsePages {
    size: u64,
    /// Only the pages written: a file is sized, never allocated.
    pages: std::collections::BTreeMap<u64, Box<[u8]>>,
}

#[cfg(any(
    feature = "simulation",
    all(feature = "shuttle", any(test, t4_simulated))
))]
impl SparsePages {
    pub(crate) fn size(&self) -> u64 {
        self.size
    }

    pub(crate) fn read_all(&self) -> Vec<u8> {
        let size = self.size as usize;
        let mut bytes = Vec::with_capacity(size);
        let read = self.read_at(&mut bytes.spare_capacity_mut()[..size], 0);
        // SAFETY: `read_at` initialized `read` bytes at the start of `bytes`.
        unsafe { bytes.set_len(read) };
        bytes
    }

    /// As `pread`: short past the end; a page never written reads as zeros.
    pub(crate) fn read_at(&self, buf: &mut [std::mem::MaybeUninit<u8>], offset: u64) -> usize {
        let len = self.size.saturating_sub(offset).min(buf.len() as u64) as usize;
        let mut done = 0;
        while done < len {
            let (page, within, n) = Self::span(offset + done as u64, len - done);
            let into = &mut buf[done..done + n];
            match self.pages.get(&page) {
                Some(bytes) => {
                    into.write_copy_of_slice(&bytes[within..within + n]);
                }
                None => into.fill(std::mem::MaybeUninit::new(0)),
            }
            done += n;
        }
        len
    }

    pub(crate) fn write_at(&mut self, bytes: &[u8], offset: u64) {
        let mut done = 0;
        while done < bytes.len() {
            let (page, within, n) = Self::span(offset + done as u64, bytes.len() - done);
            let stored = self
                .pages
                .entry(page)
                .or_insert_with(|| vec![0; crate::PAGE_SIZE].into());
            stored[within..within + n].copy_from_slice(&bytes[done..done + n]);
            done += n;
        }
        self.size = self.size.max(offset + bytes.len() as u64);
    }

    /// Bytes cut off are gone: grown again, the file reads zeros there.
    pub(crate) fn set_size(&mut self, size: u64) {
        self.pages.split_off(&size.div_ceil(crate::PAGE_SIZE_U64));
        if let Some(last) = self.pages.get_mut(&(size / crate::PAGE_SIZE_U64)) {
            last[(size % crate::PAGE_SIZE_U64) as usize..].fill(0);
        }
        self.size = size;
    }

    pub(crate) fn allocated(&self) -> u64 {
        self.pages.len() as u64 * crate::PAGE_SIZE_U64
    }

    #[cfg(feature = "simulation")]
    pub(crate) fn new_allocation_bytes(&self, len: usize, offset: u64) -> u64 {
        if len == 0 {
            return 0;
        }
        let first_page = offset / crate::PAGE_SIZE_U64;
        let last_page = (offset + len as u64 - 1) / crate::PAGE_SIZE_U64;
        let new_pages = (first_page..=last_page)
            .filter(|page| !self.pages.contains_key(page))
            .count() as u64;
        new_pages.saturating_mul(crate::PAGE_SIZE_U64)
    }

    /// The page `at` falls in, where in it, and how many of `left` bytes fit before its end.
    fn span(at: u64, left: usize) -> (u64, usize, usize) {
        let within = (at % crate::PAGE_SIZE_U64) as usize;
        (
            at / crate::PAGE_SIZE_U64,
            within,
            left.min(crate::PAGE_SIZE - within),
        )
    }
}
