use std::fs::File;
use std::fs::OpenOptions;
use std::fs::TryLockError;
use std::io::Write;
use std::io::{self};
#[cfg(unix)]
use std::os::fd::AsFd;
#[cfg(unix)]
use std::os::fd::BorrowedFd;
#[cfg(unix)]
use std::os::unix::fs::FileExt;
#[cfg(unix)]
use std::os::unix::fs::MetadataExt;
use std::path::Path;
use std::path::PathBuf;
use std::time::Duration;
use std::time::UNIX_EPOCH;

#[cfg(unix)]
use rustix::fs::OFlags;

use super::FileIdentity;
use crate::io::error::Error;
use crate::io::error::Result;

/// Every process shares the one, so it holds nothing; built by `default`, as the simulated one.
#[derive(Clone, Debug, Default)]
pub(crate) struct FileSystem(());

impl FileSystem {
    /// Made if absent, never truncated; locked only by `OpenFile::try_lock`.
    pub(crate) fn open_cache_file(&self, path: &Path, direct_io: bool) -> Result<OpenFile> {
        let mut open = OpenOptions::new();
        open.read(true).write(true).create(true).truncate(false);
        #[cfg(target_os = "linux")]
        if direct_io {
            use std::os::unix::fs::OpenOptionsExt;
            open.custom_flags(libc::O_DIRECT);
        }
        #[cfg(not(any(target_os = "linux", target_os = "macos")))]
        if direct_io {
            return Err(Error::InvalidArgument(
                "direct_io not supported on target_os",
            ));
        }
        let file = open.open(path)?;
        // macOS has no O_DIRECT: it bypasses the page cache per descriptor.
        #[cfg(target_os = "macos")]
        if direct_io {
            use std::os::fd::AsRawFd;
            // SAFETY: `file` was just opened, so its descriptor is valid.
            if unsafe { libc::fcntl(file.as_raw_fd(), libc::F_NOCACHE, 1) } == -1 {
                return Err(io::Error::last_os_error().into());
            }
        }
        Ok(OpenFile { file, direct_io })
    }

    #[cfg(unix)]
    pub(crate) fn open_existing(&self, path: &Path, writable: bool) -> io::Result<OpenFile> {
        let file = File::options().read(true).write(writable).open(path)?;
        Ok(OpenFile {
            file,
            direct_io: false,
        })
    }

    /// Unlinks any existing entry at `path`, creates a fresh regular file with `create_new(true)`
    /// (never following symlinks), writes `bytes`, and returns a read-append handle to that exact
    /// inode so it stays readable for compaction and appendable across `rename`.
    pub(crate) fn write_and_open_read_append(
        &self,
        path: &Path,
        bytes: &[u8],
    ) -> io::Result<OpenFile> {
        drop(std::fs::remove_file(path));
        let mut file = OpenOptions::new()
            .read(true)
            .append(true)
            .create_new(true)
            .open(path)?;
        file.write_all(bytes)?;
        Ok(OpenFile {
            file,
            direct_io: false,
        })
    }

    pub(crate) fn resolve_path(&self, path: &Path) -> io::Result<PathBuf> {
        if path.is_relative() {
            Ok(std::env::current_dir()?.join(path))
        } else {
            Ok(path.to_owned())
        }
    }

    #[cfg(unix)]
    pub(crate) fn file_identity(&self, path: &Path) -> io::Result<FileIdentity> {
        let meta = std::fs::symlink_metadata(path)?;
        Ok(FileIdentity::new(meta.dev(), meta.ino()))
    }

    #[cfg(not(unix))]
    pub(crate) fn file_identity(&self, _path: &Path) -> io::Result<FileIdentity> {
        Err(io::ErrorKind::Unsupported.into())
    }

    /// Follows symlinks at `path` via `stat(2)` without opening a file descriptor.
    #[cfg(unix)]
    pub(crate) fn followed_file_identity(&self, path: &Path) -> io::Result<FileIdentity> {
        let meta = std::fs::metadata(path)?;
        Ok(FileIdentity::new(meta.dev(), meta.ino()))
    }

    #[cfg(not(unix))]
    pub(crate) fn followed_file_identity(&self, _path: &Path) -> io::Result<FileIdentity> {
        Err(io::ErrorKind::Unsupported.into())
    }

    /// Returns `(entry_identity, followed_target_identity_if_symlink)` without opening `path`.
    #[cfg(unix)]
    pub(crate) fn path_identities(
        &self,
        path: &Path,
    ) -> io::Result<(FileIdentity, Option<FileIdentity>)> {
        let meta = std::fs::symlink_metadata(path)?;
        let entry = FileIdentity::new(meta.dev(), meta.ino());
        let target = if meta.file_type().is_symlink() {
            self.followed_file_identity(path)
                .ok()
                .filter(|&id| id != entry)
        } else {
            None
        };
        Ok((entry, target))
    }

    #[cfg(not(unix))]
    pub(crate) fn path_identities(
        &self,
        _path: &Path,
    ) -> io::Result<(FileIdentity, Option<FileIdentity>)> {
        Err(io::ErrorKind::Unsupported.into())
    }

    pub(crate) fn read(&self, path: &Path) -> io::Result<Vec<u8>> {
        std::fs::read(path)
    }

    pub(crate) fn remove(&self, path: &Path) -> io::Result<()> {
        std::fs::remove_file(path)
    }

    /// Made, or truncated: nothing the cache writes is synced (`doc/13-persistence.md`).
    #[cfg(all(unix, any(test, feature = "__fuzz")))]
    pub(crate) fn write(&self, path: &Path, bytes: &[u8]) -> io::Result<()> {
        std::fs::write(path, bytes)
    }

    pub(crate) fn rename(&self, from: &Path, to: &Path) -> io::Result<()> {
        std::fs::rename(from, to)
    }

    /// The machine's boot, as a UUID's text: a log written in another may have lost what no
    /// sync made durable.
    #[cfg(target_os = "linux")]
    pub(crate) fn boot_id(&self) -> io::Result<String> {
        std::fs::read_to_string("/proc/sys/kernel/random/boot_id")
    }

    #[cfg(target_os = "macos")]
    pub(crate) fn boot_id(&self) -> io::Result<String> {
        let mut bytes = [0u8; 64];
        let mut len = bytes.len();
        // SAFETY: the name is terminated and both output pointers describe live storage.
        if unsafe {
            libc::sysctlbyname(
                c"kern.bootsessionuuid".as_ptr(),
                bytes.as_mut_ptr().cast(),
                &raw mut len,
                std::ptr::null_mut(),
                0,
            )
        } == -1
        {
            return Err(io::Error::last_os_error());
        }
        let text = std::str::from_utf8(&bytes[..len]).map_err(|_| io::ErrorKind::InvalidData)?;
        Ok(text.trim_end_matches('\0').to_owned())
    }

    #[cfg(not(any(target_os = "linux", target_os = "macos")))]
    pub(crate) fn boot_id(&self) -> io::Result<String> {
        Err(io::ErrorKind::Unsupported.into())
    }

    #[cfg(not(unix))]
    pub(crate) fn unique_id(&self) -> io::Result<[u8; 16]> {
        Err(io::ErrorKind::Unsupported.into())
    }

    /// Sixteen bytes from the OS's random source: no other call gives them.
    #[cfg(unix)]
    pub(crate) fn unique_id(&self) -> io::Result<[u8; 16]> {
        let mut id = [0; 16];
        // SAFETY: `id` is live, writable storage of the length given.
        if unsafe { libc::getentropy(id.as_mut_ptr().cast(), id.len()) } == -1 {
            return Err(io::Error::last_os_error());
        }
        Ok(id)
    }
}

#[derive(Debug)]
pub(crate) struct OpenFile {
    file: File,
    direct_io: bool,
}

impl OpenFile {
    #[cfg_attr(not(unix), allow(dead_code))]
    pub(crate) fn is_direct_io(&self) -> bool {
        self.direct_io
    }

    /// `flock`, not `fcntl`: record locks don't conflict within a process and drop on any close.
    /// A `try_clone` shares it: it is held until every clone closes.
    pub(crate) fn try_lock(&self) -> Result<()> {
        self.file.try_lock().map_err(|error| match error {
            TryLockError::WouldBlock => Error::Busy,
            TryLockError::Error(error) => Error::Io(error),
        })
    }

    #[cfg(unix)]
    pub(crate) fn unlock(&self) -> io::Result<()> {
        self.file.unlock()
    }

    pub(crate) fn size(&self) -> io::Result<u64> {
        Ok(self.file.metadata()?.len())
    }

    /// Sized, never allocated: the drive gives the file room as blocks are written.
    pub(crate) fn set_size(&self, size: u64) -> io::Result<()> {
        self.file.set_len(size)
    }

    #[cfg(unix)]
    pub(crate) fn identity(&self) -> io::Result<FileIdentity> {
        let meta = self.file.metadata()?;
        Ok(FileIdentity::new(meta.dev(), meta.ino()))
    }

    /// `None` on file systems that keep no creation time.
    pub(crate) fn created(&self) -> Option<Duration> {
        let created = self.file.metadata().ok()?.created().ok()?;
        created.duration_since(UNIX_EPOCH).ok()
    }

    /// Under `O_DIRECT`, a page-aligned buffer at a page-aligned offset.
    #[cfg(unix)]
    pub(crate) fn read_at(&self, buf: &mut [u8], offset: u64) -> io::Result<usize> {
        self.transfer(buf.len(), offset, |done, pos| {
            self.file.read_at(&mut buf[done..], pos)
        })
    }

    /// Under `O_DIRECT`, page-aligned bytes at a page-aligned offset.
    #[cfg(unix)]
    pub(crate) fn write_at(&self, bytes: &[u8], offset: u64) -> io::Result<usize> {
        let done = self.transfer(bytes.len(), offset, |done, pos| {
            self.file.write_at(&bytes[done..], pos)
        })?;
        if done != bytes.len() {
            return Err(io::ErrorKind::WriteZero.into());
        }
        Ok(done)
    }

    #[cfg(unix)]
    fn transfer(
        &self,
        len: usize,
        offset: u64,
        mut transfer: impl FnMut(usize, u64) -> io::Result<usize>,
    ) -> io::Result<usize> {
        let mut done = 0;
        while done < len {
            let pos = offset
                .checked_add(done as u64)
                .ok_or(io::ErrorKind::InvalidInput)?;
            match transfer(done, pos) {
                Err(err) if err.kind() == io::ErrorKind::Interrupted => continue,
                Err(err) => return Err(err),
                Ok(0) => break,
                Ok(n) => done += n,
            }
            // A short direct read at EOF can end inside a page. The next
            // transfer requires an aligned address and offset.
            if self.direct_io && !done.is_multiple_of(crate::PAGE_SIZE) {
                break;
            }
        }
        Ok(done)
    }

    /// On a file opened to append.
    pub(crate) fn append(&self, bytes: &[u8]) -> io::Result<()> {
        (&self.file).write_all(bytes)
    }

    /// Unknown or copy-on-write filesystems keep the full reservation for each overwrite.
    pub(crate) fn overwrites_allocate_blocks(&self) -> bool {
        #[cfg(target_os = "linux")]
        if let Ok(stat) = rustix::fs::fstatfs(&self.file) {
            const EXT4_SUPER_MAGIC: i128 = 0xef53;
            const XFS_SUPER_MAGIC: i128 = 0x5846_5342;
            let fs_type = i128::from(stat.f_type);
            return fs_type != EXT4_SUPER_MAGIC
                && fs_type != XFS_SUPER_MAGIC
                && fs_type != i128::from(libc::TMPFS_MAGIC);
        }
        true
    }

    /// What the file's drive has free for a writer that isn't root.
    #[cfg(unix)]
    pub(crate) fn free_bytes(&self) -> io::Result<u64> {
        let room = rustix::fs::fstatvfs(&self.file)?;
        Ok(room.f_bavail.saturating_mul(room.f_frsize))
    }

    pub(crate) fn try_clone(&self) -> io::Result<Self> {
        Ok(Self {
            file: self.file.try_clone()?,
            direct_io: self.direct_io,
        })
    }

    #[cfg(unix)]
    pub(crate) fn is_writable(&self) -> io::Result<bool> {
        let access = rustix::fs::fcntl_getfl(&self.file)?;
        Ok(access & OFlags::RWMODE == OFlags::RDWR)
    }
}

#[cfg(not(unix))]
impl OpenFile {
    pub(crate) fn identity(&self) -> io::Result<FileIdentity> {
        Err(io::ErrorKind::Unsupported.into())
    }

    pub(crate) fn read_at(&self, _buf: &mut [u8], _offset: u64) -> io::Result<usize> {
        Err(io::ErrorKind::Unsupported.into())
    }

    pub(crate) fn write_at(&self, _bytes: &[u8], _offset: u64) -> io::Result<usize> {
        Err(io::ErrorKind::Unsupported.into())
    }

    pub(crate) fn free_bytes(&self) -> io::Result<u64> {
        Err(io::ErrorKind::Unsupported.into())
    }
}

impl From<File> for OpenFile {
    fn from(file: File) -> Self {
        Self {
            file,
            direct_io: false,
        }
    }
}

#[cfg(unix)]
impl AsFd for OpenFile {
    fn as_fd(&self) -> BorrowedFd<'_> {
        self.file.as_fd()
    }
}

#[cfg(test)]
#[cfg(unix)]
mod tests {
    use std::os::unix::fs::symlink;

    use super::FileSystem;
    use super::OpenFile;
    use super::io;

    #[test]
    fn positioned_transfers_retry_interruptions_and_stop_at_eof() {
        let file = OpenFile::from(tempfile::tempfile().unwrap());
        let mut steps = [
            Err(io::ErrorKind::Interrupted.into()),
            Ok(2),
            Err(io::ErrorKind::Interrupted.into()),
            Ok(1),
            Ok(0),
        ]
        .into_iter();
        let mut offsets = Vec::new();
        let done = file
            .transfer(4, 7, |done, offset| {
                offsets.push((done, offset));
                steps.next().unwrap()
            })
            .unwrap();
        assert_eq!(done, 3);
        assert_eq!(offsets, [(0, 7), (0, 7), (2, 9), (2, 9), (3, 10)]);
        assert_eq!(file.write_at(b"abc", 7).unwrap(), 3);
        let mut buf = [0; 4];
        assert_eq!(file.read_at(&mut buf, 7).unwrap(), 3);
        assert_eq!(&buf, b"abc\0");
    }

    #[test]
    fn write_and_open_read_append_unlinks_symlink_instead_of_following_target() {
        let dir = tempfile::tempdir().unwrap();
        let victim = dir.path().join("victim.txt");
        let tmp_log = dir.path().join("t4.log.tmp");
        std::fs::write(&victim, b"untouched-victim").unwrap();
        symlink(&victim, &tmp_log).unwrap();

        let fs = FileSystem::default();
        let handle = fs
            .write_and_open_read_append(&tmp_log, b"compacted-base")
            .unwrap();
        handle.append(b"+tail").unwrap();

        assert_eq!(std::fs::read(&victim).unwrap(), b"untouched-victim");
        assert!(
            !std::fs::symlink_metadata(&tmp_log)
                .unwrap()
                .file_type()
                .is_symlink()
        );
        assert_eq!(std::fs::read(&tmp_log).unwrap(), b"compacted-base+tail");
    }
}
