use std::fs::File;

use crate::io::common::{CompletionEvent, SubmissionEntry};
use crate::io::io_task::FilePosition;

impl SubmissionEntry {
    /// Reports as an io_uring completion would: the byte count, or a negated errno.
    pub(crate) fn execute(&self, files: &[File]) -> CompletionEvent {
        let (user_data, result) = match *self {
            Self::Read {
                buf_ptr,
                buf_len,
                at,
                user_data,
            } => (
                user_data,
                Self::file(files, at).and_then(|file| {
                    // SAFETY: the backend loop keeps `buf_ptr` valid for `buf_len` bytes until
                    // this completes, and no Rust slice reference is created over uninitialized
                    // or shared-mapping pages.
                    unsafe { Self::read_at(file, buf_ptr, buf_len as usize, at.offset()) }
                }),
            ),
            Self::Write {
                buf_ptr,
                buf_len,
                at,
                user_data,
                ..
            } => {
                // SAFETY: the backend loop keeps the buffer alive and unchanged until this completes.
                let buf = unsafe { std::slice::from_raw_parts(buf_ptr, buf_len as usize) };
                (
                    user_data,
                    Self::file(files, at).and_then(|file| Self::write_at(file, buf, at.offset())),
                )
            }
        };
        let result = match result {
            Ok(n) => n as i32,
            // EIO (5) when the error carries no errno.
            Err(err) => -err.raw_os_error().unwrap_or(5),
        };
        CompletionEvent { user_data, result }
    }

    fn file(files: &[File], at: FilePosition) -> std::io::Result<&File> {
        files
            .get(at.file() as usize)
            .ok_or_else(|| std::io::Error::from_raw_os_error(libc::EBADF))
    }

    unsafe fn read_at(
        file: &File,
        buf_ptr: *mut u8,
        buf_len: usize,
        offset: u64,
    ) -> std::io::Result<usize> {
        use std::os::fd::AsRawFd;
        let offset = libc::off_t::try_from(offset)
            .map_err(|_| std::io::Error::from_raw_os_error(libc::EINVAL))?;
        loop {
            // SAFETY: caller guarantees `buf_ptr` is valid for `buf_len` writable bytes;
            // `file.as_raw_fd()` is a live descriptor.
            let n = unsafe { libc::pread(file.as_raw_fd(), buf_ptr.cast(), buf_len, offset) };
            if n >= 0 {
                return Ok(n as usize);
            }
            let err = std::io::Error::last_os_error();
            if err.kind() != std::io::ErrorKind::Interrupted {
                return Err(err);
            }
        }
    }

    fn write_at(file: &File, buf: &[u8], offset: u64) -> std::io::Result<usize> {
        use std::os::unix::fs::FileExt;
        file.write_at(buf, offset)
    }
}
