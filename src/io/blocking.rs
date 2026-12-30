use std::os::fd::RawFd;

use crate::io::backend_loop::CompletionEvent;
use crate::io::backend_loop::SubmissionEntry;
use crate::io::file_system::OpenFile;
use crate::io::io_task::FilePosition;

impl SubmissionEntry {
    /// One transfer returns a byte count or a negated errno, as in `io_uring`.
    /// Only `EINTR` retries here. `BackendLoop` resumes partial transfers.
    #[expect(
        clippy::cast_possible_truncation,
        reason = "The I/O completion ABI uses a signed 32-bit byte count."
    )]
    pub(crate) fn execute(&self, files: &[OpenFile]) -> CompletionEvent {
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
            } => (
                user_data,
                Self::file(files, at).and_then(|file| {
                    // SAFETY: The backend owns the readable pages until this transfer ends.
                    unsafe { Self::write_at(file, buf_ptr, buf_len as usize, at.offset()) }
                }),
            ),
        };
        let result = match result {
            Ok(n) => n as i32,
            // EIO (5) when the error carries no errno.
            Err(err) => -err.raw_os_error().unwrap_or(libc::EIO),
        };
        CompletionEvent { user_data, result }
    }

    fn file(files: &[OpenFile], at: FilePosition) -> std::io::Result<&OpenFile> {
        files
            .get(at.file() as usize)
            .ok_or_else(|| std::io::Error::from_raw_os_error(libc::EBADF))
    }

    unsafe fn read_at(
        file: &OpenFile,
        buf_ptr: *mut u8,
        buf_len: usize,
        offset: u64,
    ) -> std::io::Result<usize> {
        Self::transfer(file, offset, |fd, pos| {
            // SAFETY: The caller supplies buf_len writable bytes. The file owns fd.
            unsafe { libc::pread(fd, buf_ptr.cast(), buf_len, pos) }
        })
    }

    unsafe fn write_at(
        file: &OpenFile,
        buf_ptr: *const u8,
        buf_len: usize,
        offset: u64,
    ) -> std::io::Result<usize> {
        Self::transfer(file, offset, |fd, pos| {
            // SAFETY: The caller supplies buf_len readable bytes. The file owns fd.
            unsafe { libc::pwrite(fd, buf_ptr.cast(), buf_len, pos) }
        })
    }

    fn transfer(
        file: &OpenFile,
        offset: u64,
        mut syscall: impl FnMut(RawFd, libc::off_t) -> libc::ssize_t,
    ) -> std::io::Result<usize> {
        use std::os::fd::AsFd;
        use std::os::fd::AsRawFd;
        let fd = file.as_fd().as_raw_fd();
        let pos = libc::off_t::try_from(offset)
            .map_err(|_| std::io::Error::from_raw_os_error(libc::EINVAL))?;
        Self::retry_eintr(|| {
            let n = syscall(fd, pos);
            if n >= 0 {
                Ok(n as usize)
            } else {
                Err(std::io::Error::last_os_error())
            }
        })
    }

    fn retry_eintr(mut transfer: impl FnMut() -> std::io::Result<usize>) -> std::io::Result<usize> {
        loop {
            match transfer() {
                Err(err) if err.kind() == std::io::ErrorKind::Interrupted => continue,
                other => return other,
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::io;

    use super::*;

    #[test]
    fn transfer_returns_zero_and_short_counts_without_a_second_syscall() {
        let file = OpenFile::from(tempfile::tempfile().unwrap());
        for count in [0, 137] {
            let mut result = Some(count);
            let n = SubmissionEntry::transfer(&file, 4096, |_, pos| {
                assert_eq!(pos, 4096);
                result
                    .take()
                    .expect("only the backend can resume a transfer")
            })
            .unwrap();
            assert_eq!(n, count as usize);
        }
        let err = SubmissionEntry::transfer(&file, u64::MAX, |_, _| unreachable!()).unwrap_err();
        assert_eq!(err.raw_os_error(), Some(libc::EINVAL));
    }

    #[test]
    fn retry_eintr_retries_interrupted_and_returns_single_transfer_result() {
        let mut steps = [
            Err(io::Error::from(io::ErrorKind::Interrupted)),
            Err(io::Error::from(io::ErrorKind::Interrupted)),
            Ok(137),
            Ok(999),
        ]
        .into_iter();
        assert_eq!(
            SubmissionEntry::retry_eintr(|| steps.next().unwrap()).unwrap(),
            137
        );
        assert_eq!(steps.next().unwrap().unwrap(), 999);

        assert_eq!(SubmissionEntry::retry_eintr(|| Ok(0)).unwrap(), 0);
        let err = SubmissionEntry::retry_eintr(|| Err(io::Error::from_raw_os_error(libc::EIO)))
            .unwrap_err();
        assert_eq!(err.raw_os_error(), Some(libc::EIO));
    }
}
