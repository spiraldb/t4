use std::io;

use super::backend_loop::{BackendLoop, CompletionEvent, IoDriver, SubmissionEntry};
use super::error::Result;
use super::file_system::OpenFile;
use super::generic::GenericIoDriver;
use super::io_task::WorkerRequest;
use super::io_uring::UringDriver;
use super::sync::mpsc::Receiver;

pub(super) enum LinuxIoDriver {
    Uring(Box<UringDriver>),
    Generic(GenericIoDriver),
}

impl LinuxIoDriver {
    fn new(files: Vec<OpenFile>, queue_depth: u32) -> Result<Self> {
        Self::new_with(files, queue_depth, UringDriver::build_ring(queue_depth))
    }

    fn new_with(
        files: Vec<OpenFile>,
        queue_depth: u32,
        ring: io::Result<io_uring::IoUring>,
    ) -> Result<Self> {
        match ring {
            Ok(ring) => Ok(Self::Uring(Box::new(UringDriver::with_ring(
                ring,
                files,
                queue_depth,
            )))),
            Err(err) if Self::is_io_uring_unavailable(&err) => {
                GenericIoDriver::new(files, queue_depth as usize).map(Self::Generic)
            }
            Err(err) => Err(err.into()),
        }
    }

    fn is_io_uring_unavailable(err: &io::Error) -> bool {
        // Propagate pre-5.12 RLIMIT_MEMLOCK ENOMEM to avoid a silent fallback on real OOM.
        matches!(err.raw_os_error(), Some(libc::EPERM | libc::ENOSYS))
    }
}

impl IoDriver for LinuxIoDriver {
    fn available_submission_slots(&mut self) -> usize {
        match self {
            Self::Uring(driver) => driver.available_submission_slots(),
            Self::Generic(driver) => driver.available_submission_slots(),
        }
    }

    fn is_direct_io(&self, file_index: u32) -> bool {
        match self {
            Self::Uring(driver) => driver.is_direct_io(file_index),
            Self::Generic(driver) => driver.is_direct_io(file_index),
        }
    }

    fn push(&mut self, entry: SubmissionEntry) -> Result<()> {
        match self {
            Self::Uring(driver) => driver.push(entry),
            Self::Generic(driver) => driver.push(entry),
        }
    }

    fn submit(&mut self) -> Result<()> {
        match self {
            Self::Uring(driver) => driver.submit(),
            Self::Generic(driver) => driver.submit(),
        }
    }

    fn unsubmitted(&mut self) -> usize {
        match self {
            Self::Uring(driver) => driver.unsubmitted(),
            Self::Generic(driver) => driver.unsubmitted(),
        }
    }

    fn pop_completion(&mut self) -> Option<CompletionEvent> {
        match self {
            Self::Uring(driver) => driver.pop_completion(),
            Self::Generic(driver) => driver.pop_completion(),
        }
    }

    fn wait_for_progress(&mut self, request_rx: Option<&Receiver<WorkerRequest>>) {
        match self {
            Self::Uring(driver) => driver.wait_for_progress(request_rx),
            Self::Generic(driver) => driver.wait_for_progress(request_rx),
        }
    }
}

pub(super) fn new_backend(
    files: Vec<OpenFile>,
    queue_depth: u32,
    rx: Receiver<WorkerRequest>,
) -> Result<BackendLoop<LinuxIoDriver>> {
    let driver = LinuxIoDriver::new(files, queue_depth)?;
    Ok(BackendLoop::new(queue_depth as usize, rx, driver))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn selects_uring_on_supported_host() {
        let driver = LinuxIoDriver::new(vec![tempfile::tempfile().unwrap().into()], 1);
        assert!(matches!(driver, Ok(LinuxIoDriver::Uring(_))));
    }

    #[test]
    fn only_unavailable_errors_select_the_generic_driver() {
        let setup =
            |errno| LinuxIoDriver::new_with(vec![], 1, Err(io::Error::from_raw_os_error(errno)));
        for errno in [libc::EPERM, libc::ENOSYS] {
            assert!(matches!(setup(errno), Ok(LinuxIoDriver::Generic(_))));
        }
        for errno in [libc::ENOMEM, libc::EINVAL] {
            assert!(
                matches!(setup(errno), Err(crate::io::error::Error::Io(err)) if err.raw_os_error() == Some(errno))
            );
        }
    }
}
