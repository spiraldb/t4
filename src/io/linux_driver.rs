use std::io;

use super::backend_loop::BackendLoop;
use super::backend_loop::CompletionEvent;
use super::backend_loop::IoDriver;
use super::backend_loop::SubmissionEntry;
use super::error::Result;
use super::file_system::OpenFile;
use super::generic::GenericIoDriver;
use super::io_task::WorkerRequest;
use super::io_uring::UringDriver;
use super::io_worker::SubmissionWake;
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
            )?))),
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

    fn submit_or_wait(&mut self, request_rx: &Receiver<WorkerRequest>) -> Result<()> {
        match self {
            Self::Uring(driver) => driver.submit_or_wait(request_rx),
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

    fn wait_for_progress(&mut self, request_rx: Option<&Receiver<WorkerRequest>>) -> Result<()> {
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
) -> Result<(BackendLoop<LinuxIoDriver>, SubmissionWake)> {
    let driver = LinuxIoDriver::new(files, queue_depth)?;
    let (effective_depth, wake) = match &driver {
        LinuxIoDriver::Uring(driver) => (driver.queue_depth(), SubmissionWake::new(driver.bell())),
        LinuxIoDriver::Generic(_) => (queue_depth as usize, SubmissionWake::default()),
    };
    Ok((BackendLoop::new(effective_depth, rx, driver), wake))
}

#[cfg(test)]
mod tests {
    use std::num::NonZeroU32;

    use super::*;
    use crate::io::error as io_error;
    use crate::io::io_worker::IoWorker;

    #[test]
    fn selects_uring_on_supported_host() {
        let driver = LinuxIoDriver::new(vec![tempfile::tempfile().unwrap().into()], 1);
        assert!(matches!(driver, Ok(LinuxIoDriver::Uring(_))));
    }

    #[test]
    fn worker_reports_the_depth_after_reserving_the_uring_wake_slot() {
        for (requested, expected) in [
            (3, 3),
            (32_767, 32_767),
            (32_768, 32_767),
            (u32::MAX, 32_767),
        ] {
            let worker = IoWorker::new(
                NonZeroU32::new(requested).unwrap(),
                vec![tempfile::tempfile().unwrap().into()],
            )
            .unwrap();
            assert_eq!(worker.queue_depth().get(), expected);
        }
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
                matches!(setup(errno), Err(io_error::Error::Io(err)) if err.raw_os_error() == Some(errno))
            );
        }
    }
}
