use std::io;
use std::os::fd::{AsFd, AsRawFd};

use io_uring::{EnterFlags, IoUring, opcode, squeue, types};

use crate::io::backend_loop::{BackendLoop, CompletionEvent, IoDriver, SubmissionEntry};
use crate::io::error::{Error, Result};
use crate::io::file_system::OpenFile;
use crate::io::io_task::{FilePosition, WorkerRequest};
use crate::io::sync::mpsc;

pub(crate) struct UringDriver {
    ring: IoUring,
    files: Box<[OpenFile]>,
    /// True when every file uses `O_DIRECT` (regular block-backed cache files, never pipes),
    /// permitting saturated backpressure waits to coalesce completions (`min_complete > 1`).
    all_direct_io: bool,
    /// Requested queue depth cap (`ring.submission().capacity()` rounds up to a power of two).
    queue_depth: usize,
    /// Pushed but not reaped, capped by `queue_depth` and SQ size so completions fit the CQ.
    in_flight: usize,
}

impl UringDriver {
    fn new(files: Vec<OpenFile>, queue_depth: u32) -> Result<Self> {
        let ring = Self::build_ring(queue_depth)?;
        let sq_capacity = ring.params().sq_entries() as usize;
        let all_direct_io = !files.is_empty() && files.iter().all(OpenFile::is_direct_io);
        Ok(Self {
            ring,
            files: files.into_boxed_slice(),
            all_direct_io,
            queue_depth: (queue_depth as usize).min(sq_capacity),
            in_flight: 0,
        })
    }

    /// `IoWorker` builds, submits to, reaps from, and drops the ring on one thread, so
    /// `SINGLE_ISSUER | DEFER_TASKRUN` eliminates cross-CPU `task_work` reschedule IPIs without
    /// spawning a second polling core (`SQPOLL`). Falls back cleanly on older Linux kernels.
    fn build_ring(queue_depth: u32) -> io::Result<IoUring> {
        let attempts: &[fn(&mut io_uring::Builder)] = &[
            |builder| {
                builder
                    .setup_single_issuer()
                    .setup_defer_taskrun()
                    .setup_taskrun_flag()
                    .setup_no_sqarray()
                    .setup_submit_all();
            },
            |builder| {
                builder
                    .setup_single_issuer()
                    .setup_defer_taskrun()
                    .setup_taskrun_flag()
                    .setup_submit_all();
            },
            |builder| {
                builder
                    .setup_coop_taskrun()
                    .setup_taskrun_flag()
                    .setup_submit_all();
            },
        ];
        for configure in attempts {
            let mut builder = IoUring::builder();
            configure(&mut builder);
            match builder.build(queue_depth) {
                Ok(ring) => return Ok(ring),
                Err(err) if err.raw_os_error() == Some(libc::EINVAL) => continue,
                Err(err) => return Err(err),
            }
        }
        IoUring::new(queue_depth)
    }

    fn fd(&self, at: FilePosition) -> Result<types::Fd> {
        let file = self
            .files
            .get(at.file() as usize)
            .ok_or(Error::InvalidArgument(
                "an I/O names a file the worker hasn't",
            ))?;
        Ok(types::Fd(file.as_fd().as_raw_fd()))
    }

    fn build_sqe(&self, entry: SubmissionEntry) -> Result<squeue::Entry> {
        Ok(match entry {
            SubmissionEntry::Read {
                buf_ptr,
                buf_len,
                at,
                user_data,
            } => opcode::Read::new(self.fd(at)?, buf_ptr, buf_len)
                .offset(at.offset())
                .build()
                .user_data(user_data),
            SubmissionEntry::Write {
                buf_ptr,
                buf_len,
                at,
                user_data,
            } => opcode::Write::new(self.fd(at)?, buf_ptr, buf_len)
                .offset(at.offset())
                .build()
                .user_data(user_data),
        })
    }

    /// Under `DEFER_TASKRUN` / `COOP_TASKRUN + TASKRUN_FLAG`, completed async work stays deferred
    /// until `io_uring_enter(..., IORING_ENTER_GETEVENTS)`. Passes `to_submit = 0` so draining
    /// completions (especially during `fail_all`) never submits queued SQEs whose buffers may be
    /// dropped as unsubmitted.
    fn flush_taskrun(&mut self) -> bool {
        if self.ring.submission().taskrun() {
            // SAFETY: `to_submit = 0`, `min_complete = 0`, `arg = None` (NULL), and `GETEVENTS`
            // only runs deferred completion task work without consuming any queued SQE.
            let _ = unsafe {
                self.ring.submitter().enter::<libc::sigset_t>(
                    0,
                    0,
                    EnterFlags::GETEVENTS.bits(),
                    None,
                )
            };
            true
        } else {
            false
        }
    }
}

impl IoDriver for UringDriver {
    fn available_submission_slots(&mut self) -> usize {
        self.queue_depth.saturating_sub(self.in_flight)
    }

    fn is_direct_io(&self, file_index: u32) -> bool {
        self.files
            .get(file_index as usize)
            .is_some_and(OpenFile::is_direct_io)
    }

    fn push(&mut self, entry: SubmissionEntry) -> Result<()> {
        if self.available_submission_slots() == 0 {
            return Err(Error::Io(std::io::Error::new(
                std::io::ErrorKind::WouldBlock,
                "submission queue is full",
            )));
        }
        let sqe = self.build_sqe(entry)?;
        let mut sq = self.ring.submission();
        // SAFETY: `BackendLoop` keeps each operation's `InflightRequest` (and its `AlignedBuf` /
        // `OutputMemory` backing pages) alive and untouched until the matching CQE is reaped, and
        // `BackendLoop::drop` drains every submitted operation even on unwind. Every `fd` belongs
        // to `self.files`, which outlives `self.ring` and all submitted operations.
        unsafe {
            sq.push(&sqe).map_err(|_| {
                Error::Io(std::io::Error::new(
                    std::io::ErrorKind::WouldBlock,
                    "submission queue is full",
                ))
            })?;
        }
        self.in_flight += 1;
        Ok(())
    }

    fn submit(&mut self) -> Result<()> {
        while !self.ring.submission().is_empty() {
            match self.ring.submit() {
                Ok(0) => {
                    return Err(Error::Io(io::Error::new(
                        io::ErrorKind::WriteZero,
                        "io_uring submitted 0 queued SQEs",
                    )));
                }
                Ok(_) => {}
                Err(err) if err.kind() == io::ErrorKind::Interrupted => continue,
                Err(err) => return Err(err.into()),
            }
        }
        Ok(())
    }

    /// SQEs still queued in the submission ring that the kernel has not consumed (including after
    /// a short or failed `submit`).
    fn unsubmitted(&mut self) -> usize {
        self.ring.submission().len()
    }

    fn pop_completion(&mut self) -> Option<CompletionEvent> {
        let mut cqe = self.ring.completion().next();
        if cqe.is_none() && self.flush_taskrun() {
            cqe = self.ring.completion().next();
        }
        let cqe = cqe?;
        self.in_flight -= 1;
        Some(CompletionEvent {
            user_data: cqe.user_data(),
            result: cqe.result(),
        })
    }

    /// Busy-waits while low-depth kernel I/O is actively in flight (`< max(queue_depth / 2, 16)`):
    /// flushes deferred task work when pending, else hints the CPU spin loop so point reads avoid
    /// wakeup latency. When `request_rx.is_none()` (ring full or teardown drain) or at least half
    /// of an `O_DIRECT` ring (`>= 16` submitted ops) is already queued in the block layer after
    /// draining ready channel requests, blocks in `io_uring_enter` (`to_submit = 0, GETEVENTS`)
    /// and coalesces `(kernel_in_flight / 8).clamp(1, 8)` completions so a transient refill dip
    /// below `queue_depth` cannot drop out of batched `GETEVENTS` into 100% userspace spin.
    fn wait_for_progress(&mut self, request_rx: Option<&mpsc::Receiver<WorkerRequest>>) {
        let unsubmitted = self.unsubmitted();
        let kernel_in_flight = self.in_flight.saturating_sub(unsubmitted);
        let saturated_direct_io =
            self.all_direct_io && kernel_in_flight >= (self.queue_depth / 2).max(16);
        if (request_rx.is_none() || saturated_direct_io) && kernel_in_flight > 0 {
            if self.ring.completion().is_empty() {
                let min_complete = if self.all_direct_io {
                    (kernel_in_flight / 8).clamp(1, 8) as u32
                } else {
                    1
                };
                // SAFETY: `to_submit = 0` never submits unsubmitted SQEs queued in the SQ ring;
                // `min_complete <= kernel_in_flight` with `GETEVENTS` runs deferred task work and
                // parks in the kernel until `min_complete` already-submitted operations complete
                // (or a signal interrupts the wait).
                let _ = unsafe {
                    self.ring.submitter().enter::<libc::sigset_t>(
                        0,
                        min_complete,
                        EnterFlags::GETEVENTS.bits(),
                        None,
                    )
                };
            }
            return;
        }
        if !self.flush_taskrun() {
            std::hint::spin_loop();
        }
    }
}

pub(crate) fn new_backend(
    files: Vec<OpenFile>,
    queue_depth: u32,
    rx: mpsc::Receiver<WorkerRequest>,
) -> Result<BackendLoop<UringDriver>> {
    let driver = UringDriver::new(files, queue_depth)?;
    Ok(BackendLoop::new(queue_depth as usize, rx, driver))
}

#[cfg(test)]
mod tests {
    use std::fs::File;

    use super::*;
    use crate::PAGE_SIZE_NZ_U32;
    use crate::io::aligned_buf::AlignedBuf;

    #[test]
    fn a_slot_frees_once_its_completion_is_reaped() {
        let mut driver = UringDriver::new(vec![tempfile::tempfile().unwrap().into()], 1).unwrap();
        let mut buf = AlignedBuf::new_zeroed(PAGE_SIZE_NZ_U32).unwrap();
        let read = SubmissionEntry::Read {
            buf_ptr: buf.as_mut_ptr(),
            buf_len: buf.len_u32(),
            at: FilePosition::new(0, 0),
            user_data: 7,
        };
        driver.push(read).unwrap();
        driver.submit().unwrap();
        assert_eq!(driver.available_submission_slots(), 0, "taken, not reaped");
        let completion = std::iter::repeat_with(|| driver.pop_completion())
            .find_map(|completion| completion)
            .unwrap();
        assert_eq!(completion.user_data, 7);
        assert_eq!(driver.available_submission_slots(), 1);
    }

    #[test]
    fn non_power_of_two_queue_depth_caps_available_slots_below_rounded_ring_capacity() {
        let mut driver = UringDriver::new(vec![tempfile::tempfile().unwrap().into()], 65).unwrap();
        assert!(driver.ring.submission().capacity() >= 128);
        assert_eq!(driver.available_submission_slots(), 65);
    }

    #[test]
    fn writes_in_a_batch_submit_independently_across_files() {
        let first_file = tempfile::NamedTempFile::new().unwrap();
        let second_file = tempfile::NamedTempFile::new().unwrap();
        let read_only = File::open(first_file.path()).unwrap().into();
        let read_write = File::options()
            .read(true)
            .write(true)
            .open(second_file.path())
            .unwrap()
            .into();
        let mut driver = UringDriver::new(vec![read_only, read_write], 4).unwrap();
        let mut first = AlignedBuf::new_zeroed(PAGE_SIZE_NZ_U32).unwrap();
        first.as_mut_slice()[..5].copy_from_slice(b"first");
        let mut second = AlignedBuf::new_zeroed(PAGE_SIZE_NZ_U32).unwrap();
        second.as_mut_slice()[..6].copy_from_slice(b"second");

        driver
            .push(SubmissionEntry::Write {
                buf_ptr: first.as_ptr(),
                buf_len: first.len_u32(),
                at: FilePosition::new(0, 0),
                user_data: 1,
            })
            .unwrap();
        driver
            .push(SubmissionEntry::Write {
                buf_ptr: second.as_ptr(),
                buf_len: second.len_u32(),
                at: FilePosition::new(1, 0),
                user_data: 2,
            })
            .unwrap();
        driver.submit().unwrap();

        // Collect every completion before asserting so an unwind cannot drop an in-flight buffer.
        let mut completions = Vec::new();
        while completions.len() < 2 {
            if let Some(cqe) = driver.pop_completion() {
                completions.push((cqe.user_data, cqe.result));
            }
        }
        completions.sort_unstable_by_key(|&(user_data, _)| user_data);
        assert_eq!(completions[0], (1, -libc::EBADF));
        assert_eq!(completions[1], (2, second.len_u32() as i32));
        assert_eq!(driver.available_submission_slots(), 4);

        let mut read_back = AlignedBuf::new_zeroed(PAGE_SIZE_NZ_U32).unwrap();
        driver
            .push(SubmissionEntry::Read {
                buf_ptr: read_back.as_mut_ptr(),
                buf_len: read_back.len_u32(),
                at: FilePosition::new(1, 0),
                user_data: 3,
            })
            .unwrap();
        driver.submit().unwrap();
        let completion = std::iter::repeat_with(|| driver.pop_completion())
            .find_map(|completion| completion)
            .unwrap();
        assert_eq!(completion.user_data, 3);
        assert_eq!(completion.result, read_back.len_u32() as i32);
        assert_eq!(&read_back.as_slice()[..6], b"second");
    }

    #[test]
    fn progress_flushes_completions_without_submitting_queued_sqes() {
        use std::io::Write;
        use std::os::fd::FromRawFd;

        let mut fds = [0; 2];
        // SAFETY: `fds` is a valid 2-element output array for `pipe(2)`.
        assert_eq!(unsafe { libc::pipe(fds.as_mut_ptr()) }, 0);
        // SAFETY: `pipe(2)` returned two owned file descriptors.
        let read_end = unsafe { File::from_raw_fd(fds[0]) };
        // SAFETY: `pipe(2)` returned two owned file descriptors.
        let mut write_end = unsafe { File::from_raw_fd(fds[1]) };

        let mut driver = UringDriver::new(
            vec![read_end.into(), tempfile::tempfile().unwrap().into()],
            4,
        )
        .unwrap();
        let mut first = AlignedBuf::new_zeroed(PAGE_SIZE_NZ_U32).unwrap();
        let mut second = AlignedBuf::new_zeroed(PAGE_SIZE_NZ_U32).unwrap();

        driver
            .push(SubmissionEntry::Read {
                buf_ptr: first.as_mut_ptr(),
                buf_len: first.len_u32(),
                at: FilePosition::new(0, 0),
                user_data: 1,
            })
            .unwrap();
        driver.submit().unwrap();
        let unsubmitted_after_first = driver.unsubmitted();

        // Queue a second entry on a regular file without submitting it, as after a failed `submit()`.
        driver
            .push(SubmissionEntry::Read {
                buf_ptr: second.as_mut_ptr(),
                buf_len: second.len_u32(),
                at: FilePosition::new(1, 0),
                user_data: 2,
            })
            .unwrap();
        let unsubmitted_with_queued = driver.unsubmitted();

        // Writing to the pipe arms `IORING_SQ_TASKRUN` under `DEFER_TASKRUN` without completing inline.
        let write_result = write_end.write_all(b"hi");
        drop(write_end);

        let first_cqe = loop {
            driver.wait_for_progress(None);
            if let Some(cqe) = driver.pop_completion() {
                break cqe;
            }
        };
        let unsubmitted_after_flush = driver.unsubmitted();
        let premature_second = driver.pop_completion();

        // Submit and reap any remaining entry before asserting so an unwind cannot drop an in-flight buffer.
        let second_cqe = match premature_second {
            Some(cqe) => cqe,
            None => {
                driver.submit().unwrap();
                loop {
                    driver.wait_for_progress(None);
                    if let Some(cqe) = driver.pop_completion() {
                        break cqe;
                    }
                }
            }
        };

        write_result.unwrap();
        assert_eq!(unsubmitted_after_first, 0);
        assert_eq!(unsubmitted_with_queued, 1);
        assert_eq!(first_cqe.user_data, 1);
        assert_eq!(first_cqe.result, 2);
        assert_eq!(&first.as_slice()[..2], b"hi");
        assert_eq!(
            unsubmitted_after_flush, 1,
            "progress flush must not submit queued SQEs"
        );
        assert!(premature_second.is_none());
        assert_eq!(second_cqe.user_data, 2);
        assert_eq!(second_cqe.result, 0);
        assert_eq!(driver.available_submission_slots(), 4);
    }

    #[test]
    fn dropping_worker_releases_file_locks_immediately() {
        use crate::io::file_system::FileSystem;
        use crate::io::io_task::PageWrite;
        use crate::io::io_worker::IoWorker;
        use std::num::NonZeroU32;

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("locked.cache");
        let fs = FileSystem::default();

        for iteration in 0..32u8 {
            let file = fs.open_cache_file(&path, false).unwrap();
            file.try_lock().expect("lock must be free after drop");
            let worker = IoWorker::new(NonZeroU32::new(4).unwrap(), vec![file]).unwrap();

            let mut write_buf = AlignedBuf::new_zeroed(PAGE_SIZE_NZ_U32).unwrap();
            write_buf.as_mut_slice()[0] = iteration;
            pollster::block_on(
                worker
                    .write(vec![PageWrite {
                        buf: write_buf,
                        at: FilePosition::new(0, 0),
                    }])
                    .unwrap(),
            )
            .unwrap();

            let read_buf = AlignedBuf::new_zeroed(PAGE_SIZE_NZ_U32).unwrap();
            let read_buf =
                pollster::block_on(worker.read_exact_at(read_buf, FilePosition::new(0, 0)))
                    .unwrap();
            assert_eq!(read_buf.as_slice()[0], iteration);
            drop(worker);
        }
    }

    #[test]
    fn dropping_uring_driver_keeps_shared_file_lock_while_clone_lives() {
        use crate::io::file_system::FileSystem;

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("shared-lock.cache");
        let fs = FileSystem::default();

        let file = fs.open_cache_file(&path, false).unwrap();
        file.try_lock().unwrap();
        let headroom_clone = file.try_clone().unwrap();

        let driver = UringDriver::new(vec![file], 4).unwrap();
        drop(driver);

        let probe = fs.open_existing(&path, true).unwrap();
        assert!(
            matches!(probe.try_lock(), Err(Error::Busy)),
            "dropping UringDriver must not unlock a file still held by a live cache owner"
        );

        headroom_clone.unlock().unwrap();
        drop(headroom_clone);
        probe
            .try_lock()
            .expect("lock releases once the remaining owner descriptor unlocks and closes");
    }
}
