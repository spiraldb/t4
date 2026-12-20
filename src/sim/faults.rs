//! Fault injection policies, I/O completion ordering, and deterministic I/O counters.

use std::collections::VecDeque;
use std::io;

/// Controls the order in which pending simulated async disk I/Os complete when stepped.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum IoCompletionOrder {
    /// Complete in-flight I/Os in submission order.
    #[default]
    Fifo,
    /// Complete the most recently submitted in-flight I/O first.
    Lifo,
    /// Complete a uniformly sampled in-flight I/O using the simulation's seeded PRNG.
    SeededRandom,
}

/// Configurable simulated disk fault and ordering settings.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct DiskFaults {
    completion_order: IoCompletionOrder,
    free_space: Option<u64>,
}

impl DiskFaults {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn with_completion_order(mut self, order: IoCompletionOrder) -> Self {
        self.completion_order = order;
        self
    }

    pub fn with_free_space(mut self, bytes: Option<u64>) -> Self {
        self.free_space = bytes;
        self
    }

    pub fn completion_order(&self) -> IoCompletionOrder {
        self.completion_order
    }

    pub fn free_space(&self) -> Option<u64> {
        self.free_space
    }
}

/// Deterministic I/O counters accumulated by a [`super::Simulation`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct SimIoStats {
    chunk_reads: u64,
    chunk_writes: u64,
    log_appends: u64,
    bytes_read: u64,
    bytes_written: u64,
}

impl SimIoStats {
    pub fn chunk_reads(self) -> u64 {
        self.chunk_reads
    }

    pub fn chunk_writes(self) -> u64 {
        self.chunk_writes
    }

    pub fn log_appends(self) -> u64 {
        self.log_appends
    }

    pub fn bytes_read(self) -> u64 {
        self.bytes_read
    }

    pub fn bytes_written(self) -> u64 {
        self.bytes_written
    }
}

#[derive(Clone, Copy, Debug)]
pub(crate) enum ChunkReadFault {
    Error(io::ErrorKind),
    ShortRead(usize),
}

#[derive(Clone, Copy, Debug)]
pub(crate) enum LogAppendFault {
    Error(io::ErrorKind),
    Tear(usize),
}

#[derive(Debug, Default)]
pub(crate) struct FaultQueue {
    chunk_reads: VecDeque<ChunkReadFault>,
    chunk_writes: VecDeque<io::ErrorKind>,
    log_appends: VecDeque<LogAppendFault>,
    stats: SimIoStats,
}

impl FaultQueue {
    pub(crate) fn push_chunk_read(&mut self, fault: ChunkReadFault) {
        self.chunk_reads.push_back(fault);
    }

    pub(crate) fn take_chunk_read(&mut self) -> Option<ChunkReadFault> {
        self.chunk_reads.pop_front()
    }

    pub(crate) fn push_chunk_write(&mut self, kind: io::ErrorKind) {
        self.chunk_writes.push_back(kind);
    }

    pub(crate) fn take_chunk_write(&mut self) -> Option<io::ErrorKind> {
        self.chunk_writes.pop_front()
    }

    pub(crate) fn push_log_append(&mut self, fault: LogAppendFault) {
        self.log_appends.push_back(fault);
    }

    pub(crate) fn take_log_append(&mut self) -> Option<LogAppendFault> {
        self.log_appends.pop_front()
    }

    pub(crate) fn record_chunk_read(&mut self, bytes: usize) {
        self.stats.chunk_reads += 1;
        self.stats.bytes_read += bytes as u64;
    }

    pub(crate) fn record_chunk_write(&mut self, bytes: usize) {
        self.stats.chunk_writes += 1;
        self.stats.bytes_written += bytes as u64;
    }

    pub(crate) fn record_log_append(&mut self) {
        self.stats.log_appends += 1;
    }

    pub(crate) fn stats(&self) -> SimIoStats {
        self.stats
    }

    /// Maps an `io::ErrorKind` to a platform raw OS error code suitable for CQE encoding.
    pub(crate) fn raw_os_error(kind: io::ErrorKind) -> i32 {
        #[cfg(unix)]
        {
            match kind {
                io::ErrorKind::NotFound => libc::ENOENT,
                io::ErrorKind::PermissionDenied => libc::EACCES,
                io::ErrorKind::AlreadyExists => libc::EEXIST,
                io::ErrorKind::WouldBlock => libc::EAGAIN,
                io::ErrorKind::InvalidInput => libc::EINVAL,
                io::ErrorKind::TimedOut => libc::ETIMEDOUT,
                io::ErrorKind::Interrupted => libc::EINTR,
                io::ErrorKind::BrokenPipe => libc::EPIPE,
                io::ErrorKind::StorageFull => libc::ENOSPC,
                io::ErrorKind::Unsupported => libc::ENOTSUP,
                _ => libc::EIO,
            }
        }
        #[cfg(windows)]
        {
            match kind {
                io::ErrorKind::NotFound => 2,         // ERROR_FILE_NOT_FOUND
                io::ErrorKind::PermissionDenied => 5, // ERROR_ACCESS_DENIED
                io::ErrorKind::AlreadyExists => 183,  // ERROR_ALREADY_EXISTS
                io::ErrorKind::InvalidInput => 87,    // ERROR_INVALID_PARAMETER
                io::ErrorKind::BrokenPipe => 109,     // ERROR_BROKEN_PIPE
                io::ErrorKind::StorageFull => 112,    // ERROR_DISK_FULL
                _ => 1117,                            // ERROR_IO_DEVICE
            }
        }
        #[cfg(not(any(unix, windows)))]
        {
            let _ = kind;
            5
        }
    }

    pub(crate) fn enospc() -> io::Error {
        io::Error::from_raw_os_error(Self::raw_os_error(io::ErrorKind::StorageFull))
    }

    pub(crate) fn ebadf() -> io::Error {
        #[cfg(unix)]
        const CODE: i32 = libc::EBADF;
        #[cfg(windows)]
        const CODE: i32 = 6;
        #[cfg(not(any(unix, windows)))]
        const CODE: i32 = 9;
        io::Error::from_raw_os_error(CODE)
    }

    pub(crate) fn einval() -> io::Error {
        io::Error::from_raw_os_error(Self::raw_os_error(io::ErrorKind::InvalidInput))
    }
}
