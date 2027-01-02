//! Defines fault injection policies, I/O completion ordering, and deterministic I/O counters.

#[cfg(any(test, feature = "unstable-sim", feature = "__verify"))]
use std::collections::VecDeque;
#[cfg(any(test, feature = "unstable-sim", feature = "__verify"))]
use std::io;

#[cfg(any(test, feature = "unstable-sim", feature = "__verify"))]
use super::LogAppendFault;

/// Controls the order in which pending simulated async disk I/Os complete when stepped.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum IoCompletionOrder {
    /// Completes in-flight I/Os in submission order.
    #[default]
    Fifo,
    /// Completes the most recently submitted in-flight I/O first.
    Lifo,
    /// Completes a uniformly sampled in-flight I/O with the simulation's seeded PRNG.
    SeededRandom,
}

#[cfg(any(test, feature = "unstable-sim", feature = "__verify"))]
/// This snapshot contains the cumulative I/O counters for a [`super::Simulation`].
///
/// The `unstable-sim` feature exposes this type.
/// It can change in minor releases without SemVer guarantees.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct SimIoStats {
    chunk_reads: u64,
    chunk_writes: u64,
    failed_chunk_writes: u64,
    log_appends: u64,
    bytes_read: u64,
    bytes_written: u64,
}

#[cfg(any(test, feature = "unstable-sim", feature = "__verify"))]
impl SimIoStats {
    /// This count includes successful and failed chunk reads.
    pub fn chunk_reads(self) -> u64 {
        self.chunk_reads
    }

    /// This count includes successful and failed chunk writes.
    pub fn chunk_writes(self) -> u64 {
        self.chunk_writes
    }

    /// This count includes write errors and zero-byte completions.
    /// The writer can resume a short write if it transfers at least one byte.
    pub fn failed_chunk_writes(self) -> u64 {
        self.failed_chunk_writes
    }

    /// This count includes all attempts to append to the persistence log.
    pub fn log_appends(self) -> u64 {
        self.log_appends
    }

    /// This method returns the total number of bytes that chunk reads transferred.
    pub fn bytes_read(self) -> u64 {
        self.bytes_read
    }

    /// This method returns the total number of bytes that chunk writes transferred.
    pub fn bytes_written(self) -> u64 {
        self.bytes_written
    }
}

#[cfg(any(test, feature = "unstable-sim", feature = "__verify"))]
#[derive(Clone, Copy, Debug)]
pub(crate) enum ChunkReadFault {
    Error(io::ErrorKind),
    ShortRead(usize),
}

#[cfg(any(test, feature = "unstable-sim", feature = "__verify"))]
#[derive(Clone, Copy, Debug)]
pub(crate) enum ChunkWriteFault {
    Error(io::ErrorKind),
    ShortWrite(usize),
}

#[cfg(any(test, feature = "unstable-sim", feature = "__verify"))]
#[derive(Debug, Default)]
pub(crate) struct FaultQueue {
    chunk_reads: VecDeque<ChunkReadFault>,
    chunk_writes: VecDeque<ChunkWriteFault>,
    log_appends: VecDeque<LogAppendFault>,
    stats: SimIoStats,
}

#[cfg(any(test, feature = "unstable-sim", feature = "__verify"))]
impl FaultQueue {
    pub(crate) fn push_chunk_read(&mut self, fault: ChunkReadFault) {
        self.chunk_reads.push_back(fault);
    }

    pub(crate) fn take_chunk_read(&mut self) -> Option<ChunkReadFault> {
        let fault = self.chunk_reads.pop_front();
        if matches!(fault, Some(ChunkReadFault::Error(_))) {
            self.record_chunk_read(0);
        }
        fault
    }

    pub(crate) fn push_chunk_write(&mut self, fault: ChunkWriteFault) {
        self.chunk_writes.push_back(fault);
    }

    pub(crate) fn take_chunk_write(&mut self) -> Option<ChunkWriteFault> {
        let fault = self.chunk_writes.pop_front();
        if matches!(fault, Some(ChunkWriteFault::Error(_))) {
            self.record_chunk_write(0);
        }
        fault
    }

    pub(crate) fn push_log_append(&mut self, fault: LogAppendFault) {
        self.log_appends.push_back(fault);
    }

    pub(crate) fn take_log_append(&mut self) -> Option<LogAppendFault> {
        self.stats.log_appends += 1;
        self.log_appends.pop_front()
    }

    pub(crate) fn record_chunk_read(&mut self, bytes: usize) {
        self.stats.chunk_reads += 1;
        self.stats.bytes_read += bytes as u64;
    }

    pub(crate) fn record_chunk_write(&mut self, bytes: usize) {
        self.stats.chunk_writes += 1;
        self.stats.failed_chunk_writes += u64::from(bytes == 0);
        self.stats.bytes_written += bytes as u64;
    }

    pub(crate) fn stats(&self) -> SimIoStats {
        self.stats
    }
}
