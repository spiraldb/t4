#![expect(
    clippy::cast_possible_truncation,
    reason = "The test fixtures use bounded ranges and low bytes for data patterns."
)]
#[cfg(not(feature = "shuttle"))]
use std::sync::atomic::AtomicUsize;
#[cfg(not(feature = "shuttle"))]
use std::sync::atomic::Ordering;
#[cfg(not(feature = "shuttle"))]
use std::sync::mpsc as std_mpsc;

use futures_util::stream;
#[cfg(not(feature = "shuttle"))]
use pollster::block_on;

#[cfg(not(feature = "shuttle"))]
use super::super::test_support::CountingWaker;
#[cfg(not(feature = "shuttle"))]
use super::super::test_support::ManualGate;
use super::*;
#[cfg(not(feature = "shuttle"))]
use crate::cache::ChunkId;
#[cfg(not(feature = "shuttle"))]
use crate::cache::policy::Admit;
#[cfg(not(feature = "shuttle"))]
use crate::cache::policy::BlockRead;
#[cfg(not(feature = "shuttle"))]
use crate::cache::policy::BlockWrite;
#[cfg(not(feature = "shuttle"))]
use crate::cache::policy::DiskHit;
#[cfg(not(feature = "shuttle"))]
use crate::cache::policy::FetchRuns;
#[cfg(not(feature = "shuttle"))]
use crate::cache::policy::FixedPlacementPolicy;
#[cfg(not(feature = "shuttle"))]
use crate::cache::policy::Io;
#[cfg(not(feature = "shuttle"))]
use crate::cache::policy::IoEvent;
#[cfg(not(feature = "shuttle"))]
use crate::cache::policy::LocatedRead;
#[cfg(not(feature = "shuttle"))]
use crate::cache::policy::MemoryVictim;
#[cfg(not(feature = "shuttle"))]
use crate::cache::policy::PlacementPolicy;
#[cfg(not(feature = "shuttle"))]
use crate::cache::policy::ReadPlan;
#[cfg(not(feature = "shuttle"))]
use crate::cache::policy::ReadPolicy;
#[cfg(not(feature = "shuttle"))]
use crate::cache::policy::Tier;
use crate::io::sync::Mutex;

#[cfg(feature = "shuttle")]
mod bypass;
#[cfg(unix)]
mod invalidate;
#[cfg(not(feature = "shuttle"))]
mod reads;
#[cfg(not(feature = "shuttle"))]
mod timeouts;
mod write_through;

type GetHandler =
    Box<dyn Fn(&str, Option<&str>, Range<u64>) -> RemoteResult<RemoteByteStream> + Send + Sync>;

#[cfg_attr(feature = "shuttle", allow(dead_code))]
#[derive(Clone, Debug, PartialEq, Eq)]
struct RecordedGet {
    path: String,
    version: Option<String>,
    range: Range<u64>,
}

/// Configurable [`RemoteStorage`] test double shared across `remote` unit, shutdown, and shuttle
/// tests.
pub(super) struct TestStorage {
    gets: Mutex<Vec<RecordedGet>>,
    handler: GetHandler,
}

impl TestStorage {
    fn new(
        handler: impl Fn(&str, Option<&str>, Range<u64>) -> RemoteResult<RemoteByteStream>
        + Send
        + Sync
        + 'static,
    ) -> Arc<Self> {
        Arc::new(Self {
            gets: Mutex::new(Vec::new()),
            handler: Box::new(handler),
        })
    }

    #[cfg(not(feature = "shuttle"))]
    pub(super) fn bytes(data: Bytes) -> Arc<Self> {
        Self::new(move |_, _, range| {
            let slice = data.slice(range.start as usize..range.end as usize);
            Ok(Box::pin(stream::iter([Ok(slice)])))
        })
    }

    #[cfg(feature = "shuttle")]
    fn split_bytes(data: Bytes) -> Arc<Self> {
        Self::new(move |_, _, range| {
            let slice = data.slice(range.start as usize..range.end as usize);
            let mid = slice.len() / 2;
            Ok(Box::pin(stream::iter([
                Ok(slice.slice(..mid)),
                Ok(slice.slice(mid..)),
            ])))
        })
    }

    #[cfg(not(feature = "shuttle"))]
    fn versioned_table() -> Arc<Self> {
        Self::new(|path, version, range| {
            let data: &[u8] = match (path, version) {
                ("file", None) => b"abcd",
                ("file", Some("")) => b"efgh",
                ("file", Some("\0")) => b"mnop",
                ("file", Some("v1")) => b"ijkl",
                ("other", None) => b"1234",
                ("other", Some("\0")) => b"5678",
                ("", None) => b"qrst",
                ("", Some("")) => b"uvwx",
                _ => return Err("unknown version".into()),
            };
            let slice = &data[range.start as usize..range.end as usize];
            let mid = slice.len() / 2;
            Ok(Box::pin(stream::iter([
                Ok(Bytes::copy_from_slice(&slice[..mid])),
                Ok(Bytes::copy_from_slice(&slice[mid..])),
            ])))
        })
    }

    #[cfg(not(feature = "shuttle"))]
    fn gated_sequence(
        data: Bytes,
        gates: impl IntoIterator<Item = Option<Arc<ManualGate>>>,
    ) -> Arc<Self> {
        let gates = Mutex::new(gates.into_iter().collect::<std::collections::VecDeque<_>>());
        Self::new(move |_, _, range| {
            let slice = data.slice(range.start as usize..range.end as usize);
            let gate = gates.lock().unwrap().pop_front().flatten();
            if let Some(gate) = gate {
                return Ok(Box::pin(stream::unfold(Some(slice), move |pending| {
                    let gate = Arc::clone(&gate);
                    async move {
                        let bytes = pending?;
                        gate.wait().await;
                        Some((Ok(bytes), None))
                    }
                })));
            }
            Ok(Box::pin(stream::iter([Ok(slice)])))
        })
    }

    #[cfg(not(feature = "shuttle"))]
    fn stall_first(data: Bytes, first_gate: Arc<ManualGate>) -> Arc<Self> {
        Self::gated_sequence(data, [Some(first_gate)])
    }

    #[cfg(not(feature = "shuttle"))]
    fn scripted_chunks(chunks: Arc<Mutex<Vec<Bytes>>>, polls: Arc<AtomicUsize>) -> Arc<Self> {
        Self::new(move |_, _, _| {
            let chunks = std::mem::take(&mut *chunks.lock().unwrap());
            let polls = Arc::clone(&polls);
            Ok(Box::pin(stream::unfold(
                chunks.into_iter(),
                move |mut iter| {
                    let polls = Arc::clone(&polls);
                    async move {
                        let chunk = iter.next()?;
                        polls.fetch_add(1, Ordering::Relaxed);
                        Some((Ok(chunk), iter))
                    }
                },
            )))
        })
    }

    #[cfg(not(feature = "shuttle"))]
    fn multi_piece_gated(
        data: Bytes,
        gate: (std_mpsc::Sender<()>, std_mpsc::Receiver<()>),
    ) -> Arc<Self> {
        let gate = Mutex::new(Some(gate));
        Self::new(move |_, _, range| {
            let mut rest = data.slice(range.start as usize..range.end as usize);
            let first = rest.split_to(8193.min(rest.len()));
            let second = rest.split_to(8192.min(rest.len()));
            let third = rest;
            let gate = gate.lock().unwrap().take();
            Ok(Box::pin(stream::unfold(
                (vec![first, second, third].into_iter(), 0usize, gate),
                |(mut pieces, index, mut gate)| async move {
                    if index == 1
                        && let Some((landed_first, release)) = gate.take()
                    {
                        landed_first.send(()).unwrap();
                        let _ = release.recv();
                    }
                    let piece = pieces.next()?;
                    Some((Ok(piece), (pieces, index + 1, gate)))
                },
            )))
        })
    }

    fn builder(self: &Arc<Self>) -> CacheBuilder<RemoteCache> {
        RemoteCache::builder(Arc::<TestStorage>::clone(self)).with_memory_capacity(8 << 20)
    }

    #[cfg(all(unix, not(feature = "shuttle")))]
    fn disk_builder(self: &Arc<Self>, dir: &tempfile::TempDir) -> CacheBuilder<RemoteCache> {
        self.builder()
            .with_disk_file(dir.path().join("cache"), 8 << 20)
            .with_log_file(dir.path().join("log"))
    }

    pub(super) fn get_count(&self) -> usize {
        self.gets.lock().unwrap().len()
    }

    #[cfg(not(feature = "shuttle"))]
    fn recorded_versions(&self) -> Vec<(String, Option<String>)> {
        self.gets
            .lock()
            .unwrap()
            .iter()
            .map(|g| (g.path.clone(), g.version.clone()))
            .collect()
    }

    #[cfg(not(feature = "shuttle"))]
    fn recorded_ranges(&self) -> Vec<(String, Range<u64>)> {
        self.gets
            .lock()
            .unwrap()
            .iter()
            .map(|g| (g.path.clone(), g.range.clone()))
            .collect()
    }
}

#[async_trait]
impl RemoteStorage for TestStorage {
    async fn get(
        &self,
        path: &str,
        version: Option<&str>,
        range: Range<u64>,
    ) -> RemoteResult<RemoteByteStream> {
        self.gets.lock().unwrap().push(RecordedGet {
            path: path.to_owned(),
            version: version.map(str::to_owned),
            range: range.clone(),
        });
        (self.handler)(path, version, range)
    }
}
