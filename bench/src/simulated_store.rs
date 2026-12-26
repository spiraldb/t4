use std::collections::HashSet;
use std::fmt;
use std::num::{NonZeroU64, NonZeroUsize};
use std::ops::Range;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use async_trait::async_trait;
use bytes::Bytes;
use futures_util::future::ready;
use futures_util::stream::{self, BoxStream, StreamExt};
use object_store::path::Path;
use object_store::{
    CopyOptions, GetOptions, GetResult, GetResultPayload, ListResult, MultipartUpload, ObjectMeta,
    ObjectStore, PutMultipartOptions, PutOptions, PutPayload, PutResult,
};
use tokio::time::{Instant, sleep_until};

#[derive(Clone, Copy, Debug)]
struct PeriodicDelay {
    every_n: NonZeroU64,
    extra_delay: Duration,
}

impl PeriodicDelay {
    fn delay_for(self, request_number: u64) -> Duration {
        if request_number.is_multiple_of(self.every_n.get()) {
            self.extra_delay
        } else {
            Duration::ZERO
        }
    }
}

/// The link sends whole responses in turn, not shared as TCP would: short ones wait longer,
/// but the total, what a cache keeping the NIC busy meets, is the same.
#[derive(Clone, Copy, Debug)]
pub struct NetworkModel {
    first_byte: Duration,
    stream_bandwidth: u64,
    link_bandwidth: u64,
    piece_bytes: Option<NonZeroUsize>,
    tail_delay: Option<PeriodicDelay>,
    straggler: Option<PeriodicDelay>,
}

impl NetworkModel {
    pub fn new(first_byte: Duration, stream_bandwidth: u64, link_bandwidth: u64) -> Self {
        assert!(
            stream_bandwidth > 0 && link_bandwidth > 0,
            "a bandwidth is more than 0 bytes a second"
        );
        Self {
            first_byte,
            stream_bandwidth,
            link_bandwidth,
            piece_bytes: None,
            tail_delay: None,
            straggler: None,
        }
    }

    /// Splits each GET response body stream into `piece_bytes` chunks after arrival.
    #[must_use]
    pub fn with_piece_bytes(mut self, piece_bytes: NonZeroUsize) -> Self {
        self.piece_bytes = Some(piece_bytes);
        self
    }

    /// Adds a minor deterministic tail delay to every `every_n`-th non-straggler primary GET so
    /// adaptive quantile policies (`RaceStragglers::at(0.90)`) learn a trigger separated from the
    /// median timer-wheel tick without shifting `p50`.
    #[must_use]
    pub fn with_tail_delay(mut self, every_n: NonZeroU64, extra_delay: Duration) -> Self {
        self.tail_delay = Some(PeriodicDelay {
            every_n,
            extra_delay,
        });
        self
    }

    /// Adds `extra_delay` before delivering every `every_n`-th non-HEAD primary GET response.
    #[must_use]
    pub fn with_straggler_every(mut self, every_n: NonZeroU64, extra_delay: Duration) -> Self {
        self.straggler = Some(PeriodicDelay {
            every_n,
            extra_delay,
        });
        self
    }

    fn has_stragglers(&self) -> bool {
        self.straggler.is_some()
    }

    fn extra_delay(&self, request_number: u64) -> (Duration, bool) {
        if let Some(straggler) = self.straggler {
            let delay = straggler.delay_for(request_number);
            if !delay.is_zero() {
                return (delay, true);
            }
        }
        let tail = self.tail_delay.map_or(Duration::ZERO, |schedule| {
            schedule.delay_for(request_number)
        });
        (tail, false)
    }

    fn transfer(bytes: u64, bandwidth: u64) -> Duration {
        let nanos = u128::from(bytes) * 1_000_000_000 / u128::from(bandwidth);
        Duration::from_nanos(u64::try_from(nanos).unwrap_or(u64::MAX))
    }
}

/// Arrivals round up to tokio's timer, a millisecond.
#[derive(Debug)]
pub struct SimulatedStore {
    inner: Arc<dyn ObjectStore>,
    network: NetworkModel,
    link_free_at: Mutex<Instant>,
    late_responses: AtomicU64,
    get_requests: AtomicU64,
    in_flight_stragglers: Mutex<HashSet<(Path, Range<u64>)>>,
}

struct InFlightStragglerGuard<'a> {
    store: &'a SimulatedStore,
    key: Option<(Path, Range<u64>)>,
}

impl Drop for InFlightStragglerGuard<'_> {
    fn drop(&mut self) {
        if let Some(key) = self.key.take() {
            self.store
                .in_flight_stragglers
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .remove(&key);
        }
    }
}

impl SimulatedStore {
    pub fn new(inner: Arc<dyn ObjectStore>, network: NetworkModel) -> Self {
        Self {
            inner,
            network,
            link_free_at: Mutex::new(Instant::now()),
            late_responses: AtomicU64::new(0),
            get_requests: AtomicU64::new(0),
            in_flight_stragglers: Mutex::new(HashSet::new()),
        }
    }

    /// Late responses mean the inner store, not the model, set the pace.
    pub fn late_responses(&self) -> u64 {
        self.late_responses.load(Ordering::Relaxed)
    }

    fn arrival(&self, issued: Instant, bytes: u64) -> Instant {
        let first_byte = issued + self.network.first_byte;
        let sent = {
            let mut link_free_at = self
                .link_free_at
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            let start = first_byte.max(*link_free_at);
            *link_free_at = start + NetworkModel::transfer(bytes, self.network.link_bandwidth);
            *link_free_at
        };
        sent.max(first_byte + NetworkModel::transfer(bytes, self.network.stream_bandwidth))
    }

    fn body_stream(&self, bytes: Bytes) -> BoxStream<'static, object_store::Result<Bytes>> {
        match self.network.piece_bytes {
            Some(piece_bytes) if bytes.len() > piece_bytes.get() => {
                let piece_len = piece_bytes.get();
                stream::unfold(bytes, move |mut remaining| {
                    let next = if remaining.is_empty() {
                        None
                    } else {
                        let len = remaining.len().min(piece_len);
                        Some((Ok(remaining.split_to(len)), remaining))
                    };
                    ready(next)
                })
                .boxed()
            }
            _ => stream::once(ready(Ok(bytes))).boxed(),
        }
    }

    async fn arrive_at(&self, arrival: Instant) {
        if Instant::now() > arrival {
            self.late_responses.fetch_add(1, Ordering::Relaxed);
        }
        sleep_until(arrival).await;
    }
}

impl fmt::Display for SimulatedStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "SimulatedStore({:?} over {})", self.network, self.inner)
    }
}

#[async_trait]
impl ObjectStore for SimulatedStore {
    async fn get_opts(
        &self,
        location: &Path,
        options: GetOptions,
    ) -> object_store::Result<GetResult> {
        let issued = Instant::now();
        let head = options.head;
        let result = match self.inner.get_opts(location, options).await {
            Ok(result) => result,
            Err(error) => {
                self.arrive_at(issued + self.network.first_byte).await;
                return Err(error);
            }
        };
        let (meta, range, attributes, extensions) = (
            result.meta.clone(),
            result.range.clone(),
            result.attributes.clone(),
            result.extensions.clone(),
        );
        // A HEAD's answer has no body: it takes no turn on the link.
        let mut _straggler_guard = None;
        let (bytes, arrival) = if head {
            (Bytes::new(), issued + self.network.first_byte)
        } else {
            let bytes = result.bytes().await?;
            let is_hedged_retry = self.network.has_stragglers() && {
                let active = self
                    .in_flight_stragglers
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner);
                active.contains(&(location.clone(), range.clone()))
            };
            let extra = if is_hedged_retry {
                Duration::ZERO
            } else {
                let request_number = self.get_requests.fetch_add(1, Ordering::Relaxed) + 1;
                let (delay, is_straggler) = self.network.extra_delay(request_number);
                if is_straggler {
                    let key = (location.clone(), range.clone());
                    let inserted = self
                        .in_flight_stragglers
                        .lock()
                        .unwrap_or_else(PoisonError::into_inner)
                        .insert(key.clone());
                    if inserted {
                        _straggler_guard = Some(InFlightStragglerGuard {
                            store: self,
                            key: Some(key),
                        });
                    }
                }
                delay
            };
            // Remote server straggler stalls delay delivery without holding the NIC link.
            let arrival = self.arrival(issued, bytes.len() as u64) + extra;
            (bytes, arrival)
        };
        self.arrive_at(arrival).await;
        drop(_straggler_guard);
        Ok(GetResult {
            payload: GetResultPayload::Stream(self.body_stream(bytes)),
            meta,
            range,
            attributes,
            extensions,
        })
    }

    async fn put_opts(
        &self,
        location: &Path,
        payload: PutPayload,
        opts: PutOptions,
    ) -> object_store::Result<PutResult> {
        self.inner.put_opts(location, payload, opts).await
    }

    async fn put_multipart_opts(
        &self,
        location: &Path,
        opts: PutMultipartOptions,
    ) -> object_store::Result<Box<dyn MultipartUpload>> {
        self.inner.put_multipart_opts(location, opts).await
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, object_store::Result<Path>>,
    ) -> BoxStream<'static, object_store::Result<Path>> {
        self.inner.delete_stream(locations)
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        self.inner.list(prefix)
    }

    fn list_with_offset(
        &self,
        prefix: Option<&Path>,
        offset: &Path,
    ) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        self.inner.list_with_offset(prefix, offset)
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> object_store::Result<ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy_opts(
        &self,
        from: &Path,
        to: &Path,
        options: CopyOptions,
    ) -> object_store::Result<()> {
        self.inner.copy_opts(from, to, options).await
    }
}

#[cfg(test)]
mod tests {
    use object_store::ObjectStoreExt;
    use object_store::memory::InMemory;

    use super::*;

    const MB: u64 = 1_000_000;

    async fn two_objects() -> SimulatedStore {
        two_objects_with(|network| network).await
    }

    async fn two_objects_with(
        configure: impl FnOnce(NetworkModel) -> NetworkModel,
    ) -> SimulatedStore {
        let inner = InMemory::new();
        for name in ["a", "b"] {
            inner
                .put(&Path::from(name), vec![0; 10 * MB as usize].into())
                .await
                .unwrap();
        }
        let network = configure(NetworkModel::new(
            Duration::from_millis(10),
            100 * MB,
            1_000 * MB,
        ));
        SimulatedStore::new(Arc::new(inner), network)
    }

    #[tokio::test(start_paused = true)]
    async fn one_read_takes_its_first_byte_then_its_stream() {
        let store = two_objects().await;
        let start = Instant::now();
        store.get_range(&Path::from("a"), 0..MB / 10).await.unwrap();
        assert_eq!(start.elapsed(), Duration::from_millis(11));

        let start = Instant::now();
        store.get_range(&Path::from("a"), 0..10 * MB).await.unwrap();
        assert_eq!(start.elapsed(), Duration::from_millis(110));
        assert_eq!(store.late_responses(), 0);
    }

    #[tokio::test(start_paused = true)]
    async fn reads_at_once_share_the_link() {
        let store = two_objects().await;
        let start = Instant::now();
        let reads = (0..20).map(|i| {
            let path = Path::from(if i % 2 == 0 { "a" } else { "b" });
            let store = &store;
            async move { store.get_range(&path, 0..10 * MB).await.unwrap() }
        });
        futures_util::future::join_all(reads).await;
        assert_eq!(start.elapsed(), Duration::from_millis(210));
    }

    #[tokio::test(start_paused = true)]
    async fn heads_and_errors_take_the_first_byte() {
        let store = two_objects().await;
        let start = Instant::now();
        assert_eq!(store.head(&Path::from("b")).await.unwrap().size, 10 * MB);
        assert!(store.get_range(&Path::from("c"), 0..1).await.is_err());
        assert_eq!(start.elapsed(), Duration::from_millis(20));
    }

    #[tokio::test(start_paused = true)]
    async fn piece_bytes_splits_response_stream_into_chunks() {
        use futures_util::TryStreamExt;
        use object_store::GetRange;

        let inner = InMemory::new();
        let data: Vec<u8> = (0..200_000u32).map(|i| (i % 251) as u8).collect();
        inner
            .put(&Path::from("chunked"), data.clone().into())
            .await
            .unwrap();
        let network = NetworkModel::new(Duration::from_millis(10), 100 * MB, 1_000 * MB)
            .with_piece_bytes(NonZeroUsize::new(64 * 1024).unwrap());
        let store = SimulatedStore::new(Arc::new(inner), network);

        let start = Instant::now();
        let result = store
            .get_opts(
                &Path::from("chunked"),
                GetOptions {
                    range: Some(GetRange::Bounded(0..200_000)),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        let pieces: Vec<Bytes> = result.into_stream().try_collect().await.unwrap();
        assert_eq!(start.elapsed(), Duration::from_millis(12));
        assert_eq!(store.late_responses(), 0);

        let lengths: Vec<usize> = pieces.iter().map(Bytes::len).collect();
        assert_eq!(lengths, [65_536, 65_536, 65_536, 3_392]);
        let reassembled: Vec<u8> = pieces.into_iter().flatten().collect();
        assert_eq!(reassembled, data);

        // Reads at or below piece_bytes stay a single piece.
        let small = store
            .get_opts(
                &Path::from("chunked"),
                GetOptions {
                    range: Some(GetRange::Bounded(0..4096)),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        let small_pieces: Vec<Bytes> = small.into_stream().try_collect().await.unwrap();
        assert_eq!(small_pieces.len(), 1);
        assert_eq!(small_pieces[0].as_ref(), &data[..4096]);
    }

    #[tokio::test(start_paused = true)]
    async fn straggler_every_delays_every_nth_non_head_get_only() {
        let store = two_objects_with(|network| {
            network.with_straggler_every(NonZeroU64::new(3).unwrap(), Duration::from_millis(50))
        })
        .await;
        let path = Path::from("a");

        // HEAD requests do not advance the non-HEAD GET counter.
        let start = Instant::now();
        store.head(&path).await.unwrap();
        assert_eq!(start.elapsed(), Duration::from_millis(10));

        let expected_ms = [11, 11, 61, 11, 11, 61];
        for (index, expected) in expected_ms.into_iter().enumerate() {
            if index == 2 {
                let head_start = Instant::now();
                store.head(&path).await.unwrap();
                assert_eq!(head_start.elapsed(), Duration::from_millis(10));
            }
            let start = Instant::now();
            store.get_range(&path, 0..MB / 10).await.unwrap();
            assert_eq!(
                start.elapsed(),
                Duration::from_millis(expected),
                "GET #{} elapsed mismatch",
                index + 1
            );
        }

        // A concurrent fast GET is not head-of-line blocked by a straggler's remote stall.
        store.get_range(&path, 0..MB / 10).await.unwrap(); // #7
        store.get_range(&path, 0..MB / 10).await.unwrap(); // #8
        let straggler_task = async {
            let start = Instant::now();
            store.get_range(&path, 0..MB / 10).await.unwrap(); // #9 (straggler)
            start.elapsed()
        };
        let racer_task = async {
            tokio::time::sleep(Duration::from_millis(2)).await;
            let start = Instant::now();
            store.get_range(&path, 0..MB / 10).await.unwrap(); // #10 (fast racer)
            start.elapsed()
        };
        let (straggler_elapsed, racer_elapsed) = tokio::join!(straggler_task, racer_task);
        assert_eq!(straggler_elapsed, Duration::from_millis(61));
        assert_eq!(racer_elapsed, Duration::from_millis(11));
        assert_eq!(store.late_responses(), 0);
    }

    #[tokio::test(start_paused = true)]
    async fn hedged_retry_of_in_flight_straggler_hits_healthy_replica_without_shifting_cadence() {
        let store = two_objects_with(|network| {
            network
                .with_tail_delay(NonZeroU64::new(3).unwrap(), Duration::from_millis(4))
                .with_straggler_every(NonZeroU64::new(2).unwrap(), Duration::from_millis(50))
        })
        .await;
        let path = Path::from("a");

        // Primary #1: normal (11 ms).
        let start = Instant::now();
        store.get_range(&path, 0..MB / 10).await.unwrap();
        assert_eq!(start.elapsed(), Duration::from_millis(11));

        // Primary #2 is a straggler (61 ms). A hedged retry on the same range while #2 is still
        // in flight must hit a healthy replica (11 ms, not a second 61 ms straggler) and leave
        // primary #3 as the tail-delayed request (15 ms) and primary #4 as the next straggler.
        let primary = async {
            let s = Instant::now();
            store.get_range(&path, MB..(MB + MB / 10)).await.unwrap();
            s.elapsed()
        };
        let hedged = async {
            tokio::time::sleep(Duration::from_millis(5)).await;
            let s = Instant::now();
            store.get_range(&path, MB..(MB + MB / 10)).await.unwrap();
            s.elapsed()
        };
        let (primary_elapsed, hedged_elapsed) = tokio::join!(primary, hedged);
        assert_eq!(primary_elapsed, Duration::from_millis(61));
        assert_eq!(hedged_elapsed, Duration::from_millis(11));

        let start3 = Instant::now();
        store
            .get_range(&path, 2 * MB..(2 * MB + MB / 10))
            .await
            .unwrap();
        assert_eq!(start3.elapsed(), Duration::from_millis(15));

        let start4 = Instant::now();
        store
            .get_range(&path, 3 * MB..(3 * MB + MB / 10))
            .await
            .unwrap();
        assert_eq!(start4.elapsed(), Duration::from_millis(61));
    }
}
