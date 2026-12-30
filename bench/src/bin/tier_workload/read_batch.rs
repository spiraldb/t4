use std::ops::Range;
use std::sync::Arc;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::time::Instant;

use bytes::Bytes;
use object_store::path::Path;
use t4::PAGE_SIZE_U64;
use t4_bench::Error;
use t4_bench::synthetic_objects::SyntheticObjects;

pub(super) struct ReadBatch;

impl ReadBatch {
    async fn drain_workers<T>(
        workers: Vec<tokio::task::JoinHandle<Result<T, Error>>>,
    ) -> Result<Vec<T>, Error> {
        let mut outputs = Vec::with_capacity(workers.len());
        let mut first_error: Option<Error> = None;
        for worker in workers {
            match worker.await {
                Ok(Ok(v)) if first_error.is_none() => outputs.push(v),
                Ok(Ok(_)) => {}
                Ok(Err(e)) if first_error.is_none() => first_error = Some(e),
                Ok(Err(_)) => {}
                Err(e) if first_error.is_none() => first_error = Some(e.into()),
                Err(_) => {}
            }
        }
        first_error.map_or(Ok(outputs), Err)
    }

    pub(super) async fn run_indexed<F, Fut>(
        range: Range<usize>,
        in_flight: usize,
        op: F,
    ) -> Result<Vec<u64>, Error>
    where
        F: Fn(usize) -> Fut + Send + Sync + 'static,
        Fut: std::future::Future<Output = Result<u64, Error>> + Send + 'static,
    {
        let next = Arc::new(AtomicUsize::new(range.start));
        let end = range.end;
        let op = Arc::new(op);
        let workers: Vec<_> = (0..in_flight)
            .map(|_| {
                let (next, op) = (Arc::clone(&next), Arc::clone(&op));
                tokio::spawn(async move {
                    let mut out = Vec::new();
                    loop {
                        let idx = next.fetch_add(1, Ordering::Relaxed);
                        if idx >= end {
                            return Ok::<_, Error>(out);
                        }
                        out.push(op(idx).await?);
                    }
                })
            })
            .collect();
        let mut latencies = Vec::with_capacity(end.saturating_sub(range.start));
        for chunk in Self::drain_workers(workers).await? {
            latencies.extend(chunk);
        }
        Ok(latencies)
    }

    /// Times `read_fut` + `drop(bytes)` while excluding `verify_block` byte comparisons.
    pub(super) async fn timed_read<Fut, E>(
        objects: &SyntheticObjects,
        path: &Path,
        range: Range<u64>,
        read_fut: Fut,
    ) -> Result<u64, Error>
    where
        Fut: std::future::Future<Output = Result<Bytes, E>>,
        E: Into<Error>,
    {
        let op_start = Instant::now();
        let bytes = read_fut.await.map_err(Into::into)?;
        let read_elapsed = op_start.elapsed();
        Self::verify_block(objects, path, range, &bytes)?;
        let drop_start = Instant::now();
        std::hint::black_box(bytes.as_ref());
        drop(bytes);
        let total = read_elapsed + drop_start.elapsed();
        Ok(u64::try_from(total.as_nanos()).unwrap_or(u64::MAX).max(1))
    }

    pub(super) fn verify_block(
        objects: &SyntheticObjects,
        path: &Path,
        range: Range<u64>,
        bytes: &Bytes,
    ) -> Result<(), Error> {
        let expected_len = range.end - range.start;
        if bytes.len() as u64 != expected_len {
            return Err(format!("expected {expected_len} bytes, got {}", bytes.len()).into());
        }
        if bytes.as_ptr() as u64 % PAGE_SIZE_U64 != range.start % PAGE_SIZE_U64 {
            return Err(format!("alignment mismatch at offset {}", range.start).into());
        }
        if !objects.matches_range(path, range, bytes.as_ref(), false) {
            return Err(format!("{path}: byte content mismatch").into());
        }
        Ok(())
    }
}
