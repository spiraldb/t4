//! Block caches return slices of the blocks that contain the requested bytes.
//! Only a range that crosses a block boundary needs a copy.

use std::collections::BTreeMap;
use std::fmt;
use std::ops::Range;
use std::sync::Arc;

use async_trait::async_trait;
use bytes::Bytes;
use futures_util::TryStreamExt;
use futures_util::stream::BoxStream;
use futures_util::stream::StreamExt;
use futures_util::stream::{self};
use object_store::CopyOptions;
use object_store::GetOptions;
use object_store::GetRange;
use object_store::GetResult;
use object_store::GetResultPayload;
use object_store::ListResult;
use object_store::MultipartUpload;
use object_store::ObjectMeta;
use object_store::ObjectStore;
use object_store::ObjectStoreExt;
use object_store::PutMultipartOptions;
use object_store::PutOptions;
use object_store::PutPayload;
use object_store::PutResult;
use object_store::Result;
use object_store::path::Path;

use crate::disk_caches::Blocks;
use crate::disk_caches::DiskCache;

pub struct BlockStore {
    cache: Arc<DiskCache>,
    meta: ObjectMeta,
}

impl BlockStore {
    // Limit concurrent reads to 16 MiB per request, independent of the number of ranges.
    const READ_CONCURRENCY: usize = 16;

    /// Uses the native `t4` store or adapts a block cache for sparse reads.
    pub async fn open(cache: &Arc<DiskCache>, blocks: &Blocks) -> Result<Arc<dyn ObjectStore>> {
        match &**cache {
            DiskCache::T4(t4) => Ok(Arc::new(t4.store().clone())),
            _ => Ok(Arc::new(Self {
                cache: Arc::clone(cache),
                meta: blocks.store().head(blocks.path()).await?,
            })),
        }
    }

    fn error(source: impl Into<crate::Error>) -> object_store::Error {
        object_store::Error::Generic {
            store: "BlockStore",
            source: source.into(),
        }
    }

    fn indices(range: &Range<u64>) -> Range<u64> {
        range.start / Blocks::SIZE..range.end.div_ceil(Blocks::SIZE)
    }

    async fn read(cache: &Arc<DiskCache>, index: u64) -> Result<Bytes> {
        cache
            .read_block(index)
            .await
            .map_err(Self::error)?
            .ok_or_else(|| Self::error(format!("cache miss on block {index}")))
    }

    fn slice(block: &Bytes, index: u64, range: &Range<u64>) -> Result<Bytes> {
        let offset = index * Blocks::SIZE;
        let start = usize::try_from(range.start.saturating_sub(offset)).map_err(Self::error)?;
        let end = (range.end - offset).min(Blocks::SIZE) as usize;
        Ok(block.slice(start..end))
    }

    fn unsupported<T>() -> Result<T> {
        Err(object_store::Error::NotSupported {
            source: "BlockStore supports reads only".into(),
        })
    }
}

impl fmt::Debug for BlockStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("BlockStore")
            .field("meta", &self.meta)
            .finish_non_exhaustive()
    }
}

impl fmt::Display for BlockStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("BlockStore")
    }
}

#[async_trait]
impl ObjectStore for BlockStore {
    async fn get_opts(&self, path: &Path, options: GetOptions) -> Result<GetResult> {
        if path != &self.meta.location {
            return Self::unsupported();
        }
        options.check_preconditions(&self.meta)?;
        let range = match options.range {
            Some(range) => range.as_range(self.meta.size).map_err(Self::error)?,
            None => 0..self.meta.size,
        };
        let indices = if options.head {
            0..0
        } else {
            Self::indices(&range)
        };
        let cache = Arc::clone(&self.cache);
        let span = range.clone();
        let chunks = stream::iter(indices)
            .map(move |index| {
                let cache = Arc::clone(&cache);
                let span = span.clone();
                async move { Self::slice(&Self::read(&cache, index).await?, index, &span) }
            })
            .buffered(Self::READ_CONCURRENCY);
        Ok(GetResult {
            payload: GetResultPayload::Stream(chunks.boxed()),
            meta: self.meta.clone(),
            range,
            attributes: Default::default(),
            extensions: Default::default(),
        })
    }

    async fn get_ranges(&self, path: &Path, ranges: &[Range<u64>]) -> Result<Vec<Bytes>> {
        if path != &self.meta.location {
            return Self::unsupported();
        }
        let ranges = ranges
            .iter()
            .map(|range| {
                GetRange::Bounded(range.clone())
                    .as_range(self.meta.size)
                    .map_err(Self::error)
            })
            .collect::<Result<Vec<_>>>()?;

        // One slot per touched block, even for overlapping or out-of-order ranges.
        let mut blocks: BTreeMap<_, _> = ranges
            .iter()
            .flat_map(Self::indices)
            .map(|index| (index, Bytes::new()))
            .collect();
        stream::iter(blocks.iter_mut().map(Ok))
            .try_for_each_concurrent(Self::READ_CONCURRENCY, |(&index, block)| async move {
                *block = Self::read(&self.cache, index).await?;
                Ok::<_, object_store::Error>(())
            })
            .await?;

        ranges
            .iter()
            .map(|range| {
                let indices = Self::indices(range);
                if indices.end == indices.start + 1 {
                    return Self::slice(&blocks[&indices.start], indices.start, range);
                }
                let mut bytes = Vec::with_capacity(
                    usize::try_from(range.end - range.start).map_err(Self::error)?,
                );
                for index in indices {
                    bytes.extend_from_slice(&Self::slice(&blocks[&index], index, range)?);
                }
                Ok(Bytes::from(bytes))
            })
            .collect()
    }

    async fn put_opts(&self, _: &Path, _: PutPayload, _: PutOptions) -> Result<PutResult> {
        Self::unsupported()
    }

    async fn put_multipart_opts(
        &self,
        _: &Path,
        _: PutMultipartOptions,
    ) -> Result<Box<dyn MultipartUpload>> {
        Self::unsupported()
    }

    fn delete_stream(
        &self,
        paths: BoxStream<'static, Result<Path>>,
    ) -> BoxStream<'static, Result<Path>> {
        paths.map(|_| Self::unsupported()).boxed()
    }

    fn list(&self, _: Option<&Path>) -> BoxStream<'static, Result<ObjectMeta>> {
        stream::once(async { Self::unsupported() }).boxed()
    }

    async fn list_with_delimiter(&self, _: Option<&Path>) -> Result<ListResult> {
        Self::unsupported()
    }

    async fn copy_opts(&self, _: &Path, _: &Path, _: CopyOptions) -> Result<()> {
        Self::unsupported()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::disk_caches::DiskCacheKind;
    use crate::sparse_ranges::SparseGap;

    struct SeedRng(u64);

    impl SeedRng {
        fn next_u64(&mut self) -> u64 {
            let mut z = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
            self.0 = z;
            z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
            z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
            z ^ (z >> 31)
        }

        fn next_below(&mut self, bound: u64) -> u64 {
            self.next_u64() % bound
        }

        fn sample_range(&mut self, size: u64) -> Range<u64> {
            match self.next_below(10) {
                // Single-block valid range.
                0..=3 => {
                    let block = self.next_below(size / Blocks::SIZE);
                    let base = block * Blocks::SIZE;
                    let start = base + self.next_below(Blocks::SIZE - 1);
                    let max_len = (Blocks::SIZE - (start - base)).min(8192);
                    start..start + 1 + self.next_below(max_len)
                }
                // Cross-block or exact block-boundary range.
                4 | 5 => {
                    let boundary = (1 + self
                        .next_below((size / Blocks::SIZE).saturating_sub(1).max(1)))
                        * Blocks::SIZE;
                    let back = self.next_below(4097);
                    let ahead = self.next_below(Blocks::SIZE + 4097);
                    boundary.saturating_sub(back)..(boundary + ahead).min(size)
                }
                // Partial range crossing EOF (`start < size < end`).
                6 => {
                    let start = size.saturating_sub(1 + self.next_below(Blocks::SIZE.min(size)));
                    let end = if self.next_below(2) == 0 {
                        u64::MAX
                    } else {
                        size + 1 + self.next_below(2 * Blocks::SIZE)
                    };
                    start..end
                }
                // Empty range (`start == end`).
                7 => {
                    let at = match self.next_below(3) {
                        0 => 0,
                        1 => size,
                        _ => self.next_below(size),
                    };
                    at..at
                }
                // Reversed range (`start > end`).
                8 => {
                    let end = self.next_below(size);
                    let start = end.saturating_add(1 + self.next_below(Blocks::SIZE));
                    start..end
                }
                // Out-of-bounds start (`start >= size`).
                _ => match self.next_below(3) {
                    0 => size..size + 16,
                    1 => size + 1..size + Blocks::SIZE,
                    _ => u64::MAX - 15..u64::MAX,
                },
            }
        }

        fn sample_get_options(&mut self, meta: &ObjectMeta) -> GetOptions {
            let size = meta.size;
            let range = match self.next_below(6) {
                0 => None,
                1 => Some(GetRange::Bounded(self.sample_range(size))),
                2 => Some(GetRange::Offset(match self.next_below(4) {
                    0 => 0,
                    1 => self.next_below(size),
                    2 => size,
                    _ => u64::MAX,
                })),
                3 => Some(GetRange::Suffix(match self.next_below(4) {
                    0 => 0,
                    1 => 1 + self.next_below(Blocks::SIZE),
                    2 => size + Blocks::SIZE,
                    _ => u64::MAX,
                })),
                _ => Some(GetRange::Bounded(0..Blocks::SIZE)),
            };
            let head = self.next_below(5) == 0;
            let if_match = match self.next_below(6) {
                0 => meta.e_tag.clone(),
                1 => Some("stale-etag".into()),
                _ => None,
            };
            GetOptions {
                range,
                head,
                if_match,
                ..GetOptions::default()
            }
        }
    }

    struct DifferentialChecker<'a> {
        adapter: &'a dyn ObjectStore,
        reference_t4: &'a dyn ObjectStore,
        blocks: &'a Blocks,
        meta: ObjectMeta,
    }

    impl<'a> DifferentialChecker<'a> {
        async fn new(
            adapter: &'a dyn ObjectStore,
            reference_t4: &'a dyn ObjectStore,
            blocks: &'a Blocks,
        ) -> std::result::Result<Self, crate::Error> {
            let meta = blocks.store().head(blocks.path()).await?;
            Ok(Self {
                adapter,
                reference_t4,
                blocks,
                meta,
            })
        }

        async fn run(&self, seed: u64) -> std::result::Result<(), crate::Error> {
            let mut rng = SeedRng(seed);
            let path = self.blocks.path();

            assert_eq!(
                self.adapter.get_ranges(path, &[]).await?,
                Vec::<Bytes>::new()
            );
            for gap in SparseGap::BOTH {
                let ranges = gap.ranges(0);
                let pages = self.adapter.get_ranges(path, &ranges).await?;
                assert!(self.blocks.matches_pages(&ranges, &pages));
            }
            let wide: Vec<Range<u64>> = (0..self.blocks.count())
                .rev()
                .map(|b| b * Blocks::SIZE + 17..b * Blocks::SIZE + 81)
                .collect();
            assert_eq!(
                self.adapter.get_ranges(path, &wide).await?,
                self.reference_t4.get_ranges(path, &wide).await?
            );
            let missing = Path::from("missing");
            let one_range = 0..8;
            assert!(
                self.adapter
                    .get_ranges(&missing, std::slice::from_ref(&one_range))
                    .await
                    .is_err()
            );
            assert!(
                self.adapter
                    .get_opts(&missing, GetOptions::default())
                    .await
                    .is_err()
            );

            for step in 0..96 {
                let count = usize::try_from(rng.next_below(14))?;
                let mut ranges: Vec<Range<u64>> = (0..count)
                    .map(|_| rng.sample_range(self.meta.size))
                    .collect();
                if ranges.len() >= 2 && rng.next_below(3) == 0 {
                    let dup = ranges[0].clone();
                    ranges.push(dup);
                }
                self.check_ranges(seed, step, &ranges).await;
                let opts = rng.sample_get_options(&self.meta);
                self.check_opts(seed, step, opts).await?;
            }
            Ok(())
        }

        async fn check_ranges(&self, seed: u64, step: usize, ranges: &[Range<u64>]) {
            let path = self.blocks.path();
            let got = self.adapter.get_ranges(path, ranges).await;
            let exp = self.reference_t4.get_ranges(path, ranges).await;
            match (&got, &exp) {
                (Ok(got_pages), Ok(exp_pages)) => {
                    assert_eq!(
                        got_pages, exp_pages,
                        "get_ranges mismatch at seed={seed:#x} step={step} ranges={ranges:?}"
                    );
                    let clamped: Vec<Range<u64>> = ranges
                        .iter()
                        .map(|r| r.start..r.end.min(self.meta.size))
                        .collect();
                    assert!(self.blocks.matches_pages(&clamped, got_pages));
                }
                (Err(_), Err(_)) => {}
                _ => panic!(
                    "get_ranges outcome divergence at seed={seed:#x} step={step} ranges={ranges:?}: adapter={} vs t4={}",
                    got.is_ok(),
                    exp.is_ok()
                ),
            }
        }

        async fn check_opts(
            &self,
            seed: u64,
            step: usize,
            opts: GetOptions,
        ) -> std::result::Result<(), crate::Error> {
            let path = self.blocks.path();
            let is_head = opts.head;
            let got_opt = self.adapter.get_opts(path, opts.clone()).await;
            let exp_opt = self.reference_t4.get_opts(path, opts).await;
            match (got_opt, exp_opt) {
                (Ok(got_res), Ok(exp_res)) => {
                    assert_eq!(got_res.range, exp_res.range);
                    assert_eq!(got_res.meta.size, exp_res.meta.size);
                    assert_eq!(got_res.meta.e_tag, exp_res.meta.e_tag);
                    if is_head {
                        let got_chunks: Vec<Bytes> = got_res.into_stream().try_collect().await?;
                        let exp_chunks: Vec<Bytes> = exp_res.into_stream().try_collect().await?;
                        assert!(got_chunks.iter().all(Bytes::is_empty));
                        assert!(exp_chunks.iter().all(Bytes::is_empty));
                    } else {
                        assert_eq!(
                            got_res.bytes().await?,
                            exp_res.bytes().await?,
                            "get_opts bytes mismatch at seed={seed:#x} step={step}"
                        );
                    }
                }
                (Err(_), Err(_)) => {}
                (g, e) => panic!(
                    "get_opts outcome divergence at seed={seed:#x} step={step}: adapter={} vs t4={}",
                    g.is_ok(),
                    e.is_ok()
                ),
            }
            Ok(())
        }
    }

    struct WarmFixture;

    impl WarmFixture {
        async fn open(
            kind: DiskCacheKind,
            dir: &std::path::Path,
            blocks: &Blocks,
        ) -> std::result::Result<Arc<dyn ObjectStore>, crate::Error> {
            let dirs = [dir.to_path_buf()];
            let cache =
                Arc::new(DiskCache::build(kind, &dirs, blocks, blocks.store(), None).await?);
            for index in 0..blocks.count() {
                cache.fill(index, blocks).await?;
            }
            let cache = Arc::into_inner(cache)
                .ok_or("cache still in use")?
                .settled()
                .await?;
            Ok(BlockStore::open(&Arc::new(cache), blocks).await?)
        }
    }

    #[tokio::test]
    async fn page_cache_block_store_matches_t4_and_source_across_generated_ranges()
    -> std::result::Result<(), crate::Error> {
        let blocks = Blocks::new(20);
        let t4_dir = tempfile::tempdir()?;
        let pc_dir = tempfile::tempdir()?;
        let t4_store = WarmFixture::open(DiskCacheKind::T4, t4_dir.path(), &blocks).await?;
        let pc_store = WarmFixture::open(DiskCacheKind::PageCache, pc_dir.path(), &blocks).await?;
        let checker =
            DifferentialChecker::new(pc_store.as_ref(), t4_store.as_ref(), &blocks).await?;
        for seed in [1, 2, 3, 4] {
            checker.run(seed).await?;
        }
        Ok(())
    }

    #[cfg(feature = "query-bench")]
    #[tokio::test]
    async fn competitor_sparse_pages_match_source() -> std::result::Result<(), crate::Error> {
        let blocks = Blocks::new(20);
        let t4_dir = tempfile::tempdir()?;
        let t4_store = WarmFixture::open(DiskCacheKind::T4, t4_dir.path(), &blocks).await?;
        for (seed, kind) in [(11, DiskCacheKind::Foyer), (22, DiskCacheKind::Kismet)] {
            let dir = tempfile::tempdir()?;
            let store = WarmFixture::open(kind, dir.path(), &blocks).await?;
            let edge = Blocks::SIZE;
            let ranges = [
                edge..edge + 64,
                edge - 32..edge + 32,
                0..16,
                edge..edge + 16,
            ];
            let pages = store.get_ranges(blocks.path(), &ranges).await?;
            assert!(blocks.matches_pages(&ranges, &pages));
            assert_eq!(pages[0].as_ptr(), pages[3].as_ptr());

            let checker =
                DifferentialChecker::new(store.as_ref(), t4_store.as_ref(), &blocks).await?;
            checker.run(seed).await?;
        }
        Ok(())
    }
}
