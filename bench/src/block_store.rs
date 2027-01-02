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

struct BlockStore {
    cache: Arc<DiskCache>,
    meta: ObjectMeta,
}

impl DiskCache {
    /// Uses the native `t4` store or adapts a block cache for sparse reads.
    pub async fn open_sparse_store(
        self: &Arc<Self>,
        blocks: &Blocks,
    ) -> Result<Arc<dyn ObjectStore>> {
        match &**self {
            Self::T4(t4) => Ok(Arc::new(t4.store().clone())),
            _ => Ok(Arc::new(BlockStore {
                cache: Arc::clone(self),
                meta: blocks.store().head(blocks.path()).await?,
            })),
        }
    }
}

impl BlockStore {
    // Limit concurrent reads to 16 MiB per request, independent of the number of ranges.
    const READ_CONCURRENCY: usize = 16;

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
#[cfg(feature = "query-bench")]
mod tests {
    use super::*;
    use crate::disk_caches::DiskCacheKind;
    use crate::sparse_ranges::SparseGap;

    #[tokio::test]
    async fn competitor_sparse_pages_match_source() -> std::result::Result<(), crate::Error> {
        let blocks = Blocks::new(SparseGap::PAGES as u64);
        for kind in [DiskCacheKind::Foyer, DiskCacheKind::Kismet] {
            let dir = tempfile::tempdir()?;
            let dirs = [dir.path().to_path_buf()];
            let cache =
                Arc::new(DiskCache::build(kind, &dirs, &blocks, blocks.store(), None).await?);
            for index in 0..blocks.count() {
                cache.fill(index, &blocks).await?;
            }
            let cache = Arc::into_inner(cache)
                .ok_or("cache still in use")?
                .settled()
                .await?;
            let store = Arc::new(cache).open_sparse_store(&blocks).await?;
            for gap in SparseGap::BOTH {
                let ranges = gap.ranges(0);
                let pages = store.get_ranges(blocks.path(), &ranges).await?;
                assert!(blocks.matches_pages(&ranges, &pages));
            }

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
        }
        Ok(())
    }
}
