#![expect(
    clippy::expect_used,
    clippy::unwrap_in_result,
    reason = "The benchmark must stop if a fixture or measurement fails."
)]
#![expect(
    clippy::cast_possible_truncation,
    reason = "The workload uses bounded sizes and low bits for sample data."
)]
use std::fs::File;
use std::fs::OpenOptions;
use std::io::ErrorKind;
#[cfg(feature = "query-bench")]
use std::io::Read;
#[cfg(feature = "query-bench")]
use std::io::Write;
use std::ops::Range;
use std::os::fd::AsRawFd;
use std::os::unix::fs::FileExt;
use std::path::Path as FsPath;
use std::path::PathBuf;
use std::sync::Arc;

use bytes::Bytes;
use clap::ValueEnum;
#[cfg(feature = "query-bench")]
use foyer::BlockEngineConfig;
#[cfg(feature = "query-bench")]
use foyer::DeviceBuilder;
#[cfg(feature = "query-bench")]
use foyer::FsDeviceBuilder;
#[cfg(feature = "query-bench")]
use foyer::HybridCache;
#[cfg(feature = "query-bench")]
use foyer::HybridCacheBuilder;
#[cfg(feature = "query-bench")]
use kismet_cache::CacheBuilder;
#[cfg(feature = "query-bench")]
use kismet_cache::CacheHitAction;
use object_store::ObjectStore;
use object_store::path::Path;
#[cfg(feature = "query-bench")]
use sha2::Digest;
#[cfg(feature = "query-bench")]
use sha2::Sha256;
use t4::__internal::policy::Admit;
use t4::__internal::policy::FixedPlacementPolicy;
use t4::T4Caching;

use crate::Error;
use crate::synthetic_objects::SyntheticObjects;

#[derive(Clone, Copy, Debug, PartialEq, Eq, ValueEnum)]
pub enum DiskCacheKind {
    /// t4, every block on disk: direct I/O through io_uring.
    T4,
    /// foyer as shipped: through the page cache, pread on tokio's blocking pool.
    #[cfg(feature = "query-bench")]
    Foyer,
    /// foyer with `O_DIRECT` and its io_uring engine. Linux only.
    #[cfg(feature = "query-bench")]
    FoyerTuned,
    /// Kismet as spiraldb runs it: a file per block in 64 shard folders.
    #[cfg(feature = "query-bench")]
    Kismet,
    /// Reference: a plain file in the page cache, read with pread. Reads no drive.
    PageCache,
}

pub struct Blocks {
    objects: Arc<SyntheticObjects>,
    path: Path,
    count: u64,
}

impl Blocks {
    /// t4's block size, and spiraldb's Kismet's.
    pub const SIZE: u64 = 1 << 20;

    pub fn new(count: u64) -> Self {
        let path = Path::from("cold_reads/blocks");
        let objects = Arc::new(SyntheticObjects::new([(path.clone(), count * Self::SIZE)]));
        Self {
            objects,
            path,
            count,
        }
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    pub fn matches_pages(&self, ranges: &[Range<u64>], pages: &[Bytes]) -> bool {
        ranges.len() == pages.len()
            && ranges.iter().zip(pages).all(|(range, page)| {
                self.objects
                    .matches_range(&self.path, range.clone(), page, true)
            })
    }

    pub fn count(&self) -> u64 {
        self.count
    }

    pub fn store(&self) -> Arc<dyn ObjectStore> {
        Arc::clone(&self.objects) as Arc<dyn ObjectStore>
    }

    pub fn bytes(&self, index: u64) -> Bytes {
        self.objects.bytes(&self.path, Self::range(index))
    }

    pub fn sub_range(index: u64, read_bytes: u64) -> Range<u64> {
        let clamped = read_bytes.clamp(1, Self::SIZE);
        if clamped == Self::SIZE {
            return Self::range(index);
        }
        let page_slots = (Self::SIZE - clamped) / 4096 + 1;
        let sub_offset = (index.wrapping_mul(37) % page_slots) * 4096;
        let start = index * Self::SIZE + sub_offset;
        start..start + clamped
    }

    pub fn matches(&self, index: u64, read_bytes: u64, actual: &[u8]) -> bool {
        self.objects.matches_range(
            &self.path,
            Self::sub_range(index, read_bytes),
            actual,
            index.is_multiple_of(97),
        )
    }

    fn range(index: u64) -> Range<u64> {
        index * Self::SIZE..(index + 1) * Self::SIZE
    }
}

/// One `Arc<DiskCache>` is built per benchmark run; keeping `T4Blocks` inline avoids an extra
/// pointer chase on every `cold_reads` operation when `query-bench` variants are compiled out.
pub enum DiskCache {
    T4(T4Blocks),
    #[cfg(feature = "query-bench")]
    Foyer(FoyerBlocks),
    #[cfg(feature = "query-bench")]
    Kismet(KismetBlocks),
    PageCache(PageCacheBlocks),
}

impl DiskCache {
    pub async fn build(
        kind: DiskCacheKind,
        dirs: &[PathBuf],
        blocks: &Blocks,
        source: Arc<dyn ObjectStore>,
        io_depth: Option<u32>,
    ) -> Result<Self, Error> {
        let capacity = (blocks.count() + blocks.count() / 8 + 64) * Blocks::SIZE;
        Ok(match kind {
            DiskCacheKind::T4 => Self::T4(T4Blocks::new(dirs, capacity, blocks, source, io_depth)?),
            #[cfg(feature = "query-bench")]
            DiskCacheKind::Foyer | DiskCacheKind::FoyerTuned => {
                let dir = Self::single_dir(kind, dirs)?;
                let tuned = kind == DiskCacheKind::FoyerTuned;
                Self::Foyer(FoyerBlocks::open(dir.join("foyer"), capacity, tuned, io_depth).await?)
            }
            // Random keys overfill some of Kismet's even shards: twice the room keeps every block.
            #[cfg(feature = "query-bench")]
            DiskCacheKind::Kismet => {
                let dir = Self::single_dir(kind, dirs)?;
                Self::Kismet(KismetBlocks::new(dir.join("kismet"), 2 * capacity)?)
            }
            DiskCacheKind::PageCache => {
                let dir = Self::single_dir(kind, dirs)?;
                Self::PageCache(PageCacheBlocks::new(dir, blocks)?)
            }
        })
    }

    fn single_dir(kind: DiskCacheKind, dirs: &[PathBuf]) -> Result<&FsPath, Error> {
        match dirs {
            [dir] => Ok(dir.as_path()),
            [] => Err("at least one --dir is required".into()),
            _ => Err(format!("{kind:?} supports a single --dir (got {})", dirs.len()).into()),
        }
    }

    pub fn reads_memory(&self) -> bool {
        matches!(self, Self::PageCache(_))
    }

    /// foyer fills one block at a time, so its flushers keep up.
    pub fn fills_serially(&self) -> bool {
        #[cfg(feature = "query-bench")]
        {
            matches!(self, Self::Foyer(_))
        }
        #[cfg(not(feature = "query-bench"))]
        {
            false
        }
    }

    pub async fn fill(self: &Arc<Self>, index: u64, blocks: &Blocks) -> Result<(), Error> {
        match &**self {
            // A read fetches the block and lands it on disk, as the policy says.
            Self::T4(cache) => cache.read(index).await.map(drop),
            #[cfg(feature = "query-bench")]
            Self::Foyer(cache) => cache.fill(index, blocks.bytes(index)).await,
            #[cfg(feature = "query-bench")]
            Self::Kismet(_) => self.fill_blocking(index, blocks.bytes(index)).await,
            Self::PageCache(_) => self.fill_blocking(index, blocks.bytes(index)).await,
        }
    }

    async fn fill_blocking(self: &Arc<Self>, index: u64, value: Bytes) -> Result<(), Error> {
        let cache = Arc::clone(self);
        tokio::task::spawn_blocking(move || match &*cache {
            #[cfg(feature = "query-bench")]
            Self::Kismet(kismet) => kismet.put(index, &value),
            Self::PageCache(file) => file.write(index, &value),
            _ => unreachable!("matched as blocking above"),
        })
        .await?
    }

    /// Flushes async disk writers and reopens hybrid/logged tiers so zero blocks remain in RAM or
    /// pending write queues when timed disk passes start.
    pub async fn settled(self) -> Result<Self, Error> {
        match self {
            Self::T4(cache) => Ok(Self::T4(cache.reopened().await?)),
            #[cfg(feature = "query-bench")]
            Self::Foyer(cache) => Ok(Self::Foyer(cache.reopened().await?)),
            Self::PageCache(file) => {
                file.file.sync_all()?;
                Ok(Self::PageCache(file))
            }
            #[cfg(feature = "query-bench")]
            other => Ok(other),
        }
    }

    pub async fn read_block(self: &Arc<Self>, index: u64) -> Result<Option<Bytes>, Error> {
        self.read_sized(index, Blocks::SIZE).await
    }

    pub async fn read_sized(
        self: &Arc<Self>,
        index: u64,
        read_bytes: u64,
    ) -> Result<Option<Bytes>, Error> {
        match &**self {
            Self::T4(cache) => cache.read_sized(index, read_bytes).await.map(Some),
            #[cfg(feature = "query-bench")]
            Self::Foyer(cache) => Ok(cache
                .read(index)
                .await?
                .map(|b| Self::slice_sub(index, read_bytes, b))),
            #[cfg(feature = "query-bench")]
            Self::Kismet(_) => Ok(self
                .read_blocking(index)
                .await?
                .map(|b| Self::slice_sub(index, read_bytes, b))),
            Self::PageCache(_) => Ok(self
                .read_blocking(index)
                .await?
                .map(|b| Self::slice_sub(index, read_bytes, b))),
        }
    }

    fn slice_sub(index: u64, read_bytes: u64, block: Bytes) -> Bytes {
        let range = Blocks::sub_range(index, read_bytes);
        let rel_start = (range.start - index * Blocks::SIZE) as usize;
        let rel_end = rel_start + (range.end - range.start) as usize;
        block.slice(rel_start..rel_end)
    }

    async fn read_blocking(self: &Arc<Self>, index: u64) -> Result<Option<Bytes>, Error> {
        let cache = Arc::clone(self);
        tokio::task::spawn_blocking(move || match &*cache {
            #[cfg(feature = "query-bench")]
            Self::Kismet(kismet) => kismet.get(index),
            Self::PageCache(file) => file.read(index).map(Some),
            _ => unreachable!("matched as blocking above"),
        })
        .await?
    }
}

pub struct T4Blocks {
    store: T4Caching,
    path: Path,
    dirs: Vec<PathBuf>,
    capacity: u64,
    source: Arc<dyn ObjectStore>,
    io_depth: Option<u32>,
}

impl T4Blocks {
    pub(crate) fn store(&self) -> &T4Caching {
        &self.store
    }

    /// Fixed disk placement keeps the 64 MiB memory reserve empty.
    const MEMORY: u64 = 64 << 20;

    fn new(
        dirs: &[PathBuf],
        capacity: u64,
        blocks: &Blocks,
        source: Arc<dyn ObjectStore>,
        io_depth: Option<u32>,
    ) -> Result<Self, Error> {
        Self::open(
            dirs.to_vec(),
            capacity,
            blocks.path.clone(),
            source,
            io_depth,
        )
    }

    fn open(
        dirs: Vec<PathBuf>,
        capacity: u64,
        path: Path,
        source: Arc<dyn ObjectStore>,
        io_depth: Option<u32>,
    ) -> Result<Self, Error> {
        if dirs.is_empty() {
            return Err("at least one --dir is required".into());
        }
        let per_file_capacity = capacity
            .div_ceil(dirs.len() as u64)
            .next_multiple_of(Blocks::SIZE);
        for dir in &dirs {
            std::fs::create_dir_all(dir)?;
        }
        let mut builder = T4Caching::builder(Arc::clone(&source))
            .with_memory_capacity(Self::MEMORY)
            .with_log_file(dirs[0].join("t4.cache.log"))
            .with_placement_policy(|sizes| FixedPlacementPolicy::new(sizes, Admit::Disk));
        for dir in &dirs {
            builder = builder.with_disk_file(dir.join("t4.cache"), per_file_capacity);
        }
        if let Some(depth) = io_depth {
            builder = builder.with_disk_queue_depth(depth);
        }
        let store = builder.build()?;
        Ok(Self {
            store,
            path,
            dirs,
            capacity,
            source,
            io_depth,
        })
    }

    async fn reopened(self) -> Result<Self, Error> {
        self.store.shutdown().await?;
        drop(self.store);
        let reopened = Self::open(
            self.dirs,
            self.capacity,
            self.path,
            self.source,
            self.io_depth,
        )?;
        // Warm `KnownFiles` with a single 1-byte disk hit before timed passes begin so pass 0
        // measures pure disk hits with zero `HEAD` or `PendingDisk` carryover.
        reopened.store.get_range(&reopened.path, 0..1).await?;
        Ok(reopened)
    }

    async fn read(&self, index: u64) -> Result<Bytes, Error> {
        self.read_sized(index, Blocks::SIZE).await
    }

    async fn read_sized(&self, index: u64, read_bytes: u64) -> Result<Bytes, Error> {
        Ok(self
            .store
            .get_range(&self.path, Blocks::sub_range(index, read_bytes))
            .await?)
    }
}

#[cfg(feature = "query-bench")]
pub struct FoyerBlocks {
    cache: HybridCache<u64, Bytes>,
    dir: PathBuf,
    capacity: u64,
    tuned: bool,
    io_depth: Option<u32>,
}

#[cfg(feature = "query-bench")]
impl FoyerBlocks {
    const MEMORY: usize = 64 << 20;
    /// Under foyer's 16 MiB flush buffer, so no insert is dropped for want of room.
    const FILL_BATCH: u64 = 12;

    async fn open(
        dir: PathBuf,
        capacity: u64,
        tuned: bool,
        io_depth: Option<u32>,
    ) -> Result<Self, Error> {
        std::fs::create_dir_all(&dir)?;
        let device = Self::device(&dir, capacity, tuned)?;
        let storage = HybridCacheBuilder::new()
            .memory(Self::MEMORY)
            .with_weighter(|_key: &u64, value: &Bytes| value.len())
            .storage();
        let storage = Self::with_io_engine(storage, tuned, io_depth)?;
        let cache = storage
            .with_engine_config(BlockEngineConfig::new(device))
            .build()
            .await?;
        Ok(Self {
            cache,
            dir,
            capacity,
            tuned,
            io_depth,
        })
    }

    #[cfg(target_os = "linux")]
    fn device(dir: &FsPath, capacity: u64, tuned: bool) -> Result<Arc<dyn foyer::Device>, Error> {
        FsDeviceBuilder::new(dir)
            .with_capacity(usize::try_from(capacity).expect("the capacity fits a usize"))
            .with_direct(tuned)
            .build()
            .map_err(Error::from)
    }

    #[cfg(not(target_os = "linux"))]
    fn device(dir: &FsPath, capacity: u64, tuned: bool) -> Result<Arc<dyn foyer::Device>, Error> {
        if tuned {
            return Err("foyer's tuned setup (O_DIRECT, io_uring) is Linux only".into());
        }
        FsDeviceBuilder::new(dir)
            .with_capacity(usize::try_from(capacity).expect("the capacity fits a usize"))
            .build()
            .map_err(Error::from)
    }

    #[cfg(target_os = "linux")]
    fn with_io_engine(
        storage: foyer::HybridCacheBuilderPhaseStorage<u64, Bytes, foyer::DefaultHasher>,
        tuned: bool,
        io_depth: Option<u32>,
    ) -> Result<foyer::HybridCacheBuilderPhaseStorage<u64, Bytes, foyer::DefaultHasher>, Error>
    {
        Ok(if tuned {
            let mut uring = foyer::UringIoEngineConfig::new();
            if let Some(depth) = io_depth {
                uring = uring.with_io_depth(depth as usize);
            }
            storage.with_io_engine_config(Box::new(uring) as Box<dyn foyer::IoEngineConfig>)
        } else {
            storage
        })
    }

    #[cfg(not(target_os = "linux"))]
    fn with_io_engine(
        storage: foyer::HybridCacheBuilderPhaseStorage<u64, Bytes, foyer::DefaultHasher>,
        _tuned: bool,
        _io_depth: Option<u32>,
    ) -> Result<foyer::HybridCacheBuilderPhaseStorage<u64, Bytes, foyer::DefaultHasher>, Error>
    {
        Ok(storage)
    }

    async fn fill(&self, index: u64, value: Bytes) -> Result<(), Error> {
        self.cache.storage_writer(index).force().insert(value);
        if (index + 1).is_multiple_of(Self::FILL_BATCH) {
            self.cache.storage().wait().await;
        }
        Ok(())
    }

    async fn reopened(self) -> Result<Self, Error> {
        self.cache.storage().wait().await;
        self.cache.close().await?;
        drop(self.cache);
        Self::open(self.dir, self.capacity, self.tuned, self.io_depth).await
    }

    async fn read(&self, index: u64) -> Result<Option<Bytes>, Error> {
        let entry = self.cache.get(&index).await?;
        Ok(entry.map(|entry| entry.value().clone()))
    }
}

#[cfg(feature = "query-bench")]
pub struct KismetBlocks {
    cache: kismet_cache::Cache,
}

#[cfg(feature = "query-bench")]
impl KismetBlocks {
    /// spiraldb's shard count.
    const SHARDS: usize = 64;
    /// spiraldb's envelope: magic, key digest, payload CRC32, payload length.
    const MAGIC: &'static [u8] = b"SPFSKISMET3\0";
    const HEADER_LEN: usize = Self::MAGIC.len() + 32 + 4 + 8;

    fn new(root: PathBuf, capacity: u64) -> Result<Self, Error> {
        std::fs::create_dir_all(&root)?;
        let files = usize::try_from(capacity / Blocks::SIZE).expect("the file count fits a usize");
        let mut builder = CacheBuilder::new();
        builder.writer(&root, Self::SHARDS, files);
        // As spiraldb: entries are disposable and checked, so no fsync.
        builder.auto_sync(false);
        Ok(Self {
            cache: builder.build(),
        })
    }

    /// As spiraldb derives a key from canonical bytes.
    fn key(index: u64) -> ([u8; 32], String, u64, u64) {
        let digest: [u8; 32] = Sha256::digest(format!("cold_reads/blocks/{index}")).into();
        let hash = u64::from_le_bytes(digest[0..8].try_into().expect("8 bytes"));
        let secondary = u64::from_le_bytes(digest[8..16].try_into().expect("8 bytes"));
        (
            digest,
            format!("v1-{}", hex::encode(digest)),
            hash,
            secondary,
        )
    }

    fn put(&self, index: u64, payload: &[u8]) -> Result<(), Error> {
        let (digest, name, hash, secondary) = Self::key(index);
        self.cache.get_or_update(
            kismet_cache::Key::new(&name, hash, secondary),
            |_| CacheHitAction::Replace,
            |file, _old| Self::write_envelope(file, &digest, payload),
        )?;
        Ok(())
    }

    fn write_envelope(file: &mut File, digest: &[u8; 32], payload: &[u8]) -> std::io::Result<()> {
        file.write_all(Self::MAGIC)?;
        file.write_all(digest)?;
        file.write_all(&crc32fast::hash(payload).to_le_bytes())?;
        file.write_all(&(payload.len() as u64).to_le_bytes())?;
        file.write_all(payload)
    }

    /// Read as spiraldb's `read_envelope` reads it.
    fn get(&self, index: u64) -> Result<Option<Bytes>, Error> {
        let (digest, name, hash, secondary) = Self::key(index);
        let Some(mut file) = self
            .cache
            .get(kismet_cache::Key::new(&name, hash, secondary))?
        else {
            return Ok(None);
        };
        let file_len = file.metadata()?.len();
        let mut header = [0; Self::HEADER_LEN];
        if file_len < Self::HEADER_LEN as u64 || !Self::read_exact_or_miss(&mut file, &mut header)?
        {
            return Ok(None);
        }
        let (magic, rest) = header.split_at(Self::MAGIC.len());
        let (key_digest, rest) = rest.split_at(32);
        let (checksum, len) = rest.split_at(4);
        let len = u64::from_le_bytes(len.try_into().expect("8 bytes"));
        if magic != Self::MAGIC || key_digest != digest || file_len != Self::HEADER_LEN as u64 + len
        {
            return Ok(None);
        }
        let len = usize::try_from(len).expect("a block fits a usize");
        let Some(payload) = FreshRead::exact_at(&file, len, Self::HEADER_LEN as u64)? else {
            return Ok(None);
        };
        if crc32fast::hash(&payload).to_le_bytes() != checksum {
            return Ok(None);
        }
        Ok(Some(Bytes::from(payload)))
    }

    fn read_exact_or_miss(file: &mut File, buffer: &mut [u8]) -> std::io::Result<bool> {
        match file.read_exact(buffer) {
            Ok(()) => Ok(true),
            Err(error) if error.kind() == ErrorKind::UnexpectedEof => Ok(false),
            Err(error) => Err(error),
        }
    }
}

pub struct PageCacheBlocks {
    file: File,
}

impl PageCacheBlocks {
    fn new(dir: &FsPath, blocks: &Blocks) -> Result<Self, Error> {
        std::fs::create_dir_all(dir)?;
        let file = OpenOptions::new()
            .create(true)
            .truncate(true)
            .read(true)
            .write(true)
            .open(dir.join("blocks"))?;
        file.set_len(blocks.count() * Blocks::SIZE)?;
        Ok(Self { file })
    }

    fn write(&self, index: u64, value: &[u8]) -> Result<(), Error> {
        Ok(self.file.write_all_at(value, index * Blocks::SIZE)?)
    }

    fn read(&self, index: u64) -> Result<Bytes, Error> {
        let len = usize::try_from(Blocks::SIZE).expect("a block fits a usize");
        let bytes = FreshRead::exact_at(&self.file, len, index * Blocks::SIZE)?
            .ok_or("the reference's file ended inside a block")?;
        Ok(Bytes::from(bytes))
    }
}

/// Into unzeroed memory, as spiraldb's Kismet reads payloads (`read_exact_uninit`).
struct FreshRead;

impl FreshRead {
    fn exact_at(file: &File, len: usize, offset: u64) -> std::io::Result<Option<Vec<u8>>> {
        let mut buffer = Vec::with_capacity(len);
        while buffer.len() < len {
            let filled = buffer.len();
            let at =
                libc::off_t::try_from(offset + filled as u64).map_err(std::io::Error::other)?;
            let spare = &mut buffer.spare_capacity_mut()[..len - filled];
            // SAFETY: pread writes at most `spare.len()` bytes into memory the vector owns.
            let read = unsafe {
                libc::pread(file.as_raw_fd(), spare.as_mut_ptr().cast(), spare.len(), at)
            };
            match read {
                0 => return Ok(None),
                read if read < 0 => {
                    let error = std::io::Error::last_os_error();
                    if error.kind() != ErrorKind::Interrupted {
                        return Err(error);
                    }
                }
                read => {
                    let read = usize::try_from(read).expect("a positive count fits a usize");
                    // SAFETY: pread initialized these `read` bytes, within the vector's capacity.
                    unsafe { buffer.set_len(buffer.len() + read) };
                }
            }
        }
        Ok(Some(buffer))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::request_cost::CountedStore;
    use crate::request_cost::RequestCounter;

    #[tokio::test]
    async fn t4_stripes_across_multiple_dirs() {
        let root = tempfile::tempdir().unwrap();
        let dirs: Vec<PathBuf> = (0..3).map(|i| root.path().join(format!("d{i}"))).collect();
        let blocks = Blocks::new(9);
        let counter = Arc::new(RequestCounter::default());
        let source = Arc::new(CountedStore::new(blocks.store(), Arc::clone(&counter)));

        let cache = Arc::new(
            DiskCache::build(DiskCacheKind::T4, &dirs, &blocks, source, None)
                .await
                .unwrap(),
        );
        for index in 0..blocks.count() {
            cache.fill(index, &blocks).await.unwrap();
        }
        for dir in &dirs {
            assert!(
                dir.join("t4.cache").is_file(),
                "expected striped cache file in {}",
                dir.display()
            );
        }

        let cache = Arc::new(
            Arc::into_inner(cache)
                .expect("unique owner")
                .settled()
                .await
                .unwrap(),
        );
        let gets_before = counter.counts().gets();
        for index in 0..blocks.count() {
            let bytes = cache
                .read_block(index)
                .await
                .unwrap()
                .expect("cached on disk");
            assert_eq!(bytes, blocks.bytes(index));
        }
        assert_eq!(
            counter.counts().gets() - gets_before,
            0,
            "every striped block should hit disk without refetching"
        );
    }

    #[tokio::test]
    async fn single_dir_caches_reject_multiple_dirs() {
        let root = tempfile::tempdir().unwrap();
        let dirs = vec![root.path().join("a"), root.path().join("b")];
        let blocks = Blocks::new(2);

        let kinds: &[DiskCacheKind] = &[
            #[cfg(feature = "query-bench")]
            DiskCacheKind::Foyer,
            #[cfg(feature = "query-bench")]
            DiskCacheKind::FoyerTuned,
            #[cfg(feature = "query-bench")]
            DiskCacheKind::Kismet,
            DiskCacheKind::PageCache,
        ];
        for &kind in kinds {
            let err = DiskCache::build(kind, &dirs, &blocks, blocks.store(), None)
                .await
                .err()
                .expect("should reject multiple dirs");
            assert!(
                err.to_string().contains("supports a single --dir"),
                "unexpected error for {kind:?}: {err}"
            );
        }

        let err = DiskCache::build(DiskCacheKind::T4, &[], &blocks, blocks.store(), None)
            .await
            .err()
            .expect("should reject empty dirs");
        assert!(err.to_string().contains("at least one --dir"));
    }
}
