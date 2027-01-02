//! Unified in-memory simulated disk, file system, and open file handles shared by Shuttle
//! concurrency tests (`doc/12`) and deterministic simulations.
//!
//! Backed by a `std::sync::Mutex` (never Shuttle's): each filesystem operation takes the disk
//! whole, as a system call does, and adds no thread-switch point under Shuttle.

use std::collections::BTreeMap;
#[cfg(any(
    test,
    feature = "unstable-sim",
    all(feature = "simulation", feature = "__verify")
))]
use std::collections::BTreeSet;
use std::fmt;
use std::io;
use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::MutexGuard;
use std::sync::PoisonError;
use std::time::Duration;

use super::FileIdentity;
use crate::PAGE_SIZE_U64;
use crate::io::error::Error;
use crate::io::error::Result;
#[cfg(feature = "simulation")]
use crate::io::io_task::SimTaskHandle;
#[cfg(feature = "simulation")]
use crate::io::io_task::WorkerRequest;
#[cfg(any(feature = "simulation", all(test, feature = "shuttle")))]
use crate::io::sync::mpsc;

#[cfg(all(
    feature = "simulation",
    any(test, feature = "unstable-sim", feature = "__verify")
))]
#[derive(Clone, Copy, Debug)]
pub(crate) enum LogAppendFault {
    Error(io::ErrorKind),
    Tear(usize),
}

#[cfg(feature = "simulation")]
pub(crate) trait SimHost: Send + Sync {
    fn clock_now(&self) -> Duration;
    #[cfg(any(test, feature = "unstable-sim", feature = "__verify"))]
    fn take_log_append_fault(&self) -> Option<LogAppendFault>;

    /// The guard keeps the worker registered until the last worker handle drops.
    /// A task can keep its notification handle after that point.
    fn start_io_worker(
        self: Arc<Self>,
        files: Vec<OpenFile>,
        queue_depth: usize,
        rx: mpsc::Receiver<WorkerRequest>,
    ) -> io::Result<(Box<dyn Send + Sync>, SimTaskHandle)>;
}

/// A handle to the simulated machine's file system. Clones share the same disk.
#[derive(Clone)]
pub(crate) struct FileSystem {
    disk: Arc<Mutex<InMemoryDisk>>,
    #[cfg(feature = "simulation")]
    sim: Option<Arc<dyn SimHost>>,
}

#[cfg(any(test, all(feature = "shuttle", t4_simulated)))]
impl Default for FileSystem {
    fn default() -> Self {
        Self {
            disk: Arc::new(Mutex::new(InMemoryDisk::default())),
            #[cfg(feature = "simulation")]
            sim: None,
        }
    }
}

impl FileSystem {
    #[cfg(feature = "simulation")]
    pub(crate) fn with_host(disk: Arc<Mutex<InMemoryDisk>>, host: Arc<dyn SimHost>) -> Self {
        Self {
            disk,
            sim: Some(host),
        }
    }

    pub(crate) fn open_cache_file(&self, path: &Path, direct_io: bool) -> Result<OpenFile> {
        let now = self.now();
        let mut disk = self.disk();
        let inode = disk.named_or_made(path, now);
        Ok(disk.open(self, inode, true, direct_io))
    }

    #[cfg(any(unix, all(test, feature = "shuttle")))]
    pub(crate) fn open_existing(&self, path: &Path, writable: bool) -> io::Result<OpenFile> {
        let mut disk = self.disk();
        let inode = disk.named(path)?;
        Ok(disk.open(self, inode, writable, false))
    }

    pub(crate) fn write_and_open_read_append(
        &self,
        path: &Path,
        bytes: &[u8],
    ) -> io::Result<OpenFile> {
        #[cfg(all(test, feature = "shuttle"))]
        {
            let pause = self.disk().paused_paths.remove(path);
            if let Some(pause) = pause {
                pause.wait();
            }
        }
        let now = self.now();
        let mut disk = self.disk();
        #[cfg(all(test, feature = "shuttle"))]
        if disk.fail_writes_to.contains(path) {
            return Err(io::Error::new(
                io::ErrorKind::StorageFull,
                "simulated write failure",
            ));
        }
        #[cfg(all(feature = "shuttle", any(test, all(feature = "__fuzz", t4_simulated))))]
        if path.extension().is_some_and(|ext| ext == "tmp") {
            disk.faults.append_failed = false;
        }
        if let Some(replaced) = disk.names.remove(path) {
            disk.unname(replaced);
        }
        let inode = disk.named_or_made(path, now);
        disk.write_whole_inode(inode, bytes)?;
        Ok(disk.open(self, inode, true, false))
    }

    pub(crate) fn read(&self, path: &Path) -> io::Result<Vec<u8>> {
        self.disk().read_file(path)
    }

    pub(crate) fn remove(&self, path: &Path) -> io::Result<()> {
        let mut disk = self.disk();
        let inode = disk.names.remove(path).ok_or(io::ErrorKind::NotFound)?;
        disk.unname(inode);
        Ok(())
    }

    pub(crate) fn resolve_path(&self, path: &Path) -> io::Result<PathBuf> {
        Ok(path.to_owned())
    }

    pub(crate) fn file_identity(&self, path: &Path) -> io::Result<FileIdentity> {
        let disk = self.disk();
        let inode = disk.named(path)?;
        Ok(FileIdentity::new(disk.inode(inode).device, inode))
    }

    pub(crate) fn followed_file_identity(&self, path: &Path) -> io::Result<FileIdentity> {
        self.file_identity(path)
    }

    pub(crate) fn path_identities(
        &self,
        path: &Path,
    ) -> io::Result<(FileIdentity, Option<FileIdentity>)> {
        Ok((self.file_identity(path)?, None))
    }

    #[cfg(any(all(unix, feature = "__fuzz"), all(test, feature = "simulation")))]
    pub(crate) fn write(&self, path: &Path, bytes: &[u8]) -> io::Result<()> {
        let now = self.now();
        let mut disk = self.disk();
        let inode = disk.named_or_made(path, now);
        disk.write_whole_inode(inode, bytes)
    }

    #[cfg(all(test, feature = "shuttle"))]
    pub(crate) fn pausing_next_write_to(&self, path: &Path) -> WritePause {
        let (paused, pause) = PausedWrite::pair();
        self.disk().paused_paths.insert(path.to_owned(), paused);
        pause
    }

    #[cfg(all(test, feature = "shuttle"))]
    pub(crate) fn fail_writes_to(&self, path: &Path) {
        self.disk().fail_writes_to.insert(path.to_owned());
    }

    #[cfg(all(test, feature = "shuttle"))]
    pub(crate) fn allow_writes_to(&self, path: &Path) {
        self.disk().fail_writes_to.remove(path);
    }

    #[cfg(all(test, feature = "shuttle"))]
    #[expect(
        clippy::expect_used,
        reason = "The test must create the file before it injects faults."
    )]
    pub(crate) fn fail_data_writes_to(&self, path: &Path) {
        let mut disk = self.disk();
        let inode = disk.named(path).expect("target file exists");
        disk.fail_data_inodes.insert(inode);
    }

    pub(crate) fn rename(&self, from: &Path, to: &Path) -> io::Result<()> {
        let mut disk = self.disk();
        let inode = *disk.names.get(from).ok_or(io::ErrorKind::NotFound)?;
        if disk.names.get(to) == Some(&inode) {
            return Ok(());
        }
        let from_device = disk.inode(inode).device;
        let to_device = disk
            .names
            .get(to)
            .map(|&id| disk.inode(id).device)
            .unwrap_or_else(|| disk.device_for_path(to));
        if from_device != to_device {
            return Err(io::ErrorKind::CrossesDevices.into());
        }
        disk.names.remove(from);
        if let Some(replaced) = disk.names.insert(to.to_owned(), inode) {
            disk.unname(replaced);
        }
        Ok(())
    }

    pub(crate) fn boot_id(&self) -> io::Result<String> {
        Ok(self.disk().boot_id.clone())
    }

    /// Deterministic unique 16-byte owner id derived from the disk seed and counter.
    pub(crate) fn unique_id(&self) -> io::Result<[u8; 16]> {
        let mut disk = self.disk();
        disk.ids_made += 1;
        let mut id = [0u8; 16];
        id[..8].copy_from_slice(&disk.seed.to_le_bytes());
        id[8..].copy_from_slice(&disk.ids_made.to_le_bytes());
        Ok(id)
    }

    /// Another name for the file `existing` names: a lock is the file's, by any name.
    #[cfg(all(
        test,
        any(
            feature = "simulation",
            all(unix, feature = "object-store", feature = "shuttle")
        )
    ))]
    pub(crate) fn link(&self, existing: &Path, link: &Path) -> io::Result<()> {
        let mut disk = self.disk();
        let inode = disk.named(existing)?;
        if disk.names.contains_key(link) {
            return Err(io::ErrorKind::AlreadyExists.into());
        }
        if disk.inode(inode).device != disk.device_for_path(link) {
            return Err(io::ErrorKind::CrossesDevices.into());
        }
        disk.names.insert(link.to_owned(), inode);
        disk.inode_mut(inode).names += 1;
        Ok(())
    }

    /// The bytes the file at `path` takes on the drive.
    #[cfg(all(test, feature = "shuttle"))]
    pub(crate) fn allocated(&self, path: &Path) -> io::Result<u64> {
        let disk = self.disk();
        Ok(disk.inode(disk.named(path)?).data.allocated())
    }

    fn now(&self) -> Duration {
        #[cfg(feature = "simulation")]
        if let Some(host) = &self.sim {
            return host.clock_now();
        }
        Duration::ZERO
    }

    fn disk(&self) -> MutexGuard<'_, InMemoryDisk> {
        self.disk.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

#[cfg(all(feature = "shuttle", any(test, all(feature = "__fuzz", t4_simulated))))]
#[derive(Default)]
struct DiskFaults {
    read: bool,
    write: bool,
    log: bool,
    failed_chunks: usize,
    append_failed: bool,
}

#[cfg(all(
    unix,
    feature = "object-store",
    feature = "shuttle",
    any(test, all(feature = "__fuzz", t4_simulated))
))]
impl FileSystem {
    /// A replay probe must not consume the next application read fault.
    pub(crate) fn set_read_fault(&self, armed: bool) -> bool {
        std::mem::replace(&mut self.disk().faults.read, armed)
    }

    pub(crate) fn fail_next_chunk_write(&self) {
        self.disk().faults.write = true;
    }

    pub(crate) fn fail_next_log_append(&self) {
        self.disk().faults.log = true;
    }

    pub(crate) fn failed_chunks(&self) -> usize {
        self.disk().faults.failed_chunks
    }

    pub(crate) fn append_failed(&self) -> bool {
        self.disk().faults.append_failed
    }

    pub(crate) fn space_constrained(&self) -> bool {
        !self.disk().free_space_overrides.is_empty()
    }

    #[cfg(test)]
    pub(crate) fn create_file_on_device(&self, path: &Path, device: u64) {
        let now = self.now();
        let mut disk = self.disk();
        assert!(!disk.names.contains_key(path));
        let inode = disk.named_or_made(path, now);
        disk.inode_mut(inode).device = device;
    }

    pub(crate) fn set_free_bytes(&self, bytes: Option<u64>) {
        self.disk().set_free_space_override(bytes);
    }

    pub(crate) fn has_open_files(&self) -> bool {
        self.disk().inodes.values().any(|inode| inode.opens > 0)
    }

    pub(crate) fn rotate_boot_id(&self) {
        let mut disk = self.disk();
        let id = format!("00000000-0000-0000-0000-{:012x}", disk.process_epoch);
        disk.crash_process(Some(id));
    }
}

pub(crate) struct InMemoryDisk {
    #[cfg(all(feature = "shuttle", any(test, all(feature = "__fuzz", t4_simulated))))]
    faults: DiskFaults,
    names: BTreeMap<PathBuf, u64>,
    inodes: BTreeMap<u64, Inode>,
    inodes_made: u64,
    opens: u64,
    ids_made: u64,
    seed: u64,
    boot_id: String,
    process_epoch: u64,
    #[cfg(all(
        feature = "simulation",
        any(test, feature = "unstable-sim", feature = "__verify")
    ))]
    path_devices: BTreeMap<PathBuf, u64>,
    #[cfg(all(
        feature = "simulation",
        any(test, feature = "unstable-sim", feature = "__verify")
    ))]
    prefix_devices: BTreeMap<String, u64>,
    #[cfg(all(
        feature = "simulation",
        any(test, feature = "unstable-sim", feature = "__verify")
    ))]
    cow_devices: BTreeSet<u64>,
    #[cfg(any(test, feature = "unstable-sim", feature = "__verify"))]
    free_space_overrides: BTreeMap<u64, u64>,
    #[cfg(all(test, feature = "shuttle"))]
    paused_paths: BTreeMap<PathBuf, PausedWrite>,
    #[cfg(all(test, feature = "shuttle"))]
    fail_writes_to: BTreeSet<PathBuf>,
    #[cfg(all(test, feature = "shuttle"))]
    fail_data_inodes: BTreeSet<u64>,
}

#[cfg(any(test, all(feature = "shuttle", t4_simulated)))]
impl Default for InMemoryDisk {
    fn default() -> Self {
        Self::new(0, "00000000-0000-0000-0000-000000000000".to_owned())
    }
}

impl InMemoryDisk {
    /// Far past what any test writes, so it fills only when constrained or overridden.
    const CAPACITY: u64 = 1 << 40;
    const DEFAULT_DEVICE: u64 = 0;

    pub(crate) fn new(seed: u64, boot_id: String) -> Self {
        Self {
            names: BTreeMap::new(),
            inodes: BTreeMap::new(),
            inodes_made: 0,
            opens: 0,
            ids_made: 0,
            seed,
            boot_id,
            process_epoch: 1,
            #[cfg(all(feature = "shuttle", any(test, all(feature = "__fuzz", t4_simulated))))]
            faults: DiskFaults::default(),
            #[cfg(all(
                feature = "simulation",
                any(test, feature = "unstable-sim", feature = "__verify")
            ))]
            path_devices: BTreeMap::new(),
            #[cfg(all(
                feature = "simulation",
                any(test, feature = "unstable-sim", feature = "__verify")
            ))]
            prefix_devices: BTreeMap::new(),
            #[cfg(all(
                feature = "simulation",
                any(test, feature = "unstable-sim", feature = "__verify")
            ))]
            cow_devices: BTreeSet::new(),
            #[cfg(any(test, feature = "unstable-sim", feature = "__verify"))]
            free_space_overrides: BTreeMap::new(),
            #[cfg(all(test, feature = "shuttle"))]
            paused_paths: BTreeMap::new(),
            #[cfg(all(test, feature = "shuttle"))]
            fail_writes_to: BTreeSet::new(),
            #[cfg(all(test, feature = "shuttle"))]
            fail_data_inodes: BTreeSet::new(),
        }
    }

    #[cfg(feature = "simulation")]
    pub(crate) fn process_epoch(&self) -> u64 {
        self.process_epoch
    }
}

#[cfg(all(
    feature = "simulation",
    any(test, feature = "unstable-sim", feature = "__verify")
))]
impl InMemoryDisk {
    pub(crate) fn boot_id(&self) -> &str {
        &self.boot_id
    }

    pub(crate) fn set_path_device(&mut self, path: &Path, device: u64) {
        let mut paths = self.path_devices.clone();
        paths.insert(path.to_owned(), device);
        self.update_inode_devices(&paths, &self.prefix_devices.clone());
        self.path_devices = paths;
    }

    pub(crate) fn set_prefix_device(&mut self, prefix: &str, device: u64) {
        let mut prefixes = self.prefix_devices.clone();
        prefixes.insert(prefix.to_owned(), device);
        self.update_inode_devices(&self.path_devices.clone(), &prefixes);
        self.prefix_devices = prefixes;
    }

    fn update_inode_devices(
        &mut self,
        paths: &BTreeMap<PathBuf, u64>,
        prefixes: &BTreeMap<String, u64>,
    ) {
        let mut updates = Vec::new();
        for (path, &inode_id) in &self.names {
            let resolved = Self::resolve_device(path, paths, prefixes);
            let inode = self.inode(inode_id);
            if inode.device == resolved {
                continue;
            }
            assert!(
                inode.opens == 0,
                "cannot reassign simulated device of open file '{}' ({} -> {resolved}); configure device mappings before opening files",
                path.display(),
                inode.device
            );
            assert!(
                inode.data.allocated() == 0,
                "cannot reassign simulated device of non-empty file '{}' ({} -> {resolved}); configure device mappings before writing files",
                path.display(),
                inode.device
            );
            updates.push((inode_id, resolved));
        }

        for (inode_id, resolved) in updates {
            self.inode_mut(inode_id).device = resolved;
        }
    }

    pub(crate) fn file_device(&self, path: &Path) -> io::Result<u64> {
        Ok(self.inode(self.named(path)?).device)
    }

    pub(crate) fn set_overwrites_allocate_blocks(&mut self, enabled: bool) {
        self.set_device_overwrites_allocate_blocks(Self::DEFAULT_DEVICE, enabled);
    }

    pub(crate) fn overwrites_allocate_blocks(&self) -> bool {
        self.is_cow_device(Self::DEFAULT_DEVICE)
    }

    pub(crate) fn set_device_overwrites_allocate_blocks(&mut self, device: u64, enabled: bool) {
        assert!(
            !self
                .inodes
                .values()
                .any(|inode| inode.device == device && inode.opens > 0),
            "cannot set the copy-on-write mode while a file is open on simulated device {device}"
        );
        if enabled {
            self.cow_devices.insert(device);
        } else {
            self.cow_devices.remove(&device);
        }
    }

    pub(crate) fn free_space_override(&self) -> Option<u64> {
        self.device_free_space_override(Self::DEFAULT_DEVICE)
    }

    pub(crate) fn device_free_space_override(&self, device: u64) -> Option<u64> {
        self.free_space_overrides.get(&device).copied()
    }

    pub(crate) fn truncate_file(&mut self, path: &Path, size: u64) -> io::Result<()> {
        let inode = self.named(path)?;
        self.set_inode_size(inode, size)
    }

    pub(crate) fn file_size(&self, path: &Path) -> io::Result<u64> {
        let inode = self.named(path)?;
        Ok(self.inode(inode).data.size())
    }

    fn matches_prefix(path: &Path, raw_prefix: &str) -> bool {
        let path_str = path.to_string_lossy();
        if let Some(stem) = raw_prefix.strip_suffix('*') {
            path_str.starts_with(stem)
        } else {
            path.starts_with(Path::new(raw_prefix))
                || (raw_prefix.ends_with('/') && path_str.starts_with(raw_prefix))
        }
    }

    fn device_for_path(&self, path: &Path) -> u64 {
        Self::resolve_device(path, &self.path_devices, &self.prefix_devices)
    }

    fn resolve_device(
        path: &Path,
        paths: &BTreeMap<PathBuf, u64>,
        prefixes: &BTreeMap<String, u64>,
    ) -> u64 {
        if let Some(&device) = paths.get(path) {
            return device;
        }
        if path.extension().and_then(|ext| ext.to_str()) == Some("tmp") {
            let stem = path.with_extension("");
            if let Some(&device) = paths.get(&stem) {
                return device;
            }
        }
        if let Some((_, &device)) = prefixes
            .iter()
            .filter(|(prefix, _)| Self::matches_prefix(path, prefix))
            .max_by_key(|(prefix, _)| prefix.len())
        {
            return device;
        }
        Self::DEFAULT_DEVICE
    }

    pub(crate) fn is_cow_device(&self, device: u64) -> bool {
        self.cow_devices.contains(&device)
    }
}

#[cfg(not(all(
    feature = "simulation",
    any(test, feature = "unstable-sim", feature = "__verify")
)))]
impl InMemoryDisk {
    fn device_for_path(&self, _path: &Path) -> u64 {
        Self::DEFAULT_DEVICE
    }

    fn is_cow_device(&self, _device: u64) -> bool {
        false
    }
}

#[cfg(any(
    all(
        feature = "simulation",
        any(test, feature = "unstable-sim", feature = "__verify")
    ),
    all(unix, test, feature = "object-store")
))]
impl InMemoryDisk {
    pub(crate) fn set_free_space_override(&mut self, bytes: Option<u64>) {
        self.set_device_free_space_override(Self::DEFAULT_DEVICE, bytes);
    }

    pub(crate) fn set_device_free_space_override(&mut self, device: u64, bytes: Option<u64>) {
        match bytes {
            Some(bytes) => {
                self.free_space_overrides.insert(device, bytes);
            }
            None => {
                self.free_space_overrides.remove(&device);
            }
        }
    }
}

impl InMemoryDisk {
    /// Releases all `flock` locks and open counts held by the current epoch and advances to the
    /// next epoch, reclaiming any unlinked inodes immediately.
    #[cfg(any(feature = "simulation", all(unix, test, feature = "object-store")))]
    pub(crate) fn crash_process(&mut self, next_boot_id: Option<String>) -> u64 {
        let crashed_epoch = self.process_epoch;
        self.process_epoch = self.process_epoch.wrapping_add(1);
        let inode_ids: Vec<u64> = self.inodes.keys().copied().collect();
        for inode_id in inode_ids {
            let inode = self.inode_mut(inode_id);
            if inode
                .locked_by
                .is_some_and(|(_, epoch)| epoch == crashed_epoch)
            {
                inode.locked_by = None;
            }
            inode.opens = 0;
            self.forget_if_unreachable(inode_id);
        }
        if let Some(boot_id) = next_boot_id {
            self.boot_id = boot_id;
        }
        crashed_epoch
    }

    pub(crate) fn read_file(&self, path: &Path) -> io::Result<Vec<u8>> {
        self.inode(self.named(path)?).data.read_all()
    }

    fn named(&self, path: &Path) -> io::Result<u64> {
        self.names
            .get(path)
            .copied()
            .ok_or_else(|| io::ErrorKind::NotFound.into())
    }

    /// An inode number is never given twice, so a file made again is another file.
    fn named_or_made(&mut self, path: &Path, now: Duration) -> u64 {
        if let Some(&inode) = self.names.get(path) {
            return inode;
        }
        let device = self.device_for_path(path);
        self.inodes_made += 1;
        let inode = self.inodes_made;
        self.names.insert(path.to_owned(), inode);
        self.inodes.insert(
            inode,
            Inode {
                device,
                data: SparsePages::default(),
                locked_by: None,
                opens: 0,
                names: 1,
                created: now,
            },
        );
        inode
    }

    fn inode(&self, inode: u64) -> &Inode {
        &self.inodes[&inode]
    }

    #[expect(
        clippy::expect_used,
        reason = "The disk retains each named or open inode."
    )]
    fn inode_mut(&mut self, inode: u64) -> &mut Inode {
        self.inodes.get_mut(&inode).expect("a named or open inode")
    }

    fn unname(&mut self, inode: u64) {
        self.inode_mut(inode).names -= 1;
        self.forget_if_unreachable(inode);
    }

    fn forget_if_unreachable(&mut self, inode: u64) {
        let gone = self.inode(inode);
        if gone.names == 0
            && gone.opens == 0
            && let Some(_removed) = self.inodes.remove(&inode)
        {
            #[cfg(any(test, feature = "unstable-sim", feature = "__verify"))]
            self.credit_freed_bytes(_removed.device, _removed.data.allocated());
        }
    }

    fn open(
        &mut self,
        file_system: &FileSystem,
        inode: u64,
        writable: bool,
        direct_io: bool,
    ) -> OpenFile {
        self.opens += 1;
        let entry = self.inode_mut(inode);
        entry.opens += 1;
        OpenFile(Arc::new(OpenDescription {
            file_system: file_system.clone(),
            inode,
            open: self.opens,
            process_epoch: self.process_epoch,
            writable,
            direct_io,
            #[cfg(all(test, feature = "shuttle"))]
            paused_write: Mutex::default(),
        }))
    }

    fn free_bytes_on(&self, device: u64) -> u64 {
        #[cfg(any(test, feature = "unstable-sim", feature = "__verify"))]
        if let Some(&free) = self.free_space_overrides.get(&device) {
            return free;
        }
        let allocated = self
            .inodes
            .values()
            .filter(|inode| inode.device == device)
            .map(|inode| inode.data.allocated())
            .sum::<u64>();
        Self::CAPACITY.saturating_sub(allocated)
    }

    #[cfg(any(test, feature = "unstable-sim", feature = "__verify"))]
    fn credit_freed_bytes(&mut self, device: u64, freed: u64) {
        if let Some(free) = self.free_space_overrides.get_mut(&device) {
            *free = free.saturating_add(freed);
        }
    }

    fn set_inode_size(&mut self, inode_id: u64, size: u64) -> io::Result<()> {
        SparsePages::check_extent(size, 0)?;
        #[cfg(any(test, feature = "unstable-sim", feature = "__verify"))]
        let (device, before) = {
            let inode = self.inode(inode_id);
            (inode.device, inode.data.allocated())
        };
        self.inode_mut(inode_id).data.set_size(size);
        #[cfg(any(test, feature = "unstable-sim", feature = "__verify"))]
        {
            let after = self.inode(inode_id).data.allocated();
            self.credit_freed_bytes(device, before.saturating_sub(after));
        }
        Ok(())
    }

    fn write_inode_at(&mut self, inode_id: u64, bytes: &[u8], offset: u64) -> io::Result<()> {
        SparsePages::check_extent(offset, bytes.len())?;
        #[cfg(any(test, feature = "unstable-sim", feature = "__verify"))]
        {
            let inode = self.inode(inode_id);
            let device = inode.device;
            if let Some(&free) = self.free_space_overrides.get(&device) {
                let cow = self.is_cow_device(device);
                let (required, net_new) =
                    inode.data.write_allocation_bytes(bytes.len(), offset, cow);
                if required > free {
                    return Err(io::Error::from_raw_os_error(Error::raw_os_error(
                        io::ErrorKind::StorageFull,
                    )));
                }
                self.free_space_overrides.insert(device, free - net_new);
            }
        }
        self.inode_mut(inode_id).data.write_at(bytes, offset);
        Ok(())
    }

    fn write_whole_inode(&mut self, inode_id: u64, bytes: &[u8]) -> io::Result<()> {
        self.set_inode_size(inode_id, 0)?;
        self.write_inode_at(inode_id, bytes, 0)
    }
}

struct Inode {
    device: u64,
    data: SparsePages,
    /// `(open_id, process_epoch)` whose `flock` it is.
    locked_by: Option<(u64, u64)>,
    opens: usize,
    names: usize,
    created: Duration,
}

/// A `try_clone` shares the open, and with it its lock, held till every clone drops.
pub(crate) struct OpenFile(Arc<OpenDescription>);

struct OpenDescription {
    file_system: FileSystem,
    inode: u64,
    /// Which open holds a lock: two opens of a file conflict, in one process too.
    open: u64,
    process_epoch: u64,
    writable: bool,
    direct_io: bool,
    #[cfg(all(test, feature = "shuttle"))]
    paused_write: Mutex<Option<PausedWrite>>,
}

impl OpenFile {
    pub(crate) fn is_direct_io(&self) -> bool {
        self.0.direct_io
    }

    #[cfg(all(feature = "simulation", feature = "shuttle", any(test, t4_simulated)))]
    pub(crate) fn is_simulated(&self) -> bool {
        self.0.file_system.sim.is_some()
    }

    #[cfg(all(feature = "simulation", feature = "shuttle", any(test, t4_simulated)))]
    pub(crate) fn into_sim(self) -> std::result::Result<Self, Self> {
        if self.is_simulated() {
            Ok(self)
        } else {
            Err(self)
        }
    }

    #[cfg(feature = "simulation")]
    #[expect(clippy::expect_used, reason = "Each simulated worker requires a host.")]
    pub(crate) fn host(&self) -> &Arc<dyn SimHost> {
        self.0
            .file_system
            .sim
            .as_ref()
            .expect("a simulated worker needs a host")
    }

    #[cfg(feature = "simulation")]
    pub(crate) fn process_epoch(&self) -> u64 {
        self.0.process_epoch
    }

    fn active_disk(&self) -> io::Result<MutexGuard<'_, InMemoryDisk>> {
        let disk = self.0.file_system.disk();
        self.0.check_epoch(&disk)?;
        Ok(disk)
    }

    pub(crate) fn check_active(&self) -> io::Result<()> {
        self.active_disk().map(drop)
    }

    pub(crate) fn try_lock(&self) -> Result<()> {
        let mut disk = self.active_disk().map_err(Error::Io)?;
        let inode = disk.inode_mut(self.0.inode);
        match inode.locked_by {
            Some((holder, _)) if holder != self.0.open => Err(Error::Busy),
            _ => {
                inode.locked_by = Some((self.0.open, self.0.process_epoch));
                Ok(())
            }
        }
    }

    #[cfg(all(
        unix,
        feature = "simulation",
        not(all(feature = "shuttle", any(test, t4_simulated)))
    ))]
    pub(crate) fn unlock(&self) -> io::Result<()> {
        let mut disk = self.active_disk()?;
        let inode = disk.inode_mut(self.0.inode);
        if inode.locked_by == Some((self.0.open, self.0.process_epoch)) {
            inode.locked_by = None;
        }
        Ok(())
    }

    pub(crate) fn size(&self) -> io::Result<u64> {
        Ok(self.active_disk()?.inode(self.0.inode).data.size())
    }

    pub(crate) fn set_size(&self, size: u64) -> io::Result<()> {
        self.active_disk()?.set_inode_size(self.0.inode, size)
    }

    pub(crate) fn identity(&self) -> io::Result<FileIdentity> {
        let device = self.active_disk()?.inode(self.0.inode).device;
        Ok(FileIdentity::new(device, self.0.inode))
    }

    pub(crate) fn created(&self) -> Option<Duration> {
        Some(self.active_disk().ok()?.inode(self.0.inode).created)
    }

    pub(crate) fn overwrites_allocate_blocks(&self) -> bool {
        if cfg!(all(
            feature = "simulation",
            any(test, feature = "unstable-sim", feature = "__verify")
        )) && let Ok(disk) = self.active_disk()
        {
            return disk.is_cow_device(disk.inode(self.0.inode).device);
        }
        false
    }

    pub(crate) fn free_bytes(&self) -> io::Result<u64> {
        let disk = self.active_disk()?;
        let device = disk.inode(self.0.inode).device;
        Ok(disk.free_bytes_on(device))
    }

    pub(crate) fn try_clone(&self) -> io::Result<Self> {
        self.check_active()?;
        Ok(Self(Arc::clone(&self.0)))
    }

    #[cfg(unix)]
    pub(crate) fn is_writable(&self) -> io::Result<bool> {
        self.check_active()?;
        Ok(self.0.writable)
    }

    pub(crate) fn read_at(&self, buf: &mut [u8], offset: u64) -> io::Result<usize> {
        // SAFETY: `buf` is valid for `buf.len()` writable bytes and disjoint from the simulated disk.
        unsafe { self.read_at_ptr_capped(buf.as_mut_ptr(), buf.len(), offset, buf.len()) }
    }

    /// Reads up to `max_bytes.min(buf_len)` bytes into `buf_ptr` without forming a Rust slice
    /// reference over potentially peer-writable shared-memory pages.
    ///
    /// # Safety
    ///
    /// `buf_ptr` must be valid for `buf_len` writable bytes for the duration of this call.
    pub(crate) unsafe fn read_at_ptr_capped(
        &self,
        buf_ptr: *mut u8,
        buf_len: usize,
        offset: u64,
        max_bytes: usize,
    ) -> io::Result<usize> {
        SparsePages::check_extent(offset, buf_len)?;
        self.0.check_direct(offset, buf_ptr.cast_const(), buf_len)?;
        let disk = self.active_disk()?;
        let cap = max_bytes.min(buf_len);
        #[cfg(all(feature = "shuttle", any(test, all(feature = "__fuzz", t4_simulated))))]
        let mut disk = disk;
        #[cfg(all(feature = "shuttle", any(test, all(feature = "__fuzz", t4_simulated))))]
        if cap > 0 && offset >= PAGE_SIZE_U64 && std::mem::take(&mut disk.faults.read) {
            disk.faults.failed_chunks += 1;
            return Err(io::Error::other("simulated chunk read failure"));
        }
        // SAFETY: caller guarantees `buf_ptr` is valid for `buf_len >= cap` writable bytes.
        Ok(unsafe {
            disk.inode(self.0.inode)
                .data
                .read_at_ptr(buf_ptr, cap, offset)
        })
    }

    pub(crate) fn write_at(&self, bytes: &[u8], offset: u64) -> io::Result<usize> {
        // SAFETY: `bytes` is valid for `bytes.len()` readable bytes.
        unsafe { self.write_at_ptr_capped(bytes.as_ptr(), bytes.len(), offset, bytes.len()) }
    }

    /// Writes up to `max_bytes.min(buf_len)` bytes from `buf_ptr` while checking `O_DIRECT`
    /// alignment on the submitted `(offset, buf_ptr, buf_len)` slice.
    ///
    /// # Safety
    ///
    /// `buf_ptr` must be valid for `buf_len` readable bytes for the duration of this call.
    pub(crate) unsafe fn write_at_ptr_capped(
        &self,
        buf_ptr: *const u8,
        buf_len: usize,
        offset: u64,
        max_bytes: usize,
    ) -> io::Result<usize> {
        self.0.check_writable()?;
        // Check the full request before a fault can shorten it.
        SparsePages::check_extent(offset, buf_len)?;
        self.0.check_direct(offset, buf_ptr, buf_len)?;
        #[cfg(all(test, feature = "shuttle"))]
        self.0.wait_if_paused();
        let cap = max_bytes.min(buf_len);
        let mut disk = self.active_disk()?;
        if cap == 0 {
            return Ok(0);
        }
        #[cfg(all(test, feature = "shuttle"))]
        if offset >= PAGE_SIZE_U64 && disk.fail_data_inodes.contains(&self.0.inode) {
            return Err(io::Error::other("simulated chunk data write failure"));
        }
        #[cfg(all(feature = "shuttle", any(test, all(feature = "__fuzz", t4_simulated))))]
        if offset >= PAGE_SIZE_U64 && std::mem::take(&mut disk.faults.write) {
            disk.faults.failed_chunks += 1;
            return Err(io::ErrorKind::StorageFull.into());
        }
        // SAFETY: caller guarantees `buf_ptr` is valid for `buf_len >= cap` readable bytes.
        let bytes = unsafe { std::slice::from_raw_parts(buf_ptr, cap) };
        disk.write_inode_at(self.0.inode, bytes, offset)?;
        Ok(cap)
    }

    pub(crate) fn append(&self, bytes: &[u8]) -> io::Result<()> {
        self.0.check_writable()?;
        #[cfg(all(
            feature = "simulation",
            any(test, feature = "unstable-sim", feature = "__verify")
        ))]
        if let Some(host) = &self.0.file_system.sim {
            self.check_active()?;
            let fault = host.take_log_append_fault();
            let mut disk = self.active_disk()?;
            return match fault {
                Some(LogAppendFault::Error(kind)) => {
                    Err(io::Error::new(kind, "injected simulated log append error"))
                }
                Some(LogAppendFault::Tear(keep_bytes)) => {
                    let keep = keep_bytes.min(bytes.len());
                    let end = disk.inode(self.0.inode).data.size();
                    SparsePages::check_extent(end, bytes.len())?;
                    disk.write_inode_at(self.0.inode, &bytes[..keep], end)?;
                    Err(io::Error::new(
                        io::ErrorKind::WriteZero,
                        format!(
                            "injected simulated torn log append ({keep} of {} bytes)",
                            bytes.len()
                        ),
                    ))
                }
                None => {
                    let end = disk.inode(self.0.inode).data.size();
                    disk.write_inode_at(self.0.inode, bytes, end)
                }
            };
        }
        let mut disk = self.active_disk()?;
        #[cfg(all(feature = "shuttle", any(test, all(feature = "__fuzz", t4_simulated))))]
        if std::mem::take(&mut disk.faults.log) {
            disk.faults.append_failed = true;
            return Err(io::ErrorKind::StorageFull.into());
        }
        let end = disk.inode(self.0.inode).data.size();
        disk.write_inode_at(self.0.inode, bytes, end)
    }

    /// The next `write_at` waits, before it lands, until the test resumes it.
    #[cfg(all(test, feature = "shuttle"))]
    pub(crate) fn pausing_next_write(&self) -> WritePause {
        let (paused, pause) = PausedWrite::pair();
        *self
            .0
            .paused_write
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = Some(paused);
        pause
    }
}

impl fmt::Debug for OpenFile {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("OpenFile")
            .field("inode", &self.0.inode)
            .field("epoch", &self.0.process_epoch)
            .finish_non_exhaustive()
    }
}

impl OpenDescription {
    fn ebadf() -> io::Error {
        #[cfg(unix)]
        const CODE: i32 = libc::EBADF;
        #[cfg(windows)]
        const CODE: i32 = 6; // ERROR_INVALID_HANDLE
        #[cfg(not(any(unix, windows)))]
        const CODE: i32 = 9;
        io::Error::from_raw_os_error(CODE)
    }

    fn check_epoch(&self, disk: &InMemoryDisk) -> io::Result<()> {
        if self.process_epoch != disk.process_epoch {
            return Err(io::Error::new(
                io::ErrorKind::BrokenPipe,
                "simulated process crashed",
            ));
        }
        Ok(())
    }

    fn check_writable(&self) -> io::Result<()> {
        match self.writable {
            true => Ok(()),
            false => Err(Self::ebadf()),
        }
    }

    /// Linux's `O_DIRECT` refuses an I/O off the drive's sectors, of 4 KiB at most.
    fn check_direct(&self, offset: u64, ptr: *const u8, len: usize) -> io::Result<()> {
        let on_pages = [offset, len as u64, ptr.addr() as u64]
            .iter()
            .all(|value| value.is_multiple_of(PAGE_SIZE_U64));
        match !self.direct_io || on_pages {
            true => Ok(()),
            false => Err(io::Error::from_raw_os_error(Error::raw_os_error(
                io::ErrorKind::InvalidInput,
            ))),
        }
    }

    /// Outside the disk's lock, which other threads take while this one waits.
    #[cfg(all(test, feature = "shuttle"))]
    fn wait_if_paused(&self) {
        let paused = self
            .paused_write
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take();
        if let Some(paused) = paused {
            paused.wait();
        }
    }
}

impl Drop for OpenDescription {
    fn drop(&mut self) {
        let mut disk = self.file_system.disk();
        if self.process_epoch != disk.process_epoch {
            return;
        }
        let inode = disk.inode_mut(self.inode);
        if inode.locked_by == Some((self.open, self.process_epoch)) {
            inode.locked_by = None;
        }
        inode.opens -= 1;
        disk.forget_if_unreachable(self.inode);
    }
}

#[derive(Default)]
struct SparsePages {
    size: u64,
    /// Only the pages written: a file is sized, never allocated.
    pages: BTreeMap<u64, Box<[u8]>>,
}

impl SparsePages {
    const MAX_FILE_OFFSET: u64 = i64::MAX as u64;
    // A virtual memory reservation does not guarantee physical memory for sparse holes.
    const MAX_READ_ALL_BYTES: u64 = 1 << 30;

    fn check_extent(offset: u64, len: usize) -> io::Result<()> {
        if offset
            .checked_add(len as u64)
            .is_none_or(|end| end > Self::MAX_FILE_OFFSET)
        {
            return Err(io::ErrorKind::InvalidInput.into());
        }
        Ok(())
    }

    fn size(&self) -> u64 {
        self.size
    }

    fn read_all(&self) -> io::Result<Vec<u8>> {
        if self.size > Self::MAX_READ_ALL_BYTES {
            return Err(io::ErrorKind::OutOfMemory.into());
        }
        let size = usize::try_from(self.size).map_err(|_| io::ErrorKind::OutOfMemory)?;
        let mut bytes = Vec::new();
        bytes
            .try_reserve_exact(size)
            .map_err(|_| io::ErrorKind::OutOfMemory)?;
        // SAFETY: `bytes` has capacity for `size` writable bytes.
        let read = unsafe { self.read_at_ptr(bytes.as_mut_ptr(), size, 0) };
        // SAFETY: `read_at_ptr` initialized `read` bytes at the start of `bytes`.
        unsafe { bytes.set_len(read) };
        Ok(bytes)
    }

    /// As `pread`: short past the end; a page never written reads as zeros.
    ///
    /// # Safety
    ///
    /// `dst` must be valid for `max_len` writable bytes and must not overlap `self.pages`.
    #[expect(
        clippy::cast_possible_truncation,
        reason = "The destination length bounds the copy."
    )]
    unsafe fn read_at_ptr(&self, dst: *mut u8, max_len: usize, offset: u64) -> usize {
        let len = self.size.saturating_sub(offset).min(max_len as u64) as usize;
        let mut done = 0;
        while done < len {
            let (page, within, n) = Self::span(offset + done as u64, len - done);
            // SAFETY: `done + n <= len <= max_len`, so `dst.add(done)` is writable for `n` bytes.
            let into = unsafe { dst.add(done) };
            match self.pages.get(&page) {
                Some(bytes) => {
                    // SAFETY: `bytes` and `into` are disjoint and valid for `n` bytes.
                    unsafe {
                        std::ptr::copy_nonoverlapping(bytes.as_ptr().add(within), into, n);
                    }
                }
                None => {
                    // SAFETY: `into` is writable for `n` bytes.
                    unsafe {
                        std::ptr::write_bytes(into, 0, n);
                    }
                }
            }
            done += n;
        }
        len
    }

    fn write_at(&mut self, bytes: &[u8], offset: u64) {
        let mut done = 0;
        while done < bytes.len() {
            let (page, within, n) = Self::span(offset + done as u64, bytes.len() - done);
            let stored = self
                .pages
                .entry(page)
                .or_insert_with(|| vec![0; crate::PAGE_SIZE].into());
            stored[within..within + n].copy_from_slice(&bytes[done..done + n]);
            done += n;
        }
        self.size = self.size.max(offset + bytes.len() as u64);
    }

    /// Bytes cut off are gone: grown again, the file reads zeros there.
    fn set_size(&mut self, size: u64) {
        self.pages.split_off(&size.div_ceil(PAGE_SIZE_U64));
        if let Some(last) = self.pages.get_mut(&(size / PAGE_SIZE_U64)) {
            last[(size % PAGE_SIZE_U64) as usize..].fill(0);
        }
        self.size = size;
    }

    fn allocated(&self) -> u64 {
        self.pages.len() as u64 * PAGE_SIZE_U64
    }

    #[cfg(any(test, feature = "unstable-sim", feature = "__verify"))]
    fn write_allocation_bytes(&self, len: usize, offset: u64, cow: bool) -> (u64, u64) {
        if len == 0 {
            return (0, 0);
        }
        let first_page = offset / PAGE_SIZE_U64;
        let last_page = (offset + len as u64 - 1) / PAGE_SIZE_U64;
        let total_pages = last_page - first_page + 1;
        let new_pages = (first_page..=last_page)
            .filter(|page| !self.pages.contains_key(page))
            .count() as u64;
        let net_new = new_pages.saturating_mul(PAGE_SIZE_U64);
        let required = if cow {
            total_pages.saturating_mul(PAGE_SIZE_U64)
        } else {
            net_new
        };
        (required, net_new)
    }

    /// The page `at` falls in, where in it, and how many of `left` bytes fit before its end.
    fn span(at: u64, left: usize) -> (u64, usize, usize) {
        let within = (at % PAGE_SIZE_U64) as usize;
        (
            at / PAGE_SIZE_U64,
            within,
            left.min(crate::PAGE_SIZE - within),
        )
    }
}

#[cfg(all(test, feature = "shuttle"))]
struct PausedWrite {
    started: mpsc::Sender<()>,
    release: mpsc::Receiver<()>,
}

#[cfg(all(test, feature = "shuttle"))]
impl PausedWrite {
    fn pair() -> (Self, WritePause) {
        let (announce, started) = mpsc::channel();
        let (release, resume) = mpsc::channel();
        let paused = PausedWrite {
            started: announce,
            release: resume,
        };
        (paused, WritePause { started, release })
    }

    #[expect(
        clippy::unwrap_used,
        reason = "The test requires both ends of the pause channel."
    )]
    fn wait(self) {
        self.started.send(()).unwrap();
        self.release.recv().unwrap();
    }
}

#[cfg(all(test, feature = "shuttle"))]
pub(crate) struct WritePause {
    started: mpsc::Receiver<()>,
    release: mpsc::Sender<()>,
}

#[cfg(all(test, feature = "shuttle"))]
impl WritePause {
    #[expect(
        clippy::unwrap_used,
        reason = "The test requires both ends of the pause channel."
    )]
    pub(crate) fn wait_until_started(&self) {
        self.started.recv().unwrap();
    }

    #[expect(
        clippy::unwrap_used,
        reason = "The test requires both ends of the pause channel."
    )]
    pub(crate) fn resume(self) {
        self.release.send(()).unwrap();
    }
}

#[cfg(test)]
#[cfg(feature = "simulation")]
#[expect(
    clippy::cast_possible_truncation,
    reason = "The test fixtures use bounded ranges and low bytes for data patterns."
)]
mod tests {
    use std::path::Path;

    use super::FileSystem;
    use crate::PAGE_SIZE_U64;

    #[test]
    fn stale_metadata_after_unlink_and_process_crash() {
        let fs = FileSystem::default();
        let path = Path::new("unlinked");
        let file = fs.write_and_open_read_append(path, b"abc").unwrap();
        fs.remove(path).unwrap();
        assert_eq!(file.size().unwrap(), 3);
        fs.disk().crash_process(None);
        for error in [
            file.size().unwrap_err(),
            file.free_bytes().unwrap_err(),
            file.identity().unwrap_err(),
        ] {
            assert_eq!(error.kind(), std::io::ErrorKind::BrokenPipe);
        }
        assert_eq!(file.created(), None);
    }

    #[test]
    fn occupied_link_and_same_inode_rename_preserve_both_names() {
        let fs = FileSystem::default();
        fs.disk().set_prefix_device("other/", 1);
        let (a, b, alias, cross) = (
            Path::new("a"),
            Path::new("b"),
            Path::new("alias"),
            Path::new("other/alias"),
        );
        fs.write(a, b"a").unwrap();
        fs.write(b, b"b").unwrap();
        assert_eq!(
            fs.link(a, b).unwrap_err().kind(),
            std::io::ErrorKind::AlreadyExists
        );
        assert_eq!(
            fs.link(a, cross).unwrap_err().kind(),
            std::io::ErrorKind::CrossesDevices
        );
        fs.link(a, alias).unwrap();
        fs.rename(a, alias).unwrap();
        let disk = fs.disk();
        assert_eq!(disk.named(a).unwrap(), disk.named(alias).unwrap());
        assert_eq!(disk.read_file(b).unwrap(), b"b");
        assert_eq!(disk.inode(disk.named(a).unwrap()).names, 2);
        assert_eq!(disk.inode(disk.named(b).unwrap()).names, 1);
    }

    #[test]
    fn sparse_file_offsets_stop_at_the_signed_limit() {
        let fs = FileSystem::default();
        let path = Path::new("offsets");
        let file = fs.write_and_open_read_append(path, b"head").unwrap();
        let limit = i64::MAX as u64;
        let invalid = std::io::ErrorKind::InvalidInput;
        let mut buf = [0; 4];
        for offset in [limit + 1, u64::MAX - 1, u64::MAX] {
            assert_eq!(file.set_size(offset).unwrap_err().kind(), invalid);
            assert_eq!(file.read_at(&mut buf, offset).unwrap_err().kind(), invalid);
            assert_eq!(file.write_at(&[], offset).unwrap_err().kind(), invalid);
            assert_eq!(file.write_at(b"wrap", offset).unwrap_err().kind(), invalid);
        }
        assert_eq!(file.size().unwrap(), 4);
        assert_eq!(file.write_at(b"xy", limit - 2).unwrap(), 2);
        assert_eq!(file.size().unwrap(), limit);
        assert_eq!(
            file.write_at(b"bad", limit - 2).unwrap_err().kind(),
            invalid
        );
        assert_eq!(file.append(b"!").unwrap_err().kind(), invalid);
        assert_eq!(file.read_at(&mut [], limit).unwrap(), 0);
        assert_eq!(file.read_at(&mut buf, limit).unwrap_err().kind(), invalid);
        assert_eq!(
            file.read_at(&mut buf, limit - 2).unwrap_err().kind(),
            invalid
        );
        assert_eq!(file.read_at(&mut buf[..2], limit - 2).unwrap(), 2);
        assert_eq!(&buf, b"xy\0\0");
        let mut rng = crate::sim::SimRng::new(55);
        for _ in 0..32 {
            let left = rng.next_usize(buf.len() + 1);
            let len = rng.next_usize(buf.len() + 1);
            let offset = limit - left as u64;
            let expected = if len <= left { Ok(len) } else { Err(invalid) };
            assert_eq!(
                file.write_at(&buf[..len], offset).map_err(|e| e.kind()),
                expected
            );
            assert_eq!(
                file.read_at(&mut buf[..len], offset).map_err(|e| e.kind()),
                expected
            );
            assert_eq!(file.size().unwrap(), limit);
        }
        file.set_size(4).unwrap();
        assert_eq!(fs.read(path).unwrap(), b"head");
    }

    #[test]
    fn sparse_holes_unaligned_reads_read_all_and_direct_io_checks_are_sound() {
        let fs = FileSystem::default();
        let file = fs.open_cache_file(Path::new("sparse.dat"), false).unwrap();

        // Write 500 bytes across the boundary into page 2, leaving page 0 and page 1 unwritten.
        let tail_offset = 2 * PAGE_SIZE_U64 - 128;
        let payload: Vec<u8> = (0..500u16).map(|i| (i % 251) as u8 + 1).collect();
        assert_eq!(file.write_at(&payload, tail_offset).unwrap(), payload.len());

        // `fs.read` exercises `InodeData::read_all` into uninitialized `Vec` capacity across
        // unwritten sparse pages (`write_bytes(0)`) and populated spans (`copy_nonoverlapping`).
        let full = fs.read(Path::new("sparse.dat")).unwrap();
        assert_eq!(full.len(), tail_offset as usize + payload.len());
        assert!(full[..tail_offset as usize].iter().all(|&b| b == 0));
        assert_eq!(&full[tail_offset as usize..], &payload[..]);

        // Cross-page `read_at` spanning sparse hole + written data + EOF truncation.
        let mut window = vec![0xCC; 1024];
        let window_offset = tail_offset - 200;
        let read = file.read_at(&mut window, window_offset).unwrap();
        assert_eq!(read, 200 + payload.len());
        assert!(window[..200].iter().all(|&b| b == 0));
        assert_eq!(&window[200..200 + payload.len()], &payload[..]);
        assert!(window[200 + payload.len()..].iter().all(|&b| b == 0xCC));

        // Direct-I/O handle enforces 4 KiB page alignment on pointer, offset, and length.
        let direct = fs.open_cache_file(Path::new("direct.dat"), true).unwrap();
        assert_eq!(
            direct.write_at(&[1u8; 64], 0).unwrap_err().kind(),
            std::io::ErrorKind::InvalidInput
        );
    }

    #[test]
    fn free_space_credits_on_truncate_unlink_open_close_and_rename_overwrite() {
        use crate::PAGE_SIZE;

        let fs = FileSystem::default();
        let budget = 4 * PAGE_SIZE_U64;
        fs.disk().set_free_space_override(Some(budget));

        let one_page = vec![0xAB; PAGE_SIZE];
        let two_pages = vec![0xCD; 2 * PAGE_SIZE];

        fs.write_and_open_read_append(Path::new("a"), &two_pages)
            .unwrap();
        assert_eq!(
            fs.disk().free_space_override(),
            Some(budget - 2 * PAGE_SIZE_U64)
        );

        fs.disk()
            .truncate_file(Path::new("a"), PAGE_SIZE_U64)
            .unwrap();
        assert_eq!(
            fs.disk().free_space_override(),
            Some(budget - PAGE_SIZE_U64)
        );

        fs.disk().truncate_file(Path::new("a"), 0).unwrap();
        assert_eq!(fs.disk().free_space_override(), Some(budget));

        let handle = fs.open_cache_file(Path::new("open"), false).unwrap();
        handle.write_at(&two_pages, 0).unwrap();
        assert_eq!(
            fs.disk().free_space_override(),
            Some(budget - 2 * PAGE_SIZE_U64)
        );

        fs.remove(Path::new("open")).unwrap();
        assert_eq!(
            fs.disk().free_space_override(),
            Some(budget - 2 * PAGE_SIZE_U64),
            "unlinked open file must hold its pages until last handle drops"
        );
        drop(handle);
        assert_eq!(
            fs.disk().free_space_override(),
            Some(budget),
            "dropping last handle of unlinked file credits its pages once"
        );

        fs.write_and_open_read_append(Path::new("src"), &one_page)
            .unwrap();
        fs.write_and_open_read_append(Path::new("dst"), &two_pages)
            .unwrap();
        assert_eq!(
            fs.disk().free_space_override(),
            Some(budget - 3 * PAGE_SIZE_U64)
        );

        fs.rename(Path::new("src"), Path::new("dst")).unwrap();
        assert_eq!(
            fs.disk().free_space_override(),
            Some(budget - PAGE_SIZE_U64)
        );

        fs.remove(Path::new("dst")).unwrap();
        assert_eq!(fs.disk().free_space_override(), Some(budget));
    }

    #[test]
    fn multi_device_prefixes_isolate_identities_and_free_space_budgets() {
        use crate::PAGE_SIZE;

        let fs = FileSystem::default();
        {
            let mut disk = fs.disk();
            disk.set_prefix_device("drive0/*", 0);
            disk.set_prefix_device("drive1/*", 1);
            disk.set_path_device(Path::new("drive1/special.dat"), 2);
            disk.set_device_free_space_override(0, Some(2 * PAGE_SIZE_U64));
            disk.set_device_free_space_override(1, Some(4 * PAGE_SIZE_U64));
            disk.set_device_free_space_override(2, Some(PAGE_SIZE_U64));
        }

        let f0 = fs
            .open_cache_file(Path::new("drive0/cache.dat"), false)
            .unwrap();
        let f1 = fs
            .open_cache_file(Path::new("drive1/cache.dat"), false)
            .unwrap();
        let f2 = fs
            .open_cache_file(Path::new("drive1/special.dat"), false)
            .unwrap();

        assert_eq!(f0.identity().unwrap().device(), 0);
        assert_eq!(f1.identity().unwrap().device(), 1);
        assert_eq!(f2.identity().unwrap().device(), 2);

        let two_pages = vec![0x5A; 2 * PAGE_SIZE];
        f0.write_at(&two_pages, 0).unwrap();
        assert_eq!(f0.free_bytes().unwrap(), 0);
        assert_eq!(f1.free_bytes().unwrap(), 4 * PAGE_SIZE_U64);
        assert_eq!(f2.free_bytes().unwrap(), PAGE_SIZE_U64);

        f1.write_at(&two_pages, 0).unwrap();
        assert_eq!(fs.disk().device_free_space_override(0), Some(0));
        assert_eq!(
            fs.disk().device_free_space_override(1),
            Some(2 * PAGE_SIZE_U64)
        );
        assert_eq!(
            f2.write_at(&two_pages, 0).unwrap_err().kind(),
            std::io::ErrorKind::StorageFull
        );
        assert_eq!(fs.disk().device_free_space_override(2), Some(PAGE_SIZE_U64));

        let moved = fs
            .open_cache_file(Path::new("drive0/movable.dat"), false)
            .unwrap();
        assert_eq!(moved.identity().unwrap().device(), 0);
        assert_eq!(moved.free_bytes().unwrap(), 0);
        drop(moved);
        fs.disk()
            .set_path_device(Path::new("drive0/movable.dat"), 1);
        let moved = fs
            .open_cache_file(Path::new("drive0/movable.dat"), false)
            .unwrap();
        assert_eq!(moved.identity().unwrap().device(), 1);
        assert_eq!(moved.free_bytes().unwrap(), 2 * PAGE_SIZE_U64);

        fs.disk().set_prefix_device("drive0/*", 0);
        fs.disk()
            .set_path_device(Path::new("drive1/special.dat"), 2);
    }

    #[test]
    #[should_panic(expected = "cannot reassign simulated device of open file")]
    fn set_path_device_panics_when_reassigning_open_file() {
        let fs = FileSystem::default();
        let _open = fs
            .open_cache_file(Path::new("drive0/open.dat"), false)
            .unwrap();
        fs.disk().set_path_device(Path::new("drive0/open.dat"), 1);
    }

    #[test]
    #[should_panic(expected = "cannot reassign simulated device of open file")]
    fn set_prefix_device_panics_when_reassigning_open_populated_file() {
        use crate::PAGE_SIZE;

        let fs = FileSystem::default();
        fs.disk().set_prefix_device("drive0/*", 0);
        let open = fs
            .open_cache_file(Path::new("drive0/cache.dat"), false)
            .unwrap();
        open.write_at(&vec![0xAA; PAGE_SIZE], 0).unwrap();
        fs.disk().set_prefix_device("drive0/*", 1);
    }

    #[test]
    #[should_panic(expected = "cannot reassign simulated device of non-empty file")]
    fn set_path_device_panics_when_reassigning_closed_populated_file() {
        use crate::PAGE_SIZE;

        let fs = FileSystem::default();
        fs.write_and_open_read_append(Path::new("drive0/populated.dat"), &vec![0xBB; PAGE_SIZE])
            .unwrap();
        fs.disk()
            .set_path_device(Path::new("drive0/populated.dat"), 1);
    }
}
