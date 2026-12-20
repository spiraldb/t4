//! In-memory simulated disk, file system, and open file handles with fault injection
//! and process-epoch lock tracking.

use std::collections::BTreeMap;
use std::fmt;
use std::io;
use std::mem::MaybeUninit;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use super::SimCore;
use super::faults::{FaultQueue, LogAppendFault};
use crate::io::error::{Error, Result};
use crate::io::file_system::FileIdentity;
use crate::{PAGE_SIZE, PAGE_SIZE_U64};

/// A handle to the simulated machine's file system. Clones share the same disk.
#[derive(Clone)]
pub(crate) struct SimFileSystem {
    core: Arc<SimCore>,
}

impl SimFileSystem {
    pub(crate) fn new(core: Arc<SimCore>) -> Self {
        Self { core }
    }

    pub(crate) fn open_cache_file(&self, path: &Path, direct_io: bool) -> Result<SimOpenFile> {
        let now = self.core.clock.now();
        let mut disk = self.core.disk();
        let inode = disk.named_or_made(path, now);
        Ok(disk.open(&self.core, inode, true, direct_io))
    }

    #[cfg(any(unix, all(feature = "shuttle", any(test, t4_simulated))))]
    pub(crate) fn open_existing(&self, path: &Path, writable: bool) -> io::Result<SimOpenFile> {
        let mut disk = self.core.disk();
        let inode = disk.named(path)?;
        Ok(disk.open(&self.core, inode, writable, false))
    }

    pub(crate) fn open_to_append(&self, path: &Path) -> io::Result<SimOpenFile> {
        let mut disk = self.core.disk();
        let inode = disk.named(path)?;
        Ok(disk.open(&self.core, inode, true, false))
    }

    pub(crate) fn read(&self, path: &Path) -> io::Result<Vec<u8>> {
        self.core.disk().read_file(path)
    }

    pub(crate) fn remove(&self, path: &Path) -> io::Result<()> {
        let mut disk = self.core.disk();
        let inode = disk.names.remove(path).ok_or(io::ErrorKind::NotFound)?;
        disk.unname(inode);
        Ok(())
    }

    pub(crate) fn write(&self, path: &Path, bytes: &[u8]) -> io::Result<()> {
        let now = self.core.clock.now();
        let mut disk = self.core.disk();
        let inode = disk.named_or_made(path, now);
        disk.write_whole_inode(inode, bytes)
    }

    pub(crate) fn rename(&self, from: &Path, to: &Path) -> io::Result<()> {
        let mut disk = self.core.disk();
        let inode = disk.names.remove(from).ok_or(io::ErrorKind::NotFound)?;
        if let Some(replaced) = disk.names.insert(to.to_owned(), inode) {
            disk.unname(replaced);
        }
        Ok(())
    }

    pub(crate) fn boot_id(&self) -> io::Result<String> {
        Ok(self.core.disk().boot_id.clone())
    }

    /// Deterministic unique 16-byte owner id derived from the simulation seed and counter.
    pub(crate) fn unique_id(&self) -> io::Result<[u8; 16]> {
        let mut disk = self.core.disk();
        disk.ids_made += 1;
        let mut id = [0u8; 16];
        id[..8].copy_from_slice(&disk.seed.to_le_bytes());
        id[8..].copy_from_slice(&disk.ids_made.to_le_bytes());
        Ok(id)
    }
}

pub(crate) struct SimDisk {
    names: BTreeMap<PathBuf, u64>,
    inodes: BTreeMap<u64, SimInode>,
    inodes_made: u64,
    opens: u64,
    ids_made: u64,
    seed: u64,
    boot_id: String,
    process_epoch: u64,
    free_space_override: Option<u64>,
}

impl SimDisk {
    const CAPACITY: u64 = 1 << 40;
    const DEVICE: u64 = 0;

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
            free_space_override: None,
        }
    }

    pub(crate) fn process_epoch(&self) -> u64 {
        self.process_epoch
    }

    pub(crate) fn boot_id(&self) -> &str {
        &self.boot_id
    }

    pub(crate) fn set_boot_id(&mut self, boot_id: String) {
        self.boot_id = boot_id;
    }

    pub(crate) fn free_space_override(&self) -> Option<u64> {
        self.free_space_override
    }

    pub(crate) fn set_free_space_override(&mut self, bytes: Option<u64>) {
        self.free_space_override = bytes;
    }

    /// Releases all `flock` locks and open counts held by the current epoch and advances to the
    /// next epoch, reclaiming any unlinked inodes immediately.
    pub(crate) fn crash_process(&mut self) -> u64 {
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
        crashed_epoch
    }

    pub(crate) fn truncate_file(&mut self, path: &Path, size: u64) -> io::Result<()> {
        let inode = self.named(path)?;
        self.set_inode_size(inode, size);
        Ok(())
    }

    pub(crate) fn file_size(&self, path: &Path) -> io::Result<u64> {
        let inode = self.named(path)?;
        Ok(self.inode(inode).size)
    }

    pub(crate) fn read_file(&self, path: &Path) -> io::Result<Vec<u8>> {
        let inode = self.inode(self.named(path)?);
        let size = inode.size as usize;
        let mut bytes = Vec::with_capacity(size);
        let read = inode.read_at(&mut bytes.spare_capacity_mut()[..size], 0);
        // SAFETY: `read_at` initialized `read` bytes at the start of `bytes`.
        unsafe { bytes.set_len(read) };
        Ok(bytes)
    }

    fn named(&self, path: &Path) -> io::Result<u64> {
        self.names
            .get(path)
            .copied()
            .ok_or_else(|| io::ErrorKind::NotFound.into())
    }

    fn named_or_made(&mut self, path: &Path, now: Duration) -> u64 {
        if let Some(&inode) = self.names.get(path) {
            return inode;
        }
        self.inodes_made += 1;
        let inode = self.inodes_made;
        self.names.insert(path.to_owned(), inode);
        self.inodes.insert(
            inode,
            SimInode {
                size: 0,
                pages: BTreeMap::new(),
                locked_by: None,
                opens: 0,
                names: 1,
                created: now,
            },
        );
        inode
    }

    fn inode(&self, inode: u64) -> &SimInode {
        &self.inodes[&inode]
    }

    fn inode_mut(&mut self, inode: u64) -> &mut SimInode {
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
            && let Some(removed) = self.inodes.remove(&inode)
        {
            self.credit_freed_bytes(removed.allocated());
        }
    }

    fn open(
        &mut self,
        core: &Arc<SimCore>,
        inode: u64,
        writable: bool,
        direct_io: bool,
    ) -> SimOpenFile {
        self.opens += 1;
        self.inode_mut(inode).opens += 1;
        SimOpenFile(Arc::new(SimOpenDescription {
            core: Arc::clone(core),
            inode,
            open: self.opens,
            process_epoch: self.process_epoch,
            writable,
            direct_io,
        }))
    }

    fn free_bytes(&self) -> u64 {
        match self.free_space_override {
            Some(free) => free,
            None => {
                let allocated = self.inodes.values().map(SimInode::allocated).sum::<u64>();
                Self::CAPACITY.saturating_sub(allocated)
            }
        }
    }

    fn credit_freed_bytes(&mut self, freed: u64) {
        if let Some(free) = &mut self.free_space_override {
            *free = free.saturating_add(freed);
        }
    }

    fn set_inode_size(&mut self, inode_id: u64, size: u64) {
        let before = self.inode(inode_id).allocated();
        self.inode_mut(inode_id).set_size(size);
        let after = self.inode(inode_id).allocated();
        self.credit_freed_bytes(before.saturating_sub(after));
    }

    fn write_inode_at(&mut self, inode_id: u64, bytes: &[u8], offset: u64) -> io::Result<()> {
        if let Some(free) = self.free_space_override {
            let needed = self
                .inode(inode_id)
                .new_allocation_bytes(bytes.len(), offset);
            if needed > free {
                return Err(FaultQueue::enospc());
            }
            self.free_space_override = Some(free - needed);
        }
        self.inode_mut(inode_id).write_at(bytes, offset);
        Ok(())
    }

    fn write_whole_inode(&mut self, inode_id: u64, bytes: &[u8]) -> io::Result<()> {
        self.set_inode_size(inode_id, 0);
        self.write_inode_at(inode_id, bytes, 0)
    }
}

struct SimInode {
    size: u64,
    pages: BTreeMap<u64, Box<[u8]>>,
    locked_by: Option<(u64, u64)>,
    opens: usize,
    names: usize,
    created: Duration,
}

impl SimInode {
    fn read_at(&self, buf: &mut [MaybeUninit<u8>], offset: u64) -> usize {
        let len = self.size.saturating_sub(offset).min(buf.len() as u64) as usize;
        let mut done = 0;
        while done < len {
            let (page, within, n) = Self::span(offset + done as u64, len - done);
            let into = &mut buf[done..done + n];
            match self.pages.get(&page) {
                Some(bytes) => {
                    into.write_copy_of_slice(&bytes[within..within + n]);
                }
                None => into.fill(MaybeUninit::new(0)),
            }
            done += n;
        }
        len
    }

    fn new_allocation_bytes(&self, len: usize, offset: u64) -> u64 {
        if len == 0 {
            return 0;
        }
        let first_page = offset / PAGE_SIZE_U64;
        let last_page = (offset + len as u64 - 1) / PAGE_SIZE_U64;
        let mut new_pages = 0u64;
        for page in first_page..=last_page {
            if !self.pages.contains_key(&page) {
                new_pages += 1;
            }
        }
        new_pages.saturating_mul(PAGE_SIZE_U64)
    }

    fn write_at(&mut self, bytes: &[u8], offset: u64) {
        let mut done = 0;
        while done < bytes.len() {
            let (page, within, n) = Self::span(offset + done as u64, bytes.len() - done);
            let stored = self
                .pages
                .entry(page)
                .or_insert_with(|| vec![0; PAGE_SIZE].into());
            stored[within..within + n].copy_from_slice(&bytes[done..done + n]);
            done += n;
        }
        self.size = self.size.max(offset + bytes.len() as u64);
    }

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

    fn span(at: u64, left: usize) -> (u64, usize, usize) {
        let within = (at % PAGE_SIZE_U64) as usize;
        (at / PAGE_SIZE_U64, within, left.min(PAGE_SIZE - within))
    }
}

pub(crate) struct SimOpenFile(Arc<SimOpenDescription>);

struct SimOpenDescription {
    core: Arc<SimCore>,
    inode: u64,
    open: u64,
    process_epoch: u64,
    writable: bool,
    direct_io: bool,
}

impl SimOpenFile {
    pub(crate) fn core(&self) -> &Arc<SimCore> {
        &self.0.core
    }

    pub(crate) fn process_epoch(&self) -> u64 {
        self.0.process_epoch
    }

    pub(crate) fn try_lock(&self) -> Result<()> {
        let mut disk = self.0.core.disk();
        self.0.check_epoch(&disk).map_err(Error::Io)?;
        let inode = disk.inode_mut(self.0.inode);
        match inode.locked_by {
            Some((holder, _)) if holder != self.0.open => Err(Error::Busy),
            _ => {
                inode.locked_by = Some((self.0.open, self.0.process_epoch));
                Ok(())
            }
        }
    }

    #[cfg(all(unix, not(all(feature = "shuttle", any(test, t4_simulated)))))]
    pub(crate) fn unlock(&self) -> io::Result<()> {
        let mut disk = self.0.core.disk();
        let inode = disk.inode_mut(self.0.inode);
        if inode.locked_by == Some((self.0.open, self.0.process_epoch)) {
            inode.locked_by = None;
        }
        Ok(())
    }

    pub(crate) fn size(&self) -> io::Result<u64> {
        Ok(self.0.core.disk().inode(self.0.inode).size)
    }

    pub(crate) fn set_size(&self, size: u64) -> io::Result<()> {
        let mut disk = self.0.core.disk();
        self.0.check_epoch(&disk)?;
        disk.set_inode_size(self.0.inode, size);
        Ok(())
    }

    pub(crate) fn identity(&self) -> io::Result<FileIdentity> {
        Ok(FileIdentity::new(SimDisk::DEVICE, self.0.inode))
    }

    pub(crate) fn created(&self) -> Option<Duration> {
        Some(self.0.core.disk().inode(self.0.inode).created)
    }

    pub(crate) fn free_bytes(&self) -> io::Result<u64> {
        Ok(self.0.core.disk().free_bytes())
    }

    pub(crate) fn try_clone(&self) -> io::Result<Self> {
        Ok(Self(Arc::clone(&self.0)))
    }

    #[cfg(unix)]
    pub(crate) fn is_writable(&self) -> io::Result<bool> {
        Ok(self.0.writable)
    }

    pub(crate) fn read_at(&self, buf: &mut [u8], offset: u64) -> io::Result<usize> {
        // SAFETY: `MaybeUninit<u8>` has `u8`'s layout, and `read_at_uninit` writes only initialized bytes.
        let uninit = unsafe {
            std::slice::from_raw_parts_mut(buf.as_mut_ptr().cast::<MaybeUninit<u8>>(), buf.len())
        };
        self.read_at_uninit_capped(uninit, offset, uninit.len())
    }

    pub(crate) fn read_at_uninit_capped(
        &self,
        buf: &mut [MaybeUninit<u8>],
        offset: u64,
        max_bytes: usize,
    ) -> io::Result<usize> {
        self.0
            .check_direct(offset, buf.as_ptr().cast::<u8>(), buf.len())?;
        let disk = self.0.core.disk();
        self.0.check_epoch(&disk)?;
        let cap = max_bytes.min(buf.len());
        Ok(disk.inode(self.0.inode).read_at(&mut buf[..cap], offset))
    }

    pub(crate) fn write_at(&self, bytes: &[u8], offset: u64) -> io::Result<usize> {
        self.0.check_writable()?;
        self.0.check_direct(offset, bytes.as_ptr(), bytes.len())?;
        let mut disk = self.0.core.disk();
        self.0.check_epoch(&disk)?;
        disk.write_inode_at(self.0.inode, bytes, offset)?;
        Ok(bytes.len())
    }

    pub(crate) fn check_active(&self) -> io::Result<()> {
        let disk = self.0.core.disk();
        self.0.check_epoch(&disk)
    }

    pub(crate) fn append(&self, bytes: &[u8]) -> io::Result<()> {
        self.0.check_writable()?;
        self.check_active()?;
        let fault = self.0.core.faults().take_log_append();
        let mut disk = self.0.core.disk();
        self.0.check_epoch(&disk)?;
        match fault {
            Some(LogAppendFault::Error(kind)) => {
                Err(io::Error::new(kind, "injected simulated log append error"))
            }
            Some(LogAppendFault::Tear(keep_bytes)) => {
                let keep = keep_bytes.min(bytes.len());
                let end = disk.inode(self.0.inode).size;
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
                let end = disk.inode(self.0.inode).size;
                disk.write_inode_at(self.0.inode, bytes, end)
            }
        }
    }
}

impl fmt::Debug for SimOpenFile {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SimOpenFile")
            .field("inode", &self.0.inode)
            .field("epoch", &self.0.process_epoch)
            .finish_non_exhaustive()
    }
}

impl SimOpenDescription {
    fn check_epoch(&self, disk: &SimDisk) -> io::Result<()> {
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
            false => Err(FaultQueue::ebadf()),
        }
    }

    fn check_direct(&self, offset: u64, ptr: *const u8, len: usize) -> io::Result<()> {
        let on_pages = [offset, len as u64, ptr.addr() as u64]
            .iter()
            .all(|value| value.is_multiple_of(PAGE_SIZE_U64));
        match !self.direct_io || on_pages {
            true => Ok(()),
            false => Err(FaultQueue::einval()),
        }
    }
}

impl Drop for SimOpenDescription {
    fn drop(&mut self) {
        let mut disk = self.core.disk();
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

#[cfg(test)]
mod tests {
    use std::path::Path;

    use crate::sim::Simulation;
    use crate::{PAGE_SIZE, PAGE_SIZE_U64};

    #[test]
    fn free_space_credits_on_truncate_unlink_open_close_and_rename_overwrite() {
        let sim = Simulation::new(71);
        let fs = super::SimFileSystem::new(std::sync::Arc::clone(sim.core()));
        let budget = 4 * PAGE_SIZE_U64;
        sim.set_free_space(Some(budget));

        let one_page = vec![0xAB; PAGE_SIZE];
        let two_pages = vec![0xCD; 2 * PAGE_SIZE];

        // Write 2 pages -> free drops by 2 pages.
        fs.write(Path::new("a"), &two_pages).unwrap();
        assert_eq!(sim.free_space(), Some(budget - 2 * PAGE_SIZE_U64));

        // Truncate to 1 page -> credits 1 page back.
        sim.truncate_file("a", PAGE_SIZE_U64).unwrap();
        assert_eq!(sim.free_space(), Some(budget - PAGE_SIZE_U64));

        // Truncate to 0 -> recovers full budget.
        sim.truncate_file("a", 0).unwrap();
        assert_eq!(sim.free_space(), Some(budget));

        // Write 2 pages while keeping an open handle, then unlink: space stays allocated until close.
        let handle = fs.open_cache_file(Path::new("open"), false).unwrap();
        handle.write_at(&two_pages, 0).unwrap();
        assert_eq!(sim.free_space(), Some(budget - 2 * PAGE_SIZE_U64));

        fs.remove(Path::new("open")).unwrap();
        assert_eq!(
            sim.free_space(),
            Some(budget - 2 * PAGE_SIZE_U64),
            "unlinked open file must hold its pages until last handle drops"
        );
        drop(handle);
        assert_eq!(
            sim.free_space(),
            Some(budget),
            "dropping last handle of unlinked file credits its pages once"
        );

        // Rename overwriting a target credits the replaced inode's pages.
        fs.write(Path::new("src"), &one_page).unwrap();
        fs.write(Path::new("dst"), &two_pages).unwrap();
        assert_eq!(sim.free_space(), Some(budget - 3 * PAGE_SIZE_U64));

        fs.rename(Path::new("src"), Path::new("dst")).unwrap();
        assert_eq!(sim.free_space(), Some(budget - PAGE_SIZE_U64));

        // Removing the remaining file recovers the full budget.
        fs.remove(Path::new("dst")).unwrap();
        assert_eq!(sim.free_space(), Some(budget));
    }
}
