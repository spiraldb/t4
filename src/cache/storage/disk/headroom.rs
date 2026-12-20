use std::io;

use super::{CacheFileOwner, DiskFile};
use crate::cache::BLOCK_SIZE_U64;
use crate::io::file_system::{FileSystem, OpenFile};

struct MonitoredDrive {
    drive: OpenFile,
    guard: OpenFile,
    expected_stamp: [u8; CacheFileOwner::GUARD_STAMP_LEN],
}

impl MonitoredDrive {
    fn is_intact(&self, expected_size: u64) -> bool {
        CacheFileOwner::guard_matches_on_buffered_fd(
            &self.guard,
            expected_size,
            &self.expected_stamp,
        )
    }
}

/// Cache files are sized, never allocated, so a block goes to disk only while every drive keeps
/// room for it and every file retains its trailing guard stamp at `expected_size`.
pub(super) struct DriveHeadroom {
    drives: Vec<MonitoredDrive>,
    expected_size: u64,
    keep_free: u64,
}

impl DriveHeadroom {
    /// Kismet's rule: 64 MiB free, and twice the block a write may take.
    const KEEP_FREE: u64 = (64 << 20) + 2 * BLOCK_SIZE_U64;

    pub(super) fn of(
        file_system: &FileSystem,
        specs: &[DiskFile],
        opened: &[OpenFile],
        owners: &[CacheFileOwner],
        expected_size: u64,
    ) -> io::Result<Self> {
        debug_assert_eq!(specs.len(), opened.len());
        debug_assert_eq!(opened.len(), owners.len());
        let mut drives = Vec::with_capacity(opened.len());
        for ((spec, file), &owner) in specs.iter().zip(opened).zip(owners) {
            let guard = file_system.open_existing(spec.path(), false)?;
            if guard.identity()? != file.identity()? {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "cache file was replaced during open",
                ));
            }
            drives.push(MonitoredDrive {
                drive: file.try_clone()?,
                guard,
                expected_stamp: owner.guard_stamp(),
            });
        }
        Ok(Self {
            drives,
            expected_size,
            keep_free: Self::KEEP_FREE,
        })
    }

    #[cfg(all(test, feature = "shuttle"))]
    pub(super) fn set_keep_free(&mut self, keep_free: u64) {
        self.keep_free = keep_free;
    }

    #[cfg(all(test, feature = "shuttle"))]
    pub(super) fn pause_next_write(&self, drive: usize) -> crate::io::file_system::WritePause {
        self.drives[drive].drive.pausing_next_write()
    }

    pub(super) fn verify_drive_intact(&self, file_idx: u32) -> bool {
        self.drives
            .get(file_idx as usize)
            .is_some_and(|monitored| monitored.is_intact(self.expected_size))
    }

    pub(super) fn all_intact(&self) -> bool {
        self.drives
            .iter()
            .all(|monitored| monitored.is_intact(self.expected_size))
    }

    pub(super) fn has_free_space(&self) -> bool {
        self.drives.iter().all(|monitored| {
            monitored
                .drive
                .free_bytes()
                .is_ok_and(|free| free >= self.keep_free)
        })
    }
}

#[cfg(all(unix, test, not(feature = "shuttle")))]
mod tests {
    use super::*;

    #[test]
    fn rejects_guard_when_cache_pathname_was_replaced_during_open() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("cache");
        let replacement = dir.path().join("cache.replacement");
        let fs = FileSystem::default();
        let expected_len = 2 * CacheFileOwner::PAGE;
        let owner = CacheFileOwner::new([9; 16]);

        let data_file = fs.open_cache_file(&path, false).unwrap();
        owner.claim(std::slice::from_ref(&data_file)).unwrap();
        data_file.set_size(expected_len).unwrap();
        owner
            .stamp_guards(std::slice::from_ref(&data_file), expected_len)
            .unwrap();

        let decoy = fs.open_cache_file(&replacement, false).unwrap();
        owner.claim(std::slice::from_ref(&decoy)).unwrap();
        decoy.set_size(expected_len).unwrap();
        owner
            .stamp_guards(std::slice::from_ref(&decoy), expected_len)
            .unwrap();
        drop(decoy);
        fs.rename(&replacement, &path).unwrap();

        let specs = [DiskFile::new(path, crate::cache::BLOCK_SIZE_U64)];
        let err = match DriveHeadroom::of(
            &fs,
            &specs,
            std::slice::from_ref(&data_file),
            &[owner],
            expected_len,
        ) {
            Ok(_) => panic!("replaced pathname must be rejected"),
            Err(err) => err,
        };
        assert_eq!(err.kind(), io::ErrorKind::InvalidInput);
    }

    #[test]
    fn retains_file_lock_after_worker_descriptor_closes_until_headroom_drops() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("cache");
        let fs = FileSystem::default();
        let expected_len = 2 * CacheFileOwner::PAGE;
        let owner = CacheFileOwner::new([5; 16]);

        let worker_file = fs.open_cache_file(&path, false).unwrap();
        worker_file.try_lock().unwrap();
        owner.claim(std::slice::from_ref(&worker_file)).unwrap();
        worker_file.set_size(expected_len).unwrap();
        owner
            .stamp_guards(std::slice::from_ref(&worker_file), expected_len)
            .unwrap();

        let specs = [DiskFile::new(path.clone(), crate::cache::BLOCK_SIZE_U64)];
        let headroom = DriveHeadroom::of(
            &fs,
            &specs,
            std::slice::from_ref(&worker_file),
            &[owner],
            expected_len,
        )
        .unwrap();

        // Simulate early worker exit closing the worker's own descriptor.
        drop(worker_file);

        let probe = fs.open_existing(&path, true).unwrap();
        assert!(
            matches!(probe.try_lock(), Err(crate::Error::Busy)),
            "DriveHeadroom must retain the open-file-description flock while the cache lives"
        );

        drop(headroom);
        probe
            .try_lock()
            .expect("flock releases once DriveHeadroom drops");
    }

    #[test]
    fn verify_drive_intact_checks_only_requested_drive() {
        let dir = tempfile::tempdir().unwrap();
        let fs = FileSystem::default();
        let expected_len = 2 * CacheFileOwner::PAGE;
        let owner = CacheFileOwner::new([7; 16]);
        let specs: Vec<_> = ["a", "b"]
            .into_iter()
            .map(|name| DiskFile::new(dir.path().join(name), crate::cache::BLOCK_SIZE_U64))
            .collect();
        let opened: Vec<_> = specs
            .iter()
            .map(|spec| fs.open_cache_file(spec.path(), false).unwrap())
            .collect();
        owner.claim(&opened).unwrap();
        for file in &opened {
            file.set_size(expected_len).unwrap();
        }
        owner.stamp_guards(&opened, expected_len).unwrap();

        let headroom =
            DriveHeadroom::of(&fs, &specs, &opened, &[owner, owner], expected_len).unwrap();
        assert!(headroom.verify_drive_intact(0) && headroom.verify_drive_intact(1));
        assert!(!headroom.verify_drive_intact(2));

        opened[1].set_size(expected_len - 1).unwrap();
        opened[1].set_size(expected_len).unwrap();
        assert!(headroom.verify_drive_intact(0));
        assert!(!headroom.verify_drive_intact(1) && !headroom.all_intact());
    }
}
