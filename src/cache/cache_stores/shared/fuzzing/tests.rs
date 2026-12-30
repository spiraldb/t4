use shuttle::future::block_on;

use super::*;
use crate::cache::BLOCK_SIZE_U64;
use crate::cache::T4Caching;
use crate::cache::cache_stores::TestTransport;
use crate::io::file_system::FileSystem;
use crate::io::sync::thread;
use crate::io::test_schedule::TestSchedule;

impl MisbehavingClient {
    fn check_prefix(steps: &[FuzzedStep], retained: usize) {
        let files = SharedFiles::put();
        let fs = FileSystem::default();
        let transport = TestTransport::default().coalescing_frames();
        let owner = T4Caching::builder(files.store())
            .with_memory_capacity(2 * BLOCK_SIZE_U64)
            .with_disk_file(Self::CACHE_FILE, 3 * BLOCK_SIZE_U64)
            .with_log_file("cache.log")
            .with_multiprocess_sharing()
            .with_test_transport(transport.clone())
            .with_test_file_system(fs.clone())
            .build()
            .unwrap();
        let released = Self::play(
            &fs,
            &transport,
            &FuzzedHello::Admitted { region: true },
            steps,
            &files,
            true,
        );
        let store = owner.cache_store();
        for _ in 0..10_000 {
            if store.live_sessions() == 0 && released() {
                break;
            }
            thread::yield_now();
        }
        assert_eq!(store.live_sessions(), 0);
        assert!(released());
        let cache = store.local_cache().unwrap();
        assert_eq!(cache.yield_until_at_rest(10_000).unwrap().len(), retained);
        assert_eq!(cache.tracked_paths_len(), retained);
        let meta = &files.read_by_both()[0];
        let handle = owner.open_listed(meta.clone());
        for _ in 0..2 {
            let bytes = block_on(handle.read(0..meta.size, None)).unwrap();
            assert!(files.hold(meta, 0..meta.size, &bytes));
        }
    }
}

#[test]
fn oversized_releases_queued_spans_and_retires_a_landed_prefix() {
    TestSchedule::check(|| {
        use FuzzedStep::*;
        let [start, plan, fence, abort] = FuzzedStep::oversized_during_fetch(2, 1);
        let mut steps = vec![
            start,
            plan,
            fence,
            LandStaged {
                read: 1,
                fetch: 0,
                len: Some(crate::cache::BLOCK_SIZE.try_into().unwrap()),
                staged: FuzzedSpan::Fresh,
            },
            Fence,
        ];
        // A disconnect preserves the complete first block. Oversized must discard it.
        MisbehavingClient::check_prefix(&steps, 1);
        steps.push(abort);
        MisbehavingClient::check_prefix(&steps, 0);
        steps.extend([
            Oversized { call: 2, read: 1 },
            EndRead { read: 1 },
            Oversized { call: 2, read: 1 },
        ]);
        MisbehavingClient::check_prefix(&steps, 0);
    });
}

#[test]
fn oversized_for_an_unknown_read_releases_the_region() {
    TestSchedule::once(|| {
        MisbehavingClient::check_prefix(&[FuzzedStep::Oversized { call: 0, read: 7 }], 0);
    });
}
