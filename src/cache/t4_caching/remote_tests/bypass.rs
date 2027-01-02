use shuttle::future::block_on;

use super::*;
use crate::cache::BLOCK_SIZE_U64 as MIB;
use crate::io::sync::Barrier;
use crate::io::sync::thread;
use crate::io::test_schedule::TestSchedule;

#[test]
fn cold_bypass_shares_one_get_across_commit() {
    for (threshold, intent) in [(4, None), (0, Some(ReadIntent::Bypass))] {
        TestSchedule::check(move || {
            let started = Arc::new(Barrier::new(2));
            let ready = Arc::clone(&started);
            let source = TestStorage::new(move |_, _, range| {
                if range == (0..8) {
                    ready.wait();
                }
                let bytes =
                    Bytes::from_static(b"abcdefgh").slice(range.start as usize..range.end as usize);
                Ok(Box::pin(stream::iter([Ok(bytes)])))
            });
            let cache = source
                .builder()
                .with_bypass_below(threshold)
                .build()
                .unwrap();
            let file = cache.open("file", "v1", 8);
            let reader = file.clone();
            let fill = thread::spawn(move || block_on(reader.read(0..8, None)).unwrap());
            started.wait();
            assert_eq!(block_on(file.read(6..8, intent)).unwrap(), "gh");
            assert_eq!(fill.join().unwrap(), "abcdefgh");
            assert_eq!(source.get_count(), 1);
        });
    }
}

#[test]
fn oversized_cold_bypass_revokes_the_fill_across_commit() {
    TestSchedule::check(|| {
        let started = Arc::new(Barrier::new(2));
        let ready = Arc::clone(&started);
        let size = 2 * MIB + 8;
        let source = TestStorage::new(move |_, _, range| {
            if range == (2 * MIB..size) {
                ready.wait();
                let bytes = Bytes::from_static(b"abcdefgh");
                return Ok(Box::pin(stream::iter([Ok(bytes)])));
            }
            assert_eq!(range, MIB - 1..MIB + 1);
            Ok(Box::pin(stream::iter([
                Ok(Bytes::from_static(b"x")),
                Ok(Bytes::from_static(b"yz")),
            ])))
        });
        let cache = source.builder().with_bypass_below(4).build().unwrap();
        let file = cache.open("file", "v1", size);
        let reader = file.clone();
        let fill = thread::spawn(move || block_on(reader.read(2 * MIB..size, None)).unwrap());
        started.wait();
        assert!(block_on(file.read(MIB - 1..MIB + 1, None)).is_err());
        assert_eq!(fill.join().unwrap(), "abcdefgh");
        assert_eq!(
            block_on(cache.known_size("file", file.object_version())),
            None
        );
        assert_eq!(file.try_read_memory(2 * MIB..size), None);
    });
}

#[cfg(all(unix, feature = "shuttle"))]
#[test]
fn regionless_client_reads_sparse_ranges_without_ipc() {
    use crate::cache::cache_stores::TestTransport;
    use crate::io::file_system::FileSystem;

    TestSchedule::check(|| {
        let transport = TestTransport::default().with_region_bytes(0);
        let files = FileSystem::default();
        let data = Bytes::from((0u32..8211).map(|i| (i % 251) as u8).collect::<Vec<_>>());
        let source = TestStorage::split_bytes(data.clone());
        let build = || {
            source
                .builder()
                .with_disk_file("cache", 4 << 20)
                .with_multiprocess_sharing()
                .with_test_transport(transport.clone())
                .with_test_file_system(files.clone())
                .build()
                .unwrap()
        };
        let _owner = build();
        let client = build();
        let connection = client.inner.cache_store.owner_connection().unwrap();
        assert!(!connection.has_region());
        let file = client.open("file", "v1", data.len() as u64);
        let ranges = [8205..8211, 3..9];
        let before = connection.socket_bytes();
        let parts = block_on(file.read_ranges(&ranges, None)).unwrap();
        assert_eq!(connection.socket_bytes(), before);
        assert!(!connection.owner_gone());
        assert_eq!(source.get_count(), 2);
        assert_eq!(parts.len(), ranges.len());
        for (part, range) in parts.iter().zip(ranges) {
            let start = range.start as usize;
            assert_eq!(part, &data.slice(start..range.end as usize));
            assert_eq!(
                part.as_ptr() as usize % crate::PAGE_SIZE,
                start % crate::PAGE_SIZE
            );
        }
    });
}
