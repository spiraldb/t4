use shuttle::future::block_on;

use super::*;
use crate::cache::BLOCK_SIZE_U64 as MIB;
use crate::io::sync::Barrier;
use crate::io::sync::thread;
use crate::io::test_schedule::TestSchedule;

#[test]
fn cold_bypass_shares_one_get_across_commit() {
    TestSchedule::check(|| {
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
        let cache = source.builder().with_bypass_below(4).build().unwrap();
        let file = cache.open("file", "v1", 8);
        let reader = file.clone();
        let fill = thread::spawn(move || block_on(reader.read(0..8, None)).unwrap());
        started.wait();
        assert_eq!(block_on(file.read(6..8, None)).unwrap(), "gh");
        assert_eq!(fill.join().unwrap(), "abcdefgh");
        assert_eq!(source.get_count(), 1);
    });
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
