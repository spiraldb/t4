#![expect(
    clippy::cast_possible_truncation,
    reason = "The test fixtures use bounded ranges and low bytes for data patterns."
)]
use std::num::NonZeroU32;

use super::MemoryPool;
use crate::cache::BlockKey;
use crate::cache::ChunkId;
use crate::cache::FileVersionId;
use crate::io::sync::Arc;
use crate::io::sync::Barrier;
use crate::io::sync::thread;
use crate::io::test_schedule::TestSchedule;

fn block(file: u64) -> BlockKey {
    BlockKey::new(FileVersionId::new(file), 0)
}

fn pool_holding(block: BlockKey) -> (Arc<MemoryPool>, ChunkId) {
    let pool = Arc::new(MemoryPool::new(NonZeroU32::MIN).unwrap());
    let chunk = publish(&pool, block).unwrap();
    (pool, chunk)
}

fn publish(pool: &MemoryPool, block: BlockKey) -> Option<ChunkId> {
    let mut writer = pool.allocate()?;
    writer.bytes_mut().fill(block.file_version().get() as u8);
    Some(writer.publish(block).chunk())
}

fn read(pool: &MemoryPool, chunk: ChunkId, block: BlockKey) {
    if let Some(reader) = pool.read(chunk, block) {
        let bytes = reader.bytes();
        let tag = block.file_version().get() as u8;
        assert!(bytes[0] == tag && bytes[bytes.len() - 1] == tag);
    }
}

#[test]
fn a_reader_racing_reuse_reads_its_block_or_nothing() {
    TestSchedule::iterations(500, || {
        let (pool, chunk) = pool_holding(block(1));
        let reader = {
            let pool = Arc::clone(&pool);
            thread::spawn(move || read(&pool, chunk, block(1)))
        };
        let evictor = {
            let pool = Arc::clone(&pool);
            thread::spawn(move || {
                let victim = pool.pin_for_eviction(chunk).unwrap();
                assert!(victim.unpublish());
                drop(victim);
                // Free again only once the reader, if it got in, is out.
                publish(&pool, block(2))
            })
        };
        reader.join().unwrap();
        let reused = evictor.join().unwrap();
        assert!(pool.read(chunk, block(1)).is_none());
        assert_eq!(pool.free_count(), u32::from(reused.is_none()));
    });
}

#[test]
fn the_last_to_leave_frees_the_chunk_once() {
    TestSchedule::iterations(500, || {
        let (pool, chunk) = pool_holding(block(1));
        let handles: Vec<_> = (0..3)
            .map(|role| {
                let pool = Arc::clone(&pool);
                thread::spawn(move || {
                    if role == 0 {
                        assert!(pool.pin_for_eviction(chunk).unwrap().unpublish());
                    } else {
                        read(&pool, chunk, block(1));
                    }
                })
            })
            .collect();
        for handle in handles {
            handle.join().unwrap();
        }
        assert_eq!(pool.free_count(), 1);
    });
}

#[test]
fn slices_outlive_eviction_chunk_reuse_and_the_pool() {
    TestSchedule::iterations(200, || {
        let pool = Arc::new(MemoryPool::new(NonZeroU32::new(3).unwrap()).unwrap());
        let chunks = [1, 2, 3].map(|file| (publish(&pool, block(file)).unwrap(), block(file)));
        let slice = |pool: &MemoryPool, (chunk, block): (ChunkId, BlockKey), from_table: bool| {
            let reader = if from_table {
                pool.read_from_table(chunk, block)
            } else {
                pool.read(chunk, block)
            };
            reader?.try_into_bytes(4095..8193).ok()
        };
        let survivor = slice(&pool, chunks[2], false).unwrap();
        let inner = Arc::downgrade(&pool.inner);
        let start = Arc::new(Barrier::new(4));
        let readers = [0, 1, 2].map(|_| {
            let (pool, start) = (Arc::clone(&pool), Arc::clone(&start));
            thread::spawn(move || {
                start.wait();
                // Force promotion and a table join before the direct striped read.
                let mut holds = [true, true, false]
                    .map(|table| (slice(&pool, chunks[2], table).unwrap(), 3))
                    .to_vec();
                if let Some(bytes) = slice(&pool, chunks[0], false) {
                    holds.push((bytes, 1));
                }
                holds
            })
        });
        start.wait();
        assert!(pool.pin_for_eviction(chunks[0].0).unwrap().unpublish());
        let mut slices = vec![(survivor, 3)];
        if let Some(chunk) = publish(&pool, block(4))
            && let Some(bytes) = slice(&pool, (chunk, block(4)), false)
        {
            slices.push((bytes, 4));
        }
        drop(pool);
        for reader in readers {
            slices.extend(reader.join().unwrap());
        }
        assert!(inner.upgrade().is_some());
        let drop_start = Arc::new(Barrier::new(slices.len()));
        let droppers: Vec<_> = slices
            .into_iter()
            .map(|(bytes, tag)| {
                let drop_start = Arc::clone(&drop_start);
                thread::spawn(move || {
                    assert!(bytes.iter().all(|byte| *byte == tag));
                    drop_start.wait();
                    drop(bytes);
                })
            })
            .collect();
        for dropper in droppers {
            dropper.join().unwrap();
        }
        assert!(inner.upgrade().is_none());
    });
}
