use crate::cache::ChunkId;
use crate::io::sync::atomic::{AtomicU32, Ordering};

/// Bounds how many distinct memory chunks callers may keep pinned via zero-copy `Bytes`
/// at once, so at least one chunk (and an eighth of larger pools) stays evictable.
pub(super) struct CallerPins {
    holds: Box<[AtomicU32]>,
    pinned_chunks: AtomicU32,
    limit: u32,
}

impl CallerPins {
    pub(super) fn new(chunk_count: u32) -> Self {
        let reserved = (chunk_count / 8).max(1);
        Self {
            holds: (0..chunk_count).map(|_| AtomicU32::new(0)).collect(),
            pinned_chunks: AtomicU32::new(0),
            limit: chunk_count.saturating_sub(reserved),
        }
    }

    pub(super) fn try_acquire(&self, chunk: ChunkId) -> bool {
        if self.limit == 0 {
            return false;
        }
        let slot = &self.holds[chunk.index() as usize];
        // Fast path: chunk is already pinned by another caller; reuse its slot without
        // touching `pinned_chunks`.
        let mut current = slot.load(Ordering::Relaxed);
        while current > 0 {
            assert_ne!(current, u32::MAX, "{chunk:?} has too many caller pins");
            match slot.compare_exchange_weak(
                current,
                current + 1,
                Ordering::Relaxed,
                Ordering::Relaxed,
            ) {
                Ok(_) => return true,
                Err(observed) => current = observed,
            }
        }
        // Slow path: reserve a distinct-chunk slot before transitioning 0 -> 1.
        let mut pinned = self.pinned_chunks.load(Ordering::Relaxed);
        loop {
            if pinned >= self.limit {
                return false;
            }
            match self.pinned_chunks.compare_exchange_weak(
                pinned,
                pinned + 1,
                Ordering::Relaxed,
                Ordering::Relaxed,
            ) {
                Ok(_) => break,
                Err(observed) => pinned = observed,
            }
        }
        // Release orders `pinned_chunks + 1` before any `release` that drops `holds` to 0
        // and decrements `pinned_chunks`.
        let prev = slot.fetch_add(1, Ordering::Release);
        assert_ne!(prev, u32::MAX, "{chunk:?} has too many caller pins");
        if prev > 0 {
            // Another caller already reserved a slot for this chunk; give ours back.
            self.pinned_chunks.fetch_sub(1, Ordering::Relaxed);
        }
        true
    }

    pub(super) fn release(&self, chunk: ChunkId) {
        let slot = &self.holds[chunk.index() as usize];
        // AcqRel pairs with `Release` in `try_acquire` via the release sequence on `slot`.
        let prev = slot.fetch_sub(1, Ordering::AcqRel);
        debug_assert_ne!(prev, 0, "{chunk:?} caller pin released more than acquired");
        if prev == 1 {
            self.pinned_chunks.fetch_sub(1, Ordering::Relaxed);
        }
    }

    #[cfg(test)]
    pub(super) fn pinned_chunks(&self) -> u32 {
        self.pinned_chunks.load(Ordering::Acquire)
    }

    #[cfg(test)]
    pub(super) fn limit(&self) -> u32 {
        self.limit
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[cfg(feature = "shuttle")]
    use crate::io::sync::{Arc, thread};

    #[test]
    fn reserves_at_least_one_chunk_and_counts_distinct_chunks() {
        crate::io::test_schedule::TestSchedule::once(|| {
            let one = CallerPins::new(1);
            assert_eq!(one.limit(), 0);
            assert!(!one.try_acquire(ChunkId::new(0)));

            let two = CallerPins::new(2);
            assert_eq!(two.limit(), 1);
            assert!(two.try_acquire(ChunkId::new(0)));
            assert!(two.try_acquire(ChunkId::new(0)), "same chunk shares a slot");
            assert_eq!(two.pinned_chunks(), 1);
            assert!(
                !two.try_acquire(ChunkId::new(1)),
                "second chunk leaves none evictable"
            );
            two.release(ChunkId::new(0));
            assert_eq!(two.pinned_chunks(), 1, "one hold remains on chunk 0");
            assert!(!two.try_acquire(ChunkId::new(1)));
            two.release(ChunkId::new(0));
            assert_eq!(two.pinned_chunks(), 0);
            assert!(two.try_acquire(ChunkId::new(1)));
            two.release(ChunkId::new(1));
            assert_eq!(two.pinned_chunks(), 0);
        });
    }

    #[cfg(feature = "shuttle")]
    #[test]
    fn concurrent_acquire_and_release_never_leak_or_exceed_limit() {
        crate::io::test_schedule::TestSchedule::iterations(500, || {
            let pins = Arc::new(CallerPins::new(4));
            assert_eq!(pins.limit(), 3);
            let handles: Vec<_> = (0..4u32)
                .map(|worker| {
                    let pins = Arc::clone(&pins);
                    thread::spawn(move || {
                        let chunks = [ChunkId::new(worker % 4), ChunkId::new((worker + 1) % 4)];
                        let mut held = Vec::new();
                        for chunk in chunks {
                            if pins.try_acquire(chunk) {
                                assert!(pins.pinned_chunks() <= pins.limit());
                                held.push(chunk);
                            }
                        }
                        for chunk in held {
                            pins.release(chunk);
                        }
                    })
                })
                .collect();
            for handle in handles {
                handle.join().unwrap();
            }
            assert_eq!(pins.pinned_chunks(), 0);
        });
    }
}
