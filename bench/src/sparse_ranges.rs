//! Eight 4 KiB pages on consecutive blocks. Only the gap changes across cases.

use std::ops::Range;

use bytes::Bytes;
use clap::ValueEnum;

use crate::disk_caches::Blocks;

#[derive(Clone, Copy, Debug, ValueEnum)]
pub enum SparseGap {
    /// A gap of 1 MiB minus 4 KiB puts all pages in one span.
    Bridge,
    /// A gap of 1 MiB plus 4 KiB puts each page in a separate span.
    Split,
}

impl SparseGap {
    pub const BOTH: [Self; 2] = [Self::Bridge, Self::Split];
    pub const PAGES: usize = 8;
    pub const PAGE_BYTES: u64 = 4096;
    pub const ASKED_BYTES: u64 = Self::PAGES as u64 * Self::PAGE_BYTES;
    pub const SPAN_BYTES: u64 = Self::PAGES as u64 * Blocks::SIZE;

    /// Check the first group before the Divan timer starts.
    #[expect(
        clippy::cast_possible_truncation,
        reason = "The first group fits in 8 MiB."
    )]
    pub fn check_pages(self, payload: &[u8], pages: &[Bytes]) {
        assert_eq!(pages.len(), Self::PAGES);
        for (page, range) in pages.iter().zip(self.ranges(0)) {
            let range = range.start as usize..range.end as usize;
            assert_eq!(page.as_ref(), &payload[range]);
        }
    }

    pub fn ranges(self, group: u64) -> [Range<u64>; Self::PAGES] {
        let step = match self {
            Self::Bridge => Blocks::SIZE,
            Self::Split => Blocks::SIZE + 2 * Self::PAGE_BYTES,
        };
        std::array::from_fn(|i| {
            let start = group * Self::SPAN_BYTES + Self::PAGE_BYTES + i as u64 * step;
            start..start + Self::PAGE_BYTES
        })
    }
}

#[cfg(test)]
mod tests {
    use object_store::OBJECT_STORE_COALESCE_DEFAULT;

    use super::*;

    #[test]
    fn pages_cross_the_coalesce_threshold_on_the_same_blocks() {
        for gap in SparseGap::BOTH {
            let ranges = gap.ranges(3);
            for (i, range) in ranges.iter().enumerate() {
                let block = 24 + i as u64;
                assert_eq!(range.start / Blocks::SIZE, block);
                assert_eq!((range.end - 1) / Blocks::SIZE, block);
                assert_eq!(range.end - range.start, 4096);
            }
            for pair in ranges.windows(2) {
                let distance = pair[1].start - pair[0].end;
                match gap {
                    SparseGap::Bridge => assert!(distance < OBJECT_STORE_COALESCE_DEFAULT),
                    SparseGap::Split => assert!(distance > OBJECT_STORE_COALESCE_DEFAULT),
                }
            }
        }
    }
}
