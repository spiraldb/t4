use std::any::Any;
use std::num::NonZeroU32;
use std::ptr::NonNull;
use std::sync::Arc;

use bytes::Bytes;

use crate::cache::BlockKey;
use crate::cache::read_output::ReadOutput;
use crate::cache::storage::in_flight::FetchClaim;
use crate::cache::storage::index::Location;
use crate::io::aligned_buf::AlignedBuf;

/// A fetched block bound for disk, in pages of its own outside the memory tier, so that every
/// fetch in flight lands as many as it brings. Reads that find it share its pages with its write.
pub(in crate::cache) struct LandedBlock {
    block: BlockKey,
    /// Full page-rounded bytes (`pages` long), keeping full provenance for direct disk writes.
    padded_bytes: Bytes,
    pages: NonZeroU32,
    /// Its fetch, kept live until the write is done: reads find the block here meanwhile.
    claim: Option<FetchClaim>,
}

impl LandedBlock {
    /// `None` if the landing's pages are still lent, which they never are.
    pub(in crate::cache) fn new(
        block: BlockKey,
        landing: ReadOutput,
        claim: Option<FetchClaim>,
    ) -> Option<Self> {
        let asked = landing.asked();
        debug_assert_eq!(asked.start, 0, "a landed block starts at offset 0");
        let logical_len =
            usize::try_from(asked.end - asked.start).expect("a block's length fits in memory");
        let pages = ReadOutput::padded_len(&asked)
            .ok()
            .and_then(|len| u32::try_from(len).ok())
            .and_then(NonZeroU32::new)
            .expect("a block is a page or more, and fits a u32");
        let padded_bytes = landing.into_padded_bytes()?;
        debug_assert_eq!(padded_bytes.len(), pages.get() as usize);
        debug_assert!((padded_bytes.as_ptr() as usize).is_multiple_of(crate::PAGE_SIZE));
        if let Some(claim) = &claim {
            claim.landed(padded_bytes.slice(..logical_len));
        }
        Some(Self {
            block,
            padded_bytes,
            pages,
            claim,
        })
    }

    pub(in crate::cache) fn block(&self) -> BlockKey {
        self.block
    }

    /// Its pages, for the write, kept alive along with `with` until the write lets go.
    pub(in crate::cache) fn write_buffer(&self, with: impl Any + Send + Sync) -> AlignedBuf {
        let start =
            NonNull::new(self.padded_bytes.as_ptr().cast_mut()).expect("bytes are never null");
        // SAFETY: `padded_bytes` is a page-aligned `Bytes` of exact length `pages`, its
        // rounding zeroed (`ReadOutput::new_zeroed_padding`), kept alive by the clone;
        // nothing writes it, as no `Bytes` can.
        unsafe {
            AlignedBuf::lent(
                start,
                self.pages,
                Arc::new((self.padded_bytes.clone(), with)),
            )
        }
    }

    /// Its fetch ends: on disk, or wherever the index holds it, if anywhere.
    pub(in crate::cache) fn ended(self, location: Option<Location>) {
        if let Some(claim) = self.claim {
            claim.ended(location);
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicBool, Ordering};

    use super::*;
    use crate::PAGE_SIZE;
    use crate::cache::FileVersionId;

    struct DropFlag(Arc<AtomicBool>);

    impl Drop for DropFlag {
        fn drop(&mut self) {
            self.0.store(true, Ordering::Release);
        }
    }

    #[test]
    fn write_buffer_preserves_padded_provenance_and_guard_lifetime() {
        let key = BlockKey::new(FileVersionId::new(7), 3);
        let mut landing = ReadOutput::new_zeroed_padding(0..100).unwrap();
        landing.copy_in(0, &[0x5A; 100]);

        let landed = LandedBlock::new(key, landing, None).expect("unlent landing builds");
        assert_eq!(landed.block(), key);

        let dropped = Arc::new(AtomicBool::new(false));
        let buf = landed.write_buffer(DropFlag(Arc::clone(&dropped)));
        landed.ended(None);

        assert!(!dropped.load(Ordering::Acquire), "write_buffer keeps guard");
        assert_eq!(buf.len(), PAGE_SIZE);
        assert_eq!(buf.len_u32(), PAGE_SIZE as u32);
        assert!((buf.as_ptr() as usize).is_multiple_of(PAGE_SIZE));

        // SAFETY: `write_buffer` keeps the full page-padded allocation alive and read-only.
        let padded = unsafe { std::slice::from_raw_parts(buf.as_ptr(), buf.len()) };
        assert_eq!(&padded[..100], &[0x5A; 100]);
        assert!(padded[100..].iter().all(|&byte| byte == 0));

        drop(buf);
        assert!(dropped.load(Ordering::Acquire), "dropping buf drops guard");
    }

    #[test]
    fn new_rejects_still_lent_landing() {
        let key = BlockKey::new(FileVersionId::new(1), 0);
        let mut landing = ReadOutput::new_zeroed_padding(0..PAGE_SIZE as u64).unwrap();
        let (_lent, _fill) = landing.lend(0..PAGE_SIZE as u64).unwrap();
        assert!(LandedBlock::new(key, landing, None).is_none());
    }

    #[test]
    fn aligned_buf_zeroed_and_copy_in_round_trip() {
        let len = NonZeroU32::new(2 * PAGE_SIZE as u32).unwrap();
        let mut buf = AlignedBuf::new_zeroed(len).unwrap();
        assert_eq!(buf.len(), 2 * PAGE_SIZE);
        assert_eq!(buf.len_u32(), 2 * PAGE_SIZE as u32);
        assert!((buf.as_ptr() as usize).is_multiple_of(PAGE_SIZE));
        assert_eq!(buf.as_ptr(), buf.as_mut_ptr().cast_const());

        let payload = [0xC3; 137];
        let offset = PAGE_SIZE - 41;
        buf.copy_in(offset, &payload);

        // SAFETY: `buf` is owned and initialized by `new_zeroed` + `copy_in`.
        let bytes = unsafe { std::slice::from_raw_parts(buf.as_ptr(), buf.len()) };
        assert!(bytes[..offset].iter().all(|&byte| byte == 0));
        assert_eq!(&bytes[offset..offset + payload.len()], &payload);
        assert!(
            bytes[offset + payload.len()..]
                .iter()
                .all(|&byte| byte == 0)
        );
    }
}
