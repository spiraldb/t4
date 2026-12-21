#[cfg(verus_only)]
use vstd::prelude::*;

use crate::PAGE_SIZE_U64;

/// Verified 4 KiB (`PAGE_SIZE_U64`) alignment arithmetic shared by output layout and page windows.
#[cfg_attr(verus_only, verus_verify)]
pub(super) struct PageAlign;

#[cfg_attr(verus_only, verus_verify)]
impl PageAlign {
    #[cfg(verus_only)]
    verus_impl! {
        proof fn lemma_page_mask(value: u64)
            ensures
                ((value & sub(PAGE_SIZE_U64, 1)) == 0) <==> (value % PAGE_SIZE_U64 == 0),
                (value & !sub(PAGE_SIZE_U64, 1)) == value - value % PAGE_SIZE_U64,
                (value & !sub(PAGE_SIZE_U64, 1)) % PAGE_SIZE_U64 == 0,
        {
            let mask = sub(PAGE_SIZE_U64, 1);
            assert((((value & mask) == 0) <==> (value % 4096u64 == 0))
                && (value & !mask) == sub(value, value % 4096u64)
                && (value & !mask) % 4096u64 == 0) by (bit_vector)
                requires
                    mask == 4095u64,
            ;
        }
    }

    #[cfg_attr(verus_only, verus_spec(aligned =>
        ensures
            aligned <==> value % PAGE_SIZE_U64 == 0,
    ))]
    pub(super) fn is_aligned(value: u64) -> bool {
        #[cfg(verus_only)]
        proof! {
            Self::lemma_page_mask(value);
        }
        (value & (PAGE_SIZE_U64 - 1)) == 0
    }

    #[cfg_attr(verus_only, verus_spec(result =>
        ensures
            result == value - value % PAGE_SIZE_U64,
            result % PAGE_SIZE_U64 == 0,
    ))]
    pub(super) fn down(value: u64) -> u64 {
        #[cfg(verus_only)]
        proof! {
            Self::lemma_page_mask(value);
        }
        value & !(PAGE_SIZE_U64 - 1)
    }

    #[cfg_attr(verus_only, verus_spec(result =>
        ensures
            match result {
                Some(aligned) => {
                    &&& aligned >= value
                    &&& aligned % PAGE_SIZE_U64 == 0
                    &&& aligned - value < PAGE_SIZE_U64
                    &&& (value % PAGE_SIZE_U64 == 0 ==> aligned == value)
                }
                None => value + PAGE_SIZE_U64 - 1 > u64::MAX,
            },
    ))]
    pub(super) fn up(value: u64) -> Option<u64> {
        let sum = value.checked_add(PAGE_SIZE_U64 - 1)?;
        Some(Self::down(sum))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const PAGE: u64 = PAGE_SIZE_U64;

    #[test]
    fn aligns_values_to_page_boundaries() {
        assert!(PageAlign::is_aligned(0));
        assert!(PageAlign::is_aligned(PAGE));
        assert!(!PageAlign::is_aligned(1));
        assert!(!PageAlign::is_aligned(PAGE - 1));

        assert_eq!(PageAlign::down(0), 0);
        assert_eq!(PageAlign::down(PAGE - 1), 0);
        assert_eq!(PageAlign::down(PAGE), PAGE);
        assert_eq!(PageAlign::down(PAGE + 17), PAGE);

        assert_eq!(PageAlign::up(0), Some(0));
        assert_eq!(PageAlign::up(1), Some(PAGE));
        assert_eq!(PageAlign::up(PAGE), Some(PAGE));
        assert_eq!(PageAlign::up(PAGE + 1), Some(2 * PAGE));

        let max_aligned = u64::MAX - (PAGE - 1);
        assert_eq!(PageAlign::down(u64::MAX), max_aligned);
        assert_eq!(PageAlign::up(max_aligned), Some(max_aligned));
        assert_eq!(PageAlign::up(max_aligned + 1), None);
        assert_eq!(PageAlign::up(u64::MAX), None);
    }
}
