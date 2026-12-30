use std::ops::Range;

#[cfg(verus_only)]
use vstd::prelude::*;

#[cfg(verus_only)]
use crate::PAGE_SIZE_U32;
use crate::cache::page_align::PageAlign;

#[cfg_attr(verus_only, verus_verify)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct PageWindow {
    first_byte: u32,
    buffer_len: u32,
    len: u32,
}

#[cfg_attr(verus_only, verus_verify)]
impl PageWindow {
    #[cfg(verus_only)]
    verus_impl! {
        pub(super) closed spec fn spec_first_byte(&self) -> u32 {
            self.first_byte
        }

        pub(super) closed spec fn spec_buffer_len(&self) -> u32 {
            self.buffer_len
        }

        pub(super) closed spec fn spec_len(&self) -> u32 {
            self.len
        }
    }

    #[cfg_attr(verus_only, verus_spec(window =>
        ensures
            window is None <==> {
                let first_page = bytes.start / PAGE_SIZE_U32;
                let end_page = (bytes.end + PAGE_SIZE_U32 - 1) / (PAGE_SIZE_U32 as int);
                bytes.start < bytes.end && (end_page - first_page) * PAGE_SIZE_U32 > u32::MAX
            },
            window is Some && bytes.start >= bytes.end ==> {
                let pages = window->0;
                &&& pages.first_byte() == 0
                &&& pages.buffer_len() == 0
                &&& pages.len() == 0
            },
            window is Some && bytes.start < bytes.end ==> {
                let pages = window->0;
                &&& pages.len() == bytes.end - bytes.start
                &&& pages.first_byte() % PAGE_SIZE_U32 == 0
                &&& pages.buffer_len() % PAGE_SIZE_U32 == 0
                &&& pages.first_byte() <= bytes.start
                &&& bytes.start - pages.first_byte() < PAGE_SIZE_U32
                &&& 0 <= pages.first_byte() + pages.buffer_len() - bytes.end < PAGE_SIZE_U32
            },
    ))]
    #[expect(
        clippy::cast_possible_truncation,
        reason = "The offset within one page fits u32."
    )]
    pub(super) fn of(bytes: Range<u32>) -> Option<Self> {
        if bytes.start >= bytes.end {
            return Some(Self {
                first_byte: 0,
                buffer_len: 0,
                len: 0,
            });
        }
        let first_byte = PageAlign::down(u64::from(bytes.start));
        let last_byte = PageAlign::up(u64::from(bytes.end))?;
        let buffer_len = u32::try_from(last_byte - first_byte).ok()?;
        // `first_byte` is at most `bytes.start`, a `u32`.
        let first_byte = first_byte as u32;
        Some(Self {
            first_byte,
            buffer_len,
            len: bytes.end - bytes.start,
        })
    }

    #[cfg_attr(verus_only, verifier::when_used_as_spec(spec_first_byte))]
    #[cfg_attr(verus_only, verus_spec(first_byte =>
        ensures
            first_byte == self.spec_first_byte(),
    ))]
    pub(super) fn first_byte(&self) -> u32 {
        self.first_byte
    }

    #[cfg_attr(verus_only, verifier::when_used_as_spec(spec_buffer_len))]
    #[cfg_attr(verus_only, verus_spec(buffer_len =>
        ensures
            buffer_len == self.spec_buffer_len(),
    ))]
    pub(super) fn buffer_len(&self) -> u32 {
        self.buffer_len
    }

    #[cfg_attr(verus_only, verifier::when_used_as_spec(spec_len))]
    #[cfg_attr(verus_only, verus_spec(len =>
        ensures
            len == self.spec_len(),
    ))]
    pub(super) fn len(&self) -> u32 {
        self.len
    }
}
