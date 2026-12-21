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
    start: u32,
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
        requires
            bytes.start <= bytes.end,
        ensures
            bytes.end + PAGE_SIZE_U32 <= u32::MAX + 1 ==> window is Some,
            window is Some ==> window->0.len() == bytes.end - bytes.start,
            window is Some && bytes.start < bytes.end ==> {
                let pages = window->0;
                &&& pages.first_byte() % PAGE_SIZE_U32 == 0
                &&& pages.buffer_len() % PAGE_SIZE_U32 == 0
                &&& pages.first_byte() <= bytes.start
                &&& bytes.end <= pages.first_byte() + pages.buffer_len() < bytes.end + PAGE_SIZE_U32
            },
    ))]
    pub(super) fn of(bytes: Range<u32>) -> Option<Self> {
        if bytes.start >= bytes.end {
            return Some(Self {
                first_byte: 0,
                buffer_len: 0,
                start: 0,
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
            start: bytes.start - first_byte,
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

impl PageWindow {
    #[cfg(all(test, not(feature = "shuttle")))]
    pub(super) fn start(&self) -> u32 {
        self.start
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::PAGE_SIZE;

    const PAGE: u32 = PAGE_SIZE as u32;

    fn window(start: u32, len: u32) -> PageWindow {
        PageWindow::of(start..start + len).unwrap()
    }

    #[test]
    fn windows_cover_whole_pages_around_the_range() {
        let expect = |first_byte, buffer_len, start, len| PageWindow {
            first_byte,
            buffer_len,
            start,
            len,
        };
        assert_eq!(window(0, 0), expect(0, 0, 0, 0));
        assert_eq!(window(9000, 0), expect(0, 0, 0, 0));
        assert_eq!(window(0, 1), expect(0, PAGE, 0, 1));
        assert_eq!(window(0, PAGE), expect(0, PAGE, 0, PAGE));
        assert_eq!(window(PAGE - 1, 2), expect(0, 2 * PAGE, PAGE - 1, 2));
        assert_eq!(window(PAGE + 5, 10), expect(PAGE, PAGE, 5, 10));
        assert_eq!(window(PAGE + 5, 10).first_byte(), PAGE);
        assert_eq!(PageWindow::of(0..u32::MAX), None);
        assert_eq!(
            PageWindow::of(PAGE..u32::MAX),
            Some(expect(PAGE, u32::MAX - PAGE + 1, 0, u32::MAX - PAGE))
        );
    }
}
