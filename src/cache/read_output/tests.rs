#![expect(
    clippy::unwrap_in_result,
    reason = "An unexpected result fails the scenario."
)]
#![expect(
    clippy::cast_possible_truncation,
    reason = "The test fixtures use bounded ranges and low bytes for data patterns."
)]
use std::sync::mpsc;

use arbtest::arbitrary;

use super::*;
use crate::io::test_schedule::TestSchedule;

const PAGE: u64 = PAGE_SIZE_U64;

#[test]
fn copies_and_lent_reads_land_where_their_bytes_go() {
    TestSchedule::once(|| {
        let mut output = ReadOutput::new(100..3 * PAGE + 50).unwrap();
        output.copy_in(100, &[1; PAGE as usize - 100]);
        let (mut lent, fill) = output.lend_to_disk_read(PAGE..3 * PAGE).unwrap();
        // SAFETY: the lent pages are this test's to write, as a read would.
        unsafe { lent.as_mut_ptr().write_bytes(2, 2 * PAGE as usize) };
        // SAFETY: all lent pages were written above.
        unsafe { fill.assume_filled() };
        drop(lent);
        output.copy_in(3 * PAGE, &[3; 50]);
        let bytes = output.into_bytes().unwrap();
        let mut expected = vec![1; PAGE as usize - 100];
        expected.extend(vec![2; 2 * PAGE as usize]);
        expected.extend(vec![3; 50]);
        assert_eq!(bytes, expected);
    });
}

#[test]
fn finishing_lent_fill_without_writing_rejects_uninitialized_output() {
    TestSchedule::once(|| {
        let mut output = ReadOutput::new(0..PAGE).unwrap();
        let (lent, fill) = output.lend(0..PAGE).unwrap();
        fill.finish();
        drop(lent);
        assert!(output.into_bytes().is_none());

        let mut output = ReadOutput::new(0..PAGE).unwrap();
        let (lent, fill) = output.lend(0..PAGE).unwrap();
        fill.finish();
        drop(lent);
        assert!(!output.filled_in_place());

        let mut output = ReadOutput::new_zeroed_padding(0..100).unwrap();
        let (lent, fill) = output.lend(0..PAGE).unwrap();
        fill.finish();
        drop(lent);
        assert!(output.into_padded_bytes().is_none());

        let mut partial = ReadOutput::new(0..PAGE).unwrap();
        let (mut lent, mut fill) = partial.lend(0..PAGE).unwrap();
        fill.copy_in(&mut lent, 0, &[4; 100]);
        fill.finish();
        drop(lent);
        assert!(partial.into_bytes().is_none());

        let mut exact = ReadOutput::new(10..110).unwrap();
        let (mut lent, mut fill) = exact.lend(0..PAGE).unwrap();
        fill.copy_in(&mut lent, 10, &[9; 100]);
        fill.finish();
        drop(lent);
        assert_eq!(exact.into_bytes().unwrap(), vec![9; 100]);
    });
}

#[test]
fn a_lent_buffer_still_out_keeps_the_bytes() {
    TestSchedule::once(|| {
        let mut output = ReadOutput::new(0..PAGE).unwrap();
        let (lent, fill) = output.lend(0..PAGE).unwrap();
        assert!(output.into_bytes().is_none(), "a read may still write them");
        drop((lent, fill));
    });
}

#[test]
fn an_unfinished_lent_fill_poisons_the_output() {
    TestSchedule::once(|| {
        let mut output = ReadOutput::new(0..PAGE).unwrap();
        let (lent, fill) = output.lend(0..PAGE).unwrap();
        drop((lent, fill));
        assert!(output.into_bytes().is_none());

        let mut output = ReadOutput::new(0..PAGE).unwrap();
        let (lent, fill) = output.lend(0..PAGE).unwrap();
        drop((lent, fill));
        assert!(!output.filled_in_place());

        let mut output = ReadOutput::new_zeroed_padding(0..100).unwrap();
        let (lent, fill) = output.lend(0..PAGE).unwrap();
        drop((lent, fill));
        assert!(output.into_padded_bytes().is_none());
    });
}

#[test]
fn an_output_over_kept_memory_drops_its_keeper_last() {
    TestSchedule::once(|| {
        struct Keeper {
            _memory: OutputMemory,
            dropped: mpsc::Sender<()>,
        }
        impl Drop for Keeper {
            fn drop(&mut self) {
                let _ = self.dropped.send(());
            }
        }
        let memory = OutputMemory::new(2 * PAGE as usize).unwrap();
        let ptr = memory.ptr;
        let (dropped, keeper_gone) = mpsc::channel();
        let keeper = Box::new(Keeper {
            _memory: memory,
            dropped,
        });
        // SAFETY: the keeper holds the two pages, page-aligned, and nothing else touches them.
        let output = unsafe { ReadOutput::over(0..2 * PAGE, ptr, 2 * PAGE as usize, keeper) };
        let mut output = output.unwrap();
        output.copy_in(0, &[1; PAGE as usize]);
        let (lent, fill) = output.lend(PAGE..2 * PAGE).unwrap();
        drop(output);
        assert!(keeper_gone.try_recv().is_err(), "the lent buffer holds it");
        drop((lent, fill));
        assert!(keeper_gone.try_recv().is_ok());

        let short = OutputMemory::new(PAGE as usize).unwrap();
        let ptr = short.ptr;
        // SAFETY: as above, a page.
        let refused = unsafe { ReadOutput::over(0..2 * PAGE, ptr, PAGE as usize, Box::new(short)) };
        assert!(refused.is_err(), "a page holds no two");
    });
}

#[test]
fn guarded_allocated_output_holds_guard_until_last_memory_reference_drops() {
    TestSchedule::once(|| {
        struct DropFlag(Arc<AtomicBool>);
        impl Drop for DropFlag {
            fn drop(&mut self) {
                self.0.store(true, Ordering::Release);
            }
        }

        // Lent buffer outlives ReadOutput: guard drops only after the lent buffer drops.
        let dropped = Arc::new(AtomicBool::new(false));
        let mut output =
            ReadOutput::new_with_guard(0..PAGE, Box::new(DropFlag(Arc::clone(&dropped)))).unwrap();
        let (lent, fill) = output.lend(0..PAGE).unwrap();
        drop((output, fill));
        assert!(
            !dropped.load(Ordering::Acquire),
            "guard must remain held while a lent AlignedBuf retains OutputMemory"
        );
        drop(lent);
        assert!(dropped.load(Ordering::Acquire));

        // Filled Bytes owns OutputMemory: guard drops only once the returned Bytes drops.
        let dropped = Arc::new(AtomicBool::new(false));
        let mut output =
            ReadOutput::new_with_guard(0..100, Box::new(DropFlag(Arc::clone(&dropped)))).unwrap();
        output.copy_in(0, &[0x3C; 100]);
        let bytes = output.into_bytes().unwrap();
        assert_eq!(bytes.as_ref(), &[0x3C; 100]);
        assert!(
            !dropped.load(Ordering::Acquire),
            "guard must remain held while FilledOutput backs Bytes"
        );
        drop(bytes);
        assert!(dropped.load(Ordering::Acquire));
    });
}

#[test]
fn into_bytes_rejects_kept_memory() {
    TestSchedule::once_panics("ReadOutput::over memory cannot become Bytes", || {
        let memory = OutputMemory::new(PAGE as usize).unwrap();
        let ptr = memory.ptr;
        // SAFETY: `memory` owns one page-aligned page for the lifetime of `output`.
        let mut output =
            unsafe { ReadOutput::over(0..PAGE, ptr, PAGE as usize, Box::new(memory)) }.unwrap();
        output.copy_in(0, &[5; PAGE as usize]);
        drop(output.into_bytes());
    });
}

#[test]
fn an_empty_read_takes_no_bytes() {
    TestSchedule::once(|| {
        for at in [0, 5, PAGE] {
            let output = ReadOutput::new(at..at).unwrap();
            assert!(output.memory.is_none());
            assert_eq!(output.into_bytes().unwrap(), Bytes::new());
        }
    });
}

#[test]
fn into_bytes_preserves_page_offset_alignment_without_padding_zeroing() {
    TestSchedule::once(|| {
        let mut output = ReadOutput::new(137..PAGE + 29).unwrap();
        let data: Vec<u8> = (0..(PAGE + 29 - 137) as usize)
            .map(|i| (i % 251) as u8)
            .collect();
        output.copy_in(137, &data);
        let bytes = output.into_bytes().unwrap();
        assert_eq!(bytes, data);
        assert_eq!(bytes.as_ptr() as u64 % PAGE, 137 % PAGE);

        let direct = ReadOutput::copy_slice(137..PAGE + 29, &data).unwrap();
        assert_eq!(direct, data);
        assert_eq!(direct.as_ptr() as u64 % PAGE, 137 % PAGE);
        assert_eq!(ReadOutput::copy_slice(137..137, &[]).unwrap(), Bytes::new());
    });
}

#[test]
fn copy_slice_preserves_offsets_on_the_last_page() {
    TestSchedule::once(|| {
        let empty = ReadOutput::copy_slice(u64::MAX..u64::MAX, &[]).unwrap();
        assert!(empty.is_empty());
        for len in [7, PAGE - 1] {
            let start = u64::MAX - len;
            let data: Vec<_> = (0..len).map(|i| i as u8).collect();
            let bytes = ReadOutput::copy_slice(start..u64::MAX, &data).unwrap();
            assert_eq!(bytes, data);
            assert_eq!(bytes.as_ptr().addr() % PAGE_SIZE, (start % PAGE) as usize);
        }
        let reversed = Range {
            start: u64::MAX,
            end: 0,
        };
        assert!(matches!(
            ReadOutput::copy_slice(reversed, &[]),
            Err(Error::InvalidArgument("read range start exceeds end"))
        ));
    });
}

#[test]
fn zeroed_padding_output_zeroes_tail_and_returns_full_padded_pages() {
    TestSchedule::once(|| {
        let mut output = ReadOutput::new_zeroed_padding(0..100).unwrap();
        output.copy_in(0, &[7; 100]);
        let full_page = output.into_padded_bytes().unwrap();
        assert_eq!(full_page.len(), PAGE as usize);
        assert_eq!(full_page.as_ptr() as u64 % PAGE, 0);
        assert_eq!(&full_page[..100], &[7; 100]);
        assert!(full_page[100..].iter().all(|&byte| byte == 0));
    });
}

#[test]
fn overlapping_writes_are_refused() {
    TestSchedule::once_panics("overlaps a write before it", || {
        let mut output = ReadOutput::new(0..2 * PAGE).unwrap();
        let (_lent, _fill) = output.lend(0..PAGE).unwrap();
        output.copy_in(PAGE - 1, &[0; 2]);
    });
}

#[test]
fn ranges_near_u64_max_are_checked_without_overflow() {
    TestSchedule::once(|| {
        let top_page_boundary = u64::MAX - (PAGE - 1);

        for invalid in [
            (u64::MAX - 8191)..(u64::MAX - 10),
            (u64::MAX - 100)..u64::MAX,
            top_page_boundary..top_page_boundary,
            top_page_boundary..u64::MAX,
            Range {
                start: 100,
                end: 50,
            },
        ] {
            assert!(
                matches!(
                    ReadOutput::padded_len(&invalid),
                    Err(Error::InvalidArgument(_))
                ),
                "expected InvalidArgument for {invalid:?}"
            );
            assert!(
                matches!(
                    ReadOutput::new(invalid.clone()),
                    Err(Error::InvalidArgument(_))
                ),
                "expected ReadOutput::new Err for {invalid:?}"
            );
        }

        // Highest representable single-page range ends at `top_page_boundary`.
        let high_asked = (top_page_boundary - PAGE + 13)..(top_page_boundary - 7);
        assert_eq!(ReadOutput::padded_len(&high_asked).unwrap(), PAGE);
        let mut output = ReadOutput::new(high_asked.clone()).unwrap();
        let payload = vec![0xAB; (high_asked.end - high_asked.start) as usize];
        output.copy_in(high_asked.start, &payload);
        assert_eq!(output.into_bytes().unwrap(), payload);
    });
}

#[test]
fn pages_over_near_u64_max_does_not_overflow() {
    TestSchedule::once(|| {
        let top_end = u64::MAX - (PAGE - 1);
        let top_start = top_end - 2 * PAGE;
        let output = ReadOutput::new((top_start + 5)..(top_end - 3)).unwrap();

        assert_eq!(
            output.pages_over(top_start..u64::MAX),
            Some(top_start..top_end)
        );
        assert_eq!(
            output.pages_over((top_start + PAGE)..(u64::MAX - 10)),
            Some((top_start + PAGE)..top_end)
        );
        assert_eq!(output.pages_over(top_end..u64::MAX), None);
        assert_eq!(output.pages_over(top_start..top_start), None);
    });
}

#[test]
fn incomplete_fills_are_rejected_in_all_builds() {
    TestSchedule::once(|| {
        assert!(ReadOutput::new(0..100).unwrap().into_bytes().is_none());
        assert!(!ReadOutput::new(0..100).unwrap().filled_in_place());
        assert!(
            ReadOutput::new_zeroed_padding(0..100)
                .unwrap()
                .into_padded_bytes()
                .is_none()
        );

        // Missing head byte.
        let mut missing_head = ReadOutput::new(10..100).unwrap();
        missing_head.copy_in(11, &[1; 89]);
        assert!(missing_head.into_bytes().is_none());

        // Missing tail byte.
        let mut missing_tail = ReadOutput::new(10..100).unwrap();
        missing_tail.copy_in(10, &[2; 89]);
        assert!(missing_tail.into_bytes().is_none());

        // Missing interior byte.
        let mut missing_middle = ReadOutput::new(0..200).unwrap();
        missing_middle.copy_in(0, &[3; 100]);
        missing_middle.copy_in(101, &[4; 99]);
        assert!(missing_middle.into_bytes().is_none());

        // Bridging an interior gap coalesces intervals and succeeds.
        let mut bridged = ReadOutput::new(0..200).unwrap();
        bridged.copy_in(0, &[3; 100]);
        bridged.copy_in(101, &[4; 99]);
        bridged.copy_in(100, &[5; 1]);
        assert_eq!(bridged.written.ranges.len(), 1);
        let bytes = bridged.into_bytes().unwrap();
        assert_eq!(&bytes[..100], &[3; 100]);
        assert_eq!(bytes[100], 5);
        assert_eq!(&bytes[101..], &[4; 99]);
    });
}

// The schedule needs owned input. Preserve the bytes so that each arbtest seed replays.
pub(super) struct ScheduledCase(
    pub(super) fn(&mut arbitrary::Unstructured<'_>) -> arbitrary::Result<()>,
);

impl ScheduledCase {
    pub(super) fn run(&self, u: &mut arbitrary::Unstructured<'_>) -> arbitrary::Result<()> {
        use std::sync::Mutex as StdMutex;

        let check = self.0;
        let input = u.bytes(u.len())?.to_vec();
        let result = Arc::new(StdMutex::new(Ok(())));
        let out = Arc::clone(&result);
        TestSchedule::once(move || {
            *out.lock().unwrap() = check(&mut arbitrary::Unstructured::new(&input));
        });
        *result.lock().unwrap()
    }
}

pub(super) fn check_padded_len_and_pages_over(
    u: &mut arbitrary::Unstructured<'_>,
) -> arbitrary::Result<()> {
    let pick_u64 = |u: &mut arbitrary::Unstructured<'_>| -> arbitrary::Result<u64> {
        match u.int_in_range(0u8..=4)? {
            0 => Ok(u.int_in_range(0..=4 * PAGE)?),
            1 => Ok(u.int_in_range((u64::MAX - 4 * PAGE)..=u64::MAX)?),
            2 => Ok(u.int_in_range(0..=32)? * PAGE),
            3 => Ok((u64::MAX / PAGE - u.int_in_range(0..=4)?) * PAGE),
            _ => u.arbitrary(),
        }
    };
    let start = pick_u64(u)?;
    let end = pick_u64(u)?;
    let range = start..end;
    let result = ReadOutput::padded_len(&range);
    let aligned_start = start / PAGE * PAGE;
    let expected_ok = start <= end
        && aligned_start.checked_add(PAGE).is_some()
        && end.checked_next_multiple_of(PAGE).is_some();
    assert_eq!(result.is_ok(), expected_ok, "range={range:?}");
    if let Ok(len) = result {
        assert!(len >= PAGE);
        assert!(len.is_multiple_of(PAGE));
        assert!(aligned_start.checked_add(len).is_some_and(|e| e >= end));
    }

    // A local copy needs only the page offset, even when the file ends on its last page.
    let copy_end = start.saturating_add(PAGE);
    let data = &[42; PAGE_SIZE][..(copy_end - start) as usize];
    let copy = ReadOutput::copy_slice(start..copy_end, data).unwrap();
    assert_eq!(copy, data);
    if !copy.is_empty() {
        assert_eq!(copy.as_ptr().addr() % PAGE_SIZE, (start % PAGE) as usize);
    }

    // Exercise `pages_over` on valid small ranges, including near `u64::MAX`.
    let top_boundary = u64::MAX - (PAGE - 1);
    let page_base = if u.arbitrary::<bool>()? {
        top_boundary - u.int_in_range(1..=4)? * PAGE
    } else {
        u.int_in_range(0..=8)? * PAGE
    };
    let span_pages = u.int_in_range(1..=3)?;
    let max_span = (top_boundary - page_base).min(span_pages * PAGE);
    let asked_start = page_base + u.int_in_range(0..=max_span)?;
    let asked_end = u.int_in_range(asked_start..=page_base + max_span)?;
    if let Ok(output) = ReadOutput::new(asked_start..asked_end) {
        let query_start = (pick_u64(u)? / PAGE) * PAGE;
        let query_end = pick_u64(u)?;
        if let Some(pages) = output.pages_over(query_start..query_end) {
            assert!(pages.start < pages.end);
            assert!(pages.start.is_multiple_of(PAGE));
            assert!(pages.end.is_multiple_of(PAGE));
            assert!(output.start() <= pages.start && pages.end <= output.end());
        }
    }
    Ok(())
}

pub(super) fn check_fragmented_copy_in_and_lend_fills(
    u: &mut arbitrary::Unstructured<'_>,
) -> arbitrary::Result<()> {
    let top_boundary = u64::MAX - (PAGE - 1);
    let base_page = if u.arbitrary::<bool>()? {
        top_boundary - 4 * PAGE
    } else {
        u.int_in_range(0..=4)? * PAGE
    };
    let asked_start = base_page + u.int_in_range(0..=PAGE)?;
    let asked_len = u.int_in_range(0..=3 * PAGE)?;
    let asked = asked_start..(asked_start + asked_len);
    let zeroed = u.arbitrary::<bool>()?;
    let mut output = if zeroed {
        ReadOutput::new_zeroed_padding(asked.clone()).unwrap()
    } else {
        ReadOutput::new(asked.clone()).unwrap()
    };

    let start = output.start();
    let end = output.end();
    let total_pages = ((end - start) / PAGE) as usize;
    let expected_full: Vec<u8> = (0..(end - start) as usize)
        .map(|i| (i % 251) as u8)
        .collect();

    // Build disjoint chunks covering `start..end`, mixing whole-page `lend` and `copy_in`.
    enum WritePiece {
        Lend(Range<u64>),
        Copy(Range<u64>),
    }
    let mut pieces = Vec::new();
    for page_idx in 0..total_pages {
        let page_start = start + page_idx as u64 * PAGE;
        let page_end = page_start + PAGE;
        if u.arbitrary::<bool>()? {
            pieces.push(WritePiece::Lend(page_start..page_end));
        } else {
            let mut cursor = page_start;
            while cursor < page_end {
                let remaining = page_end - cursor;
                let step = u.int_in_range(1..=remaining.min(1024))?;
                pieces.push(WritePiece::Copy(cursor..cursor + step));
                cursor += step;
            }
        }
    }

    // Shuffle pieces to exercise arbitrary out-of-order interval merging.
    for i in (1..pieces.len()).rev() {
        let j = u.int_in_range(0..=i)?;
        pieces.swap(i, j);
    }

    // Optionally omit one piece that intersects `asked` to verify incomplete rejection.
    let omit_index = if !asked.is_empty() && u.arbitrary::<bool>()? {
        let intersecting: Vec<usize> = pieces
            .iter()
            .enumerate()
            .filter_map(|(idx, piece)| {
                let r = match piece {
                    WritePiece::Lend(r) | WritePiece::Copy(r) => r,
                };
                (r.start < asked.end && asked.start < r.end).then_some(idx)
            })
            .collect();
        if intersecting.is_empty() {
            None
        } else {
            Some(intersecting[u.int_in_range(0..=intersecting.len() - 1)?])
        }
    } else {
        None
    };

    for (idx, piece) in pieces.into_iter().enumerate() {
        if Some(idx) == omit_index {
            continue;
        }
        match piece {
            WritePiece::Lend(pages) => {
                let (mut buf, mut fill) = output.lend(pages.clone()).unwrap();
                let off = (pages.start - start) as usize;
                let len = (pages.end - pages.start) as usize;
                if u.arbitrary::<bool>()? {
                    fill.copy_in(&mut buf, pages.start, &expected_full[off..off + len]);
                    fill.finish();
                } else {
                    // SAFETY: lent pages belong exclusively to this fill until `assume_filled`.
                    unsafe {
                        std::ptr::copy_nonoverlapping(
                            expected_full[off..off + len].as_ptr(),
                            buf.as_mut_ptr(),
                            len,
                        );
                        fill.assume_filled();
                    }
                }
            }
            WritePiece::Copy(range) => {
                let off = (range.start - start) as usize;
                let len = (range.end - range.start) as usize;
                output.copy_in(range.start, &expected_full[off..off + len]);
            }
        }
    }

    if omit_index.is_some() {
        assert!(output.into_bytes().is_none());
    } else {
        assert_eq!(output.written.ranges, vec![start..end]);
        let expected_asked =
            &expected_full[(asked.start - start) as usize..(asked.end - start) as usize];
        if zeroed && u.arbitrary::<bool>()? {
            let padded = output.into_padded_bytes().unwrap();
            assert_eq!(padded.len(), (end - start) as usize);
            assert_eq!(
                &padded[(asked.start - start) as usize..(asked.end - start) as usize],
                expected_asked
            );
        } else {
            assert_eq!(output.into_bytes().unwrap(), expected_asked);
        }
    }
    Ok(())
}

#[test]
fn seeded_properties_hold_without_host_clock() {
    if TestSchedule::concurrent_only() {
        return;
    }
    for seed in [
        0x5eed_0001_0000_0100,
        0x5eed_0002_0000_0200,
        0x5eed_0003_0000_0400,
    ] {
        arbtest::arbtest(|u| ScheduledCase(check_padded_len_and_pages_over).run(u))
            .budget_ms(1)
            .seed(seed);
        arbtest::arbtest(|u| ScheduledCase(check_fragmented_copy_in_and_lend_fills).run(u))
            .budget_ms(1)
            .seed(seed);
    }
}
