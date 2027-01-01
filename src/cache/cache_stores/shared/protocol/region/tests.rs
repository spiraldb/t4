#![expect(
    clippy::cast_possible_truncation,
    reason = "The test fixtures use bounded ranges and low bytes for data patterns."
)]
use std::io::Write;
use std::os::fd::AsFd;

use super::*;

const PAGE: u64 = PAGE_SIZE_U64;

#[test]
fn spans_are_taken_first_fit_and_merged_when_given_back() {
    let mut free = FreeSpans::new(10);
    assert_eq!(free.take(3), Some(0));
    assert_eq!(free.take(2), Some(3));
    assert_eq!(free.take(4), Some(5));
    assert_eq!(free.take(2), None, "one page is left");
    assert_eq!(free.free_pages, 1);

    free.give_back(3, 2);
    assert_eq!(free.take(1), Some(3), "the first run that fits");
    free.give_back(0, 3);
    free.give_back(5, 4);
    free.give_back(3, 1);
    assert_eq!(free.runs, BTreeMap::from([(0, 10)]), "merged into one");
    assert_eq!(free.free_pages, 10);
    assert_eq!(free.take(10), Some(0));
    assert_eq!(free.take(1), None);
}

#[test]
fn served_bytes_keep_the_mapping_through_the_reserve_boundary() {
    let (region, _owner) = ClientRegion::heap_pair(16).unwrap();
    let mut span = region.span(14 * PAGE).unwrap();
    span.copy_in(19, b"shared");
    let start = region.mapping.at(span.name()).unwrap();
    // A concurrent transport loan ends before the client decides whether to copy.
    drop(region.span(PAGE).unwrap());
    let bytes = Arc::new(span)
        .into_output_bytes(PAGE + 19..PAGE + 25)
        .unwrap();
    assert_eq!(bytes, b"shared"[..]);
    assert_eq!(bytes.as_ptr(), start.as_ptr().wrapping_add(19));
    assert_eq!(region.free_pages(), 2);
    drop(bytes);
    assert_eq!(region.free_pages(), 16);
}

#[test]
fn zero_copy_minimum_uses_the_result_length_and_preserves_the_protocol_hold() {
    for min in [16 * 1024, usize::MAX] {
        let (mut region, _owner) = ClientRegion::heap_pair(16).unwrap();
        region.set_zero_copy_min_bytes(min);
        let span = Arc::new(region.span(16 * PAGE).unwrap());
        let empty = span.into_output_bytes(137..137).unwrap();
        assert!(empty.is_empty());
        assert_eq!(region.free_pages(), 16);
        for asked in [4090..4110, 137..4233, 1..16384, 0..16384, 13..16400] {
            let mut span = region
                .span(ReadOutput::padded_len(&asked).unwrap())
                .unwrap();
            let at = (asked.start % PAGE) as usize;
            let data = vec![0x5a; (asked.end - asked.start) as usize];
            span.copy_in(at, &data);
            let start = region
                .mapping
                .at(span.name())
                .unwrap()
                .as_ptr()
                .wrapping_add(at);
            let span = Arc::new(span);
            let lent = region.free_pages();
            let bytes = Arc::clone(&span).into_output_bytes(asked.clone()).unwrap();
            assert_eq!(region.free_pages(), lent);
            drop(span);
            let shared = data.len() >= min;
            assert_eq!(region.free_pages(), if shared { lent } else { 16 });
            assert_eq!(bytes.as_ptr() == start, shared);
            assert_eq!(bytes.as_ptr() as u64 % PAGE, asked.start % PAGE);
            assert_eq!(bytes, data);
        }
    }
}

#[test]
fn miri_retained_outputs_below_the_reserve_release_pages_and_preserve_file_offsets() {
    const READS: usize = if cfg!(miri) { 32 } else { 300 };
    let (region, _owner) = ClientRegion::heap_pair(16).unwrap();
    let mut held = Vec::new();
    for i in 0..READS {
        let mut span = region.span(PAGE).unwrap();
        let at = i % 31;
        span.copy_in(at, &[i as u8; 73]);
        let start = (i as u64 + 1) * PAGE + at as u64;
        let bytes = Arc::new(span).into_output_bytes(start..start + 73).unwrap();
        assert_eq!(bytes.as_ptr() as u64 % PAGE, start % PAGE);
        held.push(bytes);
        assert_eq!(region.free_pages(), 16 - (i as u64 + 1).min(14));
    }
    // The protocol handle still protects the span until Ended.
    let mut span = region.span(2 * PAGE).unwrap();
    span.copy_in(PAGE as usize - 1, b"across");
    let span = Arc::new(span);
    let bytes = Arc::clone(&span)
        .into_output_bytes(PAGE - 1..PAGE + 5)
        .unwrap();
    assert_eq!(region.free_pages(), 0);
    drop(span);
    assert_eq!(region.free_pages(), 2);
    assert_eq!(bytes.as_ptr() as u64 % PAGE, PAGE - 1);
    assert_eq!(bytes, b"across"[..]);
    for (i, bytes) in held.iter().enumerate() {
        assert_eq!(bytes.as_ref(), &[i as u8; 73]);
    }
    drop(held);
    assert_eq!(region.free_pages(), 16);
}

#[test]
fn output_rejects_invalid_ranges_below_the_reserve() {
    let (region, _owner) = ClientRegion::heap_pair(16).unwrap();
    let span = Arc::new(region.span(PAGE).unwrap());
    let _other = region.span(15 * PAGE).unwrap();
    assert_eq!(region.free_pages(), 0);

    // The length fits one page, but the offset puts the last byte in the next span.
    assert!(Arc::clone(&span).into_output_bytes(1..PAGE + 1).is_none());
    let start = PAGE + 19;
    assert!(span.into_output_bytes(start..start - 1).is_none());
}

#[test]
fn a_four_page_region_detaches_its_last_page() {
    let (region, _owner) = ClientRegion::heap_pair(4).unwrap();
    let _held = region.span(3 * PAGE).unwrap();
    let mut last = region.span(PAGE).unwrap();
    last.copy_in(7, b"last");
    assert_eq!(region.free_pages(), 0);

    let bytes = Arc::new(last).into_output_bytes(7..11).unwrap();
    assert_eq!(region.free_pages(), 1);
    let mut reused = region.span(PAGE).unwrap();
    reused.copy_in(7, b"next");
    assert_eq!(bytes, b"last"[..]);
}

#[test]
fn a_failed_heap_layout_keeps_the_shared_output() {
    let (region, _owner) = ClientRegion::heap_pair(1).unwrap();
    let mut span = region.span(PAGE).unwrap();
    let asked = u64::MAX - 1..u64::MAX;
    span.copy_in((asked.start % PAGE) as usize, b"x");
    assert!(ReadOutput::new(asked.clone()).is_err());
    let bytes = Arc::new(span).into_output_bytes(asked).unwrap();
    assert_eq!(bytes, b"x"[..]);
    assert_eq!(region.free_pages(), 0);
    drop(bytes);
    assert_eq!(region.free_pages(), 1);
}

#[test]
fn spans_overlap_where_they_share_a_byte() {
    let span = SpanName::new(PAGE, PAGE);
    assert!(span.overlaps(SpanName::new(2 * PAGE - 1, 10)));
    assert!(
        span.overlaps(SpanName::new(0, u64::MAX)),
        "an end past u64 saturates"
    );
    assert!(!span.overlaps(SpanName::new(0, PAGE)), "adjacent");
    assert!(!span.overlaps(SpanName::new(2 * PAGE, PAGE)), "adjacent");
    for offset in [0, PAGE, PAGE + 1, 2 * PAGE] {
        let empty = SpanName::new(offset, 0);
        assert!(!span.overlaps(empty), "{empty:?} shares no byte");
        assert!(!empty.overlaps(span), "{empty:?} shares no byte");
    }
}

#[test]
fn copy_staged_volatile_handles_unaligned_spans() {
    let mut backing: Vec<u8> = (0..128u8)
        .map(|i| i.wrapping_mul(37).wrapping_add(11))
        .collect();
    let base = NonNull::new(backing.as_mut_ptr()).expect("non-empty heap vec");

    for offset in 0..16usize {
        for len in [0, 1, 2, 5, 7, 8, 9, 15, 16, 24, 29, 31, 32, 57] {
            let mut copied = vec![0; len];
            // SAFETY: The source fits in backing. The destination holds len bytes.
            unsafe { SharedMapping::copy_volatile(base.add(offset), copied.as_mut_ptr(), len) };
            assert_eq!(
                &copied[..],
                &backing[offset..offset + len],
                "offset={offset}, len={len}"
            );
        }
    }
}

#[test]
fn a_span_its_client_writes_is_read_by_its_owner() {
    let region = ClientRegion::make().unwrap();
    let pages = region.free_pages();
    let owner = OwnerRegion::accept(region.descriptor().try_clone_to_owned().unwrap()).unwrap();

    let _before = region.span(1).unwrap();
    let mut span = region.span(3 * PAGE).unwrap();
    assert_eq!(
        span.name().offset(),
        PAGE,
        "first fit, after the first span"
    );
    assert_eq!(span.name().len(), 3 * PAGE);
    span.copy_in(PAGE as usize - 2, b"shared");
    let read = owner.copy_staged(span.name()).unwrap();
    assert_eq!(&read[PAGE as usize - 2..][..6], b"shared");
    assert_eq!(region.free_pages(), pages - 4);
    drop(span);
    assert_eq!(region.free_pages(), pages - 1);
}

#[test]
fn the_owner_takes_no_span_past_the_region() {
    let region = ClientRegion::make().unwrap();
    let owner = OwnerRegion::accept(region.descriptor().try_clone_to_owned().unwrap()).unwrap();
    let bytes = ClientRegion::BYTES;
    for (offset, len) in [(bytes, 1), (bytes - PAGE, 2 * PAGE), (u64::MAX - 1, 4)] {
        let span = SpanName::new(offset, len);
        assert!(owner.copy_staged(span).is_err(), "{span:?}");
    }
    let last = SpanName::new(bytes - PAGE, PAGE);
    assert!(owner.copy_staged(last).is_ok());
}

#[test]
fn the_owner_refuses_memory_that_could_shrink() {
    let mut file = tempfile::tempfile().unwrap();
    file.write_all(&[7; PAGE as usize]).unwrap();
    let refused = OwnerRegion::accept(file.as_fd().try_clone_to_owned().unwrap());
    assert!(refused.is_err());
    assert_eq!(file.metadata().unwrap().len(), PAGE, "left as it was");
}

#[cfg(any(target_os = "linux", target_os = "freebsd"))]
#[test]
fn the_owner_refuses_an_unsealed_memfd() {
    use rustix::fs::MemfdFlags;
    use rustix::fs::ftruncate;
    use rustix::fs::memfd_create;
    let memfd = memfd_create("t4-test", MemfdFlags::CLOEXEC | MemfdFlags::ALLOW_SEALING).unwrap();
    ftruncate(&memfd, ClientRegion::BYTES).unwrap();
    assert!(OwnerRegion::accept(memfd).is_err());
}

#[cfg(target_os = "linux")]
#[test]
fn the_owner_accepts_shrink_sealed_tmpfs_memfd_and_refuses_hugetlb() {
    use rustix::fs::MemfdFlags;
    use rustix::fs::SealFlags;
    use rustix::fs::fcntl_add_seals;
    use rustix::fs::ftruncate;
    use rustix::fs::memfd_create;

    let regular = memfd_create("t4-test", MemfdFlags::CLOEXEC | MemfdFlags::ALLOW_SEALING).unwrap();
    ftruncate(&regular, PAGE).unwrap();
    fcntl_add_seals(&regular, SealFlags::SHRINK).unwrap();
    assert!(OwnerRegion::accept(regular).is_ok());

    let huge_flags = MemfdFlags::CLOEXEC | MemfdFlags::ALLOW_SEALING | MemfdFlags::HUGETLB;
    let Ok(huge) = memfd_create("t4-huge", huge_flags) else {
        // Host kernel has no hugetlb pool configured; skip only when creation itself is unsupported.
        return;
    };
    let huge_size = 2 << 20;
    if ftruncate(&huge, huge_size).is_err() {
        return;
    }
    fcntl_add_seals(&huge, SealFlags::SHRINK | SealFlags::GROW | SealFlags::SEAL).unwrap();
    assert!(
        OwnerRegion::accept(huge).is_err(),
        "hugetlbfs memfd must be rejected to prevent fault-time SIGBUS"
    );
}

#[test]
#[should_panic(expected = "lie within the span")]
fn copy_in_rejects_wrapping_offset() {
    let region = ClientRegion::make().unwrap();
    let mut span = region.span(PAGE).unwrap();
    span.copy_in(usize::MAX, &[1]);
}

#[test]
fn active_output_spans_reject_overlaps_until_read_output_and_lent_buffers_drop() {
    let region = ClientRegion::make().unwrap();
    let owner =
        Arc::new(OwnerRegion::accept(region.descriptor().try_clone_to_owned().unwrap()).unwrap());
    let claim = |off, len| owner.output(SpanName::new(off, len), off..off + len, ());

    let mut active = claim(PAGE, 2 * PAGE).unwrap();

    // Overlapping `output`, `borrow_staged`, and `copy_staged` fail.
    for (off, len) in [
        (PAGE, 2 * PAGE),
        (0, 2 * PAGE),
        (2 * PAGE, 2 * PAGE),
        (2 * PAGE, PAGE),
        (0, 4 * PAGE),
    ] {
        assert!(claim(off, len).is_err(), "output ({off}, {len})");
    }
    for (off, len) in [
        (PAGE, 16),
        (PAGE - 1, 2),
        (2 * PAGE + 17, 32),
        (3 * PAGE - 1, 2),
    ] {
        let span = SpanName::new(off, len);
        assert!(owner.borrow_staged(span).is_err() && owner.copy_staged(span).is_err());
    }

    // Zero-length spans and non-overlapping adjacent spans succeed.
    for off in [0, PAGE, 2 * PAGE, 3 * PAGE] {
        let empty = SpanName::new(off, 0);
        assert!(owner.borrow_staged(empty).is_ok());
        assert!(owner.copy_staged(empty).unwrap().is_empty());
    }
    let adjacent = (claim(0, PAGE).unwrap(), claim(3 * PAGE, PAGE).unwrap());
    assert!(owner.copy_staged(SpanName::new(4 * PAGE, 64)).is_ok());
    drop(adjacent);

    // Lending an `AlignedBuf` keeps the entire span claimed after `ReadOutput`/`OutputFill` drop.
    let (lent_buf, fill) = active.lend(PAGE..2 * PAGE).unwrap();
    drop((fill, active));
    assert!(claim(PAGE, PAGE).is_err() && claim(2 * PAGE, PAGE).is_err());
    assert!(owner.copy_staged(SpanName::new(PAGE + 8, 16)).is_err());

    // Dropping the last lent buffer frees the span for output and staging again.
    drop(lent_buf);
    drop(claim(PAGE, 2 * PAGE).unwrap());
    assert!(owner.copy_staged(SpanName::new(PAGE, 2 * PAGE)).is_ok());
}

#[test]
fn shared_region_span_waits_for_both_bytes_and_lent_handle_or_leaves_to_owner() {
    let region = ClientRegion::make().unwrap();
    let total = region.free_pages();

    // 1. Dropping `Bytes` first does not return pages until the lent `Arc<RegionSpan>` also drops.
    let mut span = region.span(2 * PAGE).unwrap();
    span.copy_in(7, b"joint-lifetime");
    let shared = Arc::new(span);
    let bytes = Arc::clone(&shared).into_shared_bytes(7..7 + 14);
    assert_eq!(&bytes[..], b"joint-lifetime");
    assert_eq!(region.free_pages(), total - 2);

    drop(bytes);
    assert_eq!(
        region.free_pages(),
        total - 2,
        "dropping Bytes before OwnerFrame::Ended must keep the span reserved"
    );
    drop(shared);
    assert_eq!(region.free_pages(), total);

    // 2. Marking `leave_to_owner` before `Bytes` drops permanently retires the pages on final drop.
    let leaked = Arc::new(region.span(2 * PAGE).unwrap());
    let held_bytes = Arc::clone(&leaked).into_shared_bytes(0..16);
    leaked.leave_to_owner();
    drop(leaked);
    assert_eq!(region.free_pages(), total - 2);
    drop(held_bytes);
    assert_eq!(
        region.free_pages(),
        total - 2,
        "disconnected span marked leave_to_owner must never return to FreeSpans"
    );
}

struct DropFlag(Arc<AtomicBool>);

impl Drop for DropFlag {
    fn drop(&mut self) {
        self.0.store(true, Ordering::Release);
    }
}

#[test]
fn miri_client_and_owner_region_zero_copy_output_and_joint_span_retention() {
    let (client, owner) = ClientRegion::heap_pair(6).unwrap();
    assert_eq!(client.free_pages(), 6);

    // Stage fetch bytes in a client span and snapshot them on the owner via volatile reads.
    let mut staged = client.span(PAGE).unwrap();
    let staged_tail: Vec<u8> = (0..128u8)
        .map(|i| i.wrapping_mul(19).wrapping_add(5))
        .collect();
    staged.copy_in(17, &staged_tail);
    let staged_sub = SpanName::new(staged.name().offset() + 17, staged_tail.len() as u64);
    let staged_bytes = owner.copy_staged(staged_sub).unwrap();
    assert_eq!(&staged_bytes[..], &staged_tail[..]);
    drop(staged);
    assert_eq!(client.free_pages(), 6);

    // Allocate a 3-page output span on the client for an unaligned asked range `[19..2 * PAGE + 128)`.
    let output_span = Arc::new(client.span(3 * PAGE).unwrap());
    assert_eq!(client.free_pages(), 3);
    let asked = 19..(2 * PAGE + 128);
    let within = (asked.start as usize)..(asked.end as usize);

    // 1. If `ReadOutput` drops while a lent `AlignedBuf` is still in flight (e.g. a cancelled or
    //    failed disk read), `filled_in_place()` refuses to expose the span and `ActiveOwnerSpan`
    //    keeps the span claimed until the lent buffer also drops.
    let early_dropped = Arc::new(AtomicBool::new(false));
    let mut early_output = owner
        .output(
            output_span.name(),
            0..PAGE,
            DropFlag(Arc::clone(&early_dropped)),
        )
        .unwrap();
    let (in_flight_buf, in_flight_fill) = early_output.lend(0..PAGE).unwrap();
    drop(in_flight_fill);
    assert!(
        !early_output.filled_in_place(),
        "filled_in_place must reject output while a lent AlignedBuf still holds OutputMemory"
    );
    assert!(!early_dropped.load(Ordering::Acquire));
    assert!(owner.output(output_span.name(), 0..PAGE, ()).is_err());
    drop(in_flight_buf);
    assert!(early_dropped.load(Ordering::Acquire));

    // 2. Full zero-copy output path: lend page 1, copy staged tail and head out of order, finish
    //    the lent page, drop the lent buffer, and confirm `filled_in_place()` succeeds.
    let keeper_dropped = Arc::new(AtomicBool::new(false));
    let mut output = owner
        .output(
            output_span.name(),
            asked.clone(),
            DropFlag(Arc::clone(&keeper_dropped)),
        )
        .unwrap();

    // Active owner output span rejects overlapping `output`, `borrow_staged`, and `copy_staged`.
    assert!(owner.output(output_span.name(), 0..PAGE, ()).is_err());
    assert!(
        owner
            .borrow_staged(SpanName::new(output_span.name().offset() + PAGE, 32))
            .is_err()
    );
    assert!(
        owner
            .copy_staged(SpanName::new(output_span.name().offset() + 8, 16))
            .is_err()
    );

    let (mut lent_page, mut fill) = output.lend(PAGE..2 * PAGE).unwrap();
    output.copy_in(2 * PAGE, &staged_bytes);
    let head_bytes: Vec<u8> = (0..(PAGE - 19) as usize)
        .map(|i| (i as u8).wrapping_mul(7).wrapping_add(3))
        .collect();
    output.copy_in(19, &head_bytes);

    let mid_bytes: Vec<u8> = (0..PAGE as usize)
        .map(|i| (i as u8).wrapping_mul(13).wrapping_add(1))
        .collect();
    fill.copy_in(&mut lent_page, PAGE, &mid_bytes);
    fill.finish();
    drop(lent_page);
    assert!(!keeper_dropped.load(Ordering::Acquire));

    assert!(output.filled_in_place());
    assert!(keeper_dropped.load(Ordering::Acquire));
    assert!(owner.borrow_staged(output_span.name()).is_ok());

    // Client serves zero-copy `Bytes` from `output_span`; pages stay reserved in `ClientRegion`
    // until BOTH `served_bytes` and `output_span` drop.
    let served_bytes = Arc::clone(&output_span).into_shared_bytes(within);
    assert_eq!(served_bytes.len(), (asked.end - asked.start) as usize);
    assert_eq!(&served_bytes[..head_bytes.len()], &head_bytes[..]);
    assert_eq!(
        &served_bytes[head_bytes.len()..head_bytes.len() + mid_bytes.len()],
        &mid_bytes[..]
    );
    assert_eq!(
        &served_bytes[head_bytes.len() + mid_bytes.len()..],
        &staged_tail[..]
    );

    // While `output_span` and `served_bytes` exist, requesting >3 pages from the 6-page region fails.
    assert!(client.span(4 * PAGE).is_none());
    drop(output_span);
    assert_eq!(
        client.free_pages(),
        3,
        "pages stay reserved while zero-copy Bytes still references ServedSpan"
    );
    assert_eq!(&served_bytes[..head_bytes.len()], &head_bytes[..]);

    drop(served_bytes);
    assert_eq!(client.free_pages(), 6);
    assert!(client.span(6 * PAGE).is_some());
}

#[test]
fn miri_region_copy_in_and_volatile_unaligned_subranges() {
    let (client, owner) = ClientRegion::heap_pair(4).unwrap();
    let mut span = client.span(2 * PAGE).unwrap();
    let base_offset = span.name().offset();

    let head_pattern: Vec<u8> = (0..96u8)
        .map(|i| i.wrapping_mul(37).wrapping_add(11))
        .collect();
    let cross_page_pattern: Vec<u8> = (0..73u8)
        .map(|i| i.wrapping_mul(53).wrapping_add(29))
        .collect();
    span.copy_in(0, &head_pattern);
    span.copy_in(PAGE as usize - 19, &cross_page_pattern);

    for (rel_off, len) in [
        (0u64, 0u64),
        (1, 1),
        (3, 2),
        (3, 5),
        (3, 29),
        (8, 24),
        (7, 57),
    ] {
        let sub = SpanName::new(base_offset + rel_off, len);
        assert!(owner.contains(sub).is_ok());
        let copied = owner.copy_staged(sub).unwrap();
        assert_eq!(
            &copied[..],
            &head_pattern[rel_off as usize..(rel_off + len) as usize]
        );
    }

    let cross_sub = SpanName::new(base_offset + PAGE - 19 + 3, 51);
    let cross_snapshot = owner.copy_staged(cross_sub).unwrap();
    assert_eq!(&cross_snapshot[..], &cross_page_pattern[3..54]);

    // Overwriting the client span after `copy_staged` leaves the snapshot untouched without UB.
    span.copy_in(PAGE as usize - 19, &[0xEE; 73]);
    assert_eq!(&cross_snapshot[..], &cross_page_pattern[3..54]);

    // Out-of-bounds spans past the 4-page heap mapping are rejected.
    let region_bytes = 4 * PAGE;
    for bad in [
        SpanName::new(region_bytes, 1),
        SpanName::new(region_bytes - 7, 8),
        SpanName::new(u64::MAX, 1),
    ] {
        assert!(owner.contains(bad).is_err());
        assert!(owner.copy_staged(bad).is_err());
    }
}

#[test]
fn staged_chunks_reuse_one_buffer_and_keep_the_full_span_exclusive() {
    let region = ClientRegion::make().unwrap();
    let owner = OwnerRegion::accept(region.descriptor().try_clone_to_owned().unwrap()).unwrap();
    let mut span = region.span(12 * PAGE).unwrap();
    let data: Vec<_> = (0..12 * PAGE).map(|at| (at % 251) as u8).collect();
    span.copy_in(0, &data);
    let name = SpanName::new(span.name().offset() + 3, 12 * PAGE - 5);
    let mut source = owner.borrow_staged(name).unwrap();
    let mut scratch = Vec::with_capacity(16 << 10);
    let ptr = scratch.as_ptr();
    let mut at = 3;
    while let Some(piece) = source.copy_staged_into(&mut scratch) {
        assert_eq!(piece.as_ptr(), ptr);
        assert_eq!(piece, &data[at..at + piece.len()]);
        at += piece.len();
        assert!(owner.borrow_staged(name).is_err());
    }
    assert_eq!(at, data.len() - 2);
    drop(source);
    assert!(owner.borrow_staged(name).is_ok());
}

#[test]
fn first_fit_reuses_hot_pages_and_punches_only_the_cold_tail() {
    let region = ClientRegion::make().unwrap();
    let hot = ClientRegion::HOT_BYTES;
    let chunk = 2 << 20;
    for _ in 0..3 {
        let span = region.span(chunk).unwrap();
        assert_eq!(span.first_page, 0);
        assert_eq!(ClientRegion::punch_range(span.first_page, span.pages), None);
    }
    let prefix = region.span(hot).unwrap();
    let cold = region.span(chunk).unwrap();
    assert_eq!(
        ClientRegion::punch_range(prefix.first_page, prefix.pages),
        None
    );
    assert_eq!(
        ClientRegion::punch_range(cold.first_page, cold.pages),
        Some(hot..hot + chunk)
    );
    drop((prefix, cold));
    // Cover every split of a minimum-size punch across the hot boundary.
    for cold_pages in 1..=chunk / PAGE {
        let start = (hot - chunk) / PAGE + cold_pages;
        assert_eq!(
            ClientRegion::punch_range(start, chunk / PAGE),
            Some(hot..hot + cold_pages * PAGE)
        );
    }
    let mut span = region.span(hot + chunk).unwrap();
    assert_eq!(
        ClientRegion::punch_range(span.first_page, span.pages),
        Some(hot..hot + chunk)
    );
    span.copy_in(0, &[1]);
    span.copy_in(hot as usize, &[2]);
    drop(span);
    let reused = region.span(hot + chunk).unwrap();
    assert_eq!(reused.first_page, 0);
    let owner = OwnerRegion::accept(region.descriptor().try_clone_to_owned().unwrap()).unwrap();
    let at = |offset| owner.copy_staged(SpanName::new(offset, 1)).unwrap()[0];
    assert_eq!(at(0), 1);
    #[cfg(target_os = "linux")]
    assert_eq!(at(hot), 0);
}
