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

    free.give_back(3, 2);
    assert_eq!(free.take(1), Some(3), "the first run that fits");
    free.give_back(0, 3);
    free.give_back(5, 4);
    free.give_back(3, 1);
    assert_eq!(free.runs, BTreeMap::from([(0, 10)]), "merged into one");
    assert_eq!(free.take(10), Some(0));
    assert_eq!(free.take(1), None);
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
            // SAFETY: `offset + len <= 128 == backing.len()`.
            let copied = unsafe { OwnerRegion::copy_volatile(base.add(offset), len) };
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
fn copy_staged_handles_unaligned_spans_and_rejects_out_of_bounds() {
    let region = ClientRegion::make().unwrap();
    let owner = OwnerRegion::accept(region.descriptor().try_clone_to_owned().unwrap()).unwrap();
    let mut span = region.span(PAGE).unwrap();
    let pattern: Vec<u8> = (0..64u8)
        .map(|i| i.wrapping_mul(37).wrapping_add(11))
        .collect();
    span.copy_in(0, &pattern);

    // Empty span, sub-word unaligned, multi-word unaligned with prefix + suffix, and aligned.
    for (offset, len) in [
        (0, 0),
        (3, 2),
        (3, 5),
        (3, 28),
        (3, 29),
        (3, 30),
        (0, 24),
        (7, 57),
    ] {
        let sub = SpanName::new(span.name().offset() + offset, len);
        assert!(owner.contains(sub).is_ok(), "offset={offset}, len={len}");
        let copied = owner.copy_staged(sub).unwrap();
        assert_eq!(
            &copied[..],
            &pattern[offset as usize..(offset + len) as usize],
            "offset={offset}, len={len}"
        );
    }

    // Mutating the client span after `copy_staged` does not change the owned snapshot.
    let sub = SpanName::new(span.name().offset() + 3, 29);
    let snapshot = owner.copy_staged(sub).unwrap();
    span.copy_in(3, &[0xFF; 29]);
    assert_eq!(&snapshot[..], &pattern[3..32]);

    // Out-of-bounds spans are rejected.
    let past_end = SpanName::new(ClientRegion::BYTES - 4, 5);
    let overflow = SpanName::new(u64::MAX, 1);
    assert!(owner.contains(past_end).is_err());
    assert!(owner.contains(overflow).is_err());
    assert!(owner.copy_staged(past_end).is_err());
    assert!(owner.copy_staged(overflow).is_err());
}

#[test]
fn the_owner_refuses_memory_that_could_shrink() {
    let mut file = tempfile::tempfile().unwrap();
    file.write_all(&[7; PAGE as usize]).unwrap();
    let refused = OwnerRegion::accept(file.as_fd().try_clone_to_owned().unwrap());
    assert!(refused.is_err());
    assert_eq!(file.metadata().unwrap().len(), PAGE, "left as it was");
}

#[cfg(target_os = "linux")]
#[test]
fn the_owner_refuses_an_unsealed_memfd() {
    use rustix::fs::{MemfdFlags, ftruncate, memfd_create};
    let memfd = memfd_create("t4-test", MemfdFlags::CLOEXEC | MemfdFlags::ALLOW_SEALING).unwrap();
    ftruncate(&memfd, ClientRegion::BYTES).unwrap();
    assert!(OwnerRegion::accept(memfd).is_err());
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

    let mut active = owner
        .output(SpanName::new(PAGE, 2 * PAGE), PAGE..3 * PAGE, ())
        .unwrap();

    // Overlapping `output` claims fail across exact, partial, enclosed, and enclosing ranges.
    for (offset, len) in [
        (PAGE, 2 * PAGE),
        (0, 2 * PAGE),
        (2 * PAGE, 2 * PAGE),
        (2 * PAGE, PAGE),
        (0, 4 * PAGE),
    ] {
        assert!(
            owner
                .output(SpanName::new(offset, len), offset..offset + len, ())
                .is_err(),
            "expected overlap failure for output ({offset}, {len})"
        );
    }

    // Overlapping `copy_staged` and `ensure_unclaimed` calls also fail while `active` is held.
    for (offset, len) in [
        (PAGE, 16),
        (PAGE - 1, 2),
        (2 * PAGE + 17, 32),
        (3 * PAGE - 1, 2),
    ] {
        let span = SpanName::new(offset, len);
        assert!(owner.ensure_unclaimed(span).is_err(), "{span:?}");
        assert!(owner.copy_staged(span).is_err(), "{span:?}");
    }

    // Zero-length spans touch zero bytes and behave consistently at boundary and interior offsets.
    for offset in [0, PAGE, 2 * PAGE, 3 * PAGE] {
        let empty = SpanName::new(offset, 0);
        assert!(owner.ensure_unclaimed(empty).is_ok(), "{empty:?}");
        assert!(owner.copy_staged(empty).unwrap().is_empty(), "{empty:?}");
    }

    // Non-overlapping adjacent spans succeed concurrently.
    let before = owner.output(SpanName::new(0, PAGE), 0..PAGE, ()).unwrap();
    let after = owner
        .output(SpanName::new(3 * PAGE, PAGE), 3 * PAGE..4 * PAGE, ())
        .unwrap();
    assert!(owner.copy_staged(SpanName::new(4 * PAGE, 64)).is_ok());
    drop((before, after));

    // Lending an `AlignedBuf` keeps the span claimed even after `ReadOutput` and `OutputFill` drop.
    let (lent_buf, fill) = active.lend(PAGE..2 * PAGE).unwrap();
    drop(fill);
    drop(active);

    assert!(
        owner
            .output(SpanName::new(PAGE, PAGE), PAGE..2 * PAGE, ())
            .is_err(),
        "first half still held by lent AlignedBuf"
    );
    assert!(
        owner
            .output(SpanName::new(2 * PAGE, PAGE), 2 * PAGE..3 * PAGE, ())
            .is_err(),
        "entire span remains claimed until lent AlignedBuf drops"
    );
    assert!(owner.copy_staged(SpanName::new(PAGE + 8, 16)).is_err());

    // Once the last lent buffer drops, the span can be reused cleanly for both output and staging.
    drop(lent_buf);
    let reused = owner
        .output(SpanName::new(PAGE, 2 * PAGE), PAGE..3 * PAGE, ())
        .unwrap();
    drop(reused);
    assert!(owner.copy_staged(SpanName::new(PAGE, 2 * PAGE)).is_ok());
}
