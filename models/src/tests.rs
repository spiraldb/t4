#![expect(
    clippy::cast_possible_truncation,
    reason = "The test fixtures use bounded ranges and low bytes for data patterns."
)]
use std::num::NonZeroU8;
use std::ops::Range;

use arbitrary::Unstructured;

use super::*;

#[test]
fn object_content_bytes_matches_byte_by_byte_slicing() {
    let content = ObjectContent::new(42, 257);
    let whole = content.whole_bytes();
    assert_eq!(whole.len(), 257);
    for (offset, &byte) in whole.iter().enumerate() {
        assert_eq!(byte, content.byte(offset as u64), "offset {offset}");
    }
    for start in [0u64, 1, 7, 8, 9, 15, 16, 63, 64, 250, 257] {
        for end in [start, (start + 1).min(257), (start + 19).min(257), 257] {
            assert_eq!(
                content.bytes(start..end),
                &whole[start as usize..end as usize],
                "{start}..{end}"
            );
        }
    }
    assert_ne!(ObjectContent::new(43, 257).whole_bytes(), whole);
}

#[test]
fn byte_range_resolve_matches_object_store_semantics() {
    // 0-byte object
    assert_eq!(ByteRange::Full.resolve(0), Some(0..0));
    assert_eq!(ByteRange::Bounded(0..0).resolve(0), None);
    assert_eq!(ByteRange::Bounded(0..1).resolve(0), None);
    assert_eq!(ByteRange::Offset(0).resolve(0), None);
    assert_eq!(ByteRange::Suffix(0).resolve(0), Some(0..0));
    assert_eq!(ByteRange::Suffix(10).resolve(0), Some(0..0));
    assert!(ByteRange::Suffix(0).crosses_eof(0));

    // Non-empty object
    assert_eq!(ByteRange::Full.resolve(100), Some(0..100));
    assert_eq!(ByteRange::Bounded(10..50).resolve(100), Some(10..50));
    assert_eq!(ByteRange::Bounded(10..150).resolve(100), Some(10..100));
    assert_eq!(ByteRange::Bounded(100..150).resolve(100), None);
    assert_eq!(ByteRange::Bounded(50..50).resolve(100), None);
    assert_eq!(
        ByteRange::Bounded(Range { start: 60, end: 50 }).resolve(100),
        None
    );
    assert_eq!(ByteRange::Offset(99).resolve(100), Some(99..100));
    assert_eq!(ByteRange::Offset(100).resolve(100), None);
    assert_eq!(ByteRange::Suffix(0).resolve(100), Some(100..100));
    assert!(!ByteRange::Suffix(0).crosses_eof(100));
    assert_eq!(ByteRange::Suffix(25).resolve(100), Some(75..100));
    assert_eq!(ByteRange::Suffix(500).resolve(100), Some(0..100));
}

#[test]
fn reference_store_distinguishes_adapter_writes_from_external_writes() {
    let mut store = ReferenceStore::new();
    let f0 = FileName::new(0);
    let req = ReadRequest::new(f0, ByteRange::Full);

    // Initially missing: only NotFound is allowed (never InvalidRange, Precondition, or Other).
    assert!(store.allows_path_read(&req, &ReadOutcome::not_found()));
    assert!(!store.allows_path_read(&req, &ReadOutcome::invalid_range()));
    assert!(!store.allows_path_read(&req, &ReadOutcome::<Vec<u8>>::Other));
    assert!(store.allows_head_size(f0, None));

    // Adapter write v0 overwritten behind the cache's back BEFORE any cache observation:
    // v0 was never cached in KnownFiles, so v0 must NOT enter `stale`!
    let v0 = store.next_content(FileSize::new(48));
    store.write_through(f0, Some(v0));
    store.bind_current_etag(f0, "e0");
    let out_v0 = ReadOutcome::of(Some(v0), &ByteRange::Full);

    let v1 = store.next_content(FileSize::new(64));
    store.write_behind(f0, Some(v1));
    store.bind_current_etag(f0, "e1");
    let out_v1 = ReadOutcome::of(Some(v1), &ByteRange::Full);
    assert!(
        !store.allows_path_read(&req, &out_v0),
        "unobserved v0 must not satisfy a subsequent path read"
    );
    assert!(store.allows_path_read(&req, &out_v1));
    assert!(!store.allows_path_read(&req, &ReadOutcome::not_found()));

    // Once the cache observes v1, external write v2 behind cache's back leaves BOTH v1 (stale)
    // and v2 (current) allowed.
    store.observe_refresh(f0, "e1");
    let v2 = store.next_content(FileSize::new(128));
    store.write_behind(f0, Some(v2));
    store.bind_current_etag(f0, "e2");
    let out_v2 = ReadOutcome::of(Some(v2), &ByteRange::Full);
    assert!(store.allows_path_read(&req, &out_v1));
    assert!(store.allows_path_read(&req, &out_v2));
    assert!(!store.allows_path_read(&req, &ReadOutcome::not_found()));
    assert!(store.allows_head_size(f0, Some(64)));
    assert!(store.allows_head_size(f0, Some(128)));

    // Observe v2, then external delete: v2 (stale) and NotFound (current None) are allowed.
    store.observe_refresh(f0, "e2");
    store.write_behind(f0, None);
    assert!(store.allows_path_read(&req, &out_v2));
    assert!(store.allows_path_read(&req, &ReadOutcome::not_found()));

    // Restart clears all stale versions and resets observation: only NotFound remains allowed.
    store.restart();
    assert!(!store.allows_path_read(&req, &out_v1));
    assert!(!store.allows_path_read(&req, &out_v2));
    assert!(store.allows_path_read(&req, &ReadOutcome::not_found()));

    // Adapter write v3 followed by adapter delete clears stale immediately.
    let v3 = store.next_content(FileSize::new(32));
    store.write_through(f0, Some(v3));
    store.bind_current_etag(f0, "e3");
    let out_v3 = ReadOutcome::of(Some(v3), &ByteRange::Full);
    assert!(store.allows_path_read(&req, &out_v3));
    store.write_through(f0, None);
    assert!(!store.allows_path_read(&req, &out_v3));
    assert!(store.allows_path_read(&req, &ReadOutcome::not_found()));
}

#[test]
fn kill_replay_rejects_retired_bytes_even_when_history_matches() {
    let mut store = ReferenceStore::new();
    let file = FileName::new(0);
    let content = store.next_content(FileSize::new(64));
    store.write_through(file, Some(content));
    store.bind_current_etag(file, "e1");
    store.write_through(file, None);
    assert_eq!(store.version("file-0", "e1"), Some(content));
    assert_eq!(
        store.expected_version_bytes(b"file-0", "e1", 64, 0..64),
        None
    );
}

#[test]
#[allow(
    clippy::cognitive_complexity,
    reason = "Older Clippy versions count the assertions in this scenario."
)]
fn reference_store_enforces_pinned_handle_version_coherence() {
    let mut store = ReferenceStore::new();
    let f0 = FileName::new(0);
    let range = ByteRange::Bounded(4..20);

    let v1 = store.next_content(FileSize::new(64));
    store.write_through(f0, Some(v1));
    store.bind_current_etag(f0, "e1");
    store.observe_refresh(f0, "e1");

    let out_v1 = ReadOutcome::of(Some(v1), &range);
    assert!(store.allows_opened_etag(f0, "e1"));
    assert!(store.allows_pinned_read(f0, "e1", &range, &out_v1));
    // While e1 is still current, a pinned handle must NOT fail on a valid range.
    assert!(!store.allows_pinned_read(f0, "e1", &range, &ReadOutcome::precondition()));
    assert!(!store.allows_pinned_read(f0, "e1", &range, &ReadOutcome::not_found()));
    assert!(store.allows_pinned_memory_hit(f0, "e1", 4..20, Some(&v1.bytes(4..20))));
    assert!(store.allows_pinned_memory_hit(f0, "e1", 4..20, None));
    assert!(!store.allows_pinned_memory_hit(f0, "e1", 100..120, Some(&[])));

    // Overwrite behind cache's back with v2: handle pinned to e1 may serve cached v1 OR fail
    // with Precondition/NotFound (never Other or v2).
    let v2 = store.next_content(FileSize::new(64));
    store.write_behind(f0, Some(v2));
    store.bind_current_etag(f0, "e2");
    let out_v2 = ReadOutcome::of(Some(v2), &range);

    assert!(store.allows_pinned_read(f0, "e1", &range, &out_v1));
    assert!(store.allows_pinned_read(f0, "e1", &range, &ReadOutcome::precondition()));
    assert!(!store.allows_pinned_read(f0, "e1", &range, &ReadOutcome::<Vec<u8>>::Other));
    assert!(!store.allows_pinned_read(f0, "e1", &range, &out_v2));
    assert!(!store.allows_pinned_memory_hit(f0, "e1", 4..20, Some(&v2.bytes(4..20))));

    // Handle pinned to e2 must serve v2 exactly.
    assert!(store.allows_pinned_read(f0, "e2", &range, &out_v2));
    assert!(!store.allows_pinned_read(f0, "e2", &range, &out_v1));
    assert!(!store.allows_pinned_read(f0, "e2", &range, &ReadOutcome::precondition()));

    // Local adapter delete retires BOTH e1 and e2: stale hits must be rejected unless
    // that exact `(e_tag, size)` is later re-established in the backing store.
    store.write_through(f0, None);
    assert!(!store.allows_pinned_read(f0, "e1", &range, &out_v1));
    assert!(!store.allows_pinned_read(f0, "e2", &range, &out_v2));
    assert!(store.allows_pinned_read(f0, "e1", &range, &ReadOutcome::not_found()));
    assert!(store.allows_pinned_read(f0, "e2", &range, &ReadOutcome::precondition()));
    assert!(!store.allows_pinned_memory_hit(f0, "e1", 4..20, Some(&v1.bytes(4..20))));
    assert!(!store.allows_pinned_memory_hit(f0, "e2", 4..20, Some(&v2.bytes(4..20))));

    // Re-establishing `(e1, 64)` in the backing store un-retires `(e1, 64)` while keeping e2 retired.
    store.write_behind(f0, Some(v1));
    store.bind_current_etag(f0, "e1");
    assert!(store.allows_pinned_read(f0, "e1", &range, &out_v1));
    assert!(store.allows_pinned_memory_hit(f0, "e1", 4..20, Some(&v1.bytes(4..20))));
    assert!(!store.allows_pinned_read(f0, "e2", &range, &out_v2));

    // Only the re-established version can survive a kill.
    assert_eq!(
        store.expected_version_bytes(b"file-0", "e1", 64, 4..20),
        Some(v1.bytes(4..20))
    );
    assert_eq!(
        store.expected_version_bytes(b"file-0", "e2", 64, 4..20),
        None
    );
    assert_eq!(
        store.expected_version_bytes(b"file-0", "e1", 99, 4..20),
        None
    );
}

#[test]
fn reference_store_copy_and_rename_transitions() {
    let mut store = ReferenceStore::new();
    let f0 = FileName::new(0);
    let f1 = FileName::new(1);

    // Copy from missing source fails and clears target stale state.
    let v_old = store.next_content(FileSize::new(10));
    store.write_through(f1, Some(v_old));
    store.bind_current_etag(f1, "old");
    store.observe_refresh(f1, "old");
    let v_new = store.next_content(FileSize::new(20));
    store.write_behind(f1, Some(v_new));
    assert!(!store.file(f1).stale().is_empty());
    assert!(store.apply_copy(f0, f1, false));
    assert_eq!(store.file(f1).current(), Some(v_new));
    assert!(store.file(f1).stale().is_empty());

    // Rename existing f1 -> f0 moves content and clears f1.
    assert!(store.apply_rename(f1, f0, true));
    assert_eq!(store.file(f0).current(), Some(v_new));
    assert_eq!(store.file(f1).current(), None);

    // Self-rename on existing f0 models copy-then-delete leaving f0 deleted.
    assert!(store.apply_rename(f0, f0, true));
    assert_eq!(store.file(f0).current(), None);
}

#[test]
fn reference_store_tracks_permitted_etags_across_repeated_copy() {
    let mut store = ReferenceStore::new();
    let src = FileName::new(0);
    let dst = FileName::new(1);
    let range = ByteRange::Bounded(0..16);

    let content = store.next_content(FileSize::new(64));
    store.write_through(src, Some(content));
    store.bind_current_etag(src, "src-e1");

    // First copy(src, dst) binds dst's first ETag to `content`.
    assert!(store.apply_copy(src, dst, true));
    store.bind_current_etag(dst, "dst-e1");
    store.observe_refresh(dst, "dst-e1");
    assert!(store.allows_opened_etag(dst, "dst-e1"));
    assert!(!store.allows_pinned_read(
        dst,
        "dst-e1",
        &range,
        &ReadOutcome::<Vec<u8>>::Precondition
    ));

    // Second copy(src, dst) is a local adapter mutation producing a fresh ETag for the same
    // ObjectContent, retiring `dst-e1` locally so stale pinned hits on `dst-e1` are rejected.
    assert!(store.apply_copy(src, dst, true));
    store.bind_current_etag(dst, "dst-e2");
    store.observe_refresh(dst, "dst-e2");
    assert!(!store.allows_opened_etag(dst, "dst-e1"));
    assert!(store.allows_opened_etag(dst, "dst-e2"));

    let expected_bytes = content.bytes(0..16);
    let borrowed_outcome = ReadOutcome::Bytes {
        range: 0..16,
        bytes: expected_bytes.as_slice(),
    };
    assert!(!store.allows_pinned_read(dst, "dst-e1", &range, &borrowed_outcome));
    assert!(store.allows_pinned_read(dst, "dst-e1", &range, &ReadOutcome::<&[u8]>::Precondition));
    assert!(store.allows_pinned_read(dst, "dst-e2", &range, &borrowed_outcome));
    assert!(!store.allows_pinned_read(dst, "dst-e2", &range, &ReadOutcome::<&[u8]>::Precondition));

    // External overwrite behind cache's back with the same content keeps observed `dst-e2` in
    // `stale_etags` (and permits pinned hits on `dst-e2`) until restart.
    store.write_behind(dst, Some(content));
    store.bind_current_etag(dst, "dst-e3");
    assert!(!store.allows_opened_etag(dst, "dst-e1"));
    assert!(store.allows_opened_etag(dst, "dst-e2"));
    assert!(store.allows_opened_etag(dst, "dst-e3"));
    assert!(store.allows_pinned_read(dst, "dst-e2", &range, &borrowed_outcome));

    store.restart();
    assert!(!store.allows_opened_etag(dst, "dst-e2"));
    assert!(store.allows_opened_etag(dst, "dst-e3"));
}

#[test]
#[allow(
    clippy::cognitive_complexity,
    reason = "Older Clippy versions count the assertions in this scenario."
)]
fn reference_store_retires_superseded_versions_after_witnessed_refresh() {
    let mut store = ReferenceStore::new();
    let f0 = FileName::new(0);
    let full = ReadRequest::new(f0, ByteRange::Full);
    let range = ByteRange::Bounded(4..20);

    // Adapter write V1 (observed) -> external writes V2 (observed) and V3.
    let v1 = store.next_content(FileSize::new(64));
    store.write_through(f0, Some(v1));
    store.bind_current_etag(f0, "e1");
    store.observe_refresh(f0, "e1");

    let v2 = store.next_content(FileSize::new(96));
    store.write_behind(f0, Some(v2));
    store.bind_current_etag(f0, "e2");
    store.mark_observed(f0);

    let v3 = store.next_content(FileSize::new(128));
    store.write_behind(f0, Some(v3));
    store.bind_current_etag(f0, "e3");

    let out_v1 = ReadOutcome::of(Some(v1), &ByteRange::Full);
    let out_v2 = ReadOutcome::of(Some(v2), &ByteRange::Full);
    let out_v3 = ReadOutcome::of(Some(v3), &ByteRange::Full);

    // Before any refresh, all three versions are permitted for path reads.
    assert!(store.allows_path_read(&full, &out_v1));
    assert!(store.allows_path_read(&full, &out_v2));
    assert!(store.allows_path_read(&full, &out_v3));

    // Witnessing intermediate e2 retires strictly older e1 (including local blocks on the active
    // log slot) while preserving e2 and e3.
    let pin_v1 = ReadOutcome::of(Some(v1), &range);
    let pin_v2 = ReadOutcome::of(Some(v2), &range);
    let pin_v3 = ReadOutcome::of(Some(v3), &range);
    store.observe_refresh(f0, "e2");
    assert!(!store.allows_path_read(&full, &out_v1));
    assert!(!store.allows_head_size(f0, Some(64)));
    assert!(!store.allows_opened_etag(f0, "e1"));
    assert!(!store.allows_pinned_read(f0, "e1", &range, &pin_v1));
    assert!(store.allows_pinned_read(f0, "e1", &range, &ReadOutcome::precondition()));
    assert!(!store.allows_pinned_memory_hit(f0, "e1", 4..20, Some(&v1.bytes(4..20))));
    assert_eq!(
        store.expected_version_bytes(b"file-0", "e1", 64, 4..20),
        None
    );
    assert!(store.allows_pinned_read(f0, "e2", &range, &pin_v2));
    assert!(store.allows_path_read(&full, &out_v2));
    assert!(store.allows_path_read(&full, &out_v3));
    assert!(store.allows_opened_etag(f0, "e2"));
    assert!(store.allows_opened_etag(f0, "e3"));

    // Witnessing current e3 retires e2 as well; only e3 remains readable on path reads and eligible
    // in the active log slot.
    store.observe_refresh(f0, "e3");
    assert!(store.file(f0).stale().is_empty());
    assert!(!store.allows_path_read(&full, &out_v1));
    assert!(!store.allows_path_read(&full, &out_v2));
    assert!(!store.allows_head_size(f0, Some(96)));
    assert!(!store.allows_opened_etag(f0, "e2"));
    assert!(store.allows_path_read(&full, &out_v3));
    assert!(store.allows_head_size(f0, Some(128)));
    assert!(store.allows_opened_etag(f0, "e3"));

    // Previously opened pinned V1/V2 handles must fail with Precondition (never V1/V2 stale hits or V3).
    assert!(!store.allows_pinned_read(f0, "e1", &range, &pin_v1));
    assert!(!store.allows_pinned_read(f0, "e2", &range, &pin_v2));
    assert!(store.allows_pinned_read(f0, "e1", &range, &ReadOutcome::precondition()));
    assert!(store.allows_pinned_read(f0, "e2", &range, &ReadOutcome::precondition()));
    assert!(!store.allows_pinned_read(f0, "e1", &range, &pin_v3));
    assert!(!store.allows_pinned_memory_hit(f0, "e1", 4..20, Some(&v1.bytes(4..20))));
    assert!(!store.allows_pinned_memory_hit(f0, "e2", 4..20, Some(&v2.bytes(4..20))));
    assert_eq!(
        store.expected_version_bytes(b"file-0", "e1", 64, 4..20),
        None
    );
    assert_eq!(
        store.expected_version_bytes(b"file-0", "e2", 96, 4..20),
        None
    );
    assert_eq!(
        store.expected_version_bytes(b"file-0", "e3", 128, 4..20),
        Some(v3.bytes(4..20))
    );

    // External overwrite with identical content is NOT retired by ambiguous read bytes,
    // whereas distinct bytes retire stale versions unambiguously.
    store.write_behind(f0, Some(v3));
    store.bind_current_etag(f0, "e4");
    assert!(!store.file(f0).stale().is_empty());
    store.observe_unambiguous_path_read(&full, &out_v3);
    assert!(!store.file(f0).stale().is_empty());

    let v5 = store.next_content(FileSize::new(160));
    store.write_behind(f0, Some(v5));
    store.bind_current_etag(f0, "e5");
    let out_v5 = ReadOutcome::of(Some(v5), &ByteRange::Full);
    store.observe_unambiguous_path_read(&full, &out_v5);
    assert!(store.file(f0).stale().is_empty());
    assert!(!store.allows_path_read(&full, &out_v3));
    assert!(store.allows_path_read(&full, &out_v5));

    // NotFound retires V5 for path reads and future handle reads.
    store.write_behind(f0, None);
    assert!(store.allows_path_read(&full, &out_v5));
    store.observe_not_found(f0);
    assert!(store.file(f0).stale().is_empty());
    assert!(!store.allows_path_read(&full, &out_v5));
    assert!(!store.allows_head_size(f0, Some(160)));
    assert!(!store.allows_opened_etag(f0, "e5"));
    assert!(store.allows_path_read(&full, &ReadOutcome::not_found()));
    assert!(!store.allows_pinned_read(f0, "e5", &range, &ReadOutcome::of(Some(v5), &range)));
    assert!(store.allows_pinned_read(f0, "e5", &range, &ReadOutcome::not_found()));
}

#[test]
#[allow(
    clippy::cognitive_complexity,
    reason = "Older Clippy versions count the assertions in this scenario."
)]
fn reference_store_forbids_stale_clamping_or_oob_after_external_growth() {
    let mut store = ReferenceStore::new();
    let f0 = FileName::new(0);

    // Adapter writes v1 (100 bytes), observed by cache, then external writer grows to v2 (500 bytes).
    let v1 = store.next_content(FileSize::new(100));
    store.write_through(f0, Some(v1));
    store.bind_current_etag(f0, "e1");
    store.observe_refresh(f0, "e1");

    let v2 = store.next_content(FileSize::new(500));
    store.write_behind(f0, Some(v2));
    store.bind_current_etag(f0, "e2");

    // Crossing v1's EOF (10..200): must refresh, so stale clamped v1[10..100] is forbidden.
    let crossing = ByteRange::Bounded(10..200);
    let req_crossing = ReadRequest::new(f0, crossing.clone());
    let stale_clamped = ReadOutcome::of(Some(v1), &crossing);
    let fresh_crossing = ReadOutcome::of(Some(v2), &crossing);
    assert!(!store.allows_path_read(&req_crossing, &stale_clamped));
    assert!(!store.allows_path_read(&req_crossing, &ReadOutcome::invalid_range()));
    assert!(store.allows_path_read(&req_crossing, &fresh_crossing));

    // Exceeding both v1 and v2 (10..600): clamps to current v2[10..500], never stale v1[10..100].
    let past_both = ByteRange::Bounded(10..600);
    let req_past_both = ReadRequest::new(f0, past_both.clone());
    assert!(!store.allows_path_read(&req_past_both, &ReadOutcome::of(Some(v1), &past_both)));
    assert!(store.allows_path_read(&req_past_both, &ReadOutcome::of(Some(v2), &past_both)));

    // Starting at/past v1's EOF (100..200, Offset(100)): stale out-of-bounds InvalidRange is forbidden.
    for range in [ByteRange::Bounded(100..200), ByteRange::Offset(100)] {
        let req = ReadRequest::new(f0, range.clone());
        assert!(!store.allows_path_read(&req, &ReadOutcome::invalid_range()));
        assert!(store.allows_path_read(&req, &ReadOutcome::of(Some(v2), &range)));
    }

    // A suffix larger than v1 requires a refresh, even if it also exceeds v2.
    for count in [101, 500, 501] {
        let suffix = ByteRange::Suffix(count);
        let req = ReadRequest::new(f0, suffix.clone());
        assert!(!store.allows_path_read(&req, &ReadOutcome::of(Some(v1), &suffix)));
        assert!(store.allows_path_read(&req, &ReadOutcome::of(Some(v2), &suffix)));
    }

    // A read within v1 can still use either version.
    for range in [
        ByteRange::Bounded(10..80),
        ByteRange::Bounded(0..100),
        ByteRange::Offset(50),
        ByteRange::Full,
        ByteRange::Suffix(50),
        ByteRange::Suffix(100),
    ] {
        let req = ReadRequest::new(f0, range.clone());
        assert!(store.allows_path_read(&req, &ReadOutcome::of(Some(v1), &range)));
        assert!(store.allows_path_read(&req, &ReadOutcome::of(Some(v2), &range)));
    }

    // Empty/inverted ranges fail with InvalidRange against current (never NotFound or Other).
    for range in [
        ByteRange::Bounded(50..50),
        ByteRange::Bounded(Range {
            start: 200,
            end: 150,
        }),
    ] {
        let req = ReadRequest::new(f0, range);
        assert!(store.allows_path_read(&req, &ReadOutcome::invalid_range()));
        assert!(!store.allows_path_read(&req, &ReadOutcome::not_found()));
        assert!(!store.allows_path_read(&req, &ReadOutcome::<Vec<u8>>::Other));
    }

    // Pinned FileHandle / If-Match("e1") reads still clamp to v1's 100-byte length (or Precondition)
    // and fail with InvalidRange on ranges starting past v1's 100-byte EOF.
    assert!(store.allows_pinned_read(f0, "e1", &crossing, &stale_clamped));
    assert!(store.allows_pinned_read(f0, "e1", &crossing, &ReadOutcome::precondition()));
    assert!(!store.allows_pinned_read(f0, "e1", &crossing, &fresh_crossing));
    assert!(store.allows_pinned_memory_hit(f0, "e1", 10..200, Some(&v1.bytes(10..100))));
    assert!(!store.allows_pinned_memory_hit(f0, "e1", 10..200, Some(&v2.bytes(10..200))));
    assert!(store.allows_pinned_read(
        f0,
        "e1",
        &ByteRange::Bounded(100..200),
        &ReadOutcome::invalid_range()
    ));
    assert!(!store.allows_pinned_read(
        f0,
        "e1",
        &ByteRange::Bounded(100..200),
        &ReadOutcome::precondition()
    ));
    assert!(!store.allows_pinned_read(
        f0,
        "e1",
        &ByteRange::Bounded(100..200),
        &ReadOutcome::of(Some(v2), &ByteRange::Bounded(100..200))
    ));

    // Observe v2, then external delete (100 -> 500 -> None): crossing 100 forbids stale
    // v1[10..100] while still allowing stale v2[10..200] and NotFound; crossing 500 allows only NotFound.
    store.mark_observed(f0);
    store.write_behind(f0, None);
    assert!(!store.allows_path_read(&req_crossing, &stale_clamped));
    assert!(store.allows_path_read(&req_crossing, &fresh_crossing));
    assert!(store.allows_path_read(&req_crossing, &ReadOutcome::not_found()));
    assert!(!store.allows_path_read(&req_past_both, &ReadOutcome::of(Some(v1), &past_both)));
    assert!(!store.allows_path_read(&req_past_both, &ReadOutcome::of(Some(v2), &past_both)));
    assert!(store.allows_path_read(&req_past_both, &ReadOutcome::not_found()));

    // Crossing-EOF read on a same-content external overwrite still forces a refresh and
    // therefore unambiguously retires the stale version — both for Bytes and InvalidRange!
    let mut same = ReferenceStore::new();
    let c1 = same.next_content(FileSize::new(100));
    same.write_through(f0, Some(c1));
    same.bind_current_etag(f0, "s1");
    same.observe_refresh(f0, "s1");
    same.write_behind(f0, Some(c1));
    same.bind_current_etag(f0, "s2");
    assert!(!same.file(f0).stale().is_empty());
    let crossing_same = ReadRequest::new(f0, ByteRange::Bounded(10..200));
    same.observe_unambiguous_path_read(&crossing_same, &ReadOutcome::of(Some(c1), &crossing));
    assert!(same.file(f0).stale().is_empty());

    same.write_behind(f0, Some(c1));
    same.bind_current_etag(f0, "s3");
    assert!(!same.file(f0).stale().is_empty());
    let oob_same = ReadRequest::new(f0, ByteRange::Bounded(150..200));
    same.observe_unambiguous_path_read(&oob_same, &ReadOutcome::invalid_range());
    assert!(same.file(f0).stale().is_empty());
}

#[test]
fn read_plan_oracle_bitmap_matches_all_acceptance_rules() {
    use ModelBlockSource::Disk;
    use ModelBlockSource::InFlight;
    use ModelBlockSource::Memory;
    use ModelBlockSource::Remote;

    // 0-byte file accepts only empty plan.
    let zero = ReadPlanOracle::new(0, 0, vec![]);
    assert_eq!(zero.file_blocks(), 0);
    assert!(zero.accepts_bitmap(&[]));
    assert!(!zero.accepts_bitmap(&[ModelPlannedGet::once(0..1)]));
    assert!(!zero.accepts_bitmap(&[ModelPlannedGet::once(0..0)]));

    // Multi-block file with short final block (10.5 MiB -> 11 blocks).
    let oracle = ReadPlanOracle::new(
        10 * BLOCK_SIZE + BLOCK_SIZE / 2,
        4,
        vec![Remote, Memory, Disk, Remote],
    );
    assert_eq!(oracle.file_blocks(), 11);
    assert!(oracle.accepts_bitmap(&[ModelPlannedGet::once(4..5), ModelPlannedGet::once(7..8),]));
    assert!(oracle.accepts_bitmap(&[ModelPlannedGet::once(4..8)]));
    assert!(oracle.accepts_bitmap(&[ModelPlannedGet::once(0..6), ModelPlannedGet::once(6..11),]));
    assert!(oracle.accepts_bitmap(&[ModelPlannedGet::once(7..8), ModelPlannedGet::once(4..5),]));
    assert!(!oracle.accepts_bitmap(&[ModelPlannedGet::once(4..5)]));
    assert!(!oracle.accepts_bitmap(&[ModelPlannedGet::once(4..7), ModelPlannedGet::once(6..8),]));
    assert!(!oracle.accepts_bitmap(&[ModelPlannedGet::once(4..5), ModelPlannedGet::once(7..12),]));
    assert!(!oracle.accepts_bitmap(&[
        ModelPlannedGet::once(4..5),
        ModelPlannedGet::once(7..u32::MAX),
    ]));
    assert!(!oracle.accepts_bitmap(&[
        ModelPlannedGet::once(4..5),
        ModelPlannedGet::once(5..5),
        ModelPlannedGet::once(7..8),
    ]));
    assert!(!oracle.accepts_bitmap(&[
        ModelPlannedGet::once(4..5),
        ModelPlannedGet::once(Range { start: 6, end: 5 }),
        ModelPlannedGet::once(7..8),
    ]));

    // InFlight racing rules.
    let in_flight = ReadPlanOracle::new(
        3 * BLOCK_SIZE,
        0,
        vec![Remote, InFlight { requests: 2 }, Remote],
    );
    let race = |n| NonZeroU8::new(n).unwrap();
    assert!(in_flight.accepts_bitmap(&[ModelPlannedGet::once(0..1), ModelPlannedGet::once(2..3),]));
    assert!(!in_flight.accepts_bitmap(&[ModelPlannedGet::new(0..3, race(1))]));
    assert!(!in_flight.accepts_bitmap(&[ModelPlannedGet::new(0..3, race(2))]));
    assert!(in_flight.accepts_bitmap(&[ModelPlannedGet::new(0..3, race(3))]));
    assert!(in_flight.accepts_bitmap(&[
        ModelPlannedGet::once(0..1),
        ModelPlannedGet::new(1..2, race(3)),
        ModelPlannedGet::once(2..3),
    ]));
}

#[test]
fn byte_script_cycles_and_handles_empty() {
    let empty = ByteScript::new(Vec::new());
    assert_eq!(empty.next_byte(), 0);
    assert_eq!(empty.next_byte(), 0);

    let script = ByteScript::new(vec![7, 13, 29]);
    assert_eq!(script.next_byte(), 7);
    assert_eq!(script.next_byte(), 13);
    assert_eq!(script.next_byte(), 29);
    assert_eq!(script.next_byte(), 7);
}

#[test]
fn tier_config_covers_compaction_bounded_paths_and_write_through() {
    let mut saw_small_log = false;
    let mut saw_default_log = false;
    let mut saw_bounded_paths = false;
    let mut saw_unbounded_paths = false;
    let mut saw_write_through = false;
    let mut saw_no_write_through = false;
    let mut disk_races = std::collections::BTreeSet::new();

    for seed in 0u64..256 {
        let mut entropy = Vec::with_capacity(64);
        let mut state = seed.wrapping_mul(0x9E37_79B9_7F4A_7C15).wrapping_add(1);
        for _ in 0..8 {
            state = state
                .wrapping_mul(0xD1B5_4A32_D192_ED03)
                .wrapping_add(0x94D0_49BB_1331_11EB);
            entropy.extend_from_slice(&state.to_le_bytes());
        }
        let mut u = Unstructured::new(&entropy);
        let config = TierConfig::arbitrary_with_mode(&mut u, true).unwrap();
        if !config.is_memory_only()
            && let ReadsChoice::Racing { stragglers } = config.reads()
        {
            disk_races.insert((config.use_default_queue_depth(), *stragglers));
        }
        if let Some(cap) = config.max_log_bytes() {
            assert!(cap > 0 && cap <= 2048);
            saw_small_log = true;
        } else {
            saw_default_log = true;
        }
        if let Some(cap) = config.max_tracked_paths() {
            assert!((1..=3).contains(&cap));
            assert!((3..=5).contains(&config.active_file_count()));
            assert!(config.active_file_count() > cap);
            saw_bounded_paths = true;
        } else {
            assert_eq!(config.active_file_count(), FileName::DEFAULT_ACTIVE_COUNT);
            saw_unbounded_paths = true;
        }
        if config.write_through_limit().is_some() {
            saw_write_through = true;
        } else {
            saw_no_write_through = true;
        }
    }

    assert!(saw_small_log && saw_default_log);
    assert!(saw_bounded_paths && saw_unbounded_paths);
    assert!(saw_write_through && saw_no_write_through);
    assert_eq!(
        disk_races.len(),
        4,
        "queue depth and late races vary independently"
    );
    assert_eq!(FileName::from_path_str("file-0"), Some(FileName::new(0)));
    assert_eq!(FileName::from_path_str("file-7"), Some(FileName::new(7)));
    assert_eq!(FileName::from_path_str("file-8"), None);
    assert_eq!(FileName::from_path_str("other"), None);
}

#[test]
fn same_boot_restart_rejects_retired_disk_blocks_per_log_slot() {
    let mut store = ReferenceStore::with_log_slot(0);
    let file = FileName::new(0);
    let old = store.next_content(FileSize::new(64));
    store.write_through(file, Some(old));
    store.bind_current_etag(file, "old");

    // Switching to log slot 1 and writing `"current"` retires `"old"` on slot 1, not slot 0.
    store.restart_on(1);
    let current = store.next_content(FileSize::new(64));
    store.write_through(file, Some(current));
    store.bind_current_etag(file, "current");

    let path = file.path_str();
    assert_eq!(
        store.expected_version_bytes(path.as_bytes(), "old", 64, 0..16),
        None
    );
    assert_eq!(
        store.expected_version_bytes(path.as_bytes(), "current", 64, 0..16),
        Some(current.bytes(0..16))
    );

    // Switching back to log slot 0 still permits `"old"` blocks persisted in slot 0's untouched log.
    store.restart_on(0);
    assert_eq!(
        store.expected_version_bytes(path.as_bytes(), "old", 64, 0..16),
        Some(old.bytes(0..16))
    );

    // Retiring on slot 0 now rejects `"old"` on slot 0 as well until `"old"` is re-established.
    let newer = store.next_content(FileSize::new(64));
    store.write_through(file, Some(newer));
    store.bind_current_etag(file, "newer");
    store.restart_on(0);
    assert_eq!(
        store.expected_version_bytes(path.as_bytes(), "old", 64, 0..16),
        None
    );
}

#[test]
fn unambiguous_path_read_does_not_mark_current_observed_on_stale_hit() {
    let mut store = ReferenceStore::new();
    let file = FileName::new(0);
    let v1 = store.next_content(FileSize::new(64));
    store.write_through(file, Some(v1));
    store.bind_current_etag(file, "e1");
    store.observe_refresh(file, "e1");

    // Overwrite behind cache's back to v2 (unobserved) and serve a cached stale v1 range read.
    let v2 = store.next_content(FileSize::new(64));
    store.write_behind(file, Some(v2));
    store.bind_current_etag(file, "e2");
    let req = ReadRequest::new(file, ByteRange::Bounded(0..32));
    let stale_outcome = ReadOutcome::of(Some(v1), req.range());
    store.observe_unambiguous_path_read(&req, &stale_outcome);
    assert!(
        !store.file(file).is_observed_by_cache(),
        "serving cached v1 must not mark unobserved v2 as observed"
    );

    // A second external overwrite to v3 must NOT push unobserved v2 into `stale`.
    let v3 = store.next_content(FileSize::new(64));
    store.write_behind(file, Some(v3));
    store.bind_current_etag(file, "e3");
    assert_eq!(store.file(file).stale().len(), 1);
    assert_eq!(store.file(file).stale()[0].content(), v1);
}

#[test]
fn rejected_tags_and_missing_sources_retire_blocks_only_on_the_active_log() {
    let file = FileName::new(0);
    let path = file.path_str();
    let mut store = ReferenceStore::with_log_slot(1);
    for tag in ["old", "rejected", "current"] {
        let content = store.next_content(FileSize::new(64));
        store.write_behind(file, Some(content));
        store.bind_current_etag(file, tag);
        store.mark_observed(file);
    }
    let check = |model: &ReferenceStore, tag: &str, allowed: bool| {
        let version = model.version(&path, tag).unwrap();
        let bytes = version.bytes(0..1);
        assert_eq!(
            model.expected_version_bytes(path.as_bytes(), tag, 64, 0..1),
            allowed.then(|| bytes.clone())
        );
        assert_eq!(
            model.allows_pinned_memory_hit(file, tag, 0..1, Some(&bytes)),
            allowed
        );
        let range = ByteRange::Bounded(0..1);
        assert_eq!(
            model.allows_pinned_read(file, tag, &range, &ReadOutcome::of(Some(version), &range)),
            allowed
        );
    };
    store.observe_precondition(file, "rejected");
    check(&store, "old", true);
    check(&store, "current", true);
    check(&store, "rejected", false);
    store.write_behind(file, None);
    for mutate in [ReferenceStore::apply_copy, ReferenceStore::apply_rename] {
        let mut model = store.clone();
        assert!(mutate(&mut model, file, FileName::new(1), false));
        for slot in [1, 0, 1] {
            model.restart_on(slot);
            for tag in ["old", "rejected", "current"] {
                check(&model, tag, slot != 1);
            }
        }
    }
}

#[test]
fn not_modified_refresh_retires_contradicted_tags_per_log_slot_even_after_restart() {
    let file = FileName::new(0);
    let path = file.path_str();
    let range = ByteRange::Bounded(0..16);
    let mut store = ReferenceStore::with_log_slot(0);

    // Populate tag "A" on log slot 0, then restart on slot 0 and externally overwrite with "B".
    let v_a = store.next_content(FileSize::new(64));
    store.write_through(file, Some(v_a));
    store.bind_current_etag(file, "A");
    store.observe_refresh(file, "A");

    // Populate "A" on slot 1 as well, then switch back to slot 0 and restart (clearing `stale`).
    store.restart_on(1);
    store.restart_on(0);
    assert!(store.file(file).stale().is_empty());
    assert_eq!(
        store.expected_version_bytes(path.as_bytes(), "A", 64, 0..16),
        Some(v_a.bytes(0..16))
    );

    let v_b = store.next_content(FileSize::new(96));
    store.write_behind(file, Some(v_b));
    store.bind_current_etag(file, "B");

    // The 304 retires A on slot 0. Slot 1 retains its own blocks.
    store.observe_not_modified(file, "B");
    assert_eq!(
        store.expected_version_bytes(path.as_bytes(), "A", 64, 0..16),
        None
    );
    assert!(!store.allows_pinned_memory_hit(file, "A", 0..16, Some(&v_a.bytes(0..16))));
    assert!(!store.allows_pinned_read(file, "A", &range, &ReadOutcome::of(Some(v_a), &range)));
    assert!(store.allows_pinned_read(file, "A", &range, &ReadOutcome::precondition()));
    assert_eq!(
        store.expected_version_bytes(path.as_bytes(), "B", 96, 0..16),
        Some(v_b.bytes(0..16))
    );

    store.restart_on(1);
    assert_eq!(
        store.expected_version_bytes(path.as_bytes(), "A", 64, 0..16),
        Some(v_a.bytes(0..16))
    );
}

#[test]
fn not_modified_preserves_cached_metadata_without_installing_an_absent_version() {
    let mut store = ReferenceStore::default();
    let file = FileName::new(0);
    let version_a = store.next_content(FileSize::new(64));
    store.write_through(file, Some(version_a));
    store.bind_current_etag(file, "A");
    store.observe_refresh(file, "A");
    store.observe_not_modified(file, "A");
    assert!(store.file(file).is_observed_by_cache());

    let version_b = store.next_content(FileSize::new(96));
    store.write_behind(file, Some(version_b));
    store.bind_current_etag(file, "B");
    assert!(store.allows_opened_etag(file, "A"));
    store.observe_not_modified(file, "B");
    assert!(!store.allows_opened_etag(file, "A"));
    assert!(!store.allows_pinned_memory_hit(file, "A", 0..16, Some(&version_a.bytes(0..16))));
    assert!(!store.file(file).is_observed_by_cache());

    let version_c = store.next_content(FileSize::new(128));
    store.write_behind(file, Some(version_c));
    store.bind_current_etag(file, "C");
    assert!(!store.allows_opened_etag(file, "B"));
    assert!(store.allows_opened_etag(file, "C"));
}
