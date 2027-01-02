use super::*;
use crate::cache::BlockKey;

fn client_frames() -> Vec<ClientFrame> {
    let race = NonZeroU8::new(3).unwrap();
    vec![
        ClientFrame::Hello {
            version: PROTOCOL_VERSION,
            region: false,
        },
        ClientFrame::Hello {
            version: PROTOCOL_VERSION,
            region: true,
        },
        ClientFrame::StartRead {
            call: 1,
            read: 2,
            path: Bytes::from_static(b"data/a.vortex"),
            e_tag: "\"9b2cf535f27731c974343645a3985328\"".to_owned(),
            size: 5 << 20,
            spans: std::iter::once(100..3 << 20).collect(),
            intent: Some(ReadIntent::Throughput),
            output: Some(SpanName::new(4096, 3 << 20)),
        },
        ClientFrame::StartRead {
            call: 3,
            read: 4,
            path: Bytes::new(),
            e_tag: String::new(),
            size: 9000,
            spans: vec![0..1, 8192..9000],
            intent: None,
            output: None,
        },
        ClientFrame::StartRead {
            call: 4,
            read: 5,
            path: Bytes::from_static(b"b"),
            e_tag: "v2".to_owned(),
            size: 1,
            spans: std::iter::once(0..1).collect(),
            intent: Some(ReadIntent::Latency),
            output: None,
        },
        ClientFrame::StartRead {
            call: 5,
            read: 6,
            path: Bytes::from_static(b"c"),
            e_tag: "v3".to_owned(),
            size: 1,
            spans: std::iter::once(0..1).collect(),
            intent: Some(ReadIntent::Warm),
            output: None,
        },
        ClientFrame::TakeGets {
            call: 5,
            read: 2,
            plan: ReadPlan::new(vec![
                PlannedGet::once(0..2),
                PlannedGet::new(2..3, race).with_late_race(Duration::from_millis(40)),
            ]),
        },
        ClientFrame::TakeGets {
            call: 6,
            read: 2,
            plan: ReadPlan::default(),
        },
        ClientFrame::Land {
            read: 2,
            fetch: 1,
            bytes: Bytes::from_static(b"the next bytes"),
        },
        ClientFrame::LandStaged {
            read: 2,
            fetch: 1,
            staged: SpanName::new(8192, 100),
        },
        ClientFrame::Commit {
            call: 7,
            read: 2,
            fetch: 1,
        },
        ClientFrame::Oversized { call: 10, read: 2 },
        ClientFrame::Abandon { read: 2, fetch: 0 },
        ClientFrame::Finish { call: 8, read: 2 },
        ClientFrame::EndRead { read: u64::MAX },
        ClientFrame::KnownSize {
            call: 9,
            path: Bytes::from_static(b"digest/a.vortex"),
            e_tag: None,
        },
        ClientFrame::KnownSize {
            call: 11,
            path: Bytes::from_static(b"digest/a.vortex"),
            e_tag: Some("".into()),
        },
        ClientFrame::KnownSize {
            call: 12,
            path: Bytes::from_static(b"digest/a.vortex"),
            e_tag: Some("v2".into()),
        },
        ClientFrame::ForgetPath {
            path: Box::from(&b"digest/a.vortex"[..]),
            scope: OwnedPathRetirement::All,
        },
        ClientFrame::ForgetPath {
            path: Box::from(&b"digest/b.vortex"[..]),
            scope: OwnedPathRetirement::OnlyETag("v1".into()),
        },
        ClientFrame::ForgetPath {
            path: Box::from(&b"digest/c.vortex"[..]),
            scope: OwnedPathRetirement::ExceptETag("v2".into()),
        },
        ClientFrame::ForgetPath {
            path: Box::from(&b"digest/d.vortex"[..]),
            scope: OwnedPathRetirement::ExceptVersion {
                e_tag: "v3".into(),
                size: 4096,
            },
        },
        ClientFrame::ForgetAllPaths,
    ]
}

fn owner_frames() -> Vec<OwnerFrame> {
    let version = FileVersion::named(FileVersionId::new(41), 5 << 20).unwrap();
    let run = LocatedRun::new(
        3,
        (3 << 20) + 7..5 << 20,
        vec![
            BlockSource::Memory,
            BlockSource::Disk,
            BlockSource::Remote,
            BlockSource::InFlight { requests: 2 },
        ],
    );
    let fetches = vec![
        FetchSpec::new(0..2 << 20, NonZeroU8::MIN, None),
        FetchSpec::new(
            2 << 20..5 << 20,
            NonZeroU8::new(2).unwrap(),
            Some(Duration::from_micros(1500)),
        ),
    ];
    let after = Duration::from_nanos(123_456_789);
    let phases = [
        IoPhase::Started,
        IoPhase::Answered { after },
        IoPhase::Finished {
            bytes: 1 << 20,
            after,
        },
        IoPhase::Landed {
            answered: after,
            received: after * 2,
            landing: after / 3,
            after: after * 4,
            waited: Duration::ZERO,
        },
        IoPhase::Failed { after },
        IoPhase::Cancelled { after },
    ];
    let mut frames = vec![
        OwnerFrame::Welcome {
            version: PROTOCOL_VERSION,
            region: false,
        },
        OwnerFrame::Welcome {
            version: PROTOCOL_VERSION,
            region: true,
        },
        OwnerFrame::Started {
            call: 1,
            version,
            next: NextStep::Plan(run.clone()),
        },
        OwnerFrame::Started {
            call: 2,
            version,
            next: NextStep::Fetch(Vec::new()),
        },
        OwnerFrame::Uncacheable { call: 3 },
        OwnerFrame::Next {
            call: 4,
            next: NextStep::Fetch(fetches),
        },
        OwnerFrame::Committed { call: 5 },
        OwnerFrame::Retry {
            call: 6,
            next: NextStep::Plan(run),
        },
        OwnerFrame::Served {
            call: 7,
            bytes: Some(Bytes::from_static(b"a read's bytes")),
        },
        OwnerFrame::Served {
            call: 8,
            bytes: None,
        },
        OwnerFrame::Failed { call: 9 },
        OwnerFrame::ServedInSpan { call: 10 },
        OwnerFrame::Ended { read: 11 },
        OwnerFrame::KnownSize {
            call: 12,
            size: Some(5 << 20),
        },
        OwnerFrame::KnownSize {
            call: 13,
            size: None,
        },
        OwnerFrame::Bypass { call: 14 },
    ];
    frames.extend(phases.map(|phase| OwnerFrame::DiskRead {
        read: u64::MAX - 1,
        drive: 2,
        bytes: 256 << 10,
        phase,
    }));
    frames
}

fn body(frame: &[u8]) -> Bytes {
    let (length, body) = frame.split_at(8);
    assert_eq!(
        u64::from_le_bytes(length.try_into().unwrap()),
        body.len() as u64
    );
    Bytes::copy_from_slice(body)
}

#[test]
fn arbtest_take_gets_wire_size_and_round_trip() {
    arbtest::arbtest(|u| {
        let len = u.int_in_range(0usize..=64)?;
        let mut gets = Vec::with_capacity(len);
        let mut late_count = 0usize;
        for _ in 0..len {
            let start = u.arbitrary::<u32>()?;
            let end = u.arbitrary::<u32>()?;
            let race = NonZeroU8::new(u.int_in_range(1u8..=255)?).unwrap();
            let mut get = PlannedGet::new(start..end, race);
            if u.arbitrary::<bool>()? {
                get = get.with_late_race(Duration::from_nanos(u.arbitrary::<u64>()?));
                late_count += 1;
            }
            gets.push(get);
        }
        let plan = ReadPlan::new(gets);
        assert!(ClientFrame::plan_fits(&plan));
        let frame = ClientFrame::TakeGets {
            call: u.arbitrary()?,
            read: u.arbitrary()?,
            plan,
        };
        let wire_body = body(&frame.encode());
        assert_eq!(wire_body.len(), 21 + 10 * len + 8 * late_count);
        assert_eq!(ClientFrame::decode(wire_body).unwrap(), frame);
        Ok(())
    })
    .budget_ms(50)
    .run();
}

#[test]
fn every_frame_decodes_as_it_was_encoded() {
    for frame in client_frames() {
        assert_eq!(ClientFrame::decode(body(&frame.encode())).unwrap(), frame);
    }
    for frame in owner_frames() {
        assert_eq!(OwnerFrame::decode(body(&frame.encode())).unwrap(), frame);
    }
}

#[test]
fn the_hello_and_the_welcome_are_every_versions() {
    let (version, region) = (0x0102_0304, true);
    let hello = ClientFrame::Hello { version, region }.encode();
    let mut expected = 10u64.to_le_bytes().to_vec();
    expected.extend([1, b't', b'4', b's', b'h', 4, 3, 2, 1, 1]);
    assert_eq!(hello, expected);
    let welcome = OwnerFrame::Welcome { version, region }.encode();
    let mut expected = 6u64.to_le_bytes().to_vec();
    expected.extend([1, 4, 3, 2, 1, 1]);
    assert_eq!(welcome, expected);
}

#[test]
fn a_frame_of_the_wrong_length_is_malformed() {
    for whole in client_frames().iter().map(|frame| body(&frame.encode())) {
        for cut in 0..whole.len() {
            assert!(ClientFrame::decode(whole.slice(..cut)).is_err());
        }
        let longer = Bytes::from([&whole[..], &[0]].concat());
        assert!(ClientFrame::decode(longer).is_err());
    }
    for whole in owner_frames().iter().map(|frame| body(&frame.encode())) {
        for cut in 0..whole.len() {
            assert!(OwnerFrame::decode(whole.slice(..cut)).is_err());
        }
        let longer = Bytes::from([&whole[..], &[0]].concat());
        assert!(OwnerFrame::decode(longer).is_err());
    }
}

fn patched(frame: &[u8], at: usize, with: &[u8]) -> Bytes {
    let mut body = body(frame).to_vec();
    body[at..at + with.len()].copy_from_slice(with);
    Bytes::from(body)
}

#[test]
fn a_value_no_field_takes_is_malformed() {
    let hello = ClientFrame::Hello {
        version: 1,
        region: false,
    }
    .encode();
    let flag = patched(&hello, 1 + 4 + 4, &[2]);
    assert!(ClientFrame::decode(flag).is_err(), "region flag");
    assert!(
        ClientFrame::decode(patched(&hello, 0, &[0])).is_err(),
        "tag"
    );
    let magic = patched(&hello, 1, b"t4sX");
    assert!(ClientFrame::decode(magic).is_err(), "magic");

    let probe = ClientFrame::KnownSize {
        call: 1,
        path: Bytes::new(),
        e_tag: None,
    }
    .encode();
    let flag = patched(&probe, body(&probe).len() - 1, &[2]);
    assert!(ClientFrame::decode(flag).is_err(), "optional e_tag flag");

    let start = ClientFrame::StartRead {
        call: 1,
        read: 2,
        path: Bytes::from_static(b"p"),
        e_tag: "e".to_owned(),
        size: 9,
        spans: std::iter::once(1..5).collect(),
        intent: None,
        output: None,
    }
    .encode();
    // Tag, call, read; the path's length and byte; the e_tag's length.
    let e_tag = 1 + 8 + 8 + 8 + 1 + 8;
    let invalid = patched(&start, e_tag, &[0xff]);
    assert!(ClientFrame::decode(invalid).is_err(), "UTF-8");
    let range = e_tag + 1 + 8 + 4;
    let backwards = [5u64.to_le_bytes(), 1u64.to_le_bytes()].concat();
    let backwards = patched(&start, range, &backwards);
    assert!(ClientFrame::decode(backwards).is_err(), "range");
    let bypass = patched(&start, range + 16, &[4]);
    let decoded = ClientFrame::decode(bypass.clone()).unwrap();
    assert!(matches!(
        decoded,
        ClientFrame::StartRead {
            intent: Some(ReadIntent::Bypass),
            ..
        }
    ));
    assert_eq!(body(&decoded.encode()), bypass);
    for tag in 5..=u8::MAX {
        let intent = patched(&start, range + 16, &[tag]);
        assert!(ClientFrame::decode(intent).is_err(), "intent {tag}");
    }

    let take = ClientFrame::TakeGets {
        call: 1,
        read: 2,
        plan: ReadPlan::new(vec![PlannedGet::once(0..1)]),
    }
    .encode();
    // The tag, call, read and count; the GET's blocks, then its race.
    let count = 1 + 8 + 8;
    let race = count + 4 + 8;
    assert!(
        ClientFrame::decode(patched(&take, race, &[0])).is_err(),
        "race"
    );
    let many = patched(&take, count, &u32::MAX.to_le_bytes());
    assert!(ClientFrame::decode(many).is_err(), "count");

    let started = OwnerFrame::Started {
        call: 1,
        version: FileVersion::named(FileVersionId::new(0), 1).unwrap(),
        next: NextStep::Fetch(Vec::new()),
    }
    .encode();
    let id = patched(&started, 9, &FileVersionId::LIMIT.to_le_bytes());
    assert!(OwnerFrame::decode(id).is_err(), "version id");
    let size = patched(&started, 17, &u64::MAX.to_le_bytes());
    assert!(OwnerFrame::decode(size).is_err(), "size");

    let next = OwnerFrame::Next {
        call: 1,
        next: NextStep::Plan(LocatedRun::new(0, 0..1, vec![BlockSource::Remote])),
    }
    .encode();
    // Tag, call, step; the run's first block and range; then its sources' count and one.
    let first = 1 + 8 + 1;
    let sources = first + 4 + 16;
    let mut no_block = body(&next).to_vec();
    no_block.truncate(sources);
    no_block.extend_from_slice(&0u32.to_le_bytes());
    let no_block = Bytes::from(no_block);
    assert!(OwnerFrame::decode(no_block).is_err(), "a run of no block");
    let source = patched(&next, sources + 4, &[4]);
    assert!(OwnerFrame::decode(source).is_err(), "source");
    let past = patched(&next, first, &BlockKey::INDEX_LIMIT.to_le_bytes());
    assert!(
        OwnerFrame::decode(past).is_err(),
        "past a file's last block"
    );

    let forget = ClientFrame::ForgetPath {
        path: Box::from(&b"p"[..]),
        scope: OwnedPathRetirement::OnlyETag("e".into()),
    }
    .encode();
    // Tag, path len + 1 byte, retirement tag, e_tag len + 1 byte.
    let scope_tag = 1 + 8 + 1;
    assert!(
        ClientFrame::decode(patched(&forget, scope_tag, &[4])).is_err(),
        "retirement tag"
    );
    let forget_etag = scope_tag + 1 + 8;
    assert!(
        ClientFrame::decode(patched(&forget, forget_etag, &[0xff])).is_err(),
        "forget e_tag UTF-8"
    );
}

#[test]
fn landed_bytes_are_the_frames_own() {
    let frame = body(
        &ClientFrame::Land {
            read: 1,
            fetch: 0,
            bytes: Bytes::from(vec![7; 4096]),
        }
        .encode(),
    );
    let ClientFrame::Land { bytes, .. } = ClientFrame::decode(frame.clone()).unwrap() else {
        panic!("a land frame");
    };
    assert!(frame.as_ptr_range().contains(&bytes.as_ptr()));
}

#[test]
fn fetch_ranges_must_fit_a_file_version() {
    let max = FileVersion::MAX_SIZE;
    for (bytes, valid) in [
        (7..7, false),
        (max - 1..max, true),
        (max..max + 1, false),
        (1..u64::MAX, false),
    ] {
        let frame = OwnerFrame::Next {
            call: 1,
            next: NextStep::Fetch(vec![FetchSpec::new(bytes, NonZeroU8::MIN, None)]),
        };
        let result = OwnerFrame::decode(body(&frame.encode()));
        if valid {
            assert_eq!(result.unwrap(), frame);
        } else {
            assert!(
                matches!(result, Err(Error::Io(error)) if error.kind() == std::io::ErrorKind::InvalidData)
            );
        }
    }
}

#[test]
fn outbound_parts_keep_the_payload_and_match_the_wire_format() {
    for len in [0, 1, 4096, 1 << 20] {
        let payload = Bytes::from(vec![47; len]);
        let land = ClientFrame::Land {
            read: 3,
            fetch: 7,
            bytes: payload.clone(),
        };
        let served = OwnerFrame::Served {
            call: 4,
            bytes: Some(payload.clone()),
        };
        for (expected, parts) in [
            (land.encode(), land.into_parts()),
            (served.encode(), served.into_parts()),
        ] {
            assert_eq!(parts.len(), expected.len());
            assert_eq!(parts.header.as_slice(), &expected[..expected.len() - len]);
            let bytes = parts.parts().nth(1);
            if len == 0 {
                assert!(bytes.is_none());
            } else {
                let bytes = bytes.unwrap();
                assert_eq!(bytes.as_ptr(), payload.as_ptr());
                assert_eq!(bytes, &expected[expected.len() - len..]);
            }
        }
    }
}

#[test]
fn served_spans_keep_the_original_slices_and_guard_on_the_wire() {
    use std::sync::Arc;

    let guard: Arc<dyn Send + Sync> = Arc::new(());
    let first = Bytes::from_static(b"first");
    let last = Bytes::from_static(b"last");
    let wire = OwnerFrame::Served {
        call: 42,
        bytes: Some(Bytes::from_static(b"firstlast")),
    }
    .encode();
    let frame = OwnerFrame::served_spans(
        42,
        9,
        vec![first.clone(), Bytes::new(), last.clone()],
        Arc::clone(&guard),
    );
    assert_eq!(Arc::strong_count(&guard), 2);
    assert_eq!(frame.len(), wire.len());
    assert!(frame.parts().flatten().eq(&wire));
    assert_eq!(frame.parts().nth(1).unwrap().as_ptr(), first.as_ptr());
    assert_eq!(frame.parts().nth(2).unwrap().as_ptr(), last.as_ptr());
    drop(frame);
    assert_eq!(Arc::strong_count(&guard), 1);
}

#[test]
fn small_control_headers_stay_inline() {
    let headers = client_frames()
        .into_iter()
        .map(|frame| frame.into_parts().header)
        .chain(
            owner_frames()
                .into_iter()
                .map(|frame| frame.into_parts().header),
        );
    for header in headers {
        if header.as_slice().len() <= 38 {
            assert!(matches!(header, Header::Inline { .. }));
        }
    }
}

#[test]
fn start_read_requires_a_bounded_packed_layout() {
    let size = MOST_READ_BYTES + 4096;
    let decode = |spans: Vec<Range<u64>>, output| {
        let wire = ClientFrame::encode_start(1, 2, (b"a", "v"), size, &spans, None, output);
        ClientFrame::decode(body(&wire))
    };
    for spans in [
        vec![],
        vec![0..1, 1..1],
        vec![0..1, 1..2],
        vec![0..1, 2..3],
        vec![0..1, 4096..4097],
        vec![3..4, 1..2],
        vec![0..2, 1..3],
        vec![0..1, size..size + 1],
        vec![0..MOST_READ_BYTES, MOST_READ_BYTES..size],
        vec![0..MOST_READ_BYTES - 1, MOST_READ_BYTES + 1..size],
    ] {
        assert!(decode(spans, None).is_err());
    }
    let spans = vec![7..10, 8192..8193];
    for output in [
        SpanName::new(0, 4096),
        SpanName::new(1, 8192),
        SpanName::new(u64::MAX - 4095, 8192),
    ] {
        assert!(decode(spans.clone(), Some(output)).is_err());
    }
    assert!(decode(spans, Some(SpanName::new(4096, 8192))).is_ok());
    let limit = ((ClientFrame::MAX_BODY_BYTES - ClientFrame::START_FIXED - 2) / 16) as usize;
    assert!(ClientFrame::start_fits(b"a", "v", limit));
    assert!(!ClientFrame::start_fits(b"a", "v", limit + 1));
}
