use super::*;

/// Among them a frame longer than the receiver reads ahead.
#[test]
fn frames_cross_a_socket_whole() {
    crate::io::test_schedule::TestSchedule::check(|| {
        let (one, other) = UnixStream::pair().unwrap();
        let one = FrameSocket::new(one).unwrap();
        let mut other = FrameReceiver::new(FrameSocket::new(other).unwrap());
        let frames = [
            ClientFrame::Hello {
                version: 7,
                region: false,
            },
            ClientFrame::Land {
                read: 1,
                fetch: 2,
                bytes: Bytes::from(vec![9; 3 << 20]),
            },
            ClientFrame::EndRead { read: 3 },
            ClientFrame::Finish { call: 4, read: 3 },
        ];
        let sent = frames.clone();
        let sending = crate::io::sync::thread::spawn(move || {
            let encoded = sent.map(ClientFrame::into_parts);
            one.send_parts(&encoded[..2], 0).unwrap();
            one.send_parts(&encoded[2..], 0).unwrap();
            one
        });
        for frame in frames {
            let body = other.receive(FrameSocket::MOST_BYTES).unwrap().unwrap();
            assert_eq!(ClientFrame::decode(body).unwrap(), frame);
        }
        drop(sending.join().unwrap());
        assert!(other.receive(FrameSocket::MOST_BYTES).unwrap().is_none());

        let (mut one, other) = UnixStream::pair().unwrap();
        let mut other = FrameReceiver::new(FrameSocket::new(other).unwrap());
        one.write_all(&ClientFrame::EndRead { read: 1 }.encode())
            .unwrap();
        assert!(other.receive(4).is_err(), "longer than taken");
        let (mut one, other) = UnixStream::pair().unwrap();
        let mut other = FrameReceiver::new(FrameSocket::new(other).unwrap());
        let frame = ClientFrame::EndRead { read: 1 }.encode();
        one.write_all(&frame[..frame.len() - 1]).unwrap();
        drop(one);
        assert!(other.receive(FrameSocket::MOST_BYTES).is_err(), "cut short");
    });
}

#[cfg(feature = "shuttle")]
#[test]
fn frames_sent_together_are_taken_from_one_read() {
    crate::io::test_schedule::TestSchedule::once(|| {
        let (one, other) = UnixStream::pair().unwrap();
        let one = FrameSocket::new(one).unwrap();
        let mut other = FrameReceiver::new(FrameSocket::new(other).unwrap());
        let frames = [
            ClientFrame::EndRead { read: 1 },
            ClientFrame::Finish { call: 2, read: 3 },
            ClientFrame::EndRead { read: 3 },
        ];
        let encoded: Vec<Vec<u8>> = frames.iter().map(ClientFrame::encode).collect();
        one.send_all(&encoded).unwrap();

        assert!(other.fill().unwrap());
        let mut bodies = Vec::new();
        for frame in &frames {
            let body = other.next_frame(FrameSocket::MOST_BYTES).unwrap();
            let body = body.expect("the frame came with the read");
            assert_eq!(&ClientFrame::decode(body.clone()).unwrap(), frame);
            bodies.push(body);
        }
        assert!(other.next_frame(FrameSocket::MOST_BYTES).unwrap().is_none());
        for pair in bodies.windows(2) {
            let after_first = pair[0].as_ptr_range().end;
            // The next frame's body follows its length.
            assert_eq!(after_first.wrapping_add(size_of::<u64>()), pair[1].as_ptr());
        }
    });
}

#[cfg(feature = "shuttle")]
#[test]
fn a_frame_half_come_is_held_till_the_rest_comes() {
    crate::io::test_schedule::TestSchedule::check(|| {
        let (mut one, other) = UnixStream::pair().unwrap();
        let mut other = FrameReceiver::new(FrameSocket::new(other).unwrap());
        let frame = ClientFrame::Land {
            read: 1,
            fetch: 0,
            bytes: Bytes::from(vec![7; 3 << 20]),
        };
        let encoded = frame.encode();
        one.write_all(&encoded[..5]).unwrap();

        let mut other = {
            assert!(other.fill().unwrap());
            assert!(other.next_frame(FrameSocket::MOST_BYTES).unwrap().is_none());
            other
        };
        let sending = crate::io::sync::thread::spawn(move || {
            one.write_all(&encoded[5..]).unwrap();
            one
        });
        let body = loop {
            if let Some(body) = other.next_frame(FrameSocket::MOST_BYTES).unwrap() {
                break body;
            }
            assert!(other.fill().unwrap(), "the rest comes");
        };
        assert_eq!(ClientFrame::decode(body).unwrap(), frame);
        drop(sending.join().unwrap());
        assert!(!other.fill().unwrap(), "closed between frames");
    });
}

#[cfg(feature = "shuttle")]
#[test]
fn a_senders_frames_go_in_order_whoever_writes_them() {
    crate::io::test_schedule::TestSchedule::check(|| {
        let (one, other) = UnixStream::pair().unwrap();
        let sender = FrameSender::start(FrameSocket::new(one).unwrap()).unwrap();
        let mut other = FrameReceiver::new(FrameSocket::new(other).unwrap());
        // 8 MiB, far more than the socket holds unread: most wait for the writer.
        let frames: Vec<ClientFrame> = (0..2048)
            .map(|read| ClientFrame::Land {
                read,
                fetch: 0,
                bytes: Bytes::from(vec![read as u8; 4096]),
            })
            .collect();
        let encoded: Vec<Vec<u8>> = frames.iter().map(ClientFrame::encode).collect();
        let sender = {
            let mut rest = &encoded[..];
            for together in [1, 2, 3].into_iter().cycle() {
                if rest.is_empty() {
                    break;
                }
                let (now, later) = rest.split_at(together.min(rest.len()));
                sender.send(now.to_vec());
                rest = later;
            }
            sender
        };
        for frame in frames {
            let body = other.receive(FrameSocket::MOST_BYTES).unwrap().unwrap();
            assert_eq!(ClientFrame::decode(body).unwrap(), frame);
        }

        drop(other);
        let sender = {
            for read in 0..64 {
                sender.send(vec![ClientFrame::EndRead { read }.encode()]);
            }
            sender
        };
        drop(sender);
    });
}

#[cfg(feature = "shuttle")]
#[test]
fn a_caller_waiting_for_room_holds_up_no_other() {
    crate::io::test_schedule::TestSchedule::check(|| {
        let (one, other) = UnixStream::pair().unwrap();
        let sender =
            std::sync::Arc::new(FrameSender::start(FrameSocket::new(one).unwrap()).unwrap());
        let mut other = FrameReceiver::new(FrameSocket::new(other).unwrap());
        // Far more than the socket holds unread: its caller waits for room.
        let first = ClientFrame::Land {
            read: 1,
            fetch: 0,
            bytes: Bytes::from(vec![7; 4 << 20]),
        };
        let then = ClientFrame::EndRead { read: 1 };

        let waiting = std::sync::Arc::clone(&sender);
        let encoded = first.encode();
        let first_sent = crate::io::sync::thread::spawn(move || waiting.send(vec![encoded]));
        first_sent.join().unwrap();
        sender.send(vec![then.encode()]);

        for frame in [first, then] {
            let body = other.receive(FrameSocket::MOST_BYTES).unwrap().unwrap();
            assert_eq!(ClientFrame::decode(body).unwrap(), frame);
        }
    });
}

#[cfg(target_os = "linux")]
#[cfg(feature = "shuttle")]
#[test]
fn a_callers_send_waits_for_no_room_on_linux() {
    crate::io::test_schedule::TestSchedule::check(|| {
        let (one, _other) = UnixStream::pair().unwrap();
        let sender = FrameSender::start(FrameSocket::new(one).unwrap()).unwrap();
        let frame = ClientFrame::Land {
            read: 1,
            fetch: 0,
            bytes: Bytes::from(vec![7; 4 << 20]),
        };
        sender.send(vec![frame.encode()]);
        assert!(
            sender.has_pending_frames(),
            "the writer holds what did not fit"
        );
    });
}

#[test]
fn a_batch_longer_than_a_write_takes_goes_whole() {
    crate::io::test_schedule::TestSchedule::check(|| {
        let (one, other) = UnixStream::pair().unwrap();
        let one = FrameSocket::new(one).unwrap();
        let mut other = FrameReceiver::new(FrameSocket::new(other).unwrap());
        let frames: Vec<ClientFrame> = (0..5000)
            .map(|read| ClientFrame::EndRead { read })
            .collect();
        let sent = frames.clone();
        let sending = crate::io::sync::thread::spawn(move || {
            let encoded: Vec<Vec<u8>> = sent.iter().map(ClientFrame::encode).collect();
            one.send_all(&encoded).unwrap();
            one
        });
        for frame in frames {
            let body = other.receive(FrameSocket::MOST_BYTES).unwrap().unwrap();
            assert_eq!(ClientFrame::decode(body).unwrap(), frame);
        }
        drop(sending.join().unwrap());
    });
}

#[test]
fn take_gets_budget_matches_the_wire_at_the_late_race_boundary() {
    let plain = PlannedGet::once(0..1);
    let late = PlannedGet::once(0..1).with_late_race(Duration::from_secs(1));
    // Pin `ROOM = MAX_BODY_BYTES - 21 = 4_194_283` across every shortcut and parity-reachable edge:
    // - `233_015 = ROOM / 18` (all-late shortcut)
    // - `(300_001, 149_284)` -> `4_194_303 = MAX_BODY_BYTES - 1`
    // - `(300_002, 149_283)` -> `4_194_305 = MAX_BODY_BYTES + 1`
    // - `419_428 = ROOM / 10` (plain-only shortcut)
    for (len, lates, expected_fits) in [
        (233_015, 233_015, true),
        (233_016, 233_015, true),
        (233_016, 233_016, false),
        (300_001, 149_284, true),
        (300_002, 149_283, false),
        (419_428, 0, true),
        (419_428, 1, false),
        (419_429, 0, false),
    ] {
        let mut gets = Vec::with_capacity(len);
        gets.resize(lates, late.clone());
        gets.resize(len, plain.clone());
        let plan = ReadPlan::new(gets);
        let fits = ClientFrame::plan_fits(&plan);
        let encoded = ClientFrame::TakeGets {
            call: 1,
            read: 1,
            plan,
        }
        .encode();
        let (len_prefix, wire_body) = encoded.split_at(8);
        assert_eq!(
            u64::from_le_bytes(len_prefix.try_into().unwrap()),
            wire_body.len() as u64
        );
        assert_eq!(wire_body.len(), 21 + 10 * len + 8 * lates);
        assert_eq!(fits, wire_body.len() as u64 <= ClientFrame::MAX_BODY_BYTES);
        assert_eq!(fits, expected_fits, "len={len}, lates={lates}");
    }
}

#[test]
fn vectored_batches_resume_inside_headers_and_payloads() {
    use std::io::Read;
    crate::io::test_schedule::TestSchedule::once(|| {
        let frames: Vec<_> = (0..12)
            .map(|call| OwnerFrame::Served {
                call,
                bytes: Some(Bytes::from(vec![call as u8; 61])),
            })
            .collect();
        let wire: Vec<u8> = frames.iter().flat_map(OwnerFrame::encode).collect();
        let parts: Vec<_> = frames.into_iter().map(OwnerFrame::into_parts).collect();
        let len = parts[0].len();
        let (one, other) = UnixStream::pair().unwrap();
        let socket = FrameSocket::new(one).unwrap();
        for offset in [0, 1, len - 62, len - 61, len - 60, len - 1, len] {
            socket.send_parts(&parts, offset).unwrap();
            let mut got = vec![0; wire.len() - offset];
            (&other).read_exact(&mut got).unwrap();
            assert_eq!(got, &wire[offset..]);
        }
    });
}
