use std::fmt::Debug;

use bytes::Bytes;
use bytes::BytesMut;

use super::super::FrameReceiver;
use super::super::FrameSocket;
use super::ClientFrame;
use super::OwnerFrame;
use super::ReadIntent;

#[doc(hidden)]
pub struct FuzzedFrame {
    body: Bytes,
}

impl FuzzedFrame {
    pub fn new(body: &[u8]) -> Self {
        Self::check_stream(body);
        Self {
            body: Bytes::copy_from_slice(body),
        }
    }

    /// Raw bytes rarely contain a valid path, tag and span count together.
    /// Check the packed request and the fixed-size reply.
    fn check_spans(&self) {
        let spans: Vec<_> = self
            .body
            .as_chunks::<2>()
            .0
            .iter()
            .take(16)
            .enumerate()
            .map(|(index, pair)| {
                let start = index as u64 * 8192 + u64::from(pair[0]);
                start..start + 1 + u64::from(pair[1])
            })
            .collect();
        if spans.is_empty() {
            return;
        }
        let size = 16 * 8192;
        let len = spans.len() as u64 * crate::PAGE_SIZE_U64;
        let start = ClientFrame::StartRead {
            call: 1,
            read: 2,
            path: Bytes::from_static(b"p"),
            e_tag: "v".into(),
            size,
            spans,
            intent: (self.body[0] & 1 != 0).then_some(ReadIntent::Bypass),
            output: Some(super::SpanName::new(4096, len)),
        };
        let served = OwnerFrame::ServedInSpan { call: 3 };
        assert_eq!(served.encode().len(), 17);
        assert_eq!(
            ClientFrame::decode(Bytes::from(start.encode()).slice(8..)).ok(),
            Some(start)
        );
        assert_eq!(
            OwnerFrame::decode(Bytes::from(served.encode()).slice(8..)).ok(),
            Some(served)
        );
    }

    fn check_stream(bytes: &[u8]) {
        // A raw prefix tests truncated or oversize frames. A framed input also
        // exercises the successful path when the body is arbitrary.
        for wire in [
            bytes,
            &[(bytes.len() as u64).to_le_bytes().as_slice(), bytes].concat(),
        ] {
            let whole = Self::decode(wire, wire.len().max(1));
            assert_eq!(Self::decode(wire, 1), whole);
        }
    }

    fn decode(wire: &[u8], chunk: usize) -> (Vec<Bytes>, Option<std::io::ErrorKind>) {
        let mut read = BytesMut::with_capacity(FrameReceiver::READ_AHEAD);
        let mut frames = Vec::new();
        for part in wire.chunks(chunk) {
            read.extend_from_slice(part);
            loop {
                let capacity = read.capacity();
                let next = FrameReceiver::decode_next(&mut read, FrameSocket::MOST_BYTES);
                // A length prefix alone must never grow the read-ahead buffer.
                assert!(read.capacity() <= capacity);
                match next {
                    Ok(Some(frame)) => frames.push(frame),
                    Ok(None) => break,
                    Err(error) => return (frames, Some(error.kind())),
                }
            }
        }
        (
            frames,
            (!read.is_empty()).then_some(std::io::ErrorKind::UnexpectedEof),
        )
    }

    pub fn check_as_client_frame(&self) {
        self.check_spans();
        if let Ok(frame) = ClientFrame::decode(self.body.clone()) {
            self.assert_encoded(&frame.encode(), &frame);
        }
    }

    pub fn check_as_owner_frame(&self) {
        if let Ok(frame) = OwnerFrame::decode(self.body.clone()) {
            self.assert_encoded(&frame.encode(), &frame);
        }
    }

    fn assert_encoded(&self, encoded: &[u8], frame: &impl Debug) {
        let (length, body) = encoded.split_at(size_of::<u64>());
        let expected = (self.body.len() as u64).to_le_bytes();
        assert_eq!(length, expected, "{frame:?}'s length");
        assert_eq!(body, self.body, "{frame:?} encodes to other bytes");
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn large_prefixes_do_not_allocate_the_body() {
        for size in [FrameSocket::MOST_BYTES, u64::MAX] {
            FuzzedFrame::check_stream(&size.to_le_bytes());
        }
    }

    #[test]
    fn arbtest_fuzzed_frame_round_trip_replay() {
        arbtest::arbtest(|u| {
            let body: &[u8] = u.arbitrary()?;
            let frame = FuzzedFrame::new(body);
            frame.check_as_client_frame();
            frame.check_as_owner_frame();
            Ok(())
        })
        .budget_ms(100);
    }
}
