use std::fmt::Debug;

use bytes::Bytes;

use super::{ClientFrame, OwnerFrame};

pub struct FuzzedFrame {
    body: Bytes,
}

impl FuzzedFrame {
    pub fn new(body: &[u8]) -> Self {
        Self {
            body: Bytes::copy_from_slice(body),
        }
    }

    pub fn check_as_client_frame(&self) {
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
