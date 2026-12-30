use super::LogBase;
use super::log::DiskLog;

pub(in crate::cache::storage) enum LogMutation {
    BitFlip { offset: usize, bit: u8 },
    ZeroRun { offset: usize, len: usize },
    Truncate { len: usize },
    AppendRaw(Vec<u8>),
}

impl LogMutation {
    pub(in crate::cache::storage) fn apply(&self, bytes: &mut Vec<u8>) {
        let len = bytes.len();
        match self {
            Self::BitFlip { offset, bit } if len > 0 => {
                bytes[offset % len] ^= 1u8 << (bit % 8);
            }
            Self::ZeroRun {
                offset,
                len: zero_len,
            } if len > 0 => {
                let start = offset % len;
                let end = start.saturating_add(*zero_len).min(len);
                bytes[start..end].fill(0);
            }
            Self::Truncate { len: cut } if len > 0 => {
                bytes.truncate(cut % (len + 1));
            }
            Self::AppendRaw(extra) => bytes.extend_from_slice(extra),
            _ => {}
        }
    }
}

/// Tracks committed `(byte_end, LogBase)` prefixes of an encoded persistence log and verifies
/// replay outcomes across truncations, single-bit flips, zeroed runs, and torn tails.
pub(in crate::cache::storage) struct CommittedLogPrefixes {
    base_end: usize,
    base_valid: bool,
    prefixes: Vec<(usize, LogBase)>,
    first_invalid_end: Option<usize>,
    record_ends: Vec<usize>,
}

impl CommittedLogPrefixes {
    pub(in crate::cache::storage) fn new(base_end: usize, initial: Option<LogBase>) -> Self {
        Self {
            base_end,
            base_valid: initial.is_some(),
            prefixes: initial.into_iter().map(|state| (base_end, state)).collect(),
            first_invalid_end: None,
            record_ends: Vec::new(),
        }
    }

    pub(in crate::cache::storage) fn push_valid(&mut self, record_end: usize, state: LogBase) {
        self.record_ends.push(record_end);
        self.prefixes.push((record_end, state));
    }

    pub(in crate::cache::storage) fn push_invalid(&mut self, record_end: usize) {
        self.record_ends.push(record_end);
        self.first_invalid_end.get_or_insert(record_end);
    }

    pub(in crate::cache::storage) fn contains_state(&self, state: &LogBase) -> bool {
        self.prefixes.iter().any(|(_, expected)| expected == state)
    }

    pub(in crate::cache::storage) fn valid_appended_records(&self) -> Option<usize> {
        (self.base_valid && self.first_invalid_end.is_none()).then_some(self.record_ends.len())
    }

    fn expected_at(&self, len: usize) -> Option<&LogBase> {
        if !self.base_valid
            || len < self.base_end
            || self.first_invalid_end.is_some_and(|end| len >= end)
        {
            return None;
        }
        self.prefixes
            .iter()
            .rev()
            .find(|(end, _)| *end <= len)
            .map(|(_, state)| state)
    }

    pub(in crate::cache::storage) fn verify_replay(
        &self,
        original: &[u8],
        mutated: &[u8],
        single_bit_flip: bool,
        replayed: Option<&LogBase>,
    ) {
        let common_prefix = original
            .iter()
            .zip(mutated)
            .take_while(|(orig, cur)| orig == cur)
            .count();

        if mutated.len() == common_prefix {
            assert_eq!(
                replayed,
                self.expected_at(mutated.len()),
                "structured prefix {} of {} replayed unexpected state",
                mutated.len(),
                original.len()
            );
            return;
        }
        if single_bit_flip && mutated.len() == original.len() {
            assert_eq!(
                replayed, None,
                "single bit flip at byte {common_prefix} must start cold"
            );
            return;
        }
        if (!self.base_valid && common_prefix >= self.base_end)
            || self
                .first_invalid_end
                .is_some_and(|end| common_prefix >= end)
        {
            assert_eq!(
                replayed, None,
                "untouched invalid prefix before byte {common_prefix} must start cold"
            );
            return;
        }
        if let Some((prefix_end, expected)) = self
            .prefixes
            .iter()
            .rev()
            .find(|(end, _)| *end <= common_prefix)
        {
            let prefix_end = *prefix_end;
            let short_tail_header = mutated.len() - prefix_end < DiskLog::RECORD_HEADER_LEN;
            let torn_body_after_intact_header = self
                .record_ends
                .iter()
                .copied()
                .find(|&end| end > prefix_end)
                .is_some_and(|next_end| {
                    common_prefix >= prefix_end + DiskLog::RECORD_HEADER_LEN
                        && mutated.len() < next_end
                });
            if short_tail_header || torn_body_after_intact_header {
                assert_eq!(
                    replayed,
                    Some(expected),
                    "torn tail after committed prefix {prefix_end} must replay that prefix"
                );
            }
        }
    }
}
