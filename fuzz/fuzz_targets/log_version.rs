use arbitrary::{Arbitrary, Unstructured};
use t4::__fuzz::FuzzedVersion;

pub(crate) const MIB: u32 = 1 << 20;

/// Small values, so that bases are often valid and often just off: a chunk past the tier's 8.
#[derive(Debug)]
pub(crate) struct ArbitraryVersion {
    id: u64,
    size: u64,
    path: Vec<u8>,
    e_tag: String,
    blocks: Vec<(u32, u32)>,
}

impl ArbitraryVersion {
    pub(crate) fn into_fuzzed(self) -> FuzzedVersion {
        FuzzedVersion::new(self.id, self.size, self.path, self.e_tag, self.blocks)
    }

    pub(crate) fn arbitrary_list(
        u: &mut Unstructured<'_>,
        max_len: usize,
    ) -> arbitrary::Result<Vec<Self>> {
        let mut versions = (0..u.int_in_range(0..=max_len)?)
            .map(|_| Self::arbitrary(u))
            .collect::<arbitrary::Result<Vec<_>>>()?;
        if u.arbitrary()? {
            versions.sort_by(|one, other| one.path.cmp(&other.path));
        }
        Ok(versions)
    }
}

impl<'a> Arbitrary<'a> for ArbitraryVersion {
    fn arbitrary(u: &mut Unstructured<'a>) -> arbitrary::Result<Self> {
        let id = u.int_in_range(0..=6)?;
        let size = u64::from(u.int_in_range(0..=4 * MIB + 1)?);
        let path = (0..u.int_in_range(0..=2)?)
            .map(|_| u.int_in_range(b'a'..=b'c'))
            .collect::<arbitrary::Result<_>>()?;
        let e_tag = u.arbitrary()?;
        let mut blocks = (0..u.int_in_range(0..=4)?)
            .map(|_| Ok((u.int_in_range(0..=5)?, u.int_in_range(0..=8)?)))
            .collect::<arbitrary::Result<Vec<_>>>()?;
        if u.arbitrary()? {
            blocks.sort_unstable();
        }
        Ok(Self {
            id,
            size,
            path,
            e_tag,
            blocks,
        })
    }
}
