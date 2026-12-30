#![expect(
    clippy::expect_used,
    reason = "The benchmark must stop if a fixture or measurement fails."
)]
#![expect(
    clippy::cast_possible_truncation,
    reason = "The workload uses bounded sizes and low bits for sample data."
)]
//! Computed bytes: terabytes need no drive or page cache, and every byte read can be checked.
//!
//! Period 0 (`0..64 MiB`) slices directly from a precomputed 64 MiB xorshift64* buffer with zero
//! copying for large reads. Pages at or above 64 MiB (`page_index >= 16,384`) XOR a bijective
//! non-zero 64-bit page marker into the first 8 bytes of each 4 KiB page so blocks or pages 64 MiB
//! apart are never byte-identical while arbitrary range cuts agree byte-for-byte.

use std::collections::BTreeMap;
use std::fmt;
use std::ops::Range;

use async_trait::async_trait;
use bytes::Bytes;
use chrono::DateTime;
use chrono::Utc;
use futures_util::future::ready;
use futures_util::stream::BoxStream;
use futures_util::stream::StreamExt;
use futures_util::stream::{self};
use object_store::CopyOptions;
use object_store::GetOptions;
use object_store::GetResult;
use object_store::GetResultPayload;
use object_store::ListResult;
use object_store::MultipartUpload;
use object_store::ObjectMeta;
use object_store::ObjectStore;
use object_store::PutMultipartOptions;
use object_store::PutOptions;
use object_store::PutPayload;
use object_store::PutResult;
use object_store::path::Path;

pub struct SyntheticObjects {
    objects: BTreeMap<Path, SyntheticObject>,
    /// Twice over, so a read up to [`Self::PATTERN_LEN`] inside period 0 is one slice.
    pattern: Bytes,
}

struct SyntheticObject {
    meta: ObjectMeta,
    pattern_offset: u64,
}

impl SyntheticObjects {
    const PATTERN_LEN: u64 = 64 << 20;
    const PAGE_BYTES: u64 = 4 << 10;
    const STAMP_BYTES: u64 = 8;
    const PAGES_PER_PATTERN: u64 = Self::PATTERN_LEN / Self::PAGE_BYTES;
    /// Point reads at or below 8 KiB return an owned copy instead of a refcounted slice of
    /// `self.pattern`, matching real HTTP/object-store buffers and avoiding cross-core atomic
    /// contention on `self.pattern`'s single shared refcount in multi-threaded cold-bypass runs.
    const SMALL_COPY_MAX_BYTES: u64 = 8 << 10;

    pub fn new(objects: impl IntoIterator<Item = (Path, u64)>) -> Self {
        let objects = objects
            .into_iter()
            .map(|(path, size)| {
                let pattern_offset = Self::path_hash(&path) % Self::PATTERN_LEN;
                let meta = ObjectMeta {
                    location: path.clone(),
                    last_modified: DateTime::<Utc>::default(),
                    size,
                    e_tag: Some(format!("{pattern_offset:x}-{size:x}")),
                    version: None,
                };
                (
                    path,
                    SyntheticObject {
                        meta,
                        pattern_offset,
                    },
                )
            })
            .collect();
        Self {
            objects,
            pattern: Self::pattern(),
        }
    }

    pub fn bytes(&self, path: &Path, range: Range<u64>) -> Bytes {
        self.object_bytes(&self.objects[path], range)
    }

    /// Borrows the exact byte slice from `self.pattern` without touching its `Bytes` refcount
    /// whenever `path` exists and `range` lies strictly within period 0 (`range.end <= PATTERN_LEN`).
    pub fn pattern_slice(&self, path: &Path, range: Range<u64>) -> Option<&[u8]> {
        let object = self.objects.get(path)?;
        self.object_slice(object, range)
    }

    /// Verifies `actual` against `range` of `path` without allocating or copying a comparison buffer.
    /// Checks every byte when `full` or `actual.len() <= 8192`, and otherwise checks three 64-byte
    /// windows (`0`, `len / 2`, `len - 64`) spanning unique 4 KiB page markers.
    pub fn matches_range(&self, path: &Path, range: Range<u64>, actual: &[u8], full: bool) -> bool {
        let Some(object) = self.objects.get(path) else {
            return false;
        };
        let Some(expected_len) = range.end.checked_sub(range.start) else {
            return false;
        };
        if actual.len() as u64 != expected_len {
            return false;
        }
        if actual.is_empty() {
            return true;
        }
        if full || actual.len() <= 8192 {
            return self.window_matches(object, range.start, actual);
        }
        let len = actual.len();
        [0, len / 2, len - 64]
            .into_iter()
            .all(|at| self.window_matches(object, range.start + at as u64, &actual[at..at + 64]))
    }

    fn object_slice(&self, object: &SyntheticObject, range: Range<u64>) -> Option<&[u8]> {
        let len = range.end.checked_sub(range.start)?;
        if range.end > Self::PATTERN_LEN || len > Self::PATTERN_LEN {
            return None;
        }
        let start = (object.pattern_offset + range.start) % Self::PATTERN_LEN;
        Some(&self.pattern[start as usize..(start + len) as usize])
    }

    fn object_bytes(&self, object: &SyntheticObject, range: Range<u64>) -> Bytes {
        if let Some(slice) = self.object_slice(object, range.clone()) {
            if slice.len() as u64 <= Self::SMALL_COPY_MAX_BYTES {
                return Bytes::copy_from_slice(slice);
            }
            return self.pattern.slice_ref(slice);
        }
        let len = usize::try_from(range.end - range.start).expect("range fits in usize");
        let start = (object.pattern_offset + (range.start % Self::PATTERN_LEN)) % Self::PATTERN_LEN;
        let mut bytes = Vec::with_capacity(len);
        let once = &self.pattern[..Self::PATTERN_LEN as usize];
        let mut at = start as usize;
        while bytes.len() < len {
            let take = (once.len() - at).min(len - bytes.len());
            bytes.extend_from_slice(&once[at..at + take]);
            at = 0;
        }
        Self::apply_period_markers(range.start, &mut bytes);
        bytes.into()
    }

    /// SplitMix64 bijective mixer: maps `0 -> 0` and every `NonZeroU64` to a unique `NonZeroU64`.
    fn period_page_mask(page_index: u64) -> [u8; 8] {
        if page_index < Self::PAGES_PER_PATTERN {
            return [0u8; 8];
        }
        let mut z = page_index;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^= z >> 31;
        z.to_le_bytes()
    }

    fn apply_period_markers(range_start: u64, buf: &mut [u8]) {
        if buf.is_empty() {
            return;
        }
        let range_end = range_start + buf.len() as u64;
        let first_page = (range_start / Self::PAGE_BYTES).max(Self::PAGES_PER_PATTERN);
        let last_page = (range_end - 1) / Self::PAGE_BYTES;
        for page_index in first_page..=last_page {
            let stamp_start = page_index * Self::PAGE_BYTES;
            let stamp_end = stamp_start + Self::STAMP_BYTES;
            let overlap_start = range_start.max(stamp_start);
            let overlap_end = range_end.min(stamp_end);
            if overlap_start < overlap_end {
                let mask = Self::period_page_mask(page_index);
                for pos in overlap_start..overlap_end {
                    let buf_idx = (pos - range_start) as usize;
                    let mask_idx = (pos - stamp_start) as usize;
                    buf[buf_idx] ^= mask[mask_idx];
                }
            }
        }
    }

    fn window_matches(&self, object: &SyntheticObject, mut pos: u64, mut actual: &[u8]) -> bool {
        if pos + actual.len() as u64 <= Self::PATTERN_LEN {
            let pat_start = (object.pattern_offset + pos) % Self::PATTERN_LEN;
            return actual == &self.pattern[pat_start as usize..pat_start as usize + actual.len()];
        }
        while !actual.is_empty() {
            let page_index = pos / Self::PAGE_BYTES;
            let in_page = pos % Self::PAGE_BYTES;
            let page_rem = (Self::PAGE_BYTES - in_page) as usize;
            let chunk_len = actual.len().min(page_rem);
            let pat_start =
                ((object.pattern_offset + (pos % Self::PATTERN_LEN)) % Self::PATTERN_LEN) as usize;
            let pat_slice = &self.pattern[pat_start..pat_start + chunk_len];
            let act_slice = &actual[..chunk_len];

            if in_page < Self::STAMP_BYTES && page_index >= Self::PAGES_PER_PATTERN {
                let mask = Self::period_page_mask(page_index);
                let stamp_take = chunk_len.min((Self::STAMP_BYTES - in_page) as usize);
                for i in 0..stamp_take {
                    if act_slice[i] != (pat_slice[i] ^ mask[in_page as usize + i]) {
                        return false;
                    }
                }
                if act_slice[stamp_take..] != pat_slice[stamp_take..] {
                    return false;
                }
            } else if act_slice != pat_slice {
                return false;
            }

            pos += chunk_len as u64;
            actual = &actual[chunk_len..];
        }
        true
    }

    /// FNV-1a, so an object's offset in the pattern is the same in every run.
    fn path_hash(path: &Path) -> u64 {
        path.as_ref()
            .bytes()
            .fold(0xcbf2_9ce4_8422_2325, |hash, byte| {
                (hash ^ u64::from(byte)).wrapping_mul(0x0000_0100_0000_01b3)
            })
    }

    /// xorshift64*.
    fn pattern() -> Bytes {
        let mut state: u64 = 0x9e37_79b9_7f4a_7c15;
        let once: Vec<u8> = (0..Self::PATTERN_LEN / 8)
            .flat_map(|_| {
                state ^= state >> 12;
                state ^= state << 25;
                state ^= state >> 27;
                state.wrapping_mul(0x2545_f491_4f6c_dd1d).to_le_bytes()
            })
            .collect();
        once.repeat(2).into()
    }

    fn not_supported(operation: &str) -> object_store::Error {
        object_store::Error::NotSupported {
            source: format!("SyntheticObjects is read-only: {operation}").into(),
        }
    }
}

impl fmt::Debug for SyntheticObjects {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SyntheticObjects")
            .field("objects", &self.objects.len())
            .finish_non_exhaustive()
    }
}

impl fmt::Display for SyntheticObjects {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "SyntheticObjects({} objects)", self.objects.len())
    }
}

#[async_trait]
impl ObjectStore for SyntheticObjects {
    async fn get_opts(
        &self,
        location: &Path,
        options: GetOptions,
    ) -> object_store::Result<GetResult> {
        let object = self
            .objects
            .get(location)
            .ok_or_else(|| object_store::Error::NotFound {
                path: location.to_string(),
                source: "no synthetic object there".into(),
            })?;
        options.check_preconditions(&object.meta)?;
        let range =
            match &options.range {
                Some(range) => range.as_range(object.meta.size).map_err(|source| {
                    object_store::Error::Generic {
                        store: "SyntheticObjects",
                        source: Box::new(source),
                    }
                })?,
                None => 0..object.meta.size,
            };
        let bytes = if options.head {
            Bytes::new()
        } else {
            self.object_bytes(object, range.clone())
        };
        Ok(GetResult {
            payload: GetResultPayload::Stream(stream::once(ready(Ok(bytes))).boxed()),
            meta: object.meta.clone(),
            range,
            attributes: Default::default(),
            extensions: Default::default(),
        })
    }

    async fn put_opts(
        &self,
        _location: &Path,
        _payload: PutPayload,
        _opts: PutOptions,
    ) -> object_store::Result<PutResult> {
        Err(Self::not_supported("put"))
    }

    async fn put_multipart_opts(
        &self,
        _location: &Path,
        _opts: PutMultipartOptions,
    ) -> object_store::Result<Box<dyn MultipartUpload>> {
        Err(Self::not_supported("put"))
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, object_store::Result<Path>>,
    ) -> BoxStream<'static, object_store::Result<Path>> {
        locations
            .map(|_| Err(Self::not_supported("delete")))
            .boxed()
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        let metas: Vec<_> = self
            .objects
            .values()
            .filter(|object| {
                prefix.is_none_or(|prefix| object.meta.location.prefix_matches(prefix))
            })
            .map(|object| Ok(object.meta.clone()))
            .collect();
        stream::iter(metas).boxed()
    }

    fn list_with_offset(
        &self,
        prefix: Option<&Path>,
        offset: &Path,
    ) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        let offset = offset.clone();
        self.list(prefix)
            .filter(move |meta| ready(meta.as_ref().map_or(true, |meta| meta.location > offset)))
            .boxed()
    }

    async fn list_with_delimiter(
        &self,
        _prefix: Option<&Path>,
    ) -> object_store::Result<ListResult> {
        Err(Self::not_supported("list_with_delimiter"))
    }

    async fn copy_opts(
        &self,
        _from: &Path,
        _to: &Path,
        _options: CopyOptions,
    ) -> object_store::Result<()> {
        Err(Self::not_supported("copy"))
    }
}

#[cfg(test)]
mod tests {
    use object_store::GetRange;
    use object_store::ObjectStoreExt;

    use super::*;

    const LEN: u64 = SyntheticObjects::PATTERN_LEN;

    fn objects() -> SyntheticObjects {
        SyntheticObjects::new([(Path::from("a"), 3 * LEN), (Path::from("b"), 100)])
    }

    /// The long read crosses the pattern's end twice, including mid-stamp splits (`LEN..LEN+3`).
    #[tokio::test]
    async fn reads_agree_however_they_are_cut() {
        let store = objects();
        let path = Path::from("a");
        let whole = store.get_range(&path, 5..2 * LEN + 9).await.unwrap();
        let mut pieces = Vec::new();
        for piece in [5..LEN, LEN..LEN + 3, LEN + 3..2 * LEN + 9] {
            pieces.extend_from_slice(&store.get_range(&path, piece).await.unwrap());
        }
        assert_eq!(whole, pieces);
        assert_eq!(whole, store.bytes(&path, 5..2 * LEN + 9));
        assert!(store.matches_range(&path, 5..2 * LEN + 9, &whole, true));
        assert!(store.matches_range(&path, 5..2 * LEN + 9, &whole, false));
    }

    #[tokio::test]
    async fn blocks_and_pages_across_64_mib_periods_are_distinct() {
        let store = objects();
        let path = Path::from("a");
        let b0 = store.get_range(&path, 0..(1 << 20)).await.unwrap();
        let b64 = store.get_range(&path, LEN..LEN + (1 << 20)).await.unwrap();
        let b128 = store
            .get_range(&path, 2 * LEN..2 * LEN + (1 << 20))
            .await
            .unwrap();
        assert_ne!(b0, b64, "blocks 64 MiB apart must not be identical");
        assert_ne!(b64, b128, "blocks 64 MiB apart must not be identical");
        assert_ne!(b0, b128, "blocks 128 MiB apart must not be identical");

        // Spot-check (`full = false`) must reject a 64 MiB-aliased block substitution.
        assert!(store.matches_range(&path, LEN..LEN + (1 << 20), &b64, false));
        assert!(!store.matches_range(&path, LEN..LEN + (1 << 20), &b0, false));
        assert!(!store.matches_range(&path, 0..(1 << 20), &b64, false));

        // 4 KiB pages 64 MiB apart (both aligned and unaligned crossing a page boundary) also differ.
        let p0 = store.bytes(&path, 0..4096);
        let p64 = store.bytes(&path, LEN..LEN + 4096);
        assert_ne!(p0, p64);
        let u0 = store.bytes(&path, 137..137 + 4096);
        let u64 = store.bytes(&path, LEN + 137..LEN + 137 + 4096);
        assert_ne!(u0, u64);
    }

    #[tokio::test]
    async fn answers_as_an_object_store() {
        let store = objects();
        let path = Path::from("b");
        let a = store.get_range(&Path::from("a"), 0..100).await.unwrap();
        let b = store.get_range(&path, 0..100).await.unwrap();
        assert_ne!(a, b);

        let meta = store.head(&path).await.unwrap();
        assert_eq!(meta.size, 100);
        let options = GetOptions {
            range: Some(GetRange::Suffix(10)),
            ..GetOptions::default()
        };
        let suffix = store.get_opts(&path, options).await.unwrap();
        assert_eq!(suffix.range, 90..100);
        assert_eq!(suffix.bytes().await.unwrap(), store.bytes(&path, 90..100));
        let options = GetOptions {
            if_match: Some("another".into()),
            ..GetOptions::default()
        };
        assert!(matches!(
            store.get_opts(&path, options).await,
            Err(object_store::Error::Precondition { .. })
        ));
    }

    #[tokio::test]
    async fn pattern_slice_and_small_read_copies_match_bytes() {
        let store = objects();
        let path = Path::from("a");

        assert!(store.pattern_slice(&path, 0..0).unwrap().is_empty());
        assert!(store.bytes(&path, 0..0).is_empty());

        for range in [
            137..137 + 4096,
            0..SyntheticObjects::SMALL_COPY_MAX_BYTES,
            0..SyntheticObjects::SMALL_COPY_MAX_BYTES + 1,
            0..LEN,
        ] {
            let borrowed = store.pattern_slice(&path, range.clone()).unwrap();
            let owned = store.get_range(&path, range.clone()).await.unwrap();
            assert_eq!(borrowed, owned.as_ref());
            assert_eq!(borrowed, store.bytes(&path, range.clone()).as_ref());
        }

        // Ranges crossing into period >= 1 carry unique page markers and return None from pattern_slice.
        assert!(store.pattern_slice(&path, LEN - 1024..LEN + 3072).is_none());
        let crossing = store
            .get_range(&path, LEN - 1024..LEN + 3072)
            .await
            .unwrap();
        assert!(store.matches_range(&path, LEN - 1024..LEN + 3072, &crossing, true));

        let small = store.get_range(&path, 137..137 + 4096).await.unwrap();
        let small_slice = store.pattern_slice(&path, 137..137 + 4096).unwrap();
        assert_ne!(
            small.as_ptr(),
            small_slice.as_ptr(),
            "small point reads must return owned copies instead of sharing pattern's refcount"
        );

        let large = store.get_range(&path, 0..64 << 10).await.unwrap();
        let large_slice = store.pattern_slice(&path, 0..64 << 10).unwrap();
        assert_eq!(
            large.as_ptr(),
            large_slice.as_ptr(),
            "period-0 reads above SMALL_COPY_MAX_BYTES must stay zero-copy slices of pattern"
        );

        assert!(store.pattern_slice(&path, 0..LEN + 1).is_none());
        assert!(
            store
                .pattern_slice(&path, Range { start: 10, end: 5 })
                .is_none()
        );
        assert!(store.pattern_slice(&Path::from("missing"), 0..16).is_none());
    }
}
