use std::ops::Range;

use bytes::Bytes;

use crate::cache::page_align::PageAlign;
use crate::cache::read_output::ReadOutput;

/// The single-range path keeps both the range and its destination inline.
/// A batch keeps caller order separately from its sorted, page-disjoint spans.
#[derive(Debug)]
pub(in crate::cache) enum ReadSpans<T = Range<u64>> {
    Single(T),
    Batch {
        spans: Vec<T>,
        ranges: Vec<Range<u64>>,
    },
}

impl<T> ReadSpans<T> {
    pub(in crate::cache) fn spans(&self) -> &[T] {
        match self {
            Self::Single(span) => std::slice::from_ref(span),
            Self::Batch { spans, .. } => spans,
        }
    }

    pub(in crate::cache::storage) fn spans_mut(&mut self) -> &mut [T] {
        match self {
            Self::Single(span) => std::slice::from_mut(span),
            Self::Batch { spans, .. } => spans,
        }
    }

    pub(in crate::cache) fn try_map<U, E>(
        self,
        mut f: impl FnMut(T) -> Result<U, E>,
    ) -> Result<ReadSpans<U>, E> {
        Ok(match self {
            Self::Single(span) => ReadSpans::Single(f(span)?),
            Self::Batch { spans, ranges } => ReadSpans::Batch {
                spans: spans.into_iter().map(f).collect::<Result<_, _>>()?,
                ranges,
            },
        })
    }
}

impl ReadSpans {
    pub(in crate::cache) fn new(size: u64, ranges: &[Range<u64>]) -> Self {
        let clamp = |r: &Range<u64>| {
            let end = r.end.min(size);
            r.start.min(end)..end
        };
        if let [range] = ranges {
            return Self::Single(clamp(range));
        }
        let ranges: Vec<_> = ranges.iter().map(clamp).collect();
        let mut spans = Vec::with_capacity(ranges.len());
        spans.extend(ranges.iter().filter(|r| !r.is_empty()).cloned());
        spans.sort_unstable_by_key(|r| r.start);
        spans.dedup_by(Self::merge_adjacent_pages);
        Self::Batch { spans, ranges }
    }

    fn merge_adjacent_pages(next: &mut Range<u64>, prev: &mut Range<u64>) -> bool {
        // A page past u64::MAX overlaps every later range.
        if PageAlign::up(prev.end).is_some_and(|end| end < PageAlign::down(next.start)) {
            return false;
        }
        prev.end = prev.end.max(next.end);
        true
    }

    /// Placement uses the total span length. The read policy sees actual block positions.
    pub(in crate::cache) fn summary(&self) -> Range<u64> {
        if let Self::Single(range) = self {
            return range.clone();
        }
        let spans = self.spans();
        let start = spans.first().map_or(0, |span| span.start);
        start..start + spans.iter().map(|span| span.end - span.start).sum::<u64>()
    }
}

impl ReadSpans<(Range<u64>, Bytes, usize)> {
    pub(in crate::cache) fn into_ranges(self) -> Vec<Bytes> {
        match self {
            Self::Single((_, bytes, _)) => vec![bytes],
            Self::Batch { spans, ranges } => {
                Self::batch_bytes(&spans, ranges, |(span, bytes, min)| (span, bytes, *min))
            }
        }
    }
}

impl<T> ReadSpans<T> {
    pub(in crate::cache::storage) fn batch_bytes(
        spans: &[T],
        ranges: Vec<Range<u64>>,
        parts: impl Fn(&T) -> (&Range<u64>, &Bytes, usize),
    ) -> Vec<Bytes> {
        ranges
            .into_iter()
            .map(|range| {
                if range.is_empty() {
                    return Bytes::new();
                }
                let index = spans.partition_point(|span| parts(span).0.end <= range.start);
                let (span, bytes, copy_below) = parts(&spans[index]);
                Self::slice(range, span, bytes, copy_below)
            })
            .collect()
    }

    fn slice(range: Range<u64>, span: &Range<u64>, bytes: &Bytes, copy_below: usize) -> Bytes {
        let start = Self::offset(range.start - span.start);
        let end = Self::offset(range.end - span.start);
        if end - start < copy_below
            && range != *span
            && let Ok(copy) = ReadOutput::copy_slice(range, &bytes[start..end])
        {
            return copy;
        }
        bytes.slice(start..end)
    }

    #[expect(clippy::expect_used, reason = "The span already fits in Bytes.")]
    fn offset(offset: u64) -> usize {
        usize::try_from(offset).expect("a slice fits in its span")
    }
}
