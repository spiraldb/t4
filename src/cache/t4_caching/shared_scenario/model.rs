//! A process can answer with any version current since its build (`doc/03-cache.md`, decision 11).
//! The cache never remembers absence. Only a read that overlaps an absence can return NotFound.
//! A later window can fail if a mutation invalidates the pinned ETag.

use std::collections::BTreeMap;
use std::fmt;
use std::ops::Range;

use bytes::Bytes;
use object_store::GetRange;

use crate::cache::BLOCK_SIZE_U64;
use crate::cache::seeded_bytes::SeededBytes;

/// Its bytes are seeded by its id, so no two contents agree for long.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(super) struct Content {
    id: u64,
    size: u64,
}

impl Content {
    pub(super) fn size(self) -> u64 {
        self.size
    }
}

/// A content and its bytes, made once as it is written: a read is checked against a slice of them.
#[derive(Clone)]
pub(super) struct Version {
    step: usize,
    content: Content,
    bytes: Bytes,
}

impl Version {
    fn of(step: usize, content: Content) -> Self {
        let bytes = SeededBytes::new(content.id).over(0..content.size).into();
        Self {
            step,
            content,
            bytes,
        }
    }

    pub(super) fn step(&self) -> usize {
        self.step
    }

    pub(super) fn content(&self) -> Content {
        self.content
    }

    pub(super) fn bytes(&self) -> &Bytes {
        &self.bytes
    }
}

impl fmt::Debug for Version {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.content.fmt(f)
    }
}

#[derive(PartialEq, Eq)]
pub(super) enum Answer {
    Bytes {
        size: u64,
        range: Range<u64>,
        bytes: Bytes,
        e_tag: Option<String>,
    },
    StreamPrecondition {
        prefix: Bytes,
        size: u64,
        range: Range<u64>,
        e_tag: Option<String>,
    },
    NotFound,
    InvalidRange,
    Other,
}

impl Answer {
    pub(super) fn e_tag(&self) -> Option<&str> {
        match self {
            Self::Bytes { e_tag, .. } | Self::StreamPrecondition { e_tag, .. } => e_tag.as_deref(),
            _ => None,
        }
    }

    /// Whether `version` read over `asked` answers this.
    fn is_of(&self, version: &Version, tagged: bool, asked: Option<&GetRange>) -> bool {
        let size = version.content.size;
        let range = match asked {
            None => Ok(0..size),
            Some(asked) => asked.as_range(size),
        };
        match (self, range) {
            (
                Self::Bytes {
                    size: reported,
                    range,
                    bytes,
                    e_tag,
                },
                Ok(expected),
            ) => {
                e_tag.is_some() == tagged
                    && *reported == size
                    && *range == expected
                    && version.bytes[range.start as usize..range.end as usize] == bytes[..]
            }
            (
                Self::StreamPrecondition {
                    prefix,
                    size: reported,
                    range,
                    e_tag: Some(_),
                },
                Ok(expected),
            ) => {
                tagged
                    && *reported == size
                    && *range == expected
                    && !prefix.is_empty()
                    && (prefix.len() as u64).is_multiple_of(32 * BLOCK_SIZE_U64)
                    && (prefix.len() as u64) < range.end - range.start
                    && version.bytes[range.start as usize..].starts_with(prefix)
            }
            (Self::InvalidRange, Err(_)) => true,
            _ => false,
        }
    }
}

impl fmt::Debug for Answer {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Bytes {
                size,
                range,
                bytes,
                e_tag,
            } => f
                .debug_struct("Bytes")
                .field("size", size)
                .field("range", range)
                .field("e_tag", e_tag)
                .field("head", &&bytes[..bytes.len().min(16)])
                .finish(),
            Self::StreamPrecondition {
                size,
                range,
                e_tag,
                prefix,
            } => f
                .debug_struct("StreamPrecondition")
                .field("prefix_len", &prefix.len())
                .field("size", size)
                .field("range", range)
                .field("e_tag", e_tag)
                .finish(),
            Self::NotFound => f.write_str("NotFound"),
            Self::InvalidRange => f.write_str("InvalidRange"),
            Self::Other => f.write_str("Other"),
        }
    }
}

/// Each file's versions, by the step that wrote them; step 0 is the start, before any.
#[derive(Debug, Default)]
pub(super) struct Model {
    files: [Vec<Written>; Model::FILES],
    retired_before: [usize; Model::FILES],
    other_logs: BTreeMap<Vec<usize>, [usize; Model::FILES]>,
    next_id: u64,
}

#[derive(Clone, Debug)]
struct Written {
    step: usize,
    version: Option<Version>,
    tagged: bool,
}

#[derive(Clone, Copy, Debug)]
pub(super) struct ReadBounds {
    pub(super) started: usize,
    pub(super) completed: usize,
    pub(super) since: usize,
    pub(super) retired: usize,
}

impl Model {
    pub(super) const FILES: usize = 4;

    pub(super) fn write(&mut self, file: usize, step: usize, size: Option<u64>) -> Option<Version> {
        self.write_with_tag(file, step, size, true)
    }

    pub(super) fn write_untagged(&mut self, file: usize, step: usize, size: u64) -> Version {
        self.write_with_tag(file, step, Some(size), false)
            .expect("Some(size) produces a Version")
    }

    fn write_with_tag(
        &mut self,
        file: usize,
        step: usize,
        size: Option<u64>,
        tagged: bool,
    ) -> Option<Version> {
        let version = size.map(|size| {
            self.next_id += 1;
            Version::of(
                step,
                Content {
                    id: self.next_id,
                    size,
                },
            )
        });
        let written = Written {
            step,
            version: version.clone(),
            tagged,
        };
        self.files[file].push(written);
        version
    }

    pub(super) fn copy_from(&mut self, from: usize, to: usize, step: usize) -> Option<Version> {
        let source = self.files[from].last()?.version.as_ref()?;
        let copied = Version {
            step,
            content: source.content,
            bytes: source.bytes.clone(),
        };
        self.files[to].push(Written {
            step,
            version: Some(copied.clone()),
            tagged: true,
        });
        Some(copied)
    }

    pub(super) fn current_steps(&self) -> [usize; Self::FILES] {
        self.steps_at(usize::MAX)
    }

    pub(super) fn steps_at(&self, step: usize) -> [usize; Self::FILES] {
        std::array::from_fn(|file| {
            self.files[file]
                .iter()
                .rev()
                .find(|w| w.step <= step)
                .map_or(0, |w| w.step)
        })
    }

    // An invalidation does not change the backing object. A refill can fetch the
    // version at entry or any later write, even if that write finishes before Join.
    pub(super) fn invalidation_floors(
        current: [usize; Self::FILES],
        affected: [bool; Self::FILES],
    ) -> [usize; Self::FILES] {
        std::array::from_fn(|i| if affected[i] { current[i] } else { 0 })
    }

    pub(super) fn retire(&mut self, floors: [usize; Self::FILES]) {
        for (floor, new) in self.retired_before.iter_mut().zip(floors) {
            *floor = (*floor).max(new);
        }
    }

    pub(super) fn move_files(&mut self, old: &[usize], next: &[usize]) {
        if old == next {
            return;
        }
        self.other_logs.insert(old.to_vec(), self.retired_before);
        self.retired_before = self.other_logs.remove(next).unwrap_or_default();
        // A new claim on even one disk file invalidates its previous log.
        self.other_logs
            .retain(|files, _| files.iter().all(|file| !next.contains(file)));
    }

    pub(super) fn reboot(&mut self) {
        self.other_logs.clear();
    }

    pub(super) fn floor(&self, file: usize) -> usize {
        self.retired_before[file]
    }

    pub(super) fn check_size(&self, file: usize, floor_at_start: usize, pending: usize, size: u64) {
        let floor = floor_at_start.max(pending);
        assert!(
            self.files[file]
                .iter()
                .any(|w| w.step >= floor && w.content().is_some_and(|c| c.size == size)),
            "known size {size} of file {file} predates floor {floor}: {:?}",
            self.files[file]
        );
    }

    pub(super) fn tagged_step(&self, file: usize) -> Option<usize> {
        self.tagged_step_at(file, usize::MAX)
    }

    pub(super) fn tagged_step_at(&self, file: usize, step: usize) -> Option<usize> {
        let last = self.files[file].iter().rev().find(|w| w.step <= step)?;
        last.version
            .as_ref()
            .filter(|_| last.tagged)
            .map(Version::step)
    }

    pub(super) fn current(&self, file: usize) -> Option<Content> {
        self.files[file].last()?.content()
    }

    /// The version at the start and each replacement before the read ends.
    pub(super) fn contents_during(
        &self,
        file: usize,
        started: usize,
        through: usize,
    ) -> impl Iterator<Item = Content> {
        let versions = &self.files[file];
        let first = versions
            .partition_point(|w| w.step <= started)
            .saturating_sub(1);
        versions[first..]
            .iter()
            .take_while(move |w| w.step <= through)
            .filter_map(Written::content)
    }

    /// The blocks of the largest version of `file` written so far.
    pub(super) fn most_blocks(&self, file: usize) -> u64 {
        (self.files[file].iter())
            .filter_map(Written::content)
            .map(|content| content.size.div_ceil(BLOCK_SIZE_U64))
            .max()
            .unwrap_or(0)
    }

    fn needs_refresh(asked: Option<&GetRange>, size: u64) -> bool {
        match asked {
            Some(GetRange::Bounded(range)) => !range.is_empty() && range.end > size,
            Some(GetRange::Offset(start)) => *start >= size,
            Some(GetRange::Suffix(n)) => *n > size || size == 0,
            None => false,
        }
    }

    #[cfg(test)]
    #[allow(clippy::too_many_arguments)]
    pub(super) fn allows(
        &self,
        file: usize,
        built: usize,
        witnessed: usize,
        started: usize,
        asked: Option<&GetRange>,
        answer: &Answer,
        observed_step: Option<usize>,
    ) -> bool {
        self.witnessed_step(
            file,
            built,
            witnessed,
            started,
            asked,
            answer,
            observed_step,
        )
        .is_some()
    }

    #[cfg(test)]
    #[allow(clippy::too_many_arguments)]
    pub(super) fn witnessed_step(
        &self,
        file: usize,
        built: usize,
        witnessed: usize,
        started: usize,
        asked: Option<&GetRange>,
        answer: &Answer,
        observed_step: Option<usize>,
    ) -> Option<usize> {
        self.check_read(
            file,
            ReadBounds {
                started,
                completed: usize::MAX,
                since: built.max(witnessed),
                retired: self.floor(file),
            },
            asked,
            answer,
            observed_step,
        )
    }

    /// The first eligible write that explains the headers and all delivered bytes.
    pub(super) fn check_read(
        &self,
        file: usize,
        bounds: ReadBounds,
        asked: Option<&GetRange>,
        answer: &Answer,
        observed_step: Option<usize>,
    ) -> Option<usize> {
        let versions = &self.files[file];
        let versions = &versions[..versions.partition_point(|w| w.step <= bounds.completed)];
        let current_at = |step: usize| versions.iter().rposition(|written| written.step <= step);
        let at_start = current_at(bounds.started);
        if *answer == Answer::NotFound {
            return match at_start {
                None => Some(0),
                Some(at) => versions[at..]
                    .iter()
                    .find(|written| written.version.is_none())
                    .map(|written| written.step),
            };
        }
        let since_floor = current_at(bounds.since).unwrap_or(0);
        // A local metadata hit can answer an empty range without the owner.
        let delivered = matches!(answer, Answer::Bytes { bytes, .. } if !bytes.is_empty())
            || matches!(answer, Answer::StreamPrecondition { .. });
        versions
            .iter()
            .enumerate()
            .skip(since_floor)
            .find(|&(index, written)| {
                if delivered && written.step < bounds.retired {
                    return false;
                }
                // Only a later write or delete can invalidate the first window's ETag.
                (!matches!(answer, Answer::StreamPrecondition { .. }) || index + 1 < versions.len())
                    && written.matches_read(index, at_start, asked, answer, observed_step)
            })
            .map(|(_, written)| written.step)
    }

    /// Return the file only if it has one write and no other file shares its content.
    pub(super) fn single_write_file(&self, content: Content) -> Option<usize> {
        let mut matching = self
            .files
            .iter()
            .enumerate()
            .filter(|(_, writes)| writes.iter().any(|write| write.content() == Some(content)));
        let (file, writes) = matching.next()?;
        (writes.len() == 1 && matching.next().is_none()).then_some(file)
    }
}

impl Written {
    fn content(&self) -> Option<Content> {
        self.version.as_ref().map(Version::content)
    }

    fn matches_read(
        &self,
        index: usize,
        at_start: Option<usize>,
        asked: Option<&GetRange>,
        answer: &Answer,
        observed_step: Option<usize>,
    ) -> bool {
        let Some(version) = &self.version else {
            return false;
        };
        let needs_refresh = !self.tagged || Model::needs_refresh(asked, version.content.size);
        (!needs_refresh || index >= at_start.unwrap_or(0))
            && observed_step.is_none_or(|step| self.step == step)
            && answer.is_of(version, self.tagged, asked)
    }
}
