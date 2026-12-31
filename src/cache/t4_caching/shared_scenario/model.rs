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
    fn is_invalid_get_range(error: &(dyn std::error::Error + 'static)) -> bool {
        fn has_cause<T: std::error::Error + 'static>(
            _: &T,
            mut current: Option<&(dyn std::error::Error + 'static)>,
        ) -> bool {
            while let Some(source) = current {
                if source.is::<T>() {
                    return true;
                }
                current = source.source();
            }
            false
        }
        let invalid = Range { start: 1, end: 0 };
        has_cause(
            &GetRange::Bounded(invalid).is_valid().unwrap_err(),
            Some(error),
        )
    }

    pub(super) fn classify_error(error: &object_store::Error) -> Self {
        match error {
            object_store::Error::NotFound { .. } => Answer::NotFound,
            object_store::Error::Generic { source, .. }
                if Self::is_invalid_get_range(&**source) =>
            {
                Answer::InvalidRange
            }
            _ => Answer::Other,
        }
    }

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

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Validator {
    Strong,
    Weak,
    Absent,
}

#[derive(Clone, Debug)]
struct Written {
    step: usize,
    version: Option<Version>,
    validator: Validator,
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
        self.write_with_tag(file, step, size, Validator::Strong)
    }

    pub(super) fn write_untagged(&mut self, file: usize, step: usize, size: u64) -> Version {
        self.write_with_tag(file, step, Some(size), Validator::Absent)
            .expect("Some(size) produces a Version")
    }

    pub(super) fn write_weak(&mut self, file: usize, step: usize, size: u64) -> Version {
        self.write_with_tag(file, step, Some(size), Validator::Weak)
            .unwrap()
    }

    fn write_with_tag(
        &mut self,
        file: usize,
        step: usize,
        size: Option<u64>,
        validator: Validator,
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
            validator,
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
            validator: Validator::Strong,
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
            .filter(|_| last.validator == Validator::Strong)
            .map(Version::step)
    }

    // A later strong write can hide an earlier full-path retirement before Join.
    pub(super) fn can_forget_path(&self, file: usize, started: usize, completed: usize) -> bool {
        self.tagged_step_at(file, started).is_none()
            || self.files[file].iter().any(|w| {
                (started..=completed).contains(&w.step)
                    && (w.version.is_none() || w.validator != Validator::Strong)
            })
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

    pub(super) fn check_absence(&self, file: usize, started: usize, completed: usize) {
        let bounds = ReadBounds {
            since: 0,
            retired: 0,
            started,
            completed,
        };
        assert!(
            self.check_read(file, bounds, None, &Answer::NotFound, None)
                .is_some()
        );
    }

    pub(super) fn check_unpinned(
        &self,
        file: usize,
        started: usize,
        completed: usize,
        span: &Range<u64>,
        result: &object_store::Result<Bytes>,
    ) {
        if matches!(result, Err(object_store::Error::NotFound { .. })) {
            return self.check_absence(file, started, completed);
        }
        assert!(
            self.contents_during(file, started, completed)
                .any(|v| match result {
                    Ok(bytes) =>
                        span.end <= v.size && *bytes == SeededBytes::new(v.id).over(span.clone()),
                    Err(object_store::Error::Precondition { .. }) =>
                        span.start < v.size && span.end > v.size,
                    Err(error) =>
                        span.start >= v.size
                            && Answer::classify_error(error) == Answer::InvalidRange,
                }),
            "invalid unpinned read of file {file} at {span:?}"
        );
    }

    pub(super) fn check_ranges(
        &self,
        file: usize,
        bounds: ReadBounds,
        gap: u64,
        result: &object_store::Result<Vec<Bytes>>,
        concurrent: bool,
    ) {
        if matches!(result, Err(object_store::Error::NotFound { .. })) {
            return self.check_absence(file, bounds.started, bounds.completed);
        }
        let witnessed = self.steps_at(bounds.since)[file];
        let current = self.steps_at(bounds.started)[file];
        let since = witnessed.max(bounds.retired);
        if matches!(result, Err(object_store::Error::Precondition { .. })) {
            assert!(
                self.contents_during(file, witnessed, bounds.completed)
                    .nth(1)
                    .is_some(),
                "get_ranges rejected a stationary version for file {file}, {bounds:?}"
            );
            return;
        }
        assert!(
            self.files[file].iter().any(|write| {
                let Some(v) = &write.version else {
                    return false;
                };
                match result {
                    Ok(parts) => {
                        (since..=bounds.completed).contains(&write.step)
                            && (write.validator == Validator::Strong || write.step >= current)
                            && gap < v.content.size
                            && parts.len() == 3
                            && parts[0] == v.bytes[gap as usize..=gap as usize]
                            && parts[1] == v.bytes[..1]
                            && parts[2] == parts[1]
                    }
                    Err(error) => {
                        // A refresh can join a sibling's HEAD from before the object grew.
                        let earliest = if concurrent { witnessed } else { current };
                        (earliest..=bounds.completed).contains(&write.step)
                            && gap >= v.content.size
                            && Answer::classify_error(error) == Answer::InvalidRange
                    }
                }
            }),
            "no single version explains get_ranges for file {file}, gap {gap}, {bounds:?}: {result:?}"
        );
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
        let needs_refresh = self.validator != Validator::Strong
            || Model::needs_refresh(asked, version.content.size);
        (!needs_refresh || index >= at_start.unwrap_or(0))
            && observed_step.is_none_or(|step| self.step == step)
            && answer.is_of(version, self.validator != Validator::Absent, asked)
    }
}
