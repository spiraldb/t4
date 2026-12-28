//! What a read may answer. A process's cache trusts the first version of a path it heard, so a
//! read may answer any version current since the process was built (`doc/03-cache.md`,
//! decision 11); a path's absence is never remembered, so only a read that ran while the file was
//! gone may fail.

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
    NotFound,
    InvalidRange,
    Other,
}

impl Answer {
    pub(super) fn e_tag(&self) -> Option<&str> {
        match self {
            Self::Bytes { e_tag, .. } => e_tag.as_deref(),
            _ => None,
        }
    }

    /// Whether `version` read over `asked` answers this.
    fn is_of(&self, version: Option<&Version>, asked: Option<&GetRange>) -> bool {
        let Some(version) = version else {
            return *self == Self::NotFound;
        };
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
                    ..
                },
                Ok(expected),
            ) => {
                *reported == size
                    && *range == expected
                    && version.bytes[range.start as usize..range.end as usize] == bytes[..]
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
}

impl Model {
    pub(super) const FILES: usize = 4;

    pub(super) fn write(&mut self, file: usize, step: usize, size: Option<u64>) -> Option<Version> {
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
        };
        self.files[file].push(written);
        version
    }

    pub(super) fn current_steps(&self) -> [usize; Self::FILES] {
        std::array::from_fn(|file| self.files[file].last().map_or(0, |w| w.step))
    }

    pub(super) fn retire(&mut self, floors: [usize; Self::FILES]) {
        for (floor, new) in self.retired_before.iter_mut().zip(floors) {
            *floor = (*floor).max(new);
        }
    }

    pub(super) fn abandon(&mut self) {
        self.retired_before.fill(0);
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

    pub(super) fn current(&self, file: usize) -> Option<Content> {
        self.files[file].last()?.content()
    }

    /// The blocks of the largest version of `file` written so far.
    pub(super) fn most_blocks(&self, file: usize) -> u64 {
        (self.files[file].iter())
            .filter_map(Written::content)
            .map(|content| content.size.div_ceil(BLOCK_SIZE_U64))
            .max()
            .unwrap_or(0)
    }

    /// What a read that started at `started`, by a process built at `built` that has already
    /// witnessed version step `witnessed` for `file`, may answer.
    #[allow(clippy::too_many_arguments)]
    pub(super) fn allows(
        &self,
        file: usize,
        built: usize,
        witnessed: usize,
        started: usize,
        asked: Option<&GetRange>,
        answer: &Answer,
        observed_content: Option<Content>,
    ) -> bool {
        let versions = &self.files[file];
        // The version current at a step is the last written by then: none before the first.
        let current_at = |step: usize| versions.iter().rposition(|written| written.step <= step);
        let floor_step = built.max(witnessed);
        let since_floor = current_at(floor_step).unwrap_or(0);
        // A range past a cached EOF forces a refresh. Only a version current
        // during the read can justify a short result or a range error.
        let at_start = current_at(started);
        let known = versions
            .iter()
            .enumerate()
            .skip(since_floor)
            .any(|(index, written)| {
                let Some(version) = &written.version else {
                    return false;
                };
                let size = version.content.size;
                let needs_refresh = match asked {
                    Some(GetRange::Bounded(range)) => !range.is_empty() && range.end > size,
                    Some(GetRange::Offset(start)) => *start >= size,
                    _ => false,
                };
                (!needs_refresh || index >= at_start.unwrap_or(0))
                    && observed_content.is_none_or(|content| content == version.content())
                    && answer.is_of(Some(version), asked)
            });
        let gone = match at_start {
            None => true,
            Some(at) => versions[at..]
                .iter()
                .any(|written| written.version.is_none()),
        };
        known || (gone && answer.is_of(None, asked))
    }

    /// Returns the minimum write step witnessed by a completed path read, if any.
    pub(super) fn witnessed_step(
        &self,
        file: usize,
        started: usize,
        answer: &Answer,
        observed_content: Option<Content>,
    ) -> Option<usize> {
        let versions = &self.files[file];
        if let Some(content) = observed_content {
            return versions
                .iter()
                .find(|written| written.content() == Some(content))
                .map(|written| written.step);
        }
        if *answer == Answer::NotFound {
            let current_at =
                |step: usize| versions.iter().rposition(|written| written.step <= step);
            return match current_at(started) {
                None => Some(0),
                Some(at) => versions[at..]
                    .iter()
                    .find(|written| written.version.is_none())
                    .map(|written| written.step),
            };
        }
        None
    }

    /// When `content` was written, if its file was written that once: the owner holds a path's
    /// one version, which a read of another version of the file replaces.
    pub(super) fn written_once(&self, content: Content) -> Option<usize> {
        let file = (self.files.iter()).find(|file| {
            file.iter()
                .any(|written| written.content() == Some(content))
        })?;
        match file.as_slice() {
            [written] => Some(written.step),
            _ => None,
        }
    }
}

impl Written {
    fn content(&self) -> Option<Content> {
        self.version.as_ref().map(Version::content)
    }
}
