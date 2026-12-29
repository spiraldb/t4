use std::collections::{HashMap, HashSet};
use std::ops::Range;

use crate::{ByteRange, FileName, FileSize, ObjectContent, ReadOutcome, ReadRequest};

/// A superseded object version (and its optional ETag) overwritten behind the cache's back.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StaleVersion {
    content: ObjectContent,
    e_tag: Option<String>,
}

impl StaleVersion {
    pub fn content(&self) -> ObjectContent {
        self.content
    }

    pub fn e_tag(&self) -> Option<&str> {
        self.e_tag.as_deref()
    }
}

/// Version history for a single logical file inside [`ReferenceStore`].
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct FileState {
    current: Option<ObjectContent>,
    current_etag: Option<String>,
    /// Whether `current` may have been observed and cached by `KnownFiles` in the active cache
    /// instance. Only observed versions become `stale` when overwritten behind the cache's back.
    observed_by_cache: bool,
    /// Versions (with their optional ETags) overwritten behind the cache's back since the cache
    /// last forgot this path or witnessed a newer version: an un-invalidated `KnownFiles` entry
    /// may still serve them.
    stale: Vec<StaleVersion>,
    /// Every `(e_tag, size)` ever bound on this logical file.
    known_versions: HashSet<(String, u64)>,
    /// Per-log-slot local retirements across same-boot restarts; switching to a distinct disk
    /// file-set (`log_slot`) isolates retirements that never touched that log, while a new store
    /// observation clears the retirement across all slots.
    locally_retired_by_slot: HashMap<u64, HashSet<(String, u64)>>,
}

impl FileState {
    pub fn current(&self) -> Option<ObjectContent> {
        self.current
    }

    pub fn current_etag(&self) -> Option<&str> {
        self.current_etag.as_deref()
    }

    pub fn is_observed_by_cache(&self) -> bool {
        self.observed_by_cache
    }

    pub fn is_locally_retired_on(&self, log_slot: u64, e_tag: &str, size: u64) -> bool {
        self.locally_retired_by_slot
            .get(&log_slot)
            .is_some_and(|retired| retired.contains(&(e_tag.to_owned(), size)))
    }

    pub fn stale(&self) -> &[StaleVersion] {
        &self.stale
    }

    fn forget_cached(&mut self) {
        self.stale.clear();
        self.observed_by_cache = false;
    }

    fn retire_local_on(&mut self, log_slot: u64, rejected_tag: Option<&str>) {
        if let Some(tag) = rejected_tag {
            self.stale.retain(|old| old.e_tag() != Some(tag));
        } else {
            self.forget_cached();
        }
        let retired = self
            .known_versions
            .iter()
            .filter(|(tag, _)| rejected_tag.is_none_or(|rejected| tag == rejected));
        self.locally_retired_by_slot
            .entry(log_slot)
            .or_default()
            .extend(retired.cloned());
    }

    pub fn stale_etags(&self) -> impl Iterator<Item = &str> + '_ {
        self.stale.iter().filter_map(StaleVersion::e_tag)
    }

    /// All versions (including `None` if currently deleted) that a path-based read through
    /// `T4Caching` is permitted to observe.
    pub fn readable(&self) -> impl Iterator<Item = Option<ObjectContent>> + '_ {
        std::iter::once(self.current).chain(self.stale.iter().map(|v| Some(v.content)))
    }

    /// All versions (including `None` if currently deleted) that an unconditional path-based read
    /// of `range` through `T4Caching` is permitted to observe.
    ///
    /// Stale versions whose length is crossed or exceeded by `range` are excluded because
    /// unconditional reads refresh from the backing store instead of returning a stale clamped
    /// prefix or stale out-of-bounds error.
    pub fn readable_for<'a>(
        &'a self,
        range: &'a ByteRange,
    ) -> impl Iterator<Item = Option<ObjectContent>> + 'a {
        std::iter::once(self.current).chain(
            self.stale
                .iter()
                .filter(|v| !range.crosses_eof(v.content.size()))
                .map(|v| Some(v.content)),
        )
    }

    /// Prefer an externally superseded version. Otherwise use a real retired tag when possible.
    pub fn stale_hint(&self) -> Option<(&str, u64)> {
        self.stale
            .iter()
            .rev()
            .find_map(|old| Some((old.e_tag()?, old.content.size())))
            .or_else(|| {
                self.known_versions
                    .iter()
                    .filter(|(tag, _)| Some(tag.as_str()) != self.current_etag())
                    .max()
                    .map(|(tag, size)| (tag.as_str(), *size))
            })
    }

    /// One version must explain every span. A crossing at any EOF forces a refresh.
    pub fn readable_for_spans<'a>(
        &'a self,
        spans: &'a [Range<u64>],
    ) -> impl Iterator<Item = Option<ObjectContent>> + 'a {
        std::iter::once(self.current).chain(
            self.stale
                .iter()
                .filter(move |v| {
                    spans
                        .iter()
                        .all(|span| !ByteRange::Bounded(span.clone()).crosses_eof(v.content.size()))
                })
                .map(|v| Some(v.content)),
        )
    }

    /// All ETags that a newly opened handle on this file is permitted to carry.
    pub fn readable_etags(&self) -> impl Iterator<Item = &str> + '_ {
        self.current_etag
            .as_deref()
            .into_iter()
            .chain(self.stale_etags())
    }
}

/// Pure-Rust versioned object-store oracle tracking adapter writes, external writes, restarts,
/// ETag bindings, and pinned handle coherence.
#[derive(Clone, Debug, Default)]
pub struct ReferenceStore {
    files: [FileState; FileName::COUNT],
    next_content_id: u64,
    active_log_slot: u64,
    /// Every committed version ever observed in the backing store, keyed by `(path, e_tag)`.
    versions: HashMap<(String, String), ObjectContent>,
}

impl ReferenceStore {
    pub fn new() -> Self {
        Self::default()
    }

    /// Creates an oracle scoped initially to persistence `log_slot`.
    pub fn with_log_slot(log_slot: u64) -> Self {
        Self {
            active_log_slot: log_slot,
            ..Self::default()
        }
    }

    /// Allocates a fresh unique [`ObjectContent`] with the given size.
    pub fn next_content(&mut self, size: FileSize) -> ObjectContent {
        self.next_content_id += 1;
        ObjectContent::new(self.next_content_id, size.bytes())
    }

    pub fn file(&self, file: FileName) -> &FileState {
        &self.files[file.index()]
    }

    pub fn files(&self) -> impl Iterator<Item = (FileName, &FileState)> {
        self.files
            .iter()
            .enumerate()
            .map(|(index, state)| (FileName::new(index), state))
    }

    /// Records a write performed through `T4Caching`: invalidates all stale versions and ETags
    /// for `file` and marks prior versions as locally retired on the active log slot until
    /// re-established in the backing store.
    pub fn write_through(&mut self, file: FileName, content: Option<ObjectContent>) {
        let log_slot = self.active_log_slot;
        let state = &mut self.files[file.index()];
        state.retire_local_on(log_slot, None);
        state.current = content;
        state.current_etag = None;
    }

    /// Records a write performed directly against the backing store behind `T4Caching`'s back:
    /// an already-observed version remains readable until the cache forgets the path, witnesses
    /// a newer version, or restarts, whereas an unobserved version was never cached in `KnownFiles`.
    pub fn write_behind(&mut self, file: FileName, content: Option<ObjectContent>) {
        let state = &mut self.files[file.index()];
        let was_observed = std::mem::replace(&mut state.observed_by_cache, false);
        let overwritten = std::mem::replace(&mut state.current, content);
        let overwritten_etag = state.current_etag.take();
        if was_observed && let Some(content) = overwritten {
            state.stale.push(StaleVersion {
                content,
                e_tag: overwritten_etag,
            });
        }
    }

    /// Marks `file`'s current version (if any) as potentially observed in `KnownFiles` (for
    /// example after a partial/cancelled read or an ambiguous `get_range`).
    pub fn mark_observed(&mut self, file: FileName) {
        let state = &mut self.files[file.index()];
        if state.current.is_some() {
            state.observed_by_cache = true;
        }
    }

    /// A single-path read with metadata can install the current version in `KnownFiles`.
    pub fn observe_refresh(&mut self, file: FileName, observed_etag: &str) {
        self.observe_metadata(file, observed_etag, true);
    }

    /// A 304 preserves compatible metadata but cannot install an absent entry in `KnownFiles`.
    pub fn observe_not_modified(&mut self, file: FileName, observed_etag: &str) {
        self.retire_superseded(file, observed_etag, true);
    }

    /// A LIST entry must retire contradicted blocks only if the observation fence cannot reject it.
    pub fn observe_listed_refresh(
        &mut self,
        file: FileName,
        observed_etag: &str,
        retires_blocks: bool,
    ) {
        self.observe_metadata(file, observed_etag, retires_blocks);
    }

    fn observe_metadata(&mut self, file: FileName, observed_etag: &str, retires_blocks: bool) {
        if self.file(file).current_etag() == Some(observed_etag) {
            self.mark_observed(file);
        }
        self.retire_superseded(file, observed_etag, retires_blocks);
    }

    fn retire_superseded(&mut self, file: FileName, observed_etag: &str, retires_blocks: bool) {
        let log_slot = self.active_log_slot;
        let state = &mut self.files[file.index()];
        if state.current_etag.as_deref() == Some(observed_etag) {
            state.stale.clear();
            if retires_blocks {
                let retired = state
                    .known_versions
                    .iter()
                    .filter(|(tag, _)| tag != observed_etag)
                    .cloned();
                state
                    .locally_retired_by_slot
                    .entry(log_slot)
                    .or_default()
                    .extend(retired);
            }
        } else if let Some(pos) = state
            .stale
            .iter()
            .rposition(|version| version.e_tag() == Some(observed_etag))
        {
            let drained = state.stale.drain(..pos);
            if retires_blocks {
                let retired = drained.filter_map(|old| {
                    let tag = old.e_tag?;
                    (tag != observed_etag).then_some((tag, old.content.size()))
                });
                state
                    .locally_retired_by_slot
                    .entry(log_slot)
                    .or_default()
                    .extend(retired);
            }
        }
    }

    /// A failed single-tag If-Match rules out only the requested tag.
    pub fn observe_precondition(&mut self, file: FileName, tag: &str) {
        self.files[file.index()].retire_local_on(self.active_log_slot, Some(tag));
    }

    /// A pinned GET can expose a rejected tag or a missing path on a cache miss.
    pub fn observe_pinned_error<B>(&mut self, file: FileName, tag: &str, outcome: &ReadOutcome<B>) {
        match outcome {
            ReadOutcome::Precondition => self.observe_precondition(file, tag),
            ReadOutcome::NotFound => self.observe_not_found(file),
            _ => {}
        }
    }

    /// A missing path retires all local blocks. The version history still identifies caller bytes.
    pub fn observe_not_found(&mut self, file: FileName) {
        let state = &mut self.files[file.index()];
        if state.current.is_none() {
            state.retire_local_on(self.active_log_slot, None);
        }
    }

    /// Retires stale versions when a path-based read without returned metadata (such as
    /// `get_range`) either returns bytes that unambiguously witness `current` or fails with
    /// `InvalidRange` on a range crossing every stale version's EOF.
    pub fn observe_unambiguous_path_read<B: AsRef<[u8]>>(
        &mut self,
        request: &ReadRequest,
        outcome: &ReadOutcome<B>,
    ) {
        let state = &mut self.files[request.file().index()];
        let Some(current) = state.current else {
            return;
        };
        if !outcome.matches(Some(current), request.range()) {
            return;
        }
        state.observed_by_cache = true;
        match outcome {
            ReadOutcome::Bytes { .. } => {
                if !state.stale.iter().any(|stale| {
                    !request.range().crosses_eof(stale.content.size())
                        && outcome.matches(Some(stale.content), request.range())
                }) {
                    state.stale.clear();
                }
            }
            ReadOutcome::InvalidRange
                if state
                    .stale
                    .iter()
                    .all(|stale| request.range().crosses_eof(stale.content.size())) =>
            {
                state.stale.clear();
            }
            _ => {}
        }
    }

    fn forget_local(&mut self, file: FileName) {
        self.files[file.index()].forget_cached();
    }

    /// Applies an adapter `copy(from, to)` and reports whether `succeeded` matches the model.
    ///
    /// Regardless of whether `from` existed, `T4Caching` forgets `to`. When `from` existed, `to`
    /// receives a fresh ETag in the backing store even if its [`ObjectContent`] is unchanged.
    pub fn apply_copy(&mut self, from: FileName, to: FileName, succeeded: bool) -> bool {
        let source = self.file(from).current();
        let expected_ok = source.is_some();
        if let Some(content) = source {
            self.write_through(to, Some(content));
        } else {
            self.observe_not_found(from);
            self.forget_local(to);
        }
        succeeded == expected_ok
    }

    /// Applies an adapter `rename(from, to)` and reports whether `succeeded` matches the model.
    ///
    /// Models copy-then-delete semantics where `T4Caching` forgets both `from` and `to`.
    pub fn apply_rename(&mut self, from: FileName, to: FileName, succeeded: bool) -> bool {
        let matches = self.apply_copy(from, to, succeeded);
        if self.file(from).current().is_some() {
            self.write_through(from, None);
        }
        matches
    }

    /// A same-boot restart drops observations while preserving retirements on the active log slot.
    pub fn restart(&mut self) {
        self.restart_on(self.active_log_slot);
    }

    /// Rebuilds the cache attached to `log_slot`, dropping in-memory observations and scoping
    /// local-retirement checks to `log_slot`.
    pub fn restart_on(&mut self, log_slot: u64) {
        self.active_log_slot = log_slot;
        for state in &mut self.files {
            state.forget_cached();
        }
    }

    /// Associates the backing store's `e_tag` with `file`'s currently committed version.
    ///
    /// If `(e_tag, size)` was previously retired by a local mutation and is now re-established in
    /// the backing store, clears its local retirement entry across every log slot.
    pub fn bind_current_etag(&mut self, file: FileName, e_tag: impl Into<String>) {
        let e_tag = e_tag.into();
        if let Some(content) = self.files[file.index()].current {
            self.versions
                .insert((file.path_str(), e_tag.clone()), content);
            let state = &mut self.files[file.index()];
            let key = (e_tag.clone(), content.size());
            state.known_versions.insert(key.clone());
            for retired in state.locally_retired_by_slot.values_mut() {
                retired.remove(&key);
            }
            state.current_etag = Some(e_tag);
        }
    }

    /// Explicitly records a `(path, e_tag) -> content` version binding (useful for arbitrary paths
    /// or `RemoteCache` tests).
    pub fn record_version(
        &mut self,
        path: impl Into<String>,
        e_tag: impl Into<String>,
        content: ObjectContent,
    ) {
        self.versions.insert((path.into(), e_tag.into()), content);
    }

    /// Looks up the [`ObjectContent`] committed under `(path, e_tag)`.
    pub fn version(&self, path: &str, e_tag: &str) -> Option<ObjectContent> {
        self.versions
            .get(&(path.to_owned(), e_tag.to_owned()))
            .copied()
    }

    /// Computes expected bytes for a persisted `(path, e_tag, size, range)` tuple, used by
    /// `T4Caching::check_what_a_kill_keeps`.
    pub fn expected_version_bytes(
        &self,
        path: &[u8],
        e_tag: &str,
        size: u64,
        range: Range<u64>,
    ) -> Option<Vec<u8>> {
        let path = std::str::from_utf8(path).ok()?;
        if let Some(file) = FileName::from_path_str(path)
            && self
                .file(file)
                .is_locally_retired_on(self.active_log_slot, e_tag, size)
        {
            return None;
        }
        let content = self.version(path, e_tag)?;
        (content.size() == size).then(|| content.bytes(range))
    }

    /// Returns whether `size` is a valid `head` answer for `file`.
    pub fn allows_head_size(&self, file: FileName, size: Option<u64>) -> bool {
        self.file(file)
            .readable()
            .any(|content| content.map(ObjectContent::size) == size)
    }

    /// Returns whether `outcome` is an allowed answer for a path-based read (`get` / `get_opts` /
    /// `get_range`) of `request`.
    pub fn allows_path_read<B: AsRef<[u8]>>(
        &self,
        request: &ReadRequest,
        outcome: &ReadOutcome<B>,
    ) -> bool {
        self.file(request.file())
            .readable_for(request.range())
            .any(|content| outcome.matches(content, request.range()))
    }

    /// Returns whether `e_tag` is a permitted version for a newly opened handle on `file` (via
    /// `open` or `open_listed`).
    pub fn allows_opened_etag(&self, file: FileName, e_tag: &str) -> bool {
        self.version(&file.path_str(), e_tag).is_some()
            && self
                .file(file)
                .readable_etags()
                .any(|allowed| allowed == e_tag)
    }

    /// Returns whether `outcome` is an allowed answer for a read through a `FileHandle` pinned to
    /// `(file, e_tag)`.
    ///
    /// A pinned handle may never return bytes from a different version. Out-of-bounds or inverted
    /// ranges fail with `InvalidRange` against the pinned version's size. When `e_tag` was retired
    /// by a local adapter mutation and not re-established in the backing store, cached hits are
    /// rejected and the read must fail with `Precondition` or `NotFound`. When `e_tag` is still
    /// current in the backing store, valid ranges must match that version's bytes; after an
    /// external overwrite or delete, valid ranges may either return the pinned version's cached
    /// bytes or fail with `Precondition` / `NotFound`.
    pub fn allows_pinned_read<B: AsRef<[u8]>>(
        &self,
        file: FileName,
        e_tag: &str,
        range: &ByteRange,
        outcome: &ReadOutcome<B>,
    ) -> bool {
        let Some(pinned) = self.version(&file.path_str(), e_tag) else {
            return false;
        };
        let state = self.file(file);
        let retired = state.is_locally_retired_on(self.active_log_slot, e_tag, pinned.size());
        if matches!(outcome, ReadOutcome::Bytes { .. }) {
            return !retired && outcome.matches(Some(pinned), range);
        }
        let still_current = !retired
            && state.current_etag() == Some(e_tag)
            && state.current().map(ObjectContent::size) == Some(pinned.size());
        outcome.allows_pinned_error(range, pinned.size(), still_current)
    }

    /// Returns whether `bytes` is an allowed result of `FileHandle::try_read_memory` on a handle
    /// pinned to `(file, e_tag)`.
    ///
    /// `None` is always allowed (miss, evicted, locally retired, or invalid range); `Some(bytes)`
    /// is rejected if `(e_tag, size)` was locally retired and not re-established, and otherwise
    /// must match the clamped non-empty range of the pinned version.
    pub fn allows_pinned_memory_hit(
        &self,
        file: FileName,
        e_tag: &str,
        range: Range<u64>,
        bytes: Option<&[u8]>,
    ) -> bool {
        let Some(actual) = bytes else {
            return true;
        };
        let Some(pinned) = self.version(&file.path_str(), e_tag) else {
            return false;
        };
        if self
            .file(file)
            .is_locally_retired_on(self.active_log_slot, e_tag, pinned.size())
        {
            return false;
        }
        let Some(resolved) = ByteRange::Bounded(range).resolve(pinned.size()) else {
            return false;
        };
        !resolved.is_empty() && actual == pinned.bytes(resolved)
    }
}
