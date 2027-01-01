use std::collections::HashMap;
use std::collections::HashSet;
use std::ops::Range;

use crate::ByteRange;
use crate::FileName;
use crate::FileSize;
use crate::ObjectContent;
use crate::ReadOutcome;
use crate::ReadRequest;

fn is_weak_etag(e_tag: &str) -> bool {
    e_tag.starts_with("W/")
}

/// A previous version or a LIST snapshot without the current tag.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StaleVersion {
    content: ObjectContent,
    second: i64,
    e_tag: Option<String>,
    version: Option<String>,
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
    current_second: i64,
    /// A strong tag can identify the same bytes across different LIST timestamps.
    min_meta_second: Option<i64>,
    current_etag: Option<String>,
    current_version: Option<String>,
    /// Whether `current` may have been observed and cached by `KnownFiles` in the active cache
    /// instance. Only observed versions become `stale` when overwritten behind the cache's back.
    observed_by_cache: bool,
    /// Earlier versions and incomplete LIST snapshots that `KnownFiles` can still serve.
    stale: Vec<StaleVersion>,
    /// A caller hint can authorize an If-Match hit without a verified path observation.
    listed_hint: Option<(String, u64)>,
    /// Every `(e_tag, size)` ever bound on this logical file.
    known_versions: HashSet<(String, u64)>,
    /// Each log retains its own retirement history across restarts.
    locally_retired_by_slot: HashMap<u64, HashSet<(String, u64)>>,
}

impl FileState {
    pub fn current(&self) -> Option<ObjectContent> {
        self.current
    }

    pub fn current_etag(&self) -> Option<&str> {
        self.current_etag.as_deref()
    }

    pub fn current_version(&self) -> Option<&str> {
        self.current_version.as_deref()
    }

    pub fn allows_meta_second(&self, second: i64) -> bool {
        self.min_meta_second.is_none_or(|min| second >= min)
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
        self.min_meta_second = None;
        self.stale.clear();
        self.listed_hint = None;
        self.observed_by_cache = false;
    }

    fn retire_local_on(&mut self, log_slot: u64, rejected_tag: Option<&str>) {
        if let Some(tag) = rejected_tag {
            self.stale.retain(|old| old.e_tag() != Some(tag));
            self.listed_hint.take_if(|(listed, _)| listed == tag);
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

    fn retire_except_current(&mut self, log_slot: u64) {
        self.stale.clear();
        self.retire_other_blocks(log_slot);
    }

    fn retire_other_blocks(&mut self, log_slot: u64) {
        self.listed_hint = None;
        // A version ID cannot authorize a cache block. Only a strong ETag can.
        let retired = self.known_versions.iter().filter(|(tag, size)| {
            Some(tag) != self.current_etag.as_ref()
                && !self
                    .stale
                    .iter()
                    .any(|old| old.e_tag.as_ref() == Some(tag) && old.content.size() == *size)
        });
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
        std::iter::once(self.current).chain(self.stale_for(range).map(|v| Some(v.content)))
    }

    fn stale_for<'a>(&'a self, range: &'a ByteRange) -> impl Iterator<Item = &'a StaleVersion> {
        // Untagged metadata can explain a local range error, but only tagged bytes can hit.
        self.stale.iter().filter(|v| {
            !range.crosses_eof(v.content.size())
                && (v.e_tag().is_some_and(|tag| !is_weak_etag(tag))
                    || range.resolve(v.content.size()).is_none())
        })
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
                    (v.e_tag().is_some_and(|tag| !is_weak_etag(tag))
                        || spans.iter().any(Range::is_empty))
                        && spans.iter().all(|span| {
                            !ByteRange::Bounded(span.clone()).crosses_eof(v.content.size())
                        })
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

    /// Retires the cached versions on the active log. The underlying object stays intact.
    pub fn invalidate(&mut self, file: FileName) {
        self.files[file.index()].retire_local_on(self.active_log_slot, None);
    }

    /// Retires all cached versions on the active log.
    pub fn invalidate_all(&mut self) {
        for file in &mut self.files {
            file.retire_local_on(self.active_log_slot, None);
        }
    }

    /// Records a write performed through `T4Caching`: invalidates all stale versions and ETags
    /// for `file` and marks prior versions as locally retired on the active log slot until
    /// re-established in the backing store.
    pub fn write_through(&mut self, file: FileName, content: Option<ObjectContent>) {
        self.invalidate(file);
        let state = &mut self.files[file.index()];
        state.current = content;
        state.current_second = 0;
        state.current_etag = None;
        state.current_version = None;
    }

    /// Records a write performed directly against the backing store behind `T4Caching`'s back:
    /// an already-observed version remains readable until the cache forgets the path, witnesses
    /// a newer version, or restarts, whereas an unobserved version was never cached in `KnownFiles`.
    pub fn write_behind(&mut self, file: FileName, content: Option<ObjectContent>) {
        let state = &mut self.files[file.index()];
        let was_observed = std::mem::replace(&mut state.observed_by_cache, false);
        let overwritten = std::mem::replace(&mut state.current, content);
        let second = std::mem::take(&mut state.current_second);
        let overwritten_etag = state.current_etag.take();
        let version = state.current_version.take();
        if was_observed && let Some(content) = overwritten {
            state.stale.push(StaleVersion {
                content,
                second,
                e_tag: overwritten_etag,
                version,
            });
        }
    }

    /// Marks `file`'s current version (if any) as potentially observed in `KnownFiles` (for
    /// example after a partial/cancelled read or an ambiguous `get_range`).
    pub fn mark_observed(&mut self, file: FileName) {
        let state = &mut self.files[file.index()];
        if let Some(current) = state.current {
            state.observed_by_cache = true;
            if let Some(tag) = &state.current_etag
                && let Some(retired) = state.locally_retired_by_slot.get_mut(&self.active_log_slot)
            {
                retired.remove(&(tag.clone(), current.size()));
            }
        }
    }

    /// A hint can replace a Listed entry. FIFO eviction can still force a store request.
    pub fn observe_open_listed_hint(&mut self, file: FileName, e_tag: Option<&str>, size: u64) {
        let state = &mut self.files[file.index()];
        state.listed_hint = e_tag
            .map(|tag| (tag.to_owned(), size))
            .filter(|key| state.known_versions.contains(key));
    }

    /// Verified metadata pins the size. A caller hint can serve only a nonempty range within EOF.
    pub fn allows_stale_if_match(&self, file: FileName, range: &ByteRange, tag: &str) -> bool {
        if is_weak_etag(tag) {
            return false;
        }
        let state = self.file(file);
        if let Some(old) = state.stale.iter().find(|old| old.e_tag() == Some(tag)) {
            return !state.is_locally_retired_on(self.active_log_slot, tag, old.content.size());
        }
        let Some((listed, size)) = &state.listed_hint else {
            return false;
        };
        listed == tag
            && state.current_etag() != Some(tag)
            && !state.is_locally_retired_on(self.active_log_slot, tag, *size)
            && !range.crosses_eof(*size)
            && range.resolve(*size).is_some_and(|span| !span.is_empty())
    }

    /// A version ID pins a span request but never serves as an ETag.
    pub fn bind_current_version(&mut self, file: FileName, version: Option<String>) {
        let state = &mut self.files[file.index()];
        assert!(state.current.is_some() && state.current_etag.is_none());
        state.current_version = version;
    }

    /// A HEAD or open can reuse stale metadata. Equal unversioned sizes are ambiguous.
    pub fn observe_open(
        &mut self,
        file: FileName,
        size: u64,
        tag: Option<&str>,
        version: Option<&str>,
    ) {
        if let Some(tag) = tag {
            assert!(version.is_none() && self.allows_opened_etag(file, tag));
            assert_eq!(
                self.version(&file.path_str(), tag).map(ObjectContent::size),
                Some(size)
            );
            self.observe_refresh(file, tag);
            return;
        }
        let state = self.file(file);
        let current = state.current_etag().is_none()
            && state.current_version() == version
            && state.current().map(ObjectContent::size) == Some(size);
        let stale = state.stale.iter().any(|old| {
            old.e_tag.is_none() && old.version.as_deref() == version && old.content.size() == size
        });
        assert!(
            current || stale,
            "unexpected untagged metadata for {file:?}: {state:?}"
        );
        if current {
            if stale {
                self.mark_observed(file);
            } else {
                self.observe_current(file, true);
            }
        }
    }

    /// A failed retry HEAD hides the failed span. Only its missing version leaves the history.
    pub fn observe_missing_version(&mut self, file: FileName, version: &str, spans: &[Range<u64>]) {
        let state = &mut self.files[file.index()];
        // Invalid spans fail before GET. A span past EOF first forces a fresh HEAD.
        let missing = state
            .stale
            .iter()
            .find(|old| old.version.as_deref() == Some(version));
        assert!(
            missing.is_some_and(|old| spans
                .iter()
                .all(|span| { !span.is_empty() && span.end <= old.content.size() })),
            "unexpected missing version {version} for {file:?} and {spans:?}"
        );
        state
            .stale
            .retain(|old| old.version.as_deref() != Some(version));
    }

    /// Current span bytes can match an unversioned snapshot with the same size and timestamp.
    /// A span past EOF forces a metadata refresh.
    pub fn observe_current_ranges(&mut self, file: FileName, spans: &[Range<u64>]) {
        let untagged = self.file(file).current_etag.is_none();
        self.observe_current_retaining(file, true, |old| {
            untagged
                && old.e_tag.is_none()
                && old.version.is_none()
                && spans.iter().all(|span| span.end <= old.content.size())
        });
    }

    // FIFO eviction can preserve blocks, but it removes the old path metadata.
    fn observe_list_second(&mut self, file: FileName) -> i64 {
        let state = &mut self.files[file.index()];
        let second = state.current_second;
        if state.current.is_some() {
            state.min_meta_second = state.min_meta_second.max(Some(second));
        }
        second
    }

    /// LIST returns the same validators as HEAD.
    pub fn observe_current_listed(&mut self, file: FileName, retires_blocks: bool) {
        if self.file(file).current_etag().is_some() {
            self.observe_list_second(file);
            self.observe_current(file, retires_blocks);
        } else {
            self.observe_untagged_list(file, retires_blocks);
        }
    }

    /// A same-size LIST can omit a verified tag or version.
    pub fn observe_untagged_list(&mut self, file: FileName, retires_blocks: bool) {
        let second = self.observe_list_second(file);
        let version = self.file(file).current_version.clone();
        self.observe_current_retaining(file, retires_blocks, |old| {
            if let Some(tag) = old.e_tag() {
                !is_weak_etag(tag)
                    && old.second == second
                    && (version.is_none() || old.version.is_none() || old.version == version)
            } else {
                version.is_none() && old.version.is_some() && old.second == second
            }
        });
        self.mark_omitted_tag(file);
    }

    /// An open can reuse LIST metadata even when a concurrent write fences other entries.
    pub fn mark_omitted_tag(&mut self, file: FileName) {
        let state = &mut self.files[file.index()];
        if let (Some(content), Some(_)) = (state.current, &state.current_etag) {
            let listed = StaleVersion {
                content,
                second: state.current_second,
                e_tag: None,
                version: state.current_version.clone(),
            };
            if !state.stale.contains(&listed) {
                state.stale.push(listed);
            }
        }
    }

    pub fn observe_current(&mut self, file: FileName, retires_blocks: bool) {
        self.observe_current_retaining(file, retires_blocks, |_| false);
    }

    fn observe_current_retaining(
        &mut self,
        file: FileName,
        retires_blocks: bool,
        compatible: impl Fn(&StaleVersion) -> bool,
    ) {
        self.mark_observed(file);
        let state = &mut self.files[file.index()];
        let size = state.current.map(ObjectContent::size);
        state
            .stale
            .retain(|old| Some(old.content.size()) == size && compatible(old));
        if retires_blocks {
            state.retire_other_blocks(self.active_log_slot);
        } else {
            state.listed_hint = None;
        }
    }

    /// A single-path read with metadata can install the current version in `KnownFiles`.
    pub fn observe_refresh(&mut self, file: FileName, observed_etag: &str) {
        if self.file(file).current_etag() == Some(observed_etag) {
            self.observe_current(file, true);
        } else {
            self.retire_superseded(file, observed_etag, true);
        }
    }

    /// A 304 can preserve compatible metadata only for a strong tag.
    pub fn observe_not_modified(&mut self, file: FileName, observed_etag: &str) {
        if is_weak_etag(observed_etag) {
            self.invalidate(file);
            return;
        }
        self.retire_superseded(file, observed_etag, true);
    }

    /// A LIST entry must retire contradicted blocks only if the observation fence cannot reject it.
    pub fn observe_listed_refresh(
        &mut self,
        file: FileName,
        observed_etag: &str,
        retires_blocks: bool,
    ) {
        if self.file(file).current_etag() == Some(observed_etag) {
            self.observe_current_listed(file, retires_blocks);
        } else {
            self.retire_superseded(file, observed_etag, retires_blocks);
        }
    }

    fn retire_superseded(&mut self, file: FileName, observed_etag: &str, retires_blocks: bool) {
        let log_slot = self.active_log_slot;
        let state = &mut self.files[file.index()];
        if state.current_etag.as_deref() == Some(observed_etag) {
            state.retire_except_current(log_slot);
        } else if let Some(pos) = state
            .stale
            .iter()
            .rposition(|version| version.e_tag() == Some(observed_etag))
        {
            state.listed_hint = None;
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

    /// Only a strong If-Match tag limits retirement to the requested tag.
    pub fn observe_precondition(&mut self, file: FileName, tag: &str) {
        if is_weak_etag(tag) {
            self.invalidate(file);
            return;
        }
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
        let file = request.file();
        let state = self.file(file);
        let Some(current) = state.current else {
            return;
        };
        if !outcome.matches(Some(current), request.range()) {
            return;
        }
        let unique = if matches!(outcome, ReadOutcome::InvalidRange) {
            state
                .stale
                .iter()
                .all(|stale| request.range().crosses_eof(stale.content.size()))
        } else {
            !state
                .stale_for(request.range())
                .any(|stale| outcome.matches(Some(stale.content), request.range()))
        };
        self.mark_observed(file);
        if unique {
            self.files[file.index()].retire_except_current(self.active_log_slot);
        }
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
            self.files[to.index()].retire_local_on(self.active_log_slot, None);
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

    /// Bind the origin metadata to the commit before the next observation.
    pub fn bind_current_meta(
        &mut self,
        file: FileName,
        second: i64,
        tag: Option<&str>,
        version: Option<&str>,
    ) {
        self.bind_current_version(file, version.map(str::to_owned));
        self.files[file.index()].current_second = second;
        if let Some(tag) = tag {
            self.bind_current_etag(file, tag);
        }
    }

    /// Associates the backing store's `e_tag` with `file`'s currently committed version.
    ///
    /// If `(e_tag, size)` was previously retired by a local mutation and is now re-established in
    /// the backing store, clears its local retirement entry across every log slot.
    pub fn bind_current_etag(&mut self, file: FileName, e_tag: impl Into<String>) {
        let e_tag = e_tag.into();
        // A repeated HEAD on the store alone cannot put a retired version back in the cache.
        if self.file(file).current_etag() == Some(&e_tag) {
            return;
        }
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
        if is_weak_etag(e_tag) {
            return None;
        }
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

    /// A stale ETag must satisfy the same EOF rule as its bytes, even for empty objects.
    pub fn allows_path_read_etag(&self, file: FileName, range: &ByteRange, e_tag: &str) -> bool {
        let state = self.file(file);
        state.current_etag() == Some(e_tag)
            || state.stale_for(range).any(|old| old.e_tag() == Some(e_tag))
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
    /// The pinned size determines whether a range is valid. A valid read of the live version
    /// must return its bytes even if the cache retired its local copy. After an external change,
    /// the handle can return cached bytes until local retirement or fail with `Precondition` or `NotFound`.
    pub fn allows_pinned_read<B: AsRef<[u8]>>(
        &self,
        file: FileName,
        e_tag: &str,
        range: &ByteRange,
        outcome: &ReadOutcome<B>,
    ) -> bool {
        if is_weak_etag(e_tag) {
            return false;
        }
        let Some(pinned) = self.version(&file.path_str(), e_tag) else {
            return false;
        };
        let state = self.file(file);
        let still_current = state.current_etag() == Some(e_tag)
            && state.current().map(ObjectContent::size) == Some(pinned.size());
        if matches!(outcome, ReadOutcome::Bytes { .. }) {
            let retired = state.is_locally_retired_on(self.active_log_slot, e_tag, pinned.size());
            return (still_current || !retired) && outcome.matches(Some(pinned), range);
        }
        outcome.allows_pinned_error(range, pinned.size(), still_current)
    }

    /// A weak or absent validator fixes only the handle's extent. The origin supplies fresh bytes.
    pub fn allows_unpinned_read<B: AsRef<[u8]>>(
        &self,
        file: FileName,
        size: u64,
        range: Range<u64>,
        answer: &ReadOutcome<B>,
    ) -> bool {
        let Some(span) = ByteRange::Bounded(range).resolve(size) else {
            return matches!(answer, ReadOutcome::InvalidRange);
        };
        let current = self.file(file).current();
        if let Some(content) = current
            && span.start < content.size()
            && span.end > content.size()
        {
            return matches!(answer, ReadOutcome::Precondition);
        }
        answer.matches(current, &ByteRange::Bounded(span))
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
        if is_weak_etag(e_tag) {
            return false;
        }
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn weak_tags_identify_metadata_but_do_not_pin_bytes() {
        let mut model = ReferenceStore::new();
        let file = FileName::new(0);
        let tag = r#"W/"one""#;
        let range = ByteRange::Bounded(0..8);
        let old = model.next_content(FileSize::new(8));
        model.write_through(file, Some(old));
        model.bind_current_etag(file, tag);
        model.mark_observed(file);
        let bytes = old.whole_bytes();
        assert!(model.allows_opened_etag(file, tag));
        assert!(!model.allows_stale_if_match(file, &range, tag));
        assert!(!model.allows_pinned_memory_hit(file, tag, 0..8, Some(&bytes)));
        assert!(
            model
                .expected_version_bytes(file.path_str().as_bytes(), tag, 8, 0..8)
                .is_none()
        );
        let original = ReadOutcome::of(Some(old), &range);
        assert!(!model.allows_pinned_read(file, tag, &range, &original));
        let new = model.next_content(FileSize::new(8));
        model.write_behind(file, Some(new));
        assert!(!model.allows_unpinned_read(file, 8, 0..12, &original));
        assert!(model.allows_unpinned_read(file, 8, 0..12, &ReadOutcome::of(Some(new), &range)));
    }

    #[test]
    fn weak_conditional_errors_retire_the_entire_path() {
        let file = FileName::new(0);
        let weak = r#"W/"current""#;
        let mut model = ReferenceStore::new();
        for tag in ["old", weak] {
            let content = model.next_content(FileSize::new(32));
            model.write_behind(file, Some(content));
            model.bind_current_etag(file, tag);
            model.mark_observed(file);
        }
        let mut invalidated = model.clone();
        invalidated.invalidate(file);
        for observe in [
            ReferenceStore::observe_precondition,
            ReferenceStore::observe_not_modified,
        ] {
            let mut actual = model.clone();
            observe(&mut actual, file, weak);
            assert_eq!(actual.file(file), invalidated.file(file));
        }
    }

    #[test]
    fn explicit_invalidation_retires_omitted_tags_only_on_the_active_log() {
        let mut model = ReferenceStore::with_log_slot(1);
        let [a, b] = [0, 1].map(FileName::new);
        for file in [a, b] {
            let original = model.next_content(FileSize::new(32));
            model.write_through(file, Some(original));
            model.bind_current_etag(file, "old");
            model.mark_observed(file);
            let current = model.next_content(FileSize::new(32));
            model.write_behind(file, Some(current));
            model.observe_current_listed(file, true);
            assert!(model.allows_opened_etag(file, "old"));
            assert!(!model.file(file).is_locally_retired_on(1, "old", 32));
        }
        model.invalidate(a);
        assert!(!model.allows_opened_etag(a, "old"));
        assert!(model.allows_opened_etag(b, "old"));
        model.invalidate_all();
        for file in [a, b] {
            assert!(model.file(file).current().is_some());
            assert!(!model.allows_opened_etag(file, "old"));
            assert!(model.file(file).is_locally_retired_on(1, "old", 32));
            assert!(!model.file(file).is_locally_retired_on(0, "old", 32));
        }
    }

    #[test]
    fn a_list_limits_metadata_age_even_when_the_content_tag_repeats() {
        let file = FileName::new(0);
        let content = ObjectContent::new(0, 64);
        let tag = r#""c-same""#;
        let mut model = ReferenceStore::new();
        model.write_through(file, Some(content));
        model.bind_current_meta(file, 0, Some(tag), None);
        model.mark_observed(file);
        for second in [0, 0, 5] {
            model.write_behind(file, Some(content));
            model.bind_current_meta(file, second, Some(tag), None);
        }
        assert!(model.file(file).allows_meta_second(0));
        for observe in [
            ReferenceStore::observe_untagged_list,
            ReferenceStore::observe_current_listed,
        ] {
            let mut listed = model.clone();
            observe(&mut listed, file, false);
            assert!(listed.allows_opened_etag(file, tag));
            assert!(!listed.file(file).allows_meta_second(0));
            assert!(listed.file(file).allows_meta_second(5));
            listed.write_behind(file, Some(content));
            listed.bind_current_meta(file, 11, Some(tag), None);
            assert!(!listed.file(file).allows_meta_second(4));
            assert!(listed.file(file).allows_meta_second(5));
            observe(&mut listed, file, true);
            assert!(!listed.file(file).allows_meta_second(5));
            assert!(listed.file(file).allows_meta_second(11));
            listed.invalidate(file);
            assert!(listed.file(file).allows_meta_second(0));
        }
    }

    #[test]
    fn untagged_list_requires_compatible_versions_and_the_same_second() {
        let file = FileName::new(0);
        for (old_version, listed_version, second, keep) in [
            (Some("1"), Some("2"), 1, false),
            (Some("1"), Some("1"), 1, true),
            (Some("1"), None, 1, true),
            (None, Some("2"), 1, true),
            (None, None, 2, false),
        ] {
            let mut model = ReferenceStore::new();
            let original = model.next_content(FileSize::new(32));
            model.write_through(file, Some(original));
            model.bind_current_meta(file, 1, Some("old"), old_version);
            model.mark_observed(file);
            let current = model.next_content(FileSize::new(32));
            model.write_behind(file, Some(current));
            model.bind_current_meta(file, second, None, listed_version);
            model.observe_current_listed(file, true);
            assert_eq!(model.allows_opened_etag(file, "old"), keep);
            assert_eq!(
                model
                    .file(file)
                    .readable_for(&ByteRange::Bounded(0..1))
                    .any(|v| v == Some(original)),
                keep
            );
            assert_eq!(model.file(file).is_locally_retired_on(0, "old", 32), !keep);
        }
    }

    #[test]
    fn unversioned_list_can_leave_a_verified_version_for_head_and_ranges() {
        let file = FileName::new(0);
        let mut model = ReferenceStore::new();
        let old = model.next_content(FileSize::new(64));
        model.write_through(file, Some(old));
        model.bind_current_version(file, Some("0".to_owned()));
        model.observe_open(file, 64, None, Some("0"));

        let current = model.next_content(FileSize::new(64));
        model.write_behind(file, Some(current));
        for retires_blocks in [false, true] {
            let mut listed = model.clone();
            listed.observe_current_listed(file, retires_blocks);
            assert!(listed.file(file).is_observed_by_cache());
            listed.observe_open(file, 64, None, Some("0"));

            let mut ranges = listed.clone();
            ranges.observe_missing_version(file, "0", &[0..16, 16..32]);
            assert!(ranges.file(file).stale().is_empty());
            listed.observe_current(file, true);
            assert!(listed.file(file).stale().is_empty());
        }

        model.bind_current_version(file, Some("1".to_owned()));
        model.observe_current_listed(file, true);
        assert!(model.file(file).stale().is_empty());
    }

    #[test]
    fn current_ranges_can_leave_unversioned_metadata_for_head() {
        let file = FileName::new(0);
        let mut model = ReferenceStore::new();
        let old = model.next_content(FileSize::new(64));
        model.write_through(file, Some(old));
        model.observe_open(file, 64, None, None);

        // Both writes can share a timestamp. The span GET returns bytes without a metadata refresh.
        let current = model.next_content(FileSize::new(64));
        model.write_behind(file, Some(current));
        model.bind_current_version(file, Some("1".to_owned()));
        let spans = [0..16, 16..32];
        let mut past_eof = model.clone();
        past_eof.observe_current_ranges(file, &[0..16, 16..65]);
        assert!(past_eof.file(file).stale().is_empty());

        model.observe_current_ranges(file, &spans);
        model.observe_open(file, 64, None, None);
        assert!(
            model
                .file(file)
                .readable_for_spans(&spans)
                .eq([Some(current)])
        );
        model.observe_open(file, 64, None, Some("1"));
        assert!(model.file(file).stale().is_empty());
    }

    #[test]
    fn a_missing_version_retires_only_its_metadata_and_never_pins_blocks() {
        let file = FileName::new(0);
        let mut model = ReferenceStore::new();
        let content = model.next_content(FileSize::new(10));
        model.write_through(file, Some(content));
        model.bind_current_etag(file, "tag");
        model.observe_refresh(file, "tag");
        for version in [Some("v1"), None] {
            let next = model.next_content(FileSize::new(20));
            model.write_behind(file, Some(next));
            model.bind_current_version(file, version.map(str::to_owned));
            model.observe_open(file, 20, None, version);
            assert!(model.file(file).is_locally_retired_on(0, "tag", 10));
            assert!(model.file(file).current_etag().is_none());
            assert!(model.version("file-0", "v1").is_none());
            model.write_behind(file, None);
            model.observe_open(file, 20, None, version);
            let read = ReadRequest::new(file, ByteRange::Full);
            assert!(!model.allows_path_read(&read, &ReadOutcome::of(Some(next), read.range())));
            assert_eq!(
                model.file(file).readable_for_spans(&[0..1, 1..2]).count(),
                1
            );
            if let Some(version) = version {
                model.observe_missing_version(file, version, &[0..1, 1..2]);
                assert!(!model.allows_head_size(file, Some(20)));
            }
        }
    }

    #[test]
    fn missing_source_retires_cached_bytes_but_preserves_the_live_destination() {
        let file = FileName::new(0);
        let missing = FileName::new(1);
        let range = ByteRange::Bounded(0..16);
        let mut store = ReferenceStore::new();
        let original = store.next_content(FileSize::new(64));
        store.write_through(file, Some(original));
        store.bind_current_etag(file, "v1");
        store.observe_refresh(file, "v1");
        let answer = ReadOutcome::of(Some(original), &range);
        let bytes = original.bytes(0..16);
        let cached = |model: &ReferenceStore, allowed| {
            assert_eq!(
                model.allows_pinned_memory_hit(file, "v1", 0..16, Some(&bytes)),
                allowed
            );
            assert_eq!(
                model.expected_version_bytes(b"file-0", "v1", 64, 0..16),
                allowed.then(|| bytes.clone())
            );
        };
        for mutate in [ReferenceStore::apply_copy, ReferenceStore::apply_rename] {
            let mut live = store.clone();
            assert!(mutate(&mut live, missing, file, false));
            // The harness checks the store after each operation, outside the cache.
            live.bind_current_etag(file, "v1");
            cached(&live, false);
            assert!(live.allows_pinned_read(file, "v1", &range, &answer));
            assert!(!live.allows_pinned_read(file, "v1", &range, &ReadOutcome::precondition()));
            assert!(!live.allows_pinned_read(file, "v1", &range, &ReadOutcome::not_found()));
            live.restart_on(1);
            cached(&live, true);
            live.observe_refresh(file, "v1");
            live.restart_on(0);
            cached(&live, false);
            live.observe_refresh(file, "v1");
            cached(&live, true);

            let mut replaced = store.clone();
            let current = replaced.next_content(FileSize::new(64));
            replaced.write_behind(file, Some(current));
            replaced.bind_current_etag(file, "v2");
            assert!(mutate(&mut replaced, missing, file, false));
            assert_eq!(replaced.file(file).current(), Some(current));
            cached(&replaced, false);
            assert!(!replaced.allows_pinned_read(file, "v1", &range, &answer));
            replaced.mark_observed(file);
            assert!(!replaced.file(file).is_locally_retired_on(0, "v2", 64));
            cached(&replaced, false);
        }
    }

    #[test]
    fn a_unique_range_answer_retires_superseded_blocks_only_on_its_log() {
        let file = FileName::new(0);
        let mut store = ReferenceStore::new();
        let content = store.next_content(FileSize::new(64));
        for tag in ["v1", "v2"] {
            store.write_behind(file, Some(content));
            store.bind_current_etag(file, tag);
            store.mark_observed(file);
        }
        for range in [0..16, 0..65, 64..65] {
            let mut model = store.clone();
            let read = ReadRequest::new(file, ByteRange::Bounded(range.clone()));
            model.observe_unambiguous_path_read(
                &read,
                &ReadOutcome::of(Some(content), read.range()),
            );
            assert_eq!(
                model.file(file).is_locally_retired_on(0, "v1", 64),
                range.end > 64
            );
            assert!(!model.file(file).is_locally_retired_on(1, "v1", 64));
        }
        store.observe_listed_refresh(file, "v2", false);
        assert!(!store.file(file).is_locally_retired_on(0, "v1", 64));
        store.observe_listed_refresh(file, "v2", true);
        assert!(store.file(file).is_locally_retired_on(0, "v1", 64));
    }

    #[test]
    fn listed_hints_only_allow_nonempty_in_bounds_hits_on_unretired_versions() {
        let file = FileName::new(0);
        let mut store = ReferenceStore::new();
        for (tag, size) in [("empty", 0), ("old", 64), ("current", 64)] {
            let version = store.next_content(FileSize::new(size));
            store.write_behind(file, Some(version));
            store.bind_current_etag(file, tag);
        }
        let allows =
            |model: &ReferenceStore, range| model.allows_stale_if_match(file, &range, "old");
        assert!(!allows(&store, ByteRange::Full));
        store.observe_open_listed_hint(file, Some("empty"), 0);
        assert!(!store.allows_stale_if_match(file, &ByteRange::Full, "empty"));
        store.observe_open_listed_hint(file, Some("old"), 65);
        assert!(!allows(&store, ByteRange::Full));
        store.observe_open_listed_hint(file, Some("old"), 64);
        assert!(allows(&store, ByteRange::Full));
        assert!(allows(&store, ByteRange::Bounded(1..64)));
        assert!(!store.allows_opened_etag(file, "old"));
        for range in [
            ByteRange::Bounded(0..65),
            ByteRange::Bounded(1..1),
            ByteRange::Suffix(0),
            ByteRange::Suffix(65),
            ByteRange::Offset(64),
        ] {
            assert!(!allows(&store, range));
        }
        store.restart();
        assert!(!allows(&store, ByteRange::Full));
        store.observe_open_listed_hint(file, Some("old"), 64);
        store.observe_precondition(file, "old");
        store.observe_open_listed_hint(file, Some("old"), 64);
        assert!(!allows(&store, ByteRange::Full));
        store.restart_on(1);
        store.observe_open_listed_hint(file, Some("old"), 64);
        assert!(allows(&store, ByteRange::Full));
        store.observe_listed_refresh(file, "current", false);
        assert!(!allows(&store, ByteRange::Full));
        store.observe_open_listed_hint(file, Some("old"), 64);
        assert!(allows(&store, ByteRange::Full));
        store.observe_refresh(file, "current");
        assert!(!allows(&store, ByteRange::Full));
    }

    #[test]
    fn a_suffix_on_an_empty_object_requires_the_current_etag() {
        let file = FileName::new(0);
        let mut store = ReferenceStore::new();
        for tag in ["v1", "v2"] {
            let empty = store.next_content(FileSize::new(0));
            store.write_behind(file, Some(empty));
            store.bind_current_etag(file, tag);
            store.mark_observed(file);
        }
        assert!(store.allows_path_read_etag(file, &ByteRange::Full, "v1"));
        for range in [ByteRange::Suffix(0), ByteRange::Suffix(1)] {
            assert!(!store.allows_path_read_etag(file, &range, "v1"));
            assert!(store.allows_path_read_etag(file, &range, "v2"));
        }
    }
}
