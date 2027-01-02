/// Selects the version policy for a file in a [`RemoteCache`](crate::RemoteCache).
///
/// A string selects [`Tag`](Self::Tag). If the source supplies no tag, the caller
/// must choose between [`Immutable`](Self::Immutable) and [`Uncached`](Self::Uncached).
/// Paths or tags over the byte limits bypass the cache.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub enum ObjectVersion {
    /// Caches the file under a caller-supplied version tag.
    /// [`RemoteStorage::get`](crate::RemoteStorage::get) receives `Some(tag)` and must validate
    /// the tag.
    /// The path and tag each have a limit of 1,024 bytes.
    ///
    /// The tag must be a strong validator (HTTP RFC 9110, Section 8.8.1).
    /// The cache compares tags as exact strings and does not reject weak tags such as `W/"..."`.
    /// While the cache retains a tagged entry, the same `(path, tag, size)` tuple must always
    /// identify identical bytes.
    /// An entry can stay cached across restarts that replay the persistence log until it is
    /// retired or superseded.
    /// Weak identifiers require [`ObjectVersion::Uncached`].
    /// The same requirement applies if bytes can change while the cache retains
    /// the same `(path, tag, size)` entry.
    ///
    /// Cached reads match only a retained tagged entry with the same `(path, tag, size)`.
    /// A newer read with a different tag or size can supersede the prior tagged entry.
    /// [`RemoteCache::known_size`](crate::RemoteCache::known_size) matches only a cached tagged
    /// entry for the path with the exact same tag.
    /// [`RemoteCache::admit_committed`](crate::RemoteCache::admit_committed) retires the
    /// immutable entry and any tagged entry with a different tag or size.
    /// On an in-process cache or shared owner, a matching `(path, tag, size)` entry keeps its
    /// blocks and fills gaps.
    /// On a shared client, `admit_committed` admits no blocks and retires superseded keys on the
    /// owner.
    Tag(String),
    /// The caller promises that the path always names the same bytes, even after a restart.
    /// The cache reserves one byte for the `0xff` prefix, so the path limit is 1,023 bytes.
    /// [`RemoteStorage::get`](crate::RemoteStorage::get) receives `None`.
    ///
    /// [`RemoteCache::known_size`](crate::RemoteCache::known_size) queries the separate immutable
    /// entry for the path.
    /// On an in-process cache or shared owner,
    /// [`RemoteCache::admit_committed`](crate::RemoteCache::admit_committed) replaces both cached
    /// entries for the path with a fresh entry, even if the size matches.
    /// On a shared client, `admit_committed` retires both cached entries on the owner and admits
    /// no blocks.
    Immutable,
    /// Reads directly from [`RemoteStorage::get`](crate::RemoteStorage::get) with `None`.
    /// [`RemoteCache::known_size`](crate::RemoteCache::known_size) always returns `None`.
    ///
    /// [`RemoteCache::admit_committed`](crate::RemoteCache::admit_committed) admits no blocks and
    /// retires both cached keys for the path.
    /// On a shared client, `admit_committed` retires both keys on the owner and admits no blocks.
    Uncached,
}

impl ObjectVersion {
    /// Returns the tag for [`RemoteStorage::get`](crate::RemoteStorage::get), or `None` for an untagged read.
    pub fn as_tag(&self) -> Option<&str> {
        match self {
            Self::Tag(tag) => Some(tag.as_str()),
            Self::Immutable | Self::Uncached => None,
        }
    }

    /// Returns whether this policy permits the cache to store blocks.
    pub(crate) fn is_cached(&self) -> bool {
        !matches!(self, Self::Uncached)
    }
}

impl From<String> for ObjectVersion {
    fn from(value: String) -> Self {
        Self::Tag(value)
    }
}

impl From<&str> for ObjectVersion {
    fn from(value: &str) -> Self {
        Self::Tag(value.to_owned())
    }
}
