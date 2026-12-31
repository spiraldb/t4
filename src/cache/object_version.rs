/// The version policy for a file in a [`RemoteCache`](crate::RemoteCache).
///
/// A string selects [`Tag`](Self::Tag). If the source supplies no tag, the caller
/// must choose between [`Immutable`](Self::Immutable) and [`Uncached`](Self::Uncached).
/// Paths or tags over the byte limits bypass the cache.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub enum ObjectVersion {
    /// Cache the file under this tag. [`RemoteStorage::get`](crate::RemoteStorage::get)
    /// receives `Some(tag)` and must validate the tag. The path and tag each
    /// have a limit of 1,024 bytes. For a given path and size, the same tag
    /// must always identify the same bytes, even after a restart.
    Tag(String),
    /// The caller promises that the path always names the same bytes, even after a restart.
    /// The cache reserves one byte for the `0xff` prefix, so the path limit is 1,023 bytes.
    /// [`RemoteStorage::get`](crate::RemoteStorage::get) receives `None`.
    Immutable,
    /// Read directly from [`RemoteStorage::get`](crate::RemoteStorage::get) with `None`.
    /// A committed write retires both cached keys on the owner and admits no blocks.
    Uncached,
}

impl ObjectVersion {
    /// Return the tag for [`RemoteStorage::get`](crate::RemoteStorage::get), or `None` for an untagged read.
    pub fn as_tag(&self) -> Option<&str> {
        match self {
            Self::Tag(tag) => Some(tag.as_str()),
            Self::Immutable | Self::Uncached => None,
        }
    }

    /// Return whether this policy permits the cache to store blocks.
    pub fn is_cached(&self) -> bool {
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
