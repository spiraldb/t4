mod bounded_path_map;
mod cache_stores;
mod io_report;
mod network;
mod object_version;
mod page_align;
#[cfg(feature = "__internal")]
#[doc(hidden)]
pub mod policy;
#[cfg(not(feature = "__internal"))]
pub(crate) mod policy;
mod read_output;
#[cfg(all(
    unix,
    feature = "shuttle",
    feature = "object-store",
    any(test, all(feature = "__fuzz", t4_simulated))
))]
mod seeded_bytes;
mod stats;
mod storage;
mod t4_caching;
#[cfg(all(
    any(
        test,
        all(
            unix,
            feature = "shuttle",
            feature = "object-store",
            feature = "__fuzz",
            t4_simulated
        )
    ),
    not(loom),
    any(feature = "shuttle", all(unix, feature = "object-store"))
))]
#[cfg_attr(not(test), allow(dead_code))]
mod test_waker;

use std::fmt;
use std::time::Duration;

use bbtree::bbtree_map::InsertError;
#[cfg(all(unix, feature = "__fuzz"))]
pub use cache_stores::FuzzedFrame;
use futures_util::future::BoxFuture;
pub use network::RemoteByteStream;
pub use network::RemoteError;
pub use network::RemoteResult;
pub use object_version::ObjectVersion;
pub use policy::ReadIntent;
pub use stats::CacheMode;
pub use stats::CacheStats;
#[cfg(all(unix, feature = "__fuzz"))]
pub use storage::FuzzedLogBase;
#[cfg(all(unix, feature = "__fuzz"))]
pub use storage::FuzzedLogEntry;
#[cfg(all(unix, feature = "__fuzz"))]
pub use storage::FuzzedLogRecords;
#[cfg(all(unix, feature = "__fuzz"))]
pub use storage::FuzzedVersion;
pub use t4_caching::CacheBuilder;
#[cfg(feature = "object-store")]
pub use t4_caching::FileHandle;
#[cfg(all(
    unix,
    feature = "__fuzz",
    feature = "shuttle",
    feature = "object-store",
    t4_simulated
))]
pub use t4_caching::FuzzedHello;
#[cfg(all(
    unix,
    feature = "__fuzz",
    feature = "shuttle",
    feature = "object-store",
    t4_simulated
))]
pub use t4_caching::FuzzedPath;
#[cfg(all(
    unix,
    feature = "__fuzz",
    feature = "shuttle",
    feature = "object-store",
    t4_simulated
))]
pub use t4_caching::FuzzedRead;
#[cfg(all(
    unix,
    feature = "__fuzz",
    feature = "shuttle",
    feature = "object-store",
    t4_simulated
))]
pub use t4_caching::FuzzedSession;
#[cfg(all(
    unix,
    feature = "__fuzz",
    feature = "shuttle",
    feature = "object-store",
    t4_simulated
))]
pub use t4_caching::FuzzedSpan;
#[cfg(all(
    unix,
    feature = "__fuzz",
    feature = "shuttle",
    feature = "object-store",
    t4_simulated
))]
pub use t4_caching::FuzzedStep;
pub use t4_caching::RemoteCache;
pub use t4_caching::RemoteFile;
pub use t4_caching::RemoteStorage;
#[cfg(all(
    unix,
    feature = "__fuzz",
    feature = "shuttle",
    feature = "object-store",
    t4_simulated
))]
pub use t4_caching::ScenarioRead;
#[cfg(all(
    unix,
    feature = "__fuzz",
    feature = "shuttle",
    feature = "object-store",
    t4_simulated
))]
pub use t4_caching::SharedOperation;
#[cfg(all(
    unix,
    feature = "__fuzz",
    feature = "shuttle",
    feature = "object-store",
    t4_simulated
))]
pub use t4_caching::SharedScenario;
#[cfg(all(
    unix,
    feature = "__fuzz",
    feature = "shuttle",
    feature = "object-store",
    t4_simulated
))]
pub use t4_caching::SharedSettings;
#[cfg(feature = "object-store")]
pub use t4_caching::T4Caching;
#[cfg(verus_only)]
use vstd::prelude::*;

use crate::io::sync::Arc;

/// The caller's runtime's timer: t4 has no runtime of its own.
type Sleep = Arc<dyn Fn(Duration) -> BoxFuture<'static, ()> + Send + Sync>;

// The constants Verus reasons about are literals: it doesn't evaluate shifts.
#[cfg_attr(verus_only, verus_verify)]
const BLOCK_SIZE_U64: u64 = 1024 * 1024;

#[expect(
    clippy::cast_possible_truncation,
    reason = "The fixed page and block sizes fit the destination type."
)]
const BLOCK_SIZE: usize = BLOCK_SIZE_U64 as usize;

/// Identifies a 1 MiB chunk slot within a cache tier.
#[cfg_attr(verus_only, verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ChunkId(u32);

const _: () = assert!(size_of::<ChunkId>() == 4);

#[cfg(verus_only)]
verus! {
impl View for ChunkId {
    type V = u32;

    closed spec fn view(&self) -> u32 {
        self.0
    }
}
} // verus!

#[cfg_attr(verus_only, verus_verify)]
impl ChunkId {
    /// Creates a chunk identifier from its zero-based slot index.
    #[cfg_attr(verus_only, verus_spec(chunk =>
        ensures
            chunk@ == index,
    ))]
    pub fn new(index: u32) -> Self {
        Self(index)
    }

    /// Returns the zero-based slot index of this chunk.
    #[cfg_attr(verus_only, verus_spec(index =>
        ensures
            index == self@,
    ))]
    pub fn index(self) -> u32 {
        self.0
    }
}

/// The index, log, and shared protocol preserve raw path bytes.
/// No UTF-8 path starts with 0xff, so immutable keys differ even from paths with an empty version.
struct CachePath;

impl CachePath {
    const MAX_LEN: usize = 1024;
    const IMMUTABLE_PREFIX: &[u8] = &[0xff];

    fn is_immutable(key: &[u8]) -> bool {
        key.starts_with(Self::IMMUTABLE_PREFIX)
    }

    fn encode_immutable(path: impl AsRef<[u8]>) -> Vec<u8> {
        [Self::IMMUTABLE_PREFIX, path.as_ref()].concat()
    }

    fn opposite_key(key: &[u8]) -> Option<std::borrow::Cow<'_, [u8]>> {
        if let Some(path) = key.strip_prefix(Self::IMMUTABLE_PREFIX) {
            return Some(path.into());
        }
        (key.len() < Self::MAX_LEN).then(|| Self::encode_immutable(key).into())
    }

    fn logical_path(key: &[u8]) -> &[u8] {
        key.strip_prefix(Self::IMMUTABLE_PREFIX).unwrap_or(key)
    }
}

/// Identifies one cached file version by `(path, tag, size)`, or `(path, size)` for
/// [`ObjectVersion::Immutable`](crate::ObjectVersion::Immutable). The cache never reuses an id.
#[cfg_attr(verus_only, verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct FileVersionId(u64);

const _: () = assert!(size_of::<FileVersionId>() == 8);

#[cfg_attr(verus_only, verus_verify)]
impl FileVersionId {
    #[cfg(verus_only)]
    verus_impl! {
        #[verifier::type_invariant]
        spec fn below_limit(self) -> bool {
            self.0 < Self::LIMIT
        }

        #[doc(hidden)]
        pub closed spec fn spec_get(self) -> u64 {
            self.0
        }
    }

    const LIMIT: u64 = 0x100_0000_0000;

    #[cfg_attr(verus_only, verus_spec(version =>
        requires
            id < Self::LIMIT,
        ensures
            version.get() == id,
    ))]
    fn new(id: u64) -> Self {
        assert!(id < Self::LIMIT, "file version ids ran out: 2^40 of them");
        Self(id)
    }

    /// Returns the numeric file version identifier.
    // `0x100_0000_0000` equals `Self::LIMIT`, which is private to `crate::cache`.
    #[cfg_attr(verus_only, verifier::when_used_as_spec(spec_get))]
    #[cfg_attr(verus_only, verus_spec(id =>
        ensures
            id == self.spec_get(),
            id < 0x100_0000_0000u64,
    ))]
    pub fn get(self) -> u64 {
        #[cfg(verus_only)]
        proof! {
            use_type_invariant(self);
        }
        self.0
    }
}

/// Identifies block `index` of a file version, packed in one `u64` so chunk ownership fits in one
/// atomic word.
#[cfg_attr(verus_only, verus_verify)]
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct BlockKey(u64);

const _: () = assert!(size_of::<BlockKey>() == 8);

#[cfg(verus_only)]
verus! {
impl View for BlockKey {
    type V = (FileVersionId, u32);

    closed spec fn view(&self) -> (FileVersionId, u32) {
        let limit = Self::INDEX_LIMIT as u64;
        (FileVersionId(self.0 / limit), (self.0 % limit) as u32)
    }
}
} // verus!

#[cfg_attr(verus_only, verus_verify)]
impl BlockKey {
    #[cfg(verus_only)]
    verus_impl! {
        pub(in crate::cache) closed spec fn spec_packed(self) -> u64 {
            self.0
        }

        pub(in crate::cache) proof fn lemma_packed_injective(a: BlockKey, b: BlockKey)
            ensures
                (a.spec_packed() == b.spec_packed()) <==> (a == b),
        {
        }

        /// A scan of the index between two keys of a version finds that
        /// version's blocks between them, and nothing else.
        proof fn lemma_scan_between(start: BlockKey, end: BlockKey, key: BlockKey)
            requires
                start@.0 == end@.0,
            ensures
                (start.0 <= key.0 < end.0) <==> (key@.0 == start@.0 && start@.1 <= key@.1 < end@.1),
        {
            let limit = Self::INDEX_LIMIT as u64;
            assert(key@.1 == key.0 % limit && start@.1 == start.0 % limit && end@.1 == end.0 % limit);
        }
    }

    const INDEX_LIMIT: u32 = 0x100_0000;

    #[cfg_attr(verus_only, verus_spec(key =>
        requires
            index < Self::INDEX_LIMIT,
        ensures
            key@ == (version, index),
    ))]
    fn new(version: FileVersionId, index: u32) -> Self {
        assert!(index < Self::INDEX_LIMIT, "block numbers stop below 2^24");
        #[cfg(verus_only)]
        proof! {
            use_type_invariant(version);
        }
        Self(version.0 * u64::from(Self::INDEX_LIMIT) + u64::from(index))
    }

    fn from_packed(packed: u64) -> Self {
        Self(packed)
    }

    #[cfg_attr(verus_only, verifier::when_used_as_spec(spec_packed))]
    #[cfg_attr(verus_only, verus_spec(packed =>
        ensures
            packed == self.spec_packed(),
    ))]
    pub(in crate::cache) fn packed(self) -> u64 {
        self.0
    }

    /// Returns the file version that owns this block.
    #[cfg_attr(verus_only, verus_spec(version =>
        ensures
            version == self@.0,
    ))]
    pub fn file_version(self) -> FileVersionId {
        FileVersionId(self.0 / u64::from(Self::INDEX_LIMIT))
    }

    /// Returns the zero-based 1 MiB block index within the file.
    #[cfg_attr(verus_only, verus_spec(index =>
        ensures
            index == self@.1,
    ))]
    #[expect(
        clippy::cast_possible_truncation,
        reason = "The remainder is below INDEX_LIMIT."
    )]
    pub fn index(self) -> u32 {
        (self.0 % u64::from(Self::INDEX_LIMIT)) as u32
    }
}

impl fmt::Debug for BlockKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("BlockKey")
            .field("file_version", &self.file_version().get())
            .field("index", &self.index())
            .finish()
    }
}

/// Aborts on OOM as std's collections do: the maps are outside the cache's budget.
trait InsertOrAbort<T> {
    fn or_abort(self) -> T;
}

impl<T, K, V> InsertOrAbort<T> for Result<T, InsertError<K, V>> {
    fn or_abort(self) -> T {
        self.unwrap_or_else(|_| {
            eprintln!("t4: out of memory inserting into the cache index");
            std::process::abort()
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn block_keys_order_by_file_then_block_and_unpack() {
        let last_file = FileVersionId::LIMIT - 1;
        let last_index = BlockKey::INDEX_LIMIT - 1;
        let keys = [
            (0, 0),
            (0, 1),
            (0, last_index),
            (1, 0),
            (1, 7),
            (last_file, 0),
            (last_file, last_index),
        ]
        .map(|(file, index)| BlockKey::new(FileVersionId::new(file), index));
        for pair in keys.windows(2) {
            assert!(pair[0] < pair[1]);
            assert!(pair[0].packed() < pair[1].packed());
        }
        for key in keys {
            assert_eq!(BlockKey::from_packed(key.packed()), key);
        }
        let key = keys[6];
        assert_eq!(
            (key.file_version().get(), key.index()),
            (last_file, last_index)
        );
    }

    #[test]
    #[should_panic(expected = "file version ids ran out")]
    fn file_ids_stop_below_their_limit() {
        FileVersionId::new(FileVersionId::LIMIT);
    }

    #[test]
    #[should_panic(expected = "block numbers stop")]
    fn block_numbers_stop_below_their_limit() {
        BlockKey::new(FileVersionId::new(0), BlockKey::INDEX_LIMIT);
    }

    #[test]
    fn cache_path_encodes_and_strips_immutable_prefix_once() {
        for path in ["", "a/b.parquet", "\0raw"] {
            let encoded = CachePath::encode_immutable(path);
            assert_eq!(encoded[0], 0xff);
            assert_eq!(CachePath::logical_path(&encoded), path.as_bytes());
            assert_eq!(CachePath::logical_path(path.as_bytes()), path.as_bytes());
        }
        for len in [0, 1023] {
            let path = vec![b'p'; len];
            let key = CachePath::opposite_key(&path).unwrap();
            assert_eq!(key.as_ref(), CachePath::encode_immutable(&path));
            assert_eq!(
                CachePath::opposite_key(&key).as_deref(),
                Some(path.as_slice())
            );
        }
        assert!(CachePath::opposite_key(&[b'p'; 1024]).is_none());
        assert_eq!(
            CachePath::logical_path(&[0xff, 0xff, b'x']),
            &[0xff, b'x'][..]
        );
    }
}
