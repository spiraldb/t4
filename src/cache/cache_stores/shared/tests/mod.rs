#![expect(
    clippy::cast_possible_truncation,
    reason = "The test fixtures use bounded ranges and low bytes for data patterns."
)]
use std::io::Write;
use std::num::NonZeroU8;
use std::ops::Range;
#[cfg(not(feature = "shuttle"))]
use std::os::unix::net::UnixStream;
use std::time::Duration;

use bytes::Bytes;
use object_store::ObjectMeta;
use object_store::ObjectStore;
use object_store::ObjectStoreExt;
use object_store::memory::InMemory;
use object_store::path::Path;
#[cfg(not(feature = "shuttle"))]
use pollster::block_on;
use rustix::fs::Uid;
use rustix::process::geteuid;
#[cfg(feature = "shuttle")]
use shuttle::future::block_on;

use super::ClientRead;
use super::ClientRetirements;
use super::OwnerConnection;
use super::OwnerListener;
use super::ReadFallback;
use super::protocol;
use super::protocol::ClientFrame;
use super::protocol::ClientRegion;
use super::protocol::FetchSpec;
use super::protocol::FrameReceiver;
use super::protocol::FrameSender;
#[cfg(feature = "shuttle")]
use super::protocol::FrameSocket as UnixStream;
use super::protocol::FrameSocket;
use super::protocol::Hello;
use super::protocol::MOST_READ_BYTES;
use super::protocol::NextStep;
use super::protocol::OwnerAddress;
use super::protocol::OwnerFrame;
use super::protocol::PROTOCOL_VERSION;
use super::protocol::SpanName;
use crate::cache::CacheBuilder;
use crate::cache::FileVersionId;
use crate::cache::T4Caching;
use crate::cache::T4CachingBuilder;
use crate::cache::policy::Admit;
use crate::cache::policy::BlockSource;
use crate::cache::policy::FetchRuns;
use crate::cache::policy::FixedPlacementPolicy;
use crate::cache::policy::IoPhase;
use crate::cache::policy::PlannedGet;
use crate::cache::policy::ReadPlan;
use crate::cache::read_output::ReadOutput;
use crate::cache::storage::FileVersion;
use crate::cache::storage::LocatedRun;
use crate::cache::storage::PathTable;
use crate::io::file_system::FileIdentity;
use crate::io::file_system::FileSystem;
use crate::io::file_system::OpenFile;
use crate::io::sync::Arc;
use crate::io::sync::mpsc;
use crate::io::sync::thread;

mod backpressure;
mod frames;
mod handshake;
mod ownership;
mod reads;
mod regions;
mod retirements;

const MIB: u64 = 1 << 20;

fn shared(inner: &Arc<InMemory>, dir: &TestDirectory) -> T4CachingBuilder {
    dir.configure(T4Caching::builder(Arc::clone(inner) as Arc<dyn ObjectStore>))
}

/// No deadline: shuttle fails a schedule that stalls here.
fn wait_until(done: impl Fn() -> bool) {
    while !done() {
        thread::yield_now();
    }
}

fn owner_gone(store: &T4Caching) -> bool {
    store
        .cache_store()
        .owner_connection()
        .expect("a client")
        .owner_gone()
}

struct RawClient {
    socket: FrameSocket,
    frames: FrameReceiver,
    news: Vec<OwnerFrame>,
}

impl RawClient {
    fn admitted(dir: &TestDirectory) -> Self {
        Self::admitted_with_region(dir).0
    }

    fn admitted_with_region(dir: &TestDirectory) -> (Self, Arc<ClientRegion>) {
        let region = ClientRegion::make().unwrap();
        (Self::admitted_with(dir, Some(&region)), region)
    }

    fn admitted_with(dir: &TestDirectory, region: Option<&ClientRegion>) -> Self {
        let cache_file = (dir.file_system)
            .open_existing(&dir.path().join("cache"), true)
            .unwrap();
        let address = OwnerAddress::of(
            cache_file.identity().unwrap(),
            #[cfg(feature = "shuttle")]
            &dir.transport,
        )
        .unwrap();
        let socket = FrameSocket::new(address.connect(geteuid()).unwrap()).unwrap();
        let hello = Hello::for_client(cache_file, region).unwrap();
        hello.send(&socket).unwrap();
        let mut client = Self {
            frames: FrameReceiver::new(socket.try_clone().unwrap()),
            socket,
            news: Vec::new(),
        };
        let version = PROTOCOL_VERSION;
        let region = region.is_some();
        assert_eq!(client.answer(), OwnerFrame::Welcome { version, region });
        client
    }

    /// A round trip fences earlier frames; an unexpected end fails immediately.
    fn quiet(&mut self) -> bool {
        self.send(&ClientFrame::KnownSize {
            call: u64::MAX,
            path: Bytes::new(),
            e_tag: None,
        });
        matches!(self.answer(), OwnerFrame::KnownSize { call: u64::MAX, .. })
    }

    fn send(&self, frame: &ClientFrame) {
        self.socket.send(&frame.encode()).unwrap();
    }

    fn answer(&mut self) -> OwnerFrame {
        loop {
            let body = self.frames.receive(FrameSocket::MOST_BYTES).unwrap();
            let frame = OwnerFrame::decode(body.expect("an answer, not a close")).unwrap();
            if !matches!(frame, OwnerFrame::DiskRead { .. }) {
                return frame;
            }
            self.news.push(frame);
        }
    }

    fn closed(&mut self) -> bool {
        loop {
            match self.frames.receive(FrameSocket::MOST_BYTES) {
                Ok(Some(_)) => {}
                Ok(None) => return true,
                Err(error) => {
                    use std::io::ErrorKind::TimedOut;
                    use std::io::ErrorKind::WouldBlock;
                    return !matches!(error.kind(), WouldBlock | TimedOut);
                }
            }
        }
    }

    fn start_remote_read(
        &mut self,
        read: u64,
        finish: u64,
        meta: &ObjectMeta,
        range: Range<u64>,
        span: Option<SpanName>,
    ) {
        let start = match span {
            Some(span) => start_read_into(read, meta, range, span),
            None => start_read(read, meta, range),
        };
        self.send(&start);
        self.send(&ClientFrame::Finish { call: finish, read });
        assert!(matches!(self.answer(), OwnerFrame::Started { .. }));
        self.send(&ClientFrame::TakeGets {
            call: read * 100 + 1,
            read,
            plan: ReadPlan::new(vec![PlannedGet::once(0..1)]),
        });
        assert!(matches!(self.answer(), OwnerFrame::Next { .. }));
    }
}

fn put_file(inner: &InMemory, path: &Path, size: u64) -> (Bytes, ObjectMeta) {
    let data = Bytes::from((0..size).map(|at| (at % 251) as u8).collect::<Vec<_>>());
    block_on(inner.put(path, data.clone().into())).unwrap();
    (data, block_on(inner.head(path)).unwrap())
}

fn start_read(read: u64, meta: &ObjectMeta, range: Range<u64>) -> ClientFrame {
    ClientFrame::StartRead {
        call: read * 100,
        read,
        path: Bytes::copy_from_slice(meta.location.as_ref().as_bytes()),
        e_tag: meta.e_tag.clone().unwrap(),
        size: meta.size,
        range,
        intent: None,
        output: None,
    }
}

fn start_read_into(
    read: u64,
    meta: &ObjectMeta,
    range: Range<u64>,
    output: SpanName,
) -> ClientFrame {
    let ClientFrame::StartRead {
        call,
        read,
        path,
        e_tag,
        size,
        range,
        intent,
        ..
    } = start_read(read, meta, range)
    else {
        unreachable!("a start");
    };
    ClientFrame::StartRead {
        call,
        read,
        path,
        e_tag,
        size,
        range,
        intent,
        output: Some(output),
    }
}

fn read_listed(
    store: &T4Caching,
    meta: &ObjectMeta,
    range: Range<u64>,
) -> object_store::Result<Bytes> {
    let result = block_on(store.open_listed(meta.clone()).read(range, None));
    if let Some(cache) = store.cache_store().local_cache() {
        cache.wait_for_disk_writes();
    }
    result
}

fn socket_bytes(cache: &T4Caching) -> (u64, u64) {
    cache
        .cache_store()
        .owner_connection()
        .expect("a client")
        .socket_bytes()
}

/// Where the test's caches keep their files: under shuttle, on a simulated disk they share.
struct TestDirectory {
    #[cfg(not(feature = "shuttle"))]
    directory: tempfile::TempDir,
    file_system: FileSystem,
    #[cfg(feature = "shuttle")]
    transport: protocol::Transport,
}
impl TestDirectory {
    fn configure<T>(&self, builder: CacheBuilder<T>) -> CacheBuilder<T> {
        let builder = builder
            .with_memory_capacity(4 * MIB)
            .with_disk_file(self.path().join("cache"), 8 * MIB)
            .with_multiprocess_sharing();
        #[cfg(any(feature = "shuttle", target_os = "linux", target_os = "macos"))]
        let builder = builder.with_log_file(self.path().join("cache.log"));
        #[cfg(not(any(feature = "shuttle", target_os = "linux", target_os = "macos")))]
        let builder = builder.with_direct_io(false);
        #[cfg(feature = "shuttle")]
        let builder = (builder.with_test_transport(self.transport.clone()))
            .with_test_file_system(self.file_system.clone());
        builder
    }

    fn new() -> Self {
        Self {
            #[cfg(not(feature = "shuttle"))]
            directory: tempfile::tempdir().unwrap(),
            file_system: FileSystem::default(),
            #[cfg(feature = "shuttle")]
            transport: Default::default(),
        }
    }
    fn path(&self) -> &std::path::Path {
        #[cfg(not(feature = "shuttle"))]
        let path = self.directory.path();
        #[cfg(feature = "shuttle")]
        let path = std::path::Path::new("/simulated");
        path
    }
}
