use std::collections::BTreeMap;
use std::convert::Infallible;
use std::future::Future;
use std::io;
use std::path::Path;
use std::pin::Pin;
use std::sync::PoisonError;
use std::sync::atomic::AtomicBool as StdAtomicBool;
use std::task::Context;
use std::task::Poll;
use std::task::Waker;
use std::time::Duration;

use bytes::Bytes;

use super::super::ClientRetirements;
use super::super::RetirementReceipt;
use crate::cache::cache_stores::VersionIdSource;
use crate::cache::cache_stores::shared::protocol::ClientFrame;
use crate::cache::cache_stores::shared::protocol::ClientRegion;
use crate::cache::cache_stores::shared::protocol::FrameReader;
use crate::cache::cache_stores::shared::protocol::FrameReceiver;
use crate::cache::cache_stores::shared::protocol::FrameSender;
use crate::cache::cache_stores::shared::protocol::FrameSocket;
use crate::cache::cache_stores::shared::protocol::Hello;
use crate::cache::cache_stores::shared::protocol::MAX_OPEN_READS;
use crate::cache::cache_stores::shared::protocol::OwnerAddress;
use crate::cache::cache_stores::shared::protocol::OwnerFrame;
use crate::cache::cache_stores::shared::protocol::PROTOCOL_VERSION;
use crate::cache::cache_stores::shared::protocol::RegionSpan;
use crate::cache::cache_stores::shared::spin_wait::SpinWait;
use crate::cache::policy::Io;
use crate::cache::policy::IoEvent;
use crate::cache::policy::ReadPolicy;
use crate::cache::storage::PathTable;
use crate::io::error::Error;
use crate::io::error::Result;
use crate::io::file_system::FileSystem;
use crate::io::io_task::TaskCompletion;
use crate::io::sync::Arc;
use crate::io::sync::Mutex;
use crate::io::sync::MutexGuard;
use crate::io::sync::atomic::AtomicBool;
#[cfg(test)]
use crate::io::sync::atomic::AtomicU64;
use crate::io::sync::atomic::Ordering;
use crate::io::sync::thread::JoinHandle;
use crate::io::sync::thread::{self};
use crate::io::waker_relay::WakerRelay;

pub(in crate::cache) struct OwnerConnection {
    region: Option<Arc<ClientRegion>>,
    lent: Arc<LentSpans>,
    #[cfg(test)]
    traffic: Arc<Traffic>,
    calls: Arc<CallTable>,
    number: u64,
    outgoing: Arc<FrameSender>,
    reader: Option<JoinHandle<()>>,
}

impl OwnerConnection {
    pub(in crate::cache::cache_stores::shared) fn disconnect(&self) {
        self.outgoing.close();
        self.calls.fail_all();
    }

    const WELCOME_BYTES: u64 = 16;

    /// Maximum unanswered RPC silence when the owner socket makes zero progress.
    pub(in crate::cache::cache_stores::shared) const CALL_TIMEOUT: Duration =
        Duration::from_secs(30);

    pub(in crate::cache::cache_stores::shared) fn connect(
        file_system: &FileSystem,
        first_file: &Path,
        retirements: Arc<Mutex<ClientRetirements>>,
        number: u64,
        include_region: bool,
        #[cfg(all(feature = "shuttle", any(test, t4_simulated)))]
        transport: &super::super::protocol::Transport,
    ) -> Result<Option<Self>> {
        match Self::admitted(
            file_system,
            first_file,
            include_region,
            #[cfg(all(feature = "shuttle", any(test, t4_simulated)))]
            transport,
        ) {
            Ok((socket, frames, region)) => Ok(Some(Self::start(
                socket,
                frames,
                region,
                retirements,
                number,
            )?)),
            Err(Error::Io(error)) if Self::owner_absent(&error) => Ok(None),
            Err(error) => Err(error),
        }
    }

    pub(in crate::cache::cache_stores::shared) fn with_zero_copy_min_bytes(
        mut self,
        min_bytes: usize,
    ) -> Self {
        if let Some(region) = &mut self.region {
            region.set_zero_copy_min_bytes(min_bytes);
        }
        self
    }

    /// A session without a region can still retire paths and query sizes.
    fn admitted(
        file_system: &FileSystem,
        first_file: &Path,
        include_region: bool,
        #[cfg(all(feature = "shuttle", any(test, t4_simulated)))]
        transport: &super::super::protocol::Transport,
    ) -> Result<(FrameSocket, FrameReceiver, Option<Arc<ClientRegion>>)> {
        let cache_file = file_system.open_existing(first_file, true)?;
        let address = OwnerAddress::of(
            cache_file.identity()?,
            #[cfg(all(feature = "shuttle", any(test, t4_simulated)))]
            transport,
        );
        let stream = address
            .map_err(Error::from)
            .and_then(|address| address.connect(rustix::process::geteuid()));
        #[cfg(not(all(feature = "shuttle", any(test, t4_simulated))))]
        let stream = stream.map_err(|error| match error {
            Error::Io(error) if OwnerAddress::unavailable(&error) => {
                Error::Io(io::Error::new(io::ErrorKind::ConnectionRefused, error))
            }
            other => other,
        });
        let socket = FrameSocket::new(stream?)?;
        socket.set_read_timeout(Some(Hello::WAIT))?;
        let region = if include_region {
            #[cfg(not(all(feature = "shuttle", any(test, t4_simulated))))]
            let region = ClientRegion::make();
            #[cfg(all(feature = "shuttle", any(test, t4_simulated)))]
            let region = transport
                .region_bytes()
                .map_or_else(ClientRegion::make, ClientRegion::with_bytes);
            region.ok()
        } else {
            None
        };
        let hello = Hello::for_client(cache_file, region.as_deref())?;
        #[cfg(all(feature = "shuttle", any(test, t4_simulated)))]
        transport.await_handshake();
        hello.send(&socket)?;
        let mut frames = FrameReceiver::new(socket.try_clone()?);
        let welcome = frames
            .receive(Self::WELCOME_BYTES)?
            .ok_or_else(|| io::Error::from(io::ErrorKind::UnexpectedEof))?;
        let OwnerFrame::Welcome {
            version,
            region: mapped,
        } = OwnerFrame::decode(welcome)?
        else {
            return Err(FrameReader::malformed("welcome"));
        };
        if version != PROTOCOL_VERSION {
            // An owner of another version admits no try of this client's.
            return Err(Error::Busy);
        }
        // The shutdown bell wakes the reader. The timeout sets the interval for idle checks.
        socket.set_read_timeout(Some(FrameSocket::RECHECK))?;
        Ok((socket, frames, region.filter(|_| mapped)))
    }

    pub(in crate::cache::cache_stores::shared) fn owner_absent(error: &io::Error) -> bool {
        use io::ErrorKind::BrokenPipe;
        use io::ErrorKind::ConnectionRefused;
        use io::ErrorKind::ConnectionReset;
        use io::ErrorKind::NotFound;
        use io::ErrorKind::TimedOut;
        use io::ErrorKind::UnexpectedEof;
        use io::ErrorKind::WouldBlock;
        matches!(
            error.kind(),
            ConnectionRefused
                | NotFound
                | ConnectionReset
                | BrokenPipe
                | UnexpectedEof
                | WouldBlock
                | TimedOut
        )
    }

    fn start(
        socket: FrameSocket,
        frames: FrameReceiver,
        region: Option<Arc<ClientRegion>>,
        retirements: Arc<Mutex<ClientRetirements>>,
        number: u64,
    ) -> Result<Self> {
        Self::start_with_call_timeout(
            socket,
            frames,
            region,
            retirements,
            number,
            Self::CALL_TIMEOUT,
        )
    }

    pub(in crate::cache::cache_stores::shared) fn start_with_call_timeout(
        socket: FrameSocket,
        frames: FrameReceiver,
        region: Option<Arc<ClientRegion>>,
        retirements: Arc<Mutex<ClientRetirements>>,
        number: u64,
        call_timeout: Duration,
    ) -> Result<Self> {
        #[cfg(all(feature = "shuttle", any(test, t4_simulated)))]
        let _ = call_timeout;
        let outgoing = Arc::new(FrameSender::start(socket)?);
        let mut frames = frames;
        let calls = Arc::new(CallTable {
            retirements,
            relay: outgoing.share_shutdown_and_relay(&mut frames),
            #[cfg(not(all(feature = "shuttle", any(test, t4_simulated))))]
            outgoing: Arc::downgrade(&outgoing),
            owner_gone: AtomicBool::new(false),
            connected: Default::default(),
            calls: Mutex::default(),
        });
        let lent = Arc::new(LentSpans::default());
        #[cfg(test)]
        let traffic = Arc::new(Traffic::default());
        let reader = OwnerFrames {
            frames,
            calls: Arc::clone(&calls),
            lent: Arc::clone(&lent),
            #[cfg(not(all(feature = "shuttle", any(test, t4_simulated))))]
            call_timeout,
            #[cfg(test)]
            traffic: Arc::clone(&traffic),
        };
        let reader = thread::Builder::new()
            .name("t4-client-reader".into())
            .spawn(move || reader.run())?;
        Ok(Self {
            region,
            lent,
            #[cfg(test)]
            traffic,
            calls,
            number,
            outgoing,
            reader: Some(reader),
        })
    }

    pub(super) async fn call(&self, call: impl FnOnce(u64) -> ClientFrame) -> Result<OwnerFrame> {
        let waiting = self.calls.wait()?;
        self.tell(call(waiting.number));
        waiting.await
    }

    pub(super) fn send_read_call(
        &self,
        read: u64,
        armed: bool,
        call: impl FnOnce(u64) -> ClientFrame,
    ) -> Result<WaitingCall> {
        let waiting = self.calls.wait_for_read(read, armed)?;
        self.tell(call(waiting.number));
        Ok(waiting)
    }

    pub(super) fn admit_read(&self) -> Result<Option<(u64, [WaitingCall; 2])>> {
        self.calls.start_read()
    }

    pub(super) fn send_read_pair(
        &self,
        read: u64,
        [started, finish]: &[WaitingCall; 2],
        start: impl FnOnce(u64) -> Vec<u8>,
    ) {
        let frames = [
            start(started.number).into(),
            ClientFrame::Finish {
                call: finish.number,
                read,
            }
            .into_parts(),
        ];
        self.flush_and_attach_receipt(started.number, PendingRetirement::StartRead);
        #[cfg(test)]
        for frame in &frames {
            (self.traffic.sent).fetch_add(frame.len() as u64, Ordering::Relaxed);
        }
        self.outgoing.send(frames);
    }

    pub(super) fn tell(&self, frame: ClientFrame) {
        let frame = frame.into_parts();
        #[cfg(test)]
        (self.traffic.sent).fetch_add(frame.len() as u64, Ordering::Relaxed);
        self.outgoing.send([frame]);
    }

    pub(in crate::cache::cache_stores::shared) fn flush_retirements(
        &self,
        pending: &mut ClientRetirements,
    ) -> Option<RetirementReceipt> {
        pending.flush_pending_to(self.number, |wire| self.tell_encoded(wire))
    }

    fn tell_encoded(&self, wire: Vec<u8>) {
        if !wire.is_empty() {
            #[cfg(test)]
            (self.traffic.sent).fetch_add(wire.len() as u64, Ordering::Relaxed);
            self.outgoing.send([wire]);
        }
    }

    pub(in crate::cache::cache_stores::shared) fn try_flush_retirement(
        &self,
        pending: &mut ClientRetirements,
        frame: &ClientFrame,
    ) {
        pending.try_flush_eager(self.number, || self.try_tell_uncongested(frame));
    }

    fn try_tell_uncongested(&self, frame: &ClientFrame) -> bool {
        let encoded = frame.encode();
        #[cfg(test)]
        let len = encoded.len() as u64;
        let sent = self.outgoing.try_send_uncongested(encoded);
        #[cfg(test)]
        if sent {
            (self.traffic.sent).fetch_add(len, Ordering::Relaxed);
        }
        sent
    }

    pub(super) async fn tell_backpressured(&self, frame: ClientFrame) {
        let encoded = frame.into_parts();
        #[cfg(test)]
        (self.traffic.sent).fetch_add(encoded.len() as u64, Ordering::Relaxed);
        self.outgoing.send_backpressured(encoded).await;
    }

    pub(super) fn version_ids(&self) -> VersionIdSource {
        VersionIdSource::Owner {
            connection: self.number,
        }
    }

    fn flush_and_attach_receipt(
        &self,
        call: u64,
        bind: fn(RetirementReceipt) -> PendingRetirement,
    ) {
        let receipt = self.flush_retirements(
            &mut self
                .calls
                .retirements
                .lock()
                .unwrap_or_else(PoisonError::into_inner),
        );
        if let Some(receipt) = receipt
            && let Some(entry) = self.calls.calls().waiting.get_mut(call)
        {
            entry.retirement = Some(bind(receipt));
        }
    }

    pub(in crate::cache::cache_stores::shared) async fn known_size(
        &self,
        path: &[u8],
        e_tag: Option<&str>,
    ) -> Result<Option<u64>> {
        if path.len() > PathTable::MAX_PATH_LEN
            || e_tag.is_some_and(|tag| tag.len() > PathTable::MAX_ETAG_LEN)
        {
            return Ok(None);
        }
        self.size_request(|call| ClientFrame::KnownSize {
            call,
            path: Bytes::copy_from_slice(path),
            e_tag: e_tag.map(Into::into),
        })
        .await
    }

    pub(in crate::cache::cache_stores::shared) async fn sync_barrier(&self) -> Result<()> {
        self.size_request(ClientFrame::sync_barrier)
            .await
            .map(|_| ())
    }

    async fn size_request(&self, frame: impl FnOnce(u64) -> ClientFrame) -> Result<Option<u64>> {
        let waiting = self.calls.wait()?;
        let request = frame(waiting.number);
        self.flush_and_attach_receipt(waiting.number, PendingRetirement::KnownSize);
        self.tell(request);
        match waiting.await? {
            OwnerFrame::KnownSize { size, .. } => Ok(size),
            answer => Err(Self::unexpected(&answer)),
        }
    }

    /// For an owner that left before it retired the version of `path` it was told to.
    pub(super) fn retire_unacknowledged(&self, path: &[u8]) {
        ClientRetirements::retire_path(&self.calls.retirements, path);
    }

    pub(super) fn release_read(&self, read: u64) {
        let removed = self.calls.calls().reads.remove(&read);
        debug_assert!(removed.is_some());
    }

    /// None once the owner is gone: it would never come back.
    pub(super) fn span(&self, len: u64) -> Option<RegionSpan> {
        let region = self.region.as_ref().filter(|_| !self.owner_gone())?;
        region.span(len)
    }

    pub(super) fn keep_until_ended(&self, read: u64, spans: Vec<Arc<RegionSpan>>) {
        self.lent.keep_until_ended(read, spans);
    }

    // The reader can fail before the role publishes this connection. In that case
    // fail_all installs None first. Private retirement sessions never publish a flag.
    pub(in crate::cache::cache_stores::shared) fn track_connection(
        &self,
        connected: &Arc<StdAtomicBool>,
    ) {
        self.calls.connected.get_or_init(|| {
            connected.store(true, Ordering::Relaxed);
            Some(Arc::clone(connected))
        });
    }

    pub(in crate::cache) fn owner_gone(&self) -> bool {
        self.calls.owner_gone()
    }

    pub(super) fn zero_copy_min_bytes(&self) -> usize {
        self.region
            .as_ref()
            .map_or(0, |region| region.zero_copy_min_bytes())
    }

    pub(in crate::cache) fn has_region(&self) -> bool {
        self.region.is_some()
    }

    #[cfg(all(test, feature = "shuttle", feature = "object-store"))]
    pub(in crate::cache) fn region_free_pages(&self) -> Option<u64> {
        self.region.as_ref().map(|region| region.free_pages())
    }

    /// Every span free: none lent to the owner, none held by a caller's bytes.
    #[cfg(all(
        feature = "shuttle",
        feature = "object-store",
        any(test, all(feature = "__fuzz", t4_simulated))
    ))]
    pub(in crate::cache) fn region_all_free(&self) -> bool {
        self.region
            .as_ref()
            .is_none_or(|region| region.free_pages() == region.total_pages())
    }

    #[cfg(all(test, feature = "object-store"))]
    pub(in crate::cache::cache_stores::shared) fn region(&self) -> Option<&Arc<ClientRegion>> {
        self.region.as_ref()
    }

    #[cfg(test)]
    pub(in crate::cache) fn socket_bytes(&self) -> (u64, u64) {
        let traffic = &self.traffic;
        (
            traffic.sent.load(Ordering::Relaxed),
            traffic.taken.load(Ordering::Relaxed),
        )
    }

    #[cfg(all(test, feature = "shuttle", feature = "object-store"))]
    pub(in crate::cache) fn region_holds(&self, bytes: &[u8]) -> bool {
        self.region
            .as_ref()
            .is_some_and(|region| region.holds(bytes))
    }

    #[cfg(all(
        feature = "shuttle",
        feature = "object-store",
        any(test, all(feature = "__fuzz", t4_simulated))
    ))]
    pub(in crate::cache) fn calls_waiting(&self) -> Vec<u64> {
        let mut waiting: Vec<u64> = self
            .calls
            .calls()
            .waiting
            .values()
            .map(|entry| entry.number)
            .collect();
        waiting.sort_unstable();
        waiting
    }

    #[cfg(all(
        any(test, all(feature = "__fuzz", t4_simulated)),
        feature = "shuttle",
        feature = "object-store"
    ))]
    pub(in crate::cache) fn open_read_count(&self) -> usize {
        self.calls.calls().reads.len()
    }

    pub(super) fn unexpected(answer: &OwnerFrame) -> Error {
        Error::Io(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("the owner answered a call with {answer:?}"),
        ))
    }
}

impl Drop for OwnerConnection {
    fn drop(&mut self) {
        self.outgoing.close();
        if let Some(reader) = self.reader.take() {
            drop(reader.join());
        }
    }
}

struct CallTable {
    retirements: Arc<Mutex<ClientRetirements>>,
    // Socket threads must never wait for an executor lock across a join.
    relay: Arc<WakerRelay>,
    #[cfg(not(all(feature = "shuttle", any(test, t4_simulated))))]
    outgoing: std::sync::Weak<FrameSender>,
    owner_gone: AtomicBool,
    connected: std::sync::OnceLock<Option<Arc<StdAtomicBool>>>,
    calls: Mutex<CallState>,
}

enum PendingRetirement {
    StartRead(RetirementReceipt),
    KnownSize(RetirementReceipt),
}

impl PendingRetirement {
    fn acknowledged_by(self, answer: &OwnerFrame) -> Option<RetirementReceipt> {
        match (self, answer) {
            (
                Self::StartRead(receipt),
                OwnerFrame::Started { .. }
                | OwnerFrame::Bypass { .. }
                | OwnerFrame::Uncacheable { .. }
                | OwnerFrame::Failed { .. },
            ) => Some(receipt),
            (Self::KnownSize(receipt), OwnerFrame::KnownSize { .. }) => Some(receipt),
            _ => None,
        }
    }
}

struct Reply {
    frame: OwnerFrame,
    events: Vec<IoEvent<'static>>,
}

struct CallEntry {
    collect_for: Option<u64>,
    number: u64,
    retirement: Option<PendingRetirement>,
    completion: Arc<TaskCompletion<Reply>>,
    #[cfg(not(all(feature = "shuttle", any(test, t4_simulated))))]
    armed_at: Option<std::time::Instant>,
}

#[derive(Default)]
struct ReadEvents {
    queued: Vec<IoEvent<'static>>,
    waker: Option<Waker>,
}

#[derive(Default)]
struct CallState {
    next_read: u64,
    reads: BTreeMap<u64, ReadEvents>,
    next: u64,
    waiting: CallSlots,
    owner_gone: bool,
}

impl CallState {
    #[expect(clippy::expect_used, reason = "The active call owns this read number.")]
    fn events(&mut self, read: u64) -> &mut ReadEvents {
        self.reads.get_mut(&read).expect("live read number")
    }
}

// A deferred Finish can outlive many turns of the index. A session can
// also have 256 open reads plus their StartRead, TakeGets and Commit calls.
struct CallSlots {
    slots: Box<[Option<CallEntry>]>,
    collisions: std::collections::HashMap<u64, CallEntry>,
}

impl Default for CallSlots {
    fn default() -> Self {
        Self {
            slots: (0..256).map(|_| None).collect(),
            collisions: Default::default(),
        }
    }
}

impl CallSlots {
    fn insert(&mut self, entry: CallEntry) {
        let slot = &mut self.slots[(entry.number & 0xff) as usize];
        if slot.is_none() {
            *slot = Some(entry);
        } else {
            self.collisions.insert(entry.number, entry);
        }
    }

    fn get_mut(&mut self, number: u64) -> Option<&mut CallEntry> {
        self.slots
            .get_mut((number & 0xff) as usize)
            .and_then(Option::as_mut)
            .filter(|entry| entry.number == number)
            .or_else(|| self.collisions.get_mut(&number))
    }

    fn remove(&mut self, number: u64) -> Option<CallEntry> {
        self.slots
            .get_mut((number & 0xff) as usize)
            .and_then(|slot| slot.take_if(|entry| entry.number == number))
            .or_else(|| self.collisions.remove(&number))
    }

    #[cfg(any(test, not(all(feature = "shuttle", t4_simulated)), feature = "__fuzz"))]
    fn values(&self) -> impl Iterator<Item = &CallEntry> {
        self.slots.iter().flatten().chain(self.collisions.values())
    }
}

impl CallTable {
    fn wait(self: &Arc<Self>) -> Result<WaitingCall> {
        let [call] = self.register(&mut self.calls(), None, [true])?;
        Ok(call)
    }

    fn wait_for_read(self: &Arc<Self>, read: u64, armed: bool) -> Result<WaitingCall> {
        let [call] = self.register(&mut self.calls(), Some(read), [armed])?;
        Ok(call)
    }

    /// Admit the read and both calls together. Excess reads bypass the shared owner.
    fn start_read(self: &Arc<Self>) -> Result<Option<(u64, [WaitingCall; 2])>> {
        let mut calls = self.calls();
        if calls.reads.len() >= MAX_OPEN_READS {
            return Ok(None);
        }
        let read = calls.next_read;
        let pair = self.register(&mut calls, Some(read), [true, false])?;
        calls.next_read += 1;
        calls.reads.insert(read, ReadEvents::default());
        Ok(Some((read, pair)))
    }

    fn register<const N: usize>(
        self: &Arc<Self>,
        calls: &mut CallState,
        collect_for: Option<u64>,
        armed: [bool; N],
    ) -> Result<[WaitingCall; N]> {
        if calls.owner_gone {
            return Err(Self::gone_error());
        }
        let base = calls.next;
        calls.next = base.checked_add(N as u64).ok_or_else(Self::gone_error)?;
        #[cfg(not(all(feature = "shuttle", any(test, t4_simulated))))]
        let now = armed.iter().any(|&a| a).then(std::time::Instant::now);
        #[cfg(all(feature = "shuttle", any(test, t4_simulated)))]
        let _ = armed;
        Ok(std::array::from_fn(|idx| {
            let number = base + idx as u64;
            let answer = Arc::new(TaskCompletion::new());
            calls.waiting.insert(CallEntry {
                number,
                collect_for,
                retirement: None,
                completion: Arc::clone(&answer),
                #[cfg(not(all(feature = "shuttle", any(test, t4_simulated))))]
                armed_at: if armed[idx] { now } else { None },
            });
            WaitingCall {
                table: Arc::clone(self),
                number,
                answer,
                allow_spin: true,
                in_table: true,
            }
        }))
    }

    // Finish can wait for a different client's remote fetch. Only a round trip
    // independent of the claim can distinguish that wait from a silent owner.
    #[cfg(not(all(feature = "shuttle", any(test, t4_simulated))))]
    fn check_progress(
        self: &Arc<Self>,
        last_read: Option<std::time::Instant>,
        timeout: Duration,
        probe: &mut Option<WaitingCall>,
    ) -> Result<()> {
        if last_read.is_some_and(|at| at.elapsed() < timeout) {
            return Ok(());
        }
        let calls = self.calls();
        if let Some(first) = calls
            .waiting
            .values()
            .filter_map(|entry| entry.armed_at)
            .min()
        {
            if first.elapsed() >= timeout {
                return Err(io::Error::new(
                    io::ErrorKind::TimedOut,
                    "shared cache owner stopped answering calls",
                )
                .into());
            }
        } else if calls.waiting.values().next().is_some() {
            drop(calls);
            let sender = self.outgoing.upgrade().ok_or_else(Self::gone_error)?;
            let waiting = self.wait()?;
            sender.send([ClientFrame::sync_barrier(waiting.number).into_parts()]);
            *probe = Some(waiting);
        }
        Ok(())
    }

    // A 1 GiB read spans at most 1025 blocks, with two events per disk hit.
    const MAX_READ_EVENTS: usize = 4096;

    fn disk_read(&self, read: u64, event: IoEvent<'static>) -> Result<()> {
        let waker = {
            let mut calls = self.calls();
            let Some(events) = calls.reads.get_mut(&read) else {
                // EndRead and the last disk events can cross on the socket.
                return Ok(());
            };
            if events.queued.len() == Self::MAX_READ_EVENTS {
                return Err(FrameReader::malformed("too many disk events for one read"));
            }
            events.queued.push(event);
            events.waker.take()
        };
        if let Some(waker) = waker {
            self.relay.wake(waker);
        }
        Ok(())
    }

    /// An answer to a call given up is dropped, not an error.
    fn answer(&self, answer: OwnerFrame) -> Result<()> {
        let Some(call) = answer.call() else {
            return Err(FrameReader::malformed("answer: of no call"));
        };
        let (waiting, events) = {
            let mut calls = self.calls();
            if call >= calls.next {
                return Err(FrameReader::malformed("answer: to no call made"));
            }
            let Some(waiting) = calls.waiting.remove(call) else {
                return Ok(());
            };
            let events = waiting
                .collect_for
                .and_then(|read| calls.reads.get_mut(&read))
                .map(|events| std::mem::take(&mut events.queued))
                .unwrap_or_default();
            (waiting, events)
        };
        // The reply proves FIFO progress even if the caller never polls again.
        if let Some(receipt) = waiting
            .retirement
            .and_then(|pending| pending.acknowledged_by(&answer))
        {
            self.retirements
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .confirm(receipt);
        }
        if let Some(waker) = waiting.completion.complete_taking_waker(Ok(Reply {
            frame: answer,
            events,
        })) {
            self.relay.wake(waker);
        }
        Ok(())
    }

    fn give_up(&self, number: u64) {
        self.calls().waiting.remove(number);
    }

    fn owner_gone(&self) -> bool {
        self.owner_gone.load(Ordering::Acquire)
    }

    fn fail_all(&self) {
        let waiting = {
            let mut calls = self.calls();
            // Clear once, before a successor can replace this connection.
            if !calls.owner_gone
                && let Some(connected) = self.connected.get_or_init(|| None)
            {
                connected.store(false, Ordering::Relaxed);
            }
            calls.owner_gone = true;
            self.owner_gone.store(true, Ordering::Release);
            let waiting = &mut calls.waiting;
            let slots = std::mem::take(&mut waiting.slots);
            let collisions = std::mem::take(&mut waiting.collisions);
            slots
                .into_vec()
                .into_iter()
                .flatten()
                .chain(collisions.into_values())
        };
        for call in waiting {
            if let Some(waker) = call
                .completion
                .complete_taking_waker(Err(Self::gone_error()))
            {
                self.relay.wake(waker);
            }
        }
    }

    fn gone_error() -> Error {
        Error::Io(io::Error::new(
            io::ErrorKind::BrokenPipe,
            "the owner of the shared cache is gone",
        ))
    }

    fn calls(&self) -> MutexGuard<'_, CallState> {
        self.calls.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// Dropped unanswered, the call is given up: the owner never answers a read's calls once it ends.
pub(super) struct WaitingCall {
    table: Arc<CallTable>,
    number: u64,
    answer: Arc<TaskCompletion<Reply>>,
    allow_spin: bool,
    in_table: bool,
}

impl WaitingCall {
    /// Only the sequential StartRead, TakeGets and Finish calls consume disk events.
    /// Concurrent fetches wait for Commit independently.
    pub(super) async fn for_read(
        mut self,
        read: u64,
        reads: &dyn ReadPolicy,
    ) -> Result<OwnerFrame> {
        let mut subscribed = false;
        std::future::poll_fn(|cx| {
            let mut result = Pin::new(&mut self).poll_reply(cx);
            let batch = if let Poll::Ready(Ok(reply)) = &mut result {
                // An immediate reply needs no second lock. Only a prior poll can leave a waker.
                if subscribed {
                    let old = self.table.calls().events(read).waker.take();
                    drop(old);
                }
                std::mem::take(&mut reply.events)
            } else {
                let waker = result.is_pending().then(|| cx.waker().clone());
                let mut calls = self.table.calls();
                // A removed call owns its batch. Do not drain a later reply's events.
                if result.is_pending() && calls.waiting.get_mut(self.number).is_none() {
                    return Poll::Pending;
                }
                let events = calls.events(read);
                subscribed = waker.is_some();
                let batch = std::mem::take(&mut events.queued);
                let old = std::mem::replace(&mut events.waker, waker);
                drop(calls);
                drop(old);
                batch
            };
            for event in batch {
                reads.on_io(&event);
            }
            result.map_ok(|reply| reply.frame)
        })
        .await
    }

    /// Disables the short pre-sleep spin for calls waiting on remote fetches or in-flight work.
    pub(super) fn disable_spin(&mut self) {
        self.allow_spin = false;
    }

    fn poll_once(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        spin: impl FnOnce(&TaskCompletion<Reply>),
    ) -> Poll<Result<Reply>> {
        let this = self.get_mut();
        if this.allow_spin {
            this.allow_spin = false;
            spin(&this.answer);
        }
        if !this.answer.is_ready() {
            this.table.relay.try_start()?;
        }
        let poll = this.answer.poll_result(cx);
        if poll.is_ready() {
            this.in_table = false;
        }
        poll
    }

    fn poll_reply(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<Reply>> {
        self.poll_once(cx, |answer| {
            let _ = SpinWait::BEFORE_SLEEP.until(|| Ok::<_, Infallible>(answer.is_ready()));
        })
    }
}

impl Future for WaitingCall {
    type Output = Result<OwnerFrame>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        self.poll_reply(cx).map_ok(|reply| reply.frame)
    }
}

impl Drop for WaitingCall {
    fn drop(&mut self) {
        if self.in_table {
            self.answer.cancel();
            self.table.give_up(self.number);
        }
    }
}

/// Spans of reads the client ended that the owner may still touch, until it ends them too.
/// A closed connection ends none: the owner may still be landing bytes staged in them.
#[derive(Default)]
struct LentSpans {
    reads: Mutex<BTreeMap<u64, Vec<Arc<RegionSpan>>>>,
}

impl LentSpans {
    fn keep_until_ended(&self, read: u64, spans: Vec<Arc<RegionSpan>>) {
        if spans.is_empty() {
            return;
        }
        self.reads().entry(read).or_default().extend(spans);
    }

    fn ended(&self, read: u64) {
        let spans = self.reads().remove(&read);
        drop(spans);
    }

    fn reads(&self) -> MutexGuard<'_, BTreeMap<u64, Vec<Arc<RegionSpan>>>> {
        self.reads.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

impl Drop for LentSpans {
    fn drop(&mut self) {
        let reads = self.reads.get_mut().unwrap_or_else(PoisonError::into_inner);
        for span in std::mem::take(reads).into_values().flatten() {
            span.leave_to_owner();
        }
    }
}

struct OwnerFrames {
    frames: FrameReceiver,
    calls: Arc<CallTable>,
    lent: Arc<LentSpans>,
    #[cfg(not(all(feature = "shuttle", any(test, t4_simulated))))]
    call_timeout: Duration,
    #[cfg(test)]
    traffic: Arc<Traffic>,
}

#[cfg(test)]
#[derive(Default)]
struct Traffic {
    sent: AtomicU64,
    taken: AtomicU64,
}

struct OwnerFramesShutdown<'a>(&'a mut OwnerFrames);

impl Drop for OwnerFramesShutdown<'_> {
    fn drop(&mut self) {
        self.0.calls.fail_all();
        self.0.frames.shut_down();
    }
}

impl OwnerFrames {
    fn run(mut self) {
        let shutdown = OwnerFramesShutdown(&mut self);
        drop(shutdown.0.take_frames());
    }

    fn take_frames(&mut self) -> Result<()> {
        #[cfg(not(all(feature = "shuttle", any(test, t4_simulated))))]
        let mut probe = None;
        loop {
            let body = match self.frames.receive(FrameSocket::MOST_BYTES) {
                Ok(Some(body)) => body,
                Ok(None) => return Ok(()),
                // Check idle calls after the periodic timeout.
                Err(error) if error.kind() == io::ErrorKind::WouldBlock => {
                    #[cfg(not(all(feature = "shuttle", any(test, t4_simulated))))]
                    self.calls.check_progress(
                        self.frames.last_read_at(),
                        self.call_timeout,
                        &mut probe,
                    )?;
                    continue;
                }
                Err(error) => return Err(error.into()),
            };
            #[cfg(test)]
            (self.traffic.taken).fetch_add(8 + body.len() as u64, Ordering::Relaxed);
            match OwnerFrame::decode(body)? {
                OwnerFrame::DiskRead {
                    read,
                    drive,
                    bytes,
                    phase,
                } => {
                    let io = Io::DiskRead { drive, bytes };
                    self.calls.disk_read(read, IoEvent::new(io, phase))?;
                }
                OwnerFrame::Ended { read } => self.lent.ended(read),
                answer => self.calls.answer(answer)?,
            }
        }
    }
}

#[cfg(test)]
mod tests;
