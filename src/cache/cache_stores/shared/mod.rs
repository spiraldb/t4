use std::collections::HashMap;
use std::ops::Range;
use std::sync::OnceLock;
use std::sync::PoisonError;
use std::sync::atomic::AtomicBool as StdAtomicBool;
use std::task::Poll;
use std::task::Waker;
use std::time::Duration;

use futures_util::future::BoxFuture;

use super::InProcessCacheStore;
use super::ReadFallback;
use super::ReadStart;
use super::StoreRound;
use super::TierSettings;
use crate::cache::policy::ReadIntent;
use crate::cache::policy::ReadPolicy;
use crate::cache::storage::ObjectCache;
use crate::cache::storage::PathRetirement;
use crate::cache::storage::PathTable;
use crate::io::WakerSlots;
use crate::io::error::Error;
use crate::io::error::Result;
use crate::io::sync::Arc;
use crate::io::sync::Mutex;
use crate::io::sync::MutexGuard;
use crate::io::sync::RwLock;
#[cfg(test)]
use crate::io::sync::atomic::AtomicBool;
use crate::io::sync::atomic::AtomicU64;
use crate::io::sync::atomic::Ordering;
use crate::io::sync::catch_foreign_unwind;
use crate::io::sync::cooperative_yield;
use crate::io::sync::thread;
use crate::io::time::Clock;

mod client;
#[cfg(all(
    feature = "shuttle",
    feature = "object-store",
    any(test, all(feature = "__fuzz", t4_simulated))
))]
pub(in crate::cache) mod fuzzing;
mod owner;
mod protocol;
mod spin_wait;

pub(super) use client::ClientFetch;
pub(super) use client::ClientOutput;
use client::ClientRead;
pub(super) use client::ClientRound;
pub(super) use client::OwnerConnection;
use owner::OwnerListener;
#[cfg(feature = "__fuzz")]
pub use protocol::FuzzedFrame;

pub(in crate::cache) struct SharedCacheStore {
    role: Arc<CacheRole>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Probe {
    Read,
    Size,
    Barrier(u64),
}

impl Probe {
    fn barrier_generation(self) -> Option<u64> {
        match self {
            Self::Barrier(generation) => Some(generation),
            _ => None,
        }
    }
}

enum ProbeWait {
    Final(HandoffWait),
    Joined { done: HandoffWait, barriers: u64 },
}

/// All waiters receive the same handoff or disconnect signal.
#[derive(Clone, Default)]
struct HandoffWait(Arc<Mutex<HandoffWaiters>>);

#[derive(Default)]
struct HandoffWaiters {
    done: bool,
    waiters: WakerSlots,
}

struct HandoffSignal(HandoffWait);

impl HandoffSignal {
    fn pair() -> (Self, HandoffWait) {
        let wait = HandoffWait::default();
        (Self(wait.clone()), wait)
    }
}

impl Drop for HandoffSignal {
    fn drop(&mut self) {
        let waiters = {
            let mut state = self.0.lock();
            state.done = true;
            state.waiters.take_all()
        };
        WakerSlots::wake_all(waiters);
    }
}

impl HandoffWait {
    fn lock(&self) -> MutexGuard<'_, HandoffWaiters> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    async fn wait(&self) {
        struct Registration<'a> {
            wait: &'a HandoffWait,
            slot: Option<u64>,
        }

        impl Drop for Registration<'_> {
            fn drop(&mut self) {
                WakerSlots::clear_locked(
                    &mut self.slot,
                    || self.wait.lock(),
                    |state| &mut state.waiters,
                );
            }
        }

        let mut registration = Registration {
            wait: self,
            slot: None,
        };
        std::future::poll_fn(|cx| {
            WakerSlots::poll_locked(
                &mut registration.slot,
                cx,
                || self.lock(),
                |state| (state.done.then_some(()), &mut state.waiters),
            )
        })
        .await;
    }
}

#[derive(Default)]
struct HandoffState {
    active: Option<HandoffWait>,
    // Count barrier starts so a late waiter can recognize an already finished retry.
    barriers: u64,
    next_try: Duration,
    closed: bool,
}

pub(in crate::cache) struct CacheRole {
    #[cfg(all(feature = "shuttle", any(test, t4_simulated)))]
    transport: protocol::Transport,
    clock: Clock,
    owned: OnceLock<OwnedCache>,
    client: RwLock<Option<Arc<OwnerConnection>>>,
    connected: Arc<StdAtomicBool>,
    hand_off: Mutex<HandOff>,
    state: Arc<Mutex<HandoffState>>,
    #[cfg(test)]
    fail_next_spawn: AtomicBool,
    /// Lock order: `state -> client`, `hand_off -> retirements -> state`,
    /// `retirements -> client -> FrameSender`.
    /// `try_open_local` holds `retirements` across `owned.set` so `record_retirement`'s re-check
    /// of `local_store()` under `retirements` never misses a concurrent takeover.
    retirements: Arc<Mutex<ClientRetirements>>,
    /// Read the outbox watermark without its mutex on cache hits.
    confirmed_generation: Arc<AtomicU64>,
}

struct OwnedCache {
    /// Drops first, and with it its sessions' handles on the cache.
    _listener: Option<OwnerListener>,
    store: InProcessCacheStore,
}

struct HandOff {
    tiers: TierSettings,
    connections: u64,
}

enum Server<'s> {
    Owned(&'s InProcessCacheStore),
    Owner(Arc<OwnerConnection>),
    NoOwner,
}

impl SharedCacheStore {
    /// A new owner can refuse connections until its listener starts.
    #[expect(
        clippy::unwrap_in_result,
        clippy::unwrap_used,
        reason = "A poisoned lock invalidates the protected state."
    )]
    pub(in crate::cache) fn open(
        tiers: TierSettings,
        wait: Duration,
        clock: Clock,
        #[cfg(all(feature = "shuttle", any(test, t4_simulated)))] transport: protocol::Transport,
    ) -> Result<Self> {
        let retirements = ClientRetirements::new(tiers.client_retirement_capacity());
        let confirmed_generation = retirements.lock().unwrap().confirmed_generation();
        let store = CacheRole {
            #[cfg(all(feature = "shuttle", any(test, t4_simulated)))]
            transport,
            clock,
            owned: OnceLock::new(),
            client: RwLock::new(None),
            connected: Arc::default(),
            retirements,
            confirmed_generation,
            state: Arc::default(),
            #[cfg(test)]
            fail_next_spawn: Default::default(),
            hand_off: Mutex::new(HandOff {
                tiers,
                connections: 0,
            }),
        };
        store.connect_until(wait)?;
        Ok(Self {
            role: Arc::new(store),
        })
    }
}

impl Drop for SharedCacheStore {
    fn drop(&mut self) {
        self.role.close();
    }
}

impl CacheRole {
    fn close(&self) {
        // A handoff worker can outlive the last handle to the store.
        self.state
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .closed = true;
    }

    fn is_closed(&self) -> bool {
        self.state
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .closed
    }

    const RETRY: Duration = Duration::from_millis(10);

    fn connect_until(&self, wait: Duration) -> Result<()> {
        let deadline = self.clock.now() + wait;
        let mut hand_off = self.hand_off();
        while !self.try_once(&mut hand_off)? {
            if self.clock.now() >= deadline {
                return Err(Error::Busy);
            }
            self.clock.wait(Self::RETRY);
        }
        Ok(())
    }

    async fn server(self: &Arc<Self>, probe: Probe) -> Server<'_> {
        let mut joined_at = None;
        loop {
            match self.live() {
                Server::NoOwner => {}
                server => return server,
            }
            match self.probe(probe, joined_at) {
                Some(ProbeWait::Joined { done, barriers }) => {
                    done.wait().await;
                    // A second non-barrier attempt suffices unless shutdown closed the
                    // client in the meantime. A closed client only starts barriers.
                    if joined_at.is_some() && !self.is_closed() {
                        break;
                    }
                    if let Probe::Barrier(target) = probe
                        && self.confirmed_generation.load(Ordering::Acquire) >= target
                    {
                        break;
                    }
                    joined_at = Some(barriers);
                }
                Some(ProbeWait::Final(done)) => {
                    done.wait().await;
                    break;
                }
                None => break,
            }
        }
        self.live()
    }

    fn local_store(&self) -> Option<&InProcessCacheStore> {
        self.owned.get().map(|owned| &owned.store)
    }

    fn live(&self) -> Server<'_> {
        if let Some(store) = self.local_store() {
            return Server::Owned(store);
        }
        let client = self.client.read().unwrap_or_else(PoisonError::into_inner);
        // A takeover can publish the local cache before this read acquires the lock.
        if let Some(store) = self.local_store() {
            return Server::Owned(store);
        }
        match client.as_ref() {
            Some(owner) if !owner.owner_gone() => Server::Owner(Arc::clone(owner)),
            _ => Server::NoOwner,
        }
    }

    fn spawn_handoff(
        &self,
        worker: impl FnOnce() + Send + 'static,
    ) -> std::io::Result<thread::JoinHandle<()>> {
        #[cfg(test)]
        if self.fail_next_spawn.swap(false, Ordering::Relaxed) {
            return Err(std::io::Error::other("handoff thread creation failed"));
        }
        thread::Builder::new()
            .name("t4-handoff".into())
            .spawn(worker)
    }

    // Only the worker touches the tier settings. Pollers share its completion and never
    // hold the state lock across replay, a socket handshake, or a thread join.
    fn probe(self: &Arc<Self>, probe: Probe, joined_at: Option<u64>) -> Option<ProbeWait> {
        struct FinishHandoff {
            role: Option<Arc<CacheRole>>,
            state: Arc<Mutex<HandoffState>>,
            started: Duration,
            outcome: Option<Result<bool>>,
            _signal: HandoffSignal,
        }

        impl FinishHandoff {
            #[expect(clippy::expect_used, reason = "Only Drop takes the worker's role.")]
            fn role(&self) -> &CacheRole {
                self.role.as_deref().expect("live role")
            }
        }

        impl Drop for FinishHandoff {
            fn drop(&mut self) {
                let after =
                    catch_foreign_unwind(|| self.role().clock.now()).unwrap_or(self.started);
                // Shutdown can return as soon as active clears. Release the worker's
                // reference first, even if the last owner's placement policy panics.
                let role = self.role.take();
                catch_foreign_unwind(move || drop(role));

                let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
                state.active = None;
                state.next_try = match &self.outcome {
                    Some(Ok(true)) => after,
                    Some(Err(_)) | None => after + protocol::Hello::WAIT,
                    Some(Ok(false))
                        if after.saturating_sub(self.started) >= protocol::Hello::WAIT =>
                    {
                        after + protocol::Hello::WAIT
                    }
                    Some(Ok(false)) => after + CacheRole::RETRY,
                };
            }
        }

        let generation = probe.barrier_generation();
        let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        if (state.closed && generation.is_none()) || !matches!(self.live(), Server::NoOwner) {
            return None;
        }
        if let Some(target) = generation
            && self.confirmed_generation.load(Ordering::Acquire) >= target
        {
            return None;
        }
        // A barrier that started after the first join covers this caller. Share it
        // even if the worker finished before this caller resumed.
        if joined_at.is_some_and(|previous| previous != state.barriers) {
            return state.active.clone().map(ProbeWait::Final);
        }
        if let Some(active) = &state.active {
            return (probe != Probe::Read).then(|| {
                if generation.is_some() {
                    ProbeWait::Joined {
                        done: active.clone(),
                        barriers: state.barriers,
                    }
                } else {
                    ProbeWait::Final(active.clone())
                }
            });
        }
        let now = self.clock.now();
        // Each explicit barrier can reach a successor during read backoff.
        if generation.is_none() && now < state.next_try {
            return None;
        }
        let role = Arc::clone(self);
        let handoff_state = Arc::clone(&self.state);
        let (signal, done) = HandoffSignal::pair();
        // The first read can populate a new local cache. Release it before a remote
        // handshake. Other reads bypass this attempt and barriers await the full result.
        let (local, ready) = if probe == Probe::Read {
            let (local, ready) = HandoffSignal::pair();
            (Some(local), ready)
        } else {
            (None, done.clone())
        };
        let spawned = self.spawn_handoff(move || {
            // On takeover or unwind, signal the first read after FinishHandoff drops.
            let mut local = local;
            let mut finish = FinishHandoff {
                role: Some(role),
                state: handoff_state,
                started: now,
                outcome: None,
                _signal: signal,
            };
            let role = finish.role();
            let stale = role
                .client
                .write()
                .unwrap_or_else(PoisonError::into_inner)
                .take();
            drop(stale);
            // A user placement policy can panic. Its waiters still need a completion.
            finish.outcome = catch_foreign_unwind(|| {
                let mut hand_off = role.hand_off();
                if role.is_closed() {
                    if let Some(target) = generation
                        && role.confirmed_generation.load(Ordering::Acquire) < target
                    {
                        return role.deliver_once(&mut hand_off);
                    }
                    return Ok(false);
                }
                if role.try_open_local(&mut hand_off.tiers)? {
                    return Ok(true);
                }
                drop(hand_off);
                drop(local.take());
                role.try_connect_owner(&mut role.hand_off())
            });
        });
        if spawned.is_err() {
            state.next_try = now + Self::RETRY;
            return None;
        }
        // The worker needs this lock to clear its slot. Only count successful starts.
        if generation.is_some() {
            state.barriers += 1;
        }
        state.active = Some(done);
        Some(ProbeWait::Final(ready))
    }

    async fn shutdown(&self) -> Result<()> {
        let owner = loop {
            let active = {
                let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
                match &state.active {
                    Some(active) => Some(active.clone()),
                    None => {
                        state.closed = true;
                        None
                    }
                }
            };
            let Some(done) = active else {
                break self
                    .client
                    .write()
                    .unwrap_or_else(PoisonError::into_inner)
                    .take();
            };
            done.wait().await;
        };
        if let Some(store) = self.local_store() {
            return store.local_cache().shutdown().await;
        }
        if let Some(owner) = owner {
            owner.disconnect();
            let (signal, done) = HandoffSignal::pair();
            // If thread creation fails, dropping the closure joins `owner` inline.
            if thread::Builder::new()
                .name("t4-disconnect".into())
                .spawn(move || {
                    drop(owner);
                    drop(signal);
                })
                .is_ok()
            {
                done.wait().await;
            }
        }
        Ok(())
    }

    fn try_once(&self, hand_off: &mut HandOff) -> Result<bool> {
        if self.try_open_local(&mut hand_off.tiers)? {
            return Ok(true);
        }
        self.try_connect_owner(hand_off)
    }

    fn try_open_local(&self, tiers: &mut TierSettings) -> Result<bool> {
        match InProcessCacheStore::open_with(tiers, |store, first_file| {
            let mut ret = self
                .retirements
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            ret.flush_to_local(store.local_cache());
            // Replay can outlast the store. Hold `state` through `owned.set` so `Drop`
            // cannot close the role after the listener binds.
            let state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
            if state.closed {
                return Err(Error::Busy);
            }
            let listener = match first_file {
                Some(first_file) => OwnerListener::listen(
                    store.cache_arc(),
                    first_file,
                    #[cfg(all(feature = "shuttle", any(test, t4_simulated)))]
                    &self.transport,
                )?,
                None => None,
            };
            ret.confirm_local(&store.cache_arc());
            let guards = (state, ret);
            Ok((listener, guards))
        }) {
            Ok((store, (listener, guards))) => {
                let owned = OwnedCache {
                    _listener: listener,
                    store,
                };
                if self.owned.set(owned).is_err() {
                    unreachable!("a process takes the lock once, and owns the cache for good");
                }
                drop(guards);
                cooperative_yield();
                Ok(true)
            }
            Err(Error::Busy) => Ok(false),
            Err(error) => Err(error),
        }
    }

    // The handoff worker owns the socket through its reply and disconnect. It never
    // publishes a session or tries to acquire the file lock for a closed client.
    fn deliver_once(&self, hand_off: &mut HandOff) -> Result<bool> {
        struct WakeWorker(thread::Thread);

        impl std::task::Wake for WakeWorker {
            fn wake(self: Arc<Self>) {
                self.0.unpark();
            }
        }

        let Some(owner) = self.connect_owner(hand_off, false)? else {
            return Ok(false);
        };
        let waker = Waker::from(Arc::new(WakeWorker(thread::current())));
        let mut cx = std::task::Context::from_waker(&waker);
        let mut barrier = std::pin::pin!(owner.sync_barrier());
        loop {
            match barrier.as_mut().poll(&mut cx) {
                Poll::Ready(Ok(())) => {
                    // This private connection only flushes once. Its reply must cover that flush.
                    let pending = self
                        .retirements
                        .lock()
                        .unwrap_or_else(PoisonError::into_inner);
                    return Ok(pending.confirmed_on(hand_off.connections));
                }
                Poll::Ready(Err(Error::Io(error))) if OwnerConnection::owner_absent(&error) => {
                    return Ok(false);
                }
                Poll::Ready(Err(error)) => return Err(error),
                Poll::Pending => thread::park(),
            }
        }
    }

    fn connect_owner(
        &self,
        hand_off: &mut HandOff,
        include_region: bool,
    ) -> Result<Option<OwnerConnection>> {
        hand_off.connections += 1;
        let (file_system, first_file) = hand_off.tiers.owner_socket_target();
        OwnerConnection::connect(
            file_system,
            first_file,
            Arc::clone(&self.retirements),
            hand_off.connections,
            include_region,
            #[cfg(all(feature = "shuttle", any(test, t4_simulated)))]
            &self.transport,
        )
    }

    fn try_connect_owner(&self, hand_off: &mut HandOff) -> Result<bool> {
        if self.is_closed() {
            return Ok(false);
        }
        let Some(owner) = self.connect_owner(hand_off, true)? else {
            return Ok(false);
        };
        let owner = Arc::new(owner.with_zero_copy_min_bytes(hand_off.tiers.zero_copy_min_bytes()));
        let mut ret = self
            .retirements
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        owner.flush_retirements(&mut ret);
        let mut client = self.client.write().unwrap_or_else(PoisonError::into_inner);
        owner.track_connection(&self.connected);
        *client = Some(owner);
        Ok(true)
    }

    fn hand_off(&self) -> MutexGuard<'_, HandOff> {
        self.hand_off.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn record_retirement(
        &self,
        local_op: impl FnOnce(&InProcessCacheStore),
        record_op: impl FnOnce(&mut ClientRetirements) -> Option<protocol::ClientFrame>,
    ) -> u64 {
        if let Some(store) = self.local_store() {
            local_op(store);
            return 0;
        }
        // Bind `owner` outside `ret` so `Arc<OwnerConnection>` never drops under `retirements`.
        let live_owner;
        let mut ret = self
            .retirements
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if let Some(store) = self.local_store() {
            drop(ret);
            local_op(store);
            return 0;
        }
        let Some(frame) = record_op(&mut ret) else {
            return 0;
        };
        live_owner = self
            .client
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .as_ref()
            .filter(|owner| !owner.owner_gone())
            .cloned();
        if let Some(owner) = &live_owner {
            owner.try_flush_retirement(&mut ret, &frame);
        }
        ret.generation
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct RetirementReceipt {
    connection: u64,
    generation: u64,
}

/// Outbox enforcing client path-retirement durability across reconnects and client-to-owner
/// takeover (`try_connect_owner` and `try_open_local`), draining entries once an RPC on the same
/// FIFO connection confirms the owner processed them (and flushed any disk `Free` records).
struct ClientRetirements {
    /// The cache this process took over. A fetch of the owner before can still retire a path.
    local: std::sync::Weak<ObjectCache>,
    capacity: usize,
    overflowed_at_gen: Option<u64>,
    paths: HashMap<Box<[u8]>, (u64, protocol::OwnedPathRetirement)>,
    // Latest queued retirement, even when the outbox coalesces paths.
    generation: u64,
    flushed: Option<RetirementReceipt>,
    confirmed_generation: Arc<AtomicU64>,
}

impl ClientRetirements {
    #[cfg(all(feature = "shuttle", any(test, all(feature = "__fuzz", t4_simulated))))]
    fn unconfirmed(&self) -> usize {
        self.paths.len() + usize::from(self.overflowed_at_gen.is_some())
    }

    fn confirmed_generation(&self) -> Arc<AtomicU64> {
        Arc::clone(&self.confirmed_generation)
    }

    fn unconfirmed_generation(&self) -> Option<u64> {
        (!self.is_empty()).then_some(self.generation)
    }

    /// Coalesced byte budget for one reconnect/outbox flush (`1` slot in `FrameSender`, 1/4 of
    /// `FrameSender::MAX_QUEUED_BYTES = 32 MiB`).
    const MAX_COALESCED_REPLAY_BYTES: usize = 8 << 20;

    fn new(capacity: usize) -> Arc<Mutex<Self>> {
        Arc::new(Mutex::new(Self {
            local: std::sync::Weak::new(),
            capacity: capacity.max(1),
            overflowed_at_gen: None,
            paths: HashMap::new(),
            generation: 0,
            flushed: None,
            confirmed_generation: Arc::default(),
        }))
    }

    fn is_empty(&self) -> bool {
        self.overflowed_at_gen.is_none() && self.paths.is_empty()
    }

    fn clear(&mut self) {
        self.overflowed_at_gen = None;
        self.paths.clear();
    }

    fn record_all(&mut self) -> Option<protocol::ClientFrame> {
        self.generation += 1;
        self.overflowed_at_gen = Some(self.generation);
        self.paths.clear();
        Some(protocol::ClientFrame::ForgetAllPaths)
    }

    fn record_path(
        &mut self,
        path: &[u8],
        scope: PathRetirement<'_>,
    ) -> Option<protocol::ClientFrame> {
        if path.len() > PathTable::MAX_PATH_LEN {
            return None;
        }
        let owned = protocol::OwnedPathRetirement::from_retirement(scope)?;
        self.record_owned(path, owned.clone());
        Some(protocol::ClientFrame::ForgetPath {
            path: path.into(),
            scope: owned,
        })
    }

    /// For a fetch whose owner left before it retired the version it was told to.
    fn retire_path(pending: &Mutex<Self>, path: &[u8]) {
        let mut pending = pending.lock().unwrap_or_else(PoisonError::into_inner);
        let Some(cache) = pending.local.upgrade() else {
            return pending.record_owned(path, protocol::OwnedPathRetirement::All);
        };
        // The cache's last handle never drops under `retirements`.
        drop(pending);
        cache.forget_path(path, PathRetirement::All);
    }

    fn record_owned(&mut self, path: &[u8], owned: protocol::OwnedPathRetirement) {
        self.generation += 1;
        let g = self.generation;
        if self.overflowed_at_gen.is_some() {
            self.overflowed_at_gen = Some(g);
        } else if let Some((eg, existing)) = self.paths.get_mut(path) {
            *eg = g;
            if *existing != owned {
                *existing = protocol::OwnedPathRetirement::All;
            }
        } else if self.paths.len() < self.capacity {
            self.paths.insert(path.into(), (g, owned));
        } else {
            self.overflowed_at_gen = Some(g);
            self.paths.clear();
        }
    }

    fn try_flush_eager(&mut self, connection: u64, send: impl FnOnce() -> bool) {
        let expected = RetirementReceipt {
            connection,
            generation: self.generation - 1,
        };
        if self.flushed == Some(expected) && send() {
            self.flushed = Some(RetirementReceipt {
                connection,
                generation: self.generation,
            });
        }
    }

    fn flush_pending_to(
        &mut self,
        connection: u64,
        send: impl FnOnce(Vec<u8>),
    ) -> Option<RetirementReceipt> {
        if self
            .flushed
            .is_some_and(|last| last.connection > connection)
        {
            return None;
        }
        let receipt = RetirementReceipt {
            connection,
            generation: self.generation,
        };
        if self.flushed != Some(receipt) {
            let since = self
                .flushed
                .filter(|last| last.connection == connection)
                .map_or(0, |last| last.generation);
            send(self.replay_since(since));
            self.flushed = Some(receipt);
        }
        (!self.is_empty()).then_some(receipt)
    }

    fn replay_since(&self, since: u64) -> Vec<u8> {
        if self.overflowed_at_gen.is_some_and(|at| at > since) {
            return protocol::ClientFrame::ForgetAllPaths.encode();
        }
        let mut wire = Vec::new();
        for (path, (entry_gen, scope)) in &self.paths {
            if *entry_gen <= since {
                continue;
            }
            let encoded = protocol::ClientFrame::ForgetPath {
                path: path.clone(),
                scope: scope.clone(),
            }
            .encode();
            if wire.len() + encoded.len() > Self::MAX_COALESCED_REPLAY_BYTES {
                return protocol::ClientFrame::ForgetAllPaths.encode();
            }
            wire.extend_from_slice(&encoded);
        }
        wire
    }

    fn confirmed_on(&self, connection: u64) -> bool {
        self.flushed.is_some_and(|receipt| {
            receipt.connection == connection
                && self.confirmed_generation.load(Ordering::Acquire) >= receipt.generation
        })
    }

    fn confirm(&mut self, receipt: RetirementReceipt) {
        let covers = |last: RetirementReceipt| {
            last.connection == receipt.connection && receipt.generation <= last.generation
        };
        if !self.flushed.is_some_and(covers)
            || receipt.generation <= self.confirmed_generation.load(Ordering::Relaxed)
        {
            return;
        }
        self.confirmed_generation
            .store(receipt.generation, Ordering::Release);
        if receipt.generation >= self.generation {
            self.clear();
        } else if self.overflowed_at_gen.is_none() {
            self.paths
                .retain(|_, (generation, _)| *generation > receipt.generation);
        }
    }

    fn flush_to_local(&self, cache: &ObjectCache) {
        if self.overflowed_at_gen.is_some() {
            cache.forget_all_paths();
        } else {
            for (path, (_, scope)) in &self.paths {
                cache.forget_path(path, scope.as_ref());
            }
        }
    }

    /// `cache` takes the retirements that follow.
    fn confirm_local(&mut self, cache: &Arc<ObjectCache>) {
        self.local = Arc::downgrade(cache);
        let receipt = RetirementReceipt {
            connection: u64::MAX,
            generation: self.generation,
        };
        self.flushed = Some(receipt);
        self.confirm(receipt);
    }
}

impl SharedCacheStore {
    pub(in crate::cache) fn connected(&self) -> bool {
        self.role.connected.load(Ordering::Relaxed)
    }

    pub(super) fn local_cache(&self) -> Option<&ObjectCache> {
        self.role
            .local_store()
            .map(InProcessCacheStore::local_cache)
    }

    pub(super) async fn start_read<'s>(
        &'s self,
        path: &'s [u8],
        e_tag: &'s str,
        size: u64,
        range: Range<u64>,
        intent: Option<ReadIntent>,
        reads: &'s dyn ReadPolicy,
    ) -> Result<ReadStart<StoreRound<'s>>> {
        match self.role.server(Probe::Read).await {
            Server::Owned(store) => store.start_read(path, e_tag, size, range, intent, reads),
            Server::Owner(owner) => {
                let round =
                    ClientRead::start(owner, path, e_tag, size, range, intent, reads).await?;
                Ok(round.map(StoreRound::Client))
            }
            Server::NoOwner => Ok(Err(ReadFallback::Uncacheable)),
        }
    }

    pub(super) async fn known_size(&self, path: &[u8], e_tag: Option<&str>) -> Option<u64> {
        match self.role.server(Probe::Size).await {
            Server::Owned(store) => store.local_cache().known_size(path, e_tag),
            Server::Owner(owner) => owner.known_size(path, e_tag).await.ok().flatten(),
            Server::NoOwner => None,
        }
    }

    pub(super) fn forget_path(&self, path: &[u8], scope: PathRetirement<'_>) -> u64 {
        self.role.record_retirement(
            |store| store.local_cache().forget_path(path, scope),
            |ret| ret.record_path(path, scope),
        )
    }

    pub(super) fn forget_all_paths(&self) -> u64 {
        self.role.record_retirement(
            |store| store.local_cache().forget_all_paths(),
            ClientRetirements::record_all,
        )
    }

    #[inline]
    pub(super) fn confirmed_generation(&self) -> u64 {
        self.role.confirmed_generation.load(Ordering::Acquire)
    }

    pub(super) async fn sync_forgets(&self) {
        if self.role.local_store().is_none() {
            self.sync_pending_forgets().await;
        }
    }

    async fn sync_pending_forgets(&self) {
        let Some(target) = self.role.unconfirmed_generation() else {
            return;
        };
        let sync: BoxFuture<'_, ()> = Box::pin(async move {
            // A reply on a superseded socket cannot confirm the replacement's replay.
            // Follow live connections, but start at most one fresh probe per call.
            let mut probed = false;
            while self.confirmed_generation() < target {
                match self.role.live() {
                    Server::Owner(owner) => {
                        if owner.sync_barrier().await.is_err() {
                            owner.disconnect();
                        }
                    }
                    Server::NoOwner if !probed => {
                        probed = true;
                        self.role.server(Probe::Barrier(target)).await;
                    }
                    Server::NoOwner | Server::Owned(_) => break,
                }
            }
        });
        sync.await;
    }

    pub(super) async fn shutdown(&self) -> Result<()> {
        self.sync_forgets().await;
        self.role.shutdown().await
    }

    #[cfg(any(test, all(feature = "__fuzz", feature = "shuttle", t4_simulated)))]
    pub(super) fn role(&self) -> &CacheRole {
        &self.role
    }
}

impl CacheRole {
    #[cfg(all(feature = "shuttle", any(test, all(feature = "__fuzz", t4_simulated))))]
    pub(in crate::cache) fn unconfirmed_retirements(&self) -> usize {
        let ret = self
            .retirements
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        ret.unconfirmed()
    }

    #[cfg(all(test, feature = "shuttle", feature = "object-store"))]
    pub(in crate::cache) fn retirement_capacity(&self) -> usize {
        self.retirements
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .capacity
    }

    #[cfg(all(
        any(test, all(feature = "__fuzz", t4_simulated)),
        feature = "shuttle",
        feature = "object-store"
    ))]
    pub(in crate::cache) fn client_closed(&self) -> bool {
        self.is_closed() && self.local_store().is_none()
    }

    pub(in crate::cache) fn unconfirmed_generation(&self) -> Option<u64> {
        let ret = self
            .retirements
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        ret.unconfirmed_generation()
    }

    #[cfg(all(
        feature = "shuttle",
        feature = "object-store",
        any(test, all(feature = "__fuzz", t4_simulated))
    ))]
    pub(super) fn live_sessions(&self) -> usize {
        let listener = self.owned.get().and_then(|owned| owned._listener.as_ref());
        listener.map_or(0, OwnerListener::live_sessions)
    }

    #[cfg(any(test, all(feature = "__fuzz", feature = "shuttle", t4_simulated)))]
    pub(super) fn owner_connection(&self) -> Option<Arc<OwnerConnection>> {
        let client = self.client.read().unwrap_or_else(PoisonError::into_inner);
        client.as_ref().map(Arc::clone)
    }
}

#[cfg(all(feature = "shuttle", any(test, t4_simulated)))]
pub(in crate::cache) use protocol::Transport as TestTransport;

#[cfg(test)]
#[cfg(feature = "object-store")]
#[allow(dead_code, unused_imports)] // Platform tests use only the handshake fixtures.
mod tests;

#[cfg(test)]
mod retirement_unit_tests {
    use super::*;
    use crate::cache::storage::PathRetirement;
    use crate::io::test_schedule::TestSchedule;

    #[cfg(feature = "object-store")]
    #[test]
    fn shared_client_scales_retirements_and_metadata_with_both_tiers() {
        use object_store::memory::InMemory;

        use crate::T4Caching;
        use crate::cache::BLOCK_SIZE_U64;
        #[cfg(feature = "shuttle")]
        use crate::io::file_system::FileSystem;

        TestSchedule::check(|| {
            let dir = tempfile::tempdir().unwrap();
            #[cfg(feature = "shuttle")]
            let files = FileSystem::default();
            #[cfg(feature = "shuttle")]
            let transport = TestTransport::default();
            let build = || {
                let builder = T4Caching::builder(Arc::new(InMemory::new()))
                    .with_memory_capacity(2 * BLOCK_SIZE_U64)
                    .with_disk_file(dir.path().join("cache"), 16_384 * BLOCK_SIZE_U64)
                    .with_direct_io(false)
                    .with_multiprocess_sharing();
                #[cfg(feature = "shuttle")]
                let builder = builder
                    .with_test_file_system(files.clone())
                    .with_test_transport(transport.clone());
                builder.build().unwrap()
            };
            let _owner = build();
            let client = build();
            assert_eq!(client.stats().mode(), crate::CacheMode::SharedClient);
            let expected = 4 * (16_384 + 2);
            assert_eq!(client.known_files_capacity(), expected);
            let store = client.cache_store();
            let mut pending = store.shared_role().unwrap().retirements.lock().unwrap();
            assert_eq!(pending.capacity, expected);
            for path in 0..expected {
                pending
                    .record_path(&path.to_le_bytes(), PathRetirement::All)
                    .unwrap();
            }
            assert_eq!(pending.paths.len(), expected);
            assert!(pending.overflowed_at_gen.is_none());
            pending.record_path(b"extra", PathRetirement::All).unwrap();
            assert!(pending.overflowed_at_gen.is_some());
        });
    }

    #[test]
    fn failed_eager_flush_prevents_later_eager_flush_from_skipping_unsent_generation() {
        TestSchedule::once(|| {
            let retirements = ClientRetirements::new(16);
            let mut retirements = retirements.lock().unwrap();
            retirements.flush_pending_to(1, |_| {});
            assert!(retirements.record_path(b"a", PathRetirement::All).is_some());
            let mut attempted = false;
            retirements.try_flush_eager(1, || {
                attempted = true;
                false
            });
            assert!(attempted);

            assert!(retirements.record_path(b"b", PathRetirement::All).is_some());
            let mut second_sent = false;
            retirements.try_flush_eager(1, || {
                second_sent = true;
                true
            });
            assert!(
                !second_sent,
                "later eager flush must not mark generation 2 flushed while generation 1 is unsent"
            );

            let mut replayed = Vec::new();
            let receipt = retirements
                .flush_pending_to(1, |wire| replayed = wire)
                .expect("both generations remain pending");
            assert!(replayed.windows(1).any(|w| w == b"a"));
            assert!(replayed.windows(1).any(|w| w == b"b"));
            retirements.confirm(receipt);
            assert!(retirements.is_empty());
        });
    }

    #[test]
    fn partial_receipts_preserve_forget_all_until_the_latest_generation() {
        TestSchedule::once(|| {
            let retirements = ClientRetirements::new(1);
            let mut pending = retirements.lock().unwrap();
            let confirmed_generation = pending.confirmed_generation();
            pending.record_path(b"a", PathRetirement::All).unwrap();
            let first = pending.flush_pending_to(1, |_| {}).unwrap();
            pending.record_path(b"b", PathRetirement::All).unwrap();
            let overflow = pending.flush_pending_to(1, |_| {}).unwrap();
            pending.record_path(b"c", PathRetirement::All).unwrap();
            let latest = pending.flush_pending_to(1, |_| {}).unwrap();
            for receipt in [first, overflow] {
                pending.confirm(receipt);
                assert!(!pending.confirmed_on(1));
                assert_eq!(
                    confirmed_generation.load(Ordering::Acquire),
                    receipt.generation
                );
                assert_eq!(
                    pending.replay_since(0),
                    protocol::ClientFrame::ForgetAllPaths.encode()
                );
            }
            pending.confirm(latest);
            assert!(pending.confirmed_on(1));
            assert!(!pending.confirmed_on(2));
            pending.confirm(first);
            assert_eq!(
                confirmed_generation.load(Ordering::Acquire),
                latest.generation
            );
            assert!(pending.is_empty());
        });
    }

    #[test]
    fn oversize_coalesced_replay_falls_back_to_forget_all_paths() {
        TestSchedule::once(|| {
            let retirements = ClientRetirements::new(16_384);
            let mut retirements = retirements.lock().unwrap();
            for idx in 0..8_500usize {
                let path = format!("p/{idx:05}/{}", "x".repeat(1000));
                assert!(
                    retirements
                        .record_path(path.as_bytes(), PathRetirement::All)
                        .is_some()
                );
            }
            assert!(
                retirements.overflowed_at_gen.is_none(),
                "8,500 entries stay below the 16,384-path capacity so byte cap is what triggers"
            );
            let wire = retirements.replay_since(0);
            assert_eq!(wire, protocol::ClientFrame::ForgetAllPaths.encode());
        });
    }
}
