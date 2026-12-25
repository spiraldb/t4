#[cfg(feature = "object-store")]
use std::collections::HashMap;
use std::ops::Range;
use std::sync::{OnceLock, PoisonError, TryLockError};
use std::time::Duration;

use futures_util::future::BoxFuture;

use super::{CacheStore, InProcessCacheStore, ReadRound, TierSettings};
use crate::cache::policy::{ReadIntent, ReadPolicy};
use crate::cache::storage::ObjectCache;
use crate::io::error::{Error, Result};
use crate::io::sync::Arc;
use crate::io::sync::{Mutex, RwLock};

mod client;
#[cfg(all(
    feature = "shuttle",
    feature = "object-store",
    any(test, all(feature = "__fuzz", t4_simulated))
))]
mod fuzzing;
mod owner;
mod protocol;
mod spin_wait;

#[cfg(all(
    feature = "__fuzz",
    feature = "shuttle",
    feature = "object-store",
    t4_simulated
))]
pub use fuzzing::{FuzzedHello, FuzzedPath, FuzzedRead, FuzzedSession, FuzzedSpan, FuzzedStep};
#[cfg(feature = "__fuzz")]
pub use protocol::FuzzedFrame;

use client::ClientRead;
pub(super) use client::OwnerConnection;
use owner::OwnerListener;

pub(in crate::cache) struct SharedCacheStore {
    #[cfg(all(feature = "shuttle", any(test, t4_simulated)))]
    transport: protocol::Transport,
    clock: crate::io::time::Clock,
    owned: OnceLock<OwnedCache>,
    client: RwLock<Option<std::sync::Arc<OwnerConnection>>>,
    hand_off: Mutex<HandOff>,
    /// Lock order: `hand_off` -> `retirements` -> `client` -> `FrameSender`.
    #[cfg(feature = "object-store")]
    retirements: Mutex<ClientRetirements>,
}

struct OwnedCache {
    /// Drops first, and with it its sessions' handles on the cache.
    _listener: Option<OwnerListener>,
    store: InProcessCacheStore,
}

struct HandOff {
    tiers: TierSettings,
    reads: Arc<dyn ReadPolicy>,
    next_try: Duration,
    connections: u64,
}

enum Server<'s> {
    Owned(&'s InProcessCacheStore),
    Owner(std::sync::Arc<OwnerConnection>),
    NoOwner,
}

impl SharedCacheStore {
    const RETRY: Duration = Duration::from_millis(10);

    /// An owner starting or leaving refuses connections a while: both are tried until `wait`
    /// is up.
    pub(in crate::cache) fn open(
        tiers: TierSettings,
        reads: Arc<dyn ReadPolicy>,
        wait: Duration,
        clock: crate::io::time::Clock,
        #[cfg(all(feature = "shuttle", any(test, t4_simulated)))] transport: protocol::Transport,
    ) -> Result<Self> {
        #[cfg(feature = "object-store")]
        let retirement_capacity = tiers.client_retirement_capacity();
        let store = Self {
            #[cfg(all(feature = "shuttle", any(test, t4_simulated)))]
            transport,
            clock: clock.clone(),
            owned: OnceLock::new(),
            client: RwLock::new(None),
            #[cfg(feature = "object-store")]
            retirements: Mutex::new(ClientRetirements::new(retirement_capacity)),
            hand_off: Mutex::new(HandOff {
                tiers,
                reads,
                next_try: clock.now(),
                connections: 0,
            }),
        };
        let deadline = store.clock.now() + wait;
        let mut hand_off = store.hand_off();
        while !store.try_once(&mut hand_off)? {
            if store.clock.now() >= deadline {
                return Err(Error::Busy);
            }
            store.clock.wait(Self::RETRY);
        }
        drop(hand_off);
        Ok(store)
    }

    fn server(&self) -> Server<'_> {
        self.server_with_handoff(false)
    }

    fn server_with_handoff(&self, wait_for_handoff: bool) -> Server<'_> {
        match self.current() {
            Server::Owner(owner) if owner.owner_gone() => {
                self.clear_gone(&owner);
                drop(owner);
                self.hand_off_with(wait_for_handoff)
            }
            Server::NoOwner => self.hand_off_with(wait_for_handoff),
            server => server,
        }
    }

    fn current(&self) -> Server<'_> {
        if let Some(owned) = self.owned.get() {
            return Server::Owned(&owned.store);
        }
        let client = self.client.read().unwrap_or_else(PoisonError::into_inner);
        // The cache is owned before the connection drops: a read that finds none finds it owned.
        if let Some(owned) = self.owned.get() {
            return Server::Owned(&owned.store);
        }
        match client.as_ref() {
            Some(owner) => Server::Owner(std::sync::Arc::clone(owner)),
            None => Server::NoOwner,
        }
    }

    /// Drops the dead connection (and its 1 GiB region and threads) outside the `RwLock`.
    fn clear_gone(&self, gone: &std::sync::Arc<OwnerConnection>) {
        let stale = {
            let mut client = self.client.write().unwrap_or_else(PoisonError::into_inner);
            if client
                .as_ref()
                .is_some_and(|current| std::sync::Arc::ptr_eq(current, gone))
            {
                client.take()
            } else {
                None
            }
        };
        drop(stale);
    }

    /// Reads pass `wait_for_handoff = false` so they fall back to remote storage instead of
    /// waiting on another caller's handoff; `sync_forgets` waits for an active handoff while
    /// still honoring `next_try` backoff after a failed or hung connection attempt.
    fn hand_off_with(&self, wait_for_handoff: bool) -> Server<'_> {
        let mut hand_off = if wait_for_handoff {
            self.hand_off()
        } else {
            match self.hand_off.try_lock() {
                Ok(hand_off) => hand_off,
                Err(TryLockError::Poisoned(poisoned)) => poisoned.into_inner(),
                Err(TryLockError::WouldBlock) => return Server::NoOwner,
            }
        };
        // Another caller may have handed off since.
        match self.current() {
            Server::NoOwner => {}
            Server::Owner(owner) if owner.owner_gone() => {
                self.clear_gone(&owner);
                drop(owner);
            }
            server => return server,
        }
        let now = self.clock.now();
        if now < hand_off.next_try {
            return Server::NoOwner;
        }
        if let Err(_) | Ok(false) = self.try_once(&mut hand_off) {
            let after = self.clock.now();
            let backoff = if after.saturating_sub(now) >= protocol::Hello::WAIT {
                protocol::Hello::WAIT
            } else {
                Self::RETRY
            };
            hand_off.next_try = after + backoff;
            return Server::NoOwner;
        }
        self.current()
    }

    fn try_once(&self, hand_off: &mut HandOff) -> Result<bool> {
        match InProcessCacheStore::open(&mut hand_off.tiers) {
            Ok(store) => {
                self.own(store);
                return Ok(true);
            }
            Err(Error::Busy) => {}
            Err(error) => return Err(error),
        }
        hand_off.connections += 1;
        let first_file = hand_off.tiers.first_file();
        let reads = Arc::clone(&hand_off.reads);
        let Some(owner) = OwnerConnection::connect(
            hand_off.tiers.file_system(),
            first_file,
            reads,
            hand_off.connections,
            #[cfg(all(feature = "shuttle", any(test, t4_simulated)))]
            &self.transport,
        )?
        else {
            return Ok(false);
        };
        let owner = std::sync::Arc::new(owner);
        #[cfg(feature = "object-store")]
        let mut ret = self
            .retirements
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        #[cfg(feature = "object-store")]
        ret.flush_pending_to(&owner);
        let mut client = self.client.write().unwrap_or_else(PoisonError::into_inner);
        let previous = client.replace(owner);
        drop(client);
        #[cfg(feature = "object-store")]
        drop(ret);
        drop(previous);
        Ok(true)
    }

    fn own(&self, store: InProcessCacheStore) {
        #[cfg(feature = "object-store")]
        let mut ret = self
            .retirements
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        #[cfg(feature = "object-store")]
        ret.flush_to_local(store.cache());
        let cache = store.cache();
        // Can't listen: another process holds the address, so own the cache unshared
        // (`doc/11-shared-mode.md`, decision 6).
        let listener = cache.first_file().and_then(|first_file| {
            OwnerListener::listen(
                Arc::clone(cache),
                first_file,
                #[cfg(all(feature = "shuttle", any(test, t4_simulated)))]
                &self.transport,
            )
            .ok()
        });
        let owned = OwnedCache {
            _listener: listener,
            store,
        };
        if self.owned.set(owned).is_err() {
            unreachable!("a process takes the lock once, and owns the cache for good");
        }
        let previous = self
            .client
            .write()
            .unwrap_or_else(PoisonError::into_inner)
            .take();
        #[cfg(feature = "object-store")]
        drop(ret);
        drop(previous);
    }

    fn hand_off(&self) -> crate::io::sync::MutexGuard<'_, HandOff> {
        self.hand_off.lock().unwrap_or_else(PoisonError::into_inner)
    }

    #[cfg(feature = "object-store")]
    fn prepare_owner(&self, owner: &OwnerConnection) -> u64 {
        self.retirements
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .flush_pending_to(owner)
    }

    #[cfg(feature = "object-store")]
    fn confirm_owner(&self, conn_id: u64, confirmed_gen: u64) {
        if confirmed_gen == 0 {
            return;
        }
        self.retirements
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .confirm(conn_id, confirmed_gen);
    }

    #[cfg(feature = "object-store")]
    fn has_unconfirmed_retirements(&self) -> bool {
        !self
            .retirements
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .is_empty()
    }

    #[cfg(feature = "object-store")]
    fn record_retirement(
        &self,
        local_op: impl FnOnce(&InProcessCacheStore),
        record_op: impl FnOnce(&mut ClientRetirements) -> Option<protocol::ClientFrame>,
    ) {
        if let Some(owned) = self.owned.get() {
            local_op(&owned.store);
            return;
        }
        // Bind `owner` outside `ret` so `Arc<OwnerConnection>` never drops under `retirements`.
        let mut live_owner = None;
        let mut ret = self
            .retirements
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if let Some(owned) = self.owned.get() {
            drop(ret);
            local_op(&owned.store);
            return;
        }
        if let Some(frame) = record_op(&mut ret) {
            live_owner = self
                .client
                .read()
                .unwrap_or_else(PoisonError::into_inner)
                .as_ref()
                .filter(|owner| !owner.owner_gone())
                .cloned();
            if let Some(owner) = &live_owner {
                ret.try_flush_eager(owner, &frame);
            }
        }
        drop(ret);
        drop(live_owner);
    }
}

#[cfg(feature = "object-store")]
#[derive(Clone, Copy, PartialEq, Eq)]
struct FlushedWatermark {
    connection: u64,
    generation: u64,
}

/// Outbox enforcing client path-retirement durability across reconnects and client-to-owner
/// takeover (`try_once` and `own`), draining entries once an RPC on the same FIFO connection
/// confirms the owner processed them (and flushed any disk `Free` records).
#[cfg(feature = "object-store")]
struct ClientRetirements {
    capacity: usize,
    overflowed_at_gen: Option<u64>,
    paths: HashMap<Box<[u8]>, (u64, protocol::OwnedPathRetirement)>,
    generation: u64,
    flushed: Option<FlushedWatermark>,
}

#[cfg(feature = "object-store")]
impl ClientRetirements {
    /// Coalesced byte budget for one reconnect/outbox flush (`1` slot in `FrameSender`, 1/4 of
    /// `FrameSender::MAX_QUEUED_BYTES = 32 MiB`).
    const MAX_COALESCED_REPLAY_BYTES: usize = 8 << 20;

    fn new(capacity: usize) -> Self {
        Self {
            capacity: capacity.max(1),
            overflowed_at_gen: None,
            paths: HashMap::new(),
            generation: 0,
            flushed: None,
        }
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
        scope: crate::cache::storage::PathRetirement<'_>,
    ) -> Option<protocol::ClientFrame> {
        if path.len() > crate::cache::storage::PathTable::MAX_PATH_LEN {
            return None;
        }
        let owned = protocol::OwnedPathRetirement::from_retirement(scope)?;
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
            self.paths.insert(path.into(), (g, owned.clone()));
        } else {
            self.overflowed_at_gen = Some(g);
            self.paths.clear();
        }
        Some(protocol::ClientFrame::ForgetPath {
            path: path.into(),
            scope: owned,
        })
    }

    fn try_flush_eager(&mut self, owner: &OwnerConnection, frame: &protocol::ClientFrame) {
        let connection = owner.number();
        let expected = FlushedWatermark {
            connection,
            generation: self.generation - 1,
        };
        if self.flushed == Some(expected) && owner.try_tell_uncongested(frame) {
            self.flushed = Some(FlushedWatermark {
                connection,
                generation: self.generation,
            });
        }
    }

    fn flush_pending_to(&mut self, owner: &OwnerConnection) -> u64 {
        let connection = owner.number();
        if self
            .flushed
            .is_some_and(|flushed| connection < flushed.connection)
        {
            return 0;
        }
        if self.is_empty() {
            self.flushed = Some(FlushedWatermark {
                connection,
                generation: self.generation,
            });
            return 0;
        }
        let since_gen = match self.flushed {
            Some(flushed) if flushed.connection == connection => {
                if flushed.generation == self.generation {
                    return flushed.generation;
                }
                flushed.generation
            }
            _ => 0,
        };
        if self
            .overflowed_at_gen
            .is_some_and(|at_gen| at_gen > since_gen)
        {
            owner.forget_all_paths();
            self.flushed = Some(FlushedWatermark {
                connection,
                generation: self.generation,
            });
            return self.generation;
        }
        let mut wire = Vec::new();
        for (path, (entry_gen, scope)) in &self.paths {
            if *entry_gen <= since_gen {
                continue;
            }
            let encoded = protocol::ClientFrame::ForgetPath {
                path: path.clone(),
                scope: scope.clone(),
            }
            .encode();
            if wire.len() + encoded.len() > Self::MAX_COALESCED_REPLAY_BYTES {
                owner.forget_all_paths();
                self.flushed = Some(FlushedWatermark {
                    connection,
                    generation: self.generation,
                });
                return self.generation;
            }
            wire.extend_from_slice(&encoded);
        }
        owner.tell_encoded(wire);
        self.flushed = Some(FlushedWatermark {
            connection,
            generation: self.generation,
        });
        self.generation
    }

    fn confirm(&mut self, connection: u64, confirmed_gen: u64) {
        if !self.flushed.is_some_and(|flushed| {
            flushed.connection == connection && confirmed_gen <= flushed.generation
        }) {
            return;
        }
        if self
            .overflowed_at_gen
            .is_some_and(|at_gen| at_gen <= confirmed_gen)
        {
            self.overflowed_at_gen = None;
        }
        self.paths
            .retain(|_, (entry_gen, _)| *entry_gen > confirmed_gen);
    }

    fn flush_to_local(&mut self, cache: &ObjectCache) {
        if self.overflowed_at_gen.is_some() {
            cache.forget_all_paths();
        } else {
            for (path, (_, scope)) in &self.paths {
                cache.forget_path(path, scope.borrowed());
            }
        }
        self.clear();
        self.flushed = Some(FlushedWatermark {
            connection: u64::MAX,
            generation: self.generation,
        });
    }
}

impl CacheStore for SharedCacheStore {
    fn local_cache(&self) -> Option<&ObjectCache> {
        self.owned.get().map(|owned| &**owned.store.cache())
    }

    /// Through an owner, `reads` goes unused: the owner tells the connection's read policy.
    fn start_read<'s>(
        &'s self,
        path: &'s [u8],
        e_tag: &'s str,
        size: u64,
        range: Range<u64>,
        intent: Option<ReadIntent>,
        reads: &'s dyn ReadPolicy,
    ) -> BoxFuture<'s, Result<Option<Box<dyn ReadRound<'s> + 's>>>> {
        match self.server() {
            Server::Owned(store) => store.start_read(path, e_tag, size, range, intent, reads),
            Server::Owner(owner) => Box::pin(async move {
                #[cfg(feature = "object-store")]
                let (conn_id, sent_gen) = (owner.number(), self.prepare_owner(&owner));
                let round =
                    ClientRead::start(owner, path, e_tag, size, range, intent, reads).await?;
                #[cfg(feature = "object-store")]
                if round.is_some() {
                    self.confirm_owner(conn_id, sent_gen);
                }
                Ok(round.map(|round| Box::new(round) as Box<dyn ReadRound<'s> + 's>))
            }),
            Server::NoOwner => Box::pin(std::future::ready(Ok(None))),
        }
    }

    #[cfg(feature = "object-store")]
    fn known_size<'s>(&'s self, path: &'s [u8]) -> BoxFuture<'s, Option<u64>> {
        match self.server() {
            Server::Owned(store) => Box::pin(std::future::ready(store.cache().known_size(path))),
            Server::Owner(owner) => Box::pin(async move {
                // `OwnerConnection::known_size` skips the RPC on oversized paths, so return before
                // flushing or confirming `ClientRetirements`.
                if path.len() > crate::cache::storage::PathTable::MAX_PATH_LEN {
                    return None;
                }
                let sent_gen = self.prepare_owner(&owner);
                let size = owner.known_size(path).await.ok()?;
                self.confirm_owner(owner.number(), sent_gen);
                size
            }),
            Server::NoOwner => Box::pin(std::future::ready(None)),
        }
    }

    #[cfg(feature = "object-store")]
    fn forget_path(&self, path: &[u8], scope: crate::cache::storage::PathRetirement<'_>) {
        self.record_retirement(
            |store| store.forget_path(path, scope),
            |ret| ret.record_path(path, scope),
        );
    }

    #[cfg(feature = "object-store")]
    fn forget_all_paths(&self) {
        self.record_retirement(
            |store| store.forget_all_paths(),
            ClientRetirements::record_all,
        );
    }

    #[cfg(feature = "object-store")]
    fn sync_forgets(&self) -> BoxFuture<'_, ()> {
        Box::pin(async move {
            for _ in 0..2 {
                if self.owned.get().is_some() || !self.has_unconfirmed_retirements() {
                    return;
                }
                let Server::Owner(owner) = self.server_with_handoff(true) else {
                    return;
                };
                let sent_gen = self.prepare_owner(&owner);
                if owner.known_size(&[]).await.is_ok() {
                    self.confirm_owner(owner.number(), sent_gen);
                    return;
                }
                self.clear_gone(&owner);
            }
        })
    }

    #[cfg(all(test, feature = "shuttle", feature = "object-store"))]
    fn unconfirmed_retirements(&self) -> usize {
        let ret = self
            .retirements
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        ret.paths.len() + usize::from(ret.overflowed_at_gen.is_some())
    }

    fn shutdown(&self) -> BoxFuture<'_, Result<()>> {
        Box::pin(async move {
            match self.owned.get() {
                Some(owned) => owned.store.shutdown().await,
                None => Err(Error::InvalidArgument(
                    "multiprocess shared clients do not own the disk tier; call shutdown on the owner",
                )),
            }
        })
    }

    #[cfg(all(feature = "shuttle", feature = "object-store", any(test, t4_simulated)))]
    fn live_sessions(&self) -> usize {
        let listener = self.owned.get().and_then(|owned| owned._listener.as_ref());
        listener.map_or(0, OwnerListener::live_sessions)
    }

    #[cfg(any(
        all(test, not(feature = "shuttle")),
        all(
            feature = "object-store",
            any(test, all(feature = "shuttle", t4_simulated))
        )
    ))]
    fn owner_connection(&self) -> Option<std::sync::Arc<OwnerConnection>> {
        let client = self.client.read().unwrap_or_else(PoisonError::into_inner);
        client.as_ref().map(std::sync::Arc::clone)
    }
}

#[cfg(all(test, feature = "object-store"))]
#[allow(dead_code, unused_imports)] // Platform tests use only the handshake fixtures.
mod tests;

#[cfg(all(feature = "shuttle", any(test, t4_simulated)))]
pub(in crate::cache) use protocol::Transport as TestTransport;
