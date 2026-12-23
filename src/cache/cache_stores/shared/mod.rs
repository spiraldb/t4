use crate::io::sync::{Mutex, RwLock};
use std::ops::Range;
use std::sync::{OnceLock, PoisonError, TryLockError};
use std::time::Duration;

use bytes::Bytes;
use futures_util::future::BoxFuture;

use super::{CacheStore, InProcessCacheStore, ReadRound, TierSettings};
use crate::cache::policy::{ReadIntent, ReadPolicy};
#[cfg(feature = "object-store")]
use crate::cache::storage::FileVersion;
#[cfg(any(
    all(test, not(feature = "shuttle")),
    all(feature = "object-store", any(test, feature = "__fuzz"))
))]
use crate::cache::storage::ObjectCache;
use crate::io::error::{Error, Result};
use crate::io::sync::Arc;

mod client;
#[cfg(all(
    feature = "__fuzz",
    feature = "shuttle",
    feature = "object-store",
    t4_simulated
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
        let store = Self {
            #[cfg(all(feature = "shuttle", any(test, t4_simulated)))]
            transport,
            clock: clock.clone(),
            owned: OnceLock::new(),
            client: RwLock::new(None),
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
        match self.current() {
            Server::Owner(owner) if owner.owner_gone() => {
                self.clear_gone(&owner);
                drop(owner);
                self.hand_off_now()
            }
            Server::NoOwner => self.hand_off_now(),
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

    /// A read waits for no owner: when none is reachable yet, callers read from the remote.
    fn hand_off_now(&self) -> Server<'_> {
        let mut hand_off = match self.hand_off.try_lock() {
            Ok(hand_off) => hand_off,
            Err(TryLockError::Poisoned(poisoned)) => poisoned.into_inner(),
            Err(TryLockError::WouldBlock) => return Server::NoOwner,
        };
        // Another read may have handed off since.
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
        hand_off.next_try = now + Self::RETRY;
        if let Err(_) | Ok(false) = self.try_once(&mut hand_off) {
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
        let previous = self
            .client
            .write()
            .unwrap_or_else(PoisonError::into_inner)
            .replace(std::sync::Arc::new(owner));
        drop(previous);
        Ok(true)
    }

    fn own(&self, store: InProcessCacheStore) {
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
        drop(previous);
    }

    fn hand_off(&self) -> crate::io::sync::MutexGuard<'_, HandOff> {
        self.hand_off.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

impl CacheStore for SharedCacheStore {
    fn try_read_resident_block(
        &self,
        path: &[u8],
        e_tag: &str,
        size: u64,
        range: Range<u64>,
        intent: Option<ReadIntent>,
    ) -> Option<Bytes> {
        self.owned
            .get()?
            .store
            .try_read_resident_block(path, e_tag, size, range, intent)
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
                let round = ClientRead::start(owner, path, e_tag, size, range, intent, reads);
                Ok(round
                    .await?
                    .map(|round| Box::new(round) as Box<dyn ReadRound<'s> + 's>))
            }),
            Server::NoOwner => Box::pin(std::future::ready(Ok(None))),
        }
    }

    fn try_read_memory(
        &self,
        path: &[u8],
        e_tag: &str,
        size: u64,
        range: Range<u64>,
    ) -> Option<Bytes> {
        let owned = self.owned.get()?;
        owned.store.try_read_memory(path, e_tag, size, range)
    }

    fn admit_written<'s>(
        &'s self,
        path: &'s [u8],
        e_tag: &'s str,
        size: u64,
        pieces: &'s [Bytes],
    ) -> BoxFuture<'s, ()> {
        match self.owned.get() {
            Some(owned) => owned.store.admit_written(path, e_tag, size, pieces),
            None => Box::pin(std::future::ready(())),
        }
    }

    #[cfg(feature = "object-store")]
    fn begin_admit_written(&self, path: &[u8], e_tag: &str, size: u64) -> Option<FileVersion> {
        self.owned
            .get()?
            .store
            .begin_admit_written(path, e_tag, size)
    }

    #[cfg(feature = "object-store")]
    fn admit_written_version<'s>(
        &'s self,
        path: &'s [u8],
        version: FileVersion,
        pieces: &'s [Bytes],
    ) -> BoxFuture<'s, ()> {
        match self.owned.get() {
            Some(owned) => owned.store.admit_written_version(path, version, pieces),
            None => Box::pin(std::future::ready(())),
        }
    }

    #[cfg(feature = "object-store")]
    fn known_size<'s>(&'s self, path: &'s [u8]) -> BoxFuture<'s, Option<u64>> {
        match self.server() {
            Server::Owned(store) => store.known_size(path),
            Server::Owner(owner) => Box::pin(async move { owner.known_size(path).await.ok()? }),
            Server::NoOwner => Box::pin(std::future::ready(None)),
        }
    }

    #[cfg(feature = "object-store")]
    fn is_local_owner(&self) -> bool {
        self.owned.get().is_some()
    }

    #[cfg(feature = "object-store")]
    fn next_version_id(&self) -> Option<u64> {
        self.owned
            .get()
            .and_then(|owned| owned.store.next_version_id())
    }

    #[cfg(feature = "object-store")]
    fn forget_path(&self, path: &[u8], scope: crate::cache::storage::PathRetirement<'_>) {
        if let Some(owned) = self.owned.get() {
            owned.store.forget_path(path, scope);
        }
    }

    #[cfg(feature = "object-store")]
    fn forget_all_paths(&self) {
        if let Some(owned) = self.owned.get() {
            owned.store.forget_all_paths();
        }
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

    #[cfg(any(
        all(test, not(feature = "shuttle")),
        all(feature = "object-store", any(test, feature = "__fuzz"))
    ))]
    fn owned(&self) -> Option<&ObjectCache> {
        self.owned.get().map(|owned| &**owned.store.cache())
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
