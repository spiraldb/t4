#![expect(
    clippy::cast_possible_truncation,
    reason = "The test fixtures use bounded ranges and low bytes for data patterns."
)]
use std::task::Context;

use futures_util::FutureExt;
use futures_util::future::BoxFuture;
use futures_util::task::noop_waker_ref;

use super::*;
use crate::cache::FileVersionId;
use crate::cache::cache_stores::VersionIdSource;
use crate::io::sync::atomic::AtomicBool;
use crate::io::sync::mpsc;
use crate::io::sync::thread;
use crate::io::test_schedule::TestSchedule;
use crate::io::time::Clock;

const MIB: u64 = 1 << 20;
pub(super) const ONE: NonZeroU8 = NonZeroU8::MIN;

fn queue(most: u64, merged_up_to: u64) -> Arc<GetQueue> {
    Arc::new(GetQueue::new(
        NonZeroU64::new(most).unwrap(),
        merged_up_to,
        false,
        Clock::default().is_simulated(),
    ))
}

fn tracked_queue(most: u64, merged_up_to: u64) -> Arc<GetQueue> {
    Arc::new(GetQueue::new(
        NonZeroU64::new(most).unwrap(),
        merged_up_to,
        true,
        Clock::default().is_simulated(),
    ))
}

pub(super) fn file(number: u64) -> FileVersionKey {
    FileVersionKey::new(VersionIdSource::OwnCache, FileVersionId::new(number))
}

#[cfg(unix)]
pub(super) fn owner(connection: u64) -> FileVersionKey {
    FileVersionKey::new(VersionIdSource::Owner { connection }, FileVersionId::new(1))
}

fn polled<T>(waiting: &mut BoxFuture<'_, T>) -> Option<T> {
    match waiting
        .as_mut()
        .poll(&mut Context::from_waker(noop_waker_ref()))
    {
        Poll::Ready(turn) => Some(turn),
        Poll::Pending => None,
    }
}

fn sent(turn: GetTurn) -> (GetPlace, JoinedParts) {
    match turn {
        GetTurn::Send { place, joined, .. } => (place, joined),
        GetTurn::Joined(_) => panic!("joined another GET"),
    }
}

pub(super) fn joined(turn: GetTurn) -> JoinedGet {
    match turn {
        GetTurn::Joined(get) => get,
        GetTurn::Send { .. } => panic!("sent its own GET"),
    }
}

pub(super) fn at_once(
    queue: &Arc<GetQueue>,
    file: FileVersionKey,
    bytes: Range<u64>,
) -> (GetPlace, JoinedParts) {
    sent(
        queue
            .turn(file, bytes, ONE, true, None)
            .now_or_never()
            .expect("room free"),
    )
}

pub(super) fn body(len: u64) -> Bytes {
    (0..len)
        .map(|at| (at % 251) as u8)
        .collect::<Vec<_>>()
        .into()
}

pub(super) fn concatenated(pieces: Vec<Bytes>) -> Bytes {
    pieces.concat().into()
}

pub(super) struct SignalWaker(mpsc::Sender<()>);

impl SignalWaker {
    pub(super) fn channel() -> (Waker, mpsc::Receiver<()>) {
        let (tx, rx) = mpsc::channel();
        (Waker::from(Arc::new(Self(tx))), rx)
    }
}

impl std::task::Wake for SignalWaker {
    fn wake(self: Arc<Self>) {
        let _ = self.0.send(());
    }
}

mod admission;
#[cfg(not(any(feature = "shuttle", loom)))]
mod joined_wakes;
mod late_race;
mod merging;
mod stalls_and_timeouts;
mod wakers;
