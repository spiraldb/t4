#![expect(
    clippy::cast_possible_truncation,
    reason = "The test fixtures use bounded ranges and low bytes for data patterns."
)]
use std::num::NonZeroU8;
use std::num::NonZeroU64;
use std::time::Duration;

use bytes::Bytes;
use futures_util::FutureExt;
use futures_util::future::Either;
use futures_util::future::ready;
use futures_util::future::select;
use shuttle::future::block_on;

use super::GetQueue;
use super::GetTurn;
use super::JoinedOutcome;
use super::Sleep;
use crate::cache::FileVersionId;
use crate::cache::cache_stores::FileVersionKey;
use crate::cache::cache_stores::VersionIdSource;
use crate::io::sync::Arc;
use crate::io::sync::thread;
use crate::io::test_schedule::TestSchedule;

const BLOCK: u64 = 8;
const MOST: u64 = 2 * BLOCK;

fn explore(test: impl Fn() + Send + Sync + 'static) {
    TestSchedule::iterations(500, test);
}

fn file() -> FileVersionKey {
    FileVersionKey::new(VersionIdSource::OwnCache, FileVersionId::new(1))
}

fn blocks(from: u64, to: u64) -> Bytes {
    (from..to)
        .flat_map(|block| vec![block as u8; BLOCK as usize])
        .collect::<Vec<_>>()
        .into()
}

async fn fetch(queue: &Arc<GetQueue>, block: u64) -> Bytes {
    let own = block * BLOCK..(block + 1) * BLOCK;
    let trigger = |block| (block >= 2).then_some(Duration::from_millis(block));
    loop {
        match queue
            .try_turn(
                file(),
                own.clone(),
                NonZeroU8::MIN,
                trigger(block),
                true,
                None,
            )
            .await
            .unwrap()
        {
            GetTurn::Send {
                place,
                mut joined,
                late_race,
            } => {
                assert!(queue.in_flight() <= MOST);
                let from = joined.start().unwrap_or(own.start) / BLOCK;
                assert_eq!(from / 2, block / 2, "merged across late-race policies");
                assert_eq!(late_race, trigger(from));
                let mut body = blocks(from, block + 1);
                joined.take_front(&mut body);
                joined.hand_all();
                drop(place);
                return body;
            }
            GetTurn::Joined(get) => {
                if let Some(pieces) = get.bytes().await {
                    return pieces.concat().into();
                }
            }
        }
    }
}

#[test]
fn shuttle_gets_take_turns_merge_and_hand_their_bytes_over() {
    explore(|| {
        let queue = Arc::new(GetQueue::new(
            NonZeroU64::new(MOST).unwrap(),
            2 * BLOCK,
            false,
            true,
        ));
        let fetches: Vec<_> = (0..4)
            .map(|block| {
                let queue = Arc::clone(&queue);
                thread::spawn(move || {
                    let got = block_on(fetch(&queue, block));
                    assert_eq!(got, blocks(block, block + 1), "block {block}'s own bytes");
                })
            })
            .collect();
        let quitter = {
            let queue = Arc::clone(&queue);
            thread::spawn(move || {
                // Race cancellation against admission of a duplicate of block 1.
                let own = BLOCK..2 * BLOCK;
                let turn = queue.turn(file(), own, NonZeroU8::MIN, true, None).boxed();
                if let Either::Left((turn, _)) = block_on(select(turn, ready(()))) {
                    drop(turn);
                }
            })
        };
        for fetch in fetches {
            fetch.join().unwrap();
        }
        quitter.join().unwrap();
        assert_eq!((queue.in_flight(), queue.waiting()), (0, 0));
    });
}

#[test]
fn shuttle_timed_out_turns_and_joined_waits_never_leak_in_flight() {
    explore(|| {
        let queue = Arc::new(GetQueue::new(
            NonZeroU64::new(MOST).unwrap(),
            2 * BLOCK,
            true,
            true,
        ));
        let timeout = Duration::from_millis(1);
        let sleep: Sleep = Arc::new(|_| {
            Box::pin(async {
                shuttle::future::yield_now().await;
            })
        });
        let fetches: Vec<_> = (0..4)
            .map(|block| {
                let queue = Arc::clone(&queue);
                let sleep = Arc::clone(&sleep);
                thread::spawn(move || {
                    let own = block * BLOCK..(block + 1) * BLOCK;
                    let got = block_on(async {
                        let wait = Some((timeout, &sleep));
                        let mut allow_merge = true;
                        loop {
                            match queue
                                .turn(file(), own.clone(), NonZeroU8::MIN, allow_merge, wait)
                                .await
                            {
                                GetTurn::Send {
                                    place, mut joined, ..
                                } => {
                                    let from = joined.start().unwrap_or(own.start) / BLOCK;
                                    let mut body = blocks(from, block + 1);
                                    place.note_progress();
                                    joined.take_front(&mut body);
                                    joined.hand_all();
                                    drop(place);
                                    return body;
                                }
                                GetTurn::Joined(get) => match get.wait_bytes(wait).await {
                                    JoinedOutcome::Bytes(pieces) => return pieces.concat().into(),
                                    JoinedOutcome::Abandoned => continue,
                                    JoinedOutcome::TimedOut => {
                                        allow_merge = false;
                                        continue;
                                    }
                                },
                            }
                        }
                    });
                    assert_eq!(got, blocks(block, block + 1), "block {block}'s own bytes");
                })
            })
            .collect();
        for fetch in fetches {
            fetch.join().unwrap();
        }
        assert_eq!(
            (
                queue.in_flight(),
                queue.stalled_in_flight(),
                queue.waiting()
            ),
            (0, 0, 0)
        );
    });
}

#[test]
fn oversized_sender_abandons_a_full_prefix_before_or_after_the_waiter_polls() {
    use super::tests::at_once;
    use crate::cache::network::BodyBounds;

    TestSchedule::check(|| {
        let queue = Arc::new(GetQueue::new(
            NonZeroU64::new(MOST).unwrap(),
            MOST,
            false,
            true,
        ));
        let busy = at_once(&queue, file(), 0..MOST);
        let mut low = queue
            .turn(file(), 0..BLOCK, NonZeroU8::MIN, true, None)
            .boxed();
        let mut high = queue
            .turn(file(), BLOCK..MOST, NonZeroU8::MIN, true, None)
            .boxed();
        assert!(low.as_mut().now_or_never().is_none());
        assert!(high.as_mut().now_or_never().is_none());
        drop(busy);
        let GetTurn::Send {
            mut joined, place, ..
        } = block_on(high)
        else {
            panic!("the highest range must send");
        };
        let mut bounds = BodyBounds::new(&(0..MOST));
        let mut piece = blocks(0, 2);
        bounds.step(piece.len()).unwrap();
        joined.take_front(&mut piece);
        let get = super::tests::joined(block_on(low));
        let waiter = thread::spawn(move || block_on(get.bytes()));
        assert!(bounds.step(1).is_err());
        drop((joined, place));
        assert!(waiter.join().unwrap().is_none());
        assert_eq!(queue.in_flight(), 0);
    });
}
