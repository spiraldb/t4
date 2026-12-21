use std::cell::Cell;
use std::io::{Read, Write};
#[cfg(not(feature = "shuttle"))]
use std::os::unix::net::UnixStream;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::task::Waker;
#[cfg(not(feature = "shuttle"))]
use std::time::Duration;

use super::*;
use crate::cache::policy::{FetchRuns, IoPhase, LocatedRead, ReadPlan};

struct PanickingReadPolicy;

impl ReadPolicy for PanickingReadPolicy {
    fn plan(&self, read: &LocatedRead<'_>) -> ReadPlan {
        FetchRuns::default().plan(read)
    }

    fn on_io(&self, _event: &IoEvent<'_>) {
        panic!("read policy on_io panicked");
    }
}

#[test]
fn an_answer_to_a_call_given_up_is_dropped() {
    crate::io::test_schedule::TestSchedule::once(|| {
        let table = std::sync::Arc::new(CallTable::default());
        let given_up = table.wait().unwrap();
        let number = given_up.number;
        drop(given_up);
        assert!(table.calls().waiting.is_empty());
        table
            .answer(OwnerFrame::Committed { call: number })
            .unwrap();

        let never_made = OwnerFrame::Committed { call: number + 1 };
        assert!(table.answer(never_made).is_err());
    });
}

#[test]
fn spans_lent_come_back_once_the_owner_ends_their_read_or_goes() {
    crate::io::test_schedule::TestSchedule::once(|| {
        let region = ClientRegion::make().unwrap();
        let all = region.free_pages();
        let span = || region.span(1).unwrap();
        let lent = LentSpans::default();
        lent.keep_until_ended(1, vec![span()]);
        lent.keep_until_ended(2, vec![span(), span()]);
        assert_eq!(region.free_pages(), all - 3);

        lent.ended(1);
        assert_eq!(region.free_pages(), all - 2);
        lent.owner_gone();
        assert_eq!(region.free_pages(), all);
        lent.keep_until_ended(3, vec![span()]);
        assert_eq!(region.free_pages(), all, "the owner gone, freed at once");
    });
}

#[test]
fn concurrent_span_allocation_during_eof_never_reuses_lent_page() {
    crate::io::test_schedule::TestSchedule::check(|| {
        let region = ClientRegion::make().unwrap();
        let lent_span = region.span(1).unwrap();
        let lent_offset = lent_span.name().offset();
        let calls = std::sync::Arc::new(CallTable::default());
        let lent = std::sync::Arc::new(LentSpans::default());
        lent.keep_until_ended(1, vec![lent_span]);

        let calls_for_eof = std::sync::Arc::clone(&calls);
        let lent_for_eof = std::sync::Arc::clone(&lent);
        let eof = thread::spawn(move || {
            calls_for_eof.fail_all();
            lent_for_eof.owner_gone();
        });

        let allocated = calls
            .when_owner_live(|| region.span(1))
            .flatten()
            .map(|span| span.name().offset());
        eof.join().unwrap();
        assert_ne!(
            allocated,
            Some(lent_offset),
            "a racing span allocation must never reuse a page released by EOF cleanup"
        );
    });
}

#[test]
fn owner_frames_unwind_fails_waiting_calls_keeps_live_lent_spans_and_shuts_socket() {
    crate::io::test_schedule::TestSchedule::once(|| {
        #[cfg(not(feature = "shuttle"))]
        let (mut owner_end, client_socket) = {
            let (owner_end, client_end) = UnixStream::pair().unwrap();
            (owner_end, FrameSocket::new(client_end).unwrap())
        };
        #[cfg(feature = "shuttle")]
        let (mut owner_end, client_socket) = FrameSocket::pair().unwrap();

        let region = ClientRegion::make().unwrap();
        let all = region.free_pages();
        let calls = std::sync::Arc::new(CallTable::default());
        let lent = std::sync::Arc::new(LentSpans::default());
        lent.keep_until_ended(1, vec![region.span(1).unwrap()]);
        assert_eq!(region.free_pages(), all - 1);

        let mut waiting = calls.wait().unwrap();
        owner_end
            .write_all(
                &OwnerFrame::DiskRead {
                    drive: 0,
                    bytes: 4096,
                    phase: IoPhase::Started,
                }
                .encode(),
            )
            .unwrap();

        let reader = OwnerFrames {
            frames: FrameReceiver::new(client_socket),
            calls: std::sync::Arc::clone(&calls),
            lent: std::sync::Arc::clone(&lent),
            reads: Arc::new(PanickingReadPolicy),
            #[cfg(test)]
            traffic: std::sync::Arc::new(Traffic::default()),
        };

        let unwound = catch_unwind(AssertUnwindSafe(|| reader.run()));
        assert!(unwound.is_err());

        assert!(calls.owner_gone());
        assert_eq!(
            region.free_pages(),
            all - 1,
            "client-side unwind must keep lent spans pinned while the owner may still touch them"
        );
        drop(lent);
        assert_eq!(
            region.free_pages(),
            all,
            "lent spans release once OwnerConnection drops"
        );

        let waker = Waker::noop();
        let mut cx = Context::from_waker(waker);
        match Pin::new(&mut waiting).poll(&mut cx) {
            Poll::Ready(Err(Error::Io(err))) => {
                assert_eq!(err.kind(), io::ErrorKind::BrokenPipe);
            }
            other => panic!("expected BrokenPipe error after unwind, got {other:?}"),
        }

        let mut probe = [0_u8; 1];
        #[cfg(not(feature = "shuttle"))]
        let eof = owner_end.read(&mut probe).unwrap();
        #[cfg(feature = "shuttle")]
        let eof = (&owner_end).read(&mut probe).unwrap();
        assert_eq!(eof, 0, "reader socket shut down on unwind");
    });
}

#[test]
fn waiting_call_spins_only_on_first_pending_poll() {
    crate::io::test_schedule::TestSchedule::once(|| {
        let table = std::sync::Arc::new(CallTable::default());
        let waker = Waker::noop();
        let mut cx = Context::from_waker(waker);

        // Verify exact spin-invocation count across multiple Pending polls via `poll_once`.
        let mut tracked = table.wait().unwrap();
        let tracked_num = tracked.number;
        let spins = Cell::new(0_usize);
        for _ in 0..4 {
            let poll = Pin::new(&mut tracked).poll_once(&mut cx, |_| {
                spins.set(spins.get() + 1);
            });
            assert!(poll.is_pending());
        }
        assert_eq!(spins.get(), 1, "must spin only on the first Pending poll");
        table
            .answer(OwnerFrame::Committed { call: tracked_num })
            .unwrap();
        let ready = Pin::new(&mut tracked).poll_once(&mut cx, |_| {
            spins.set(spins.get() + 1);
        });
        assert_eq!(
            ready.map(Result::unwrap),
            Poll::Ready(OwnerFrame::Committed { call: tracked_num })
        );
        assert_eq!(spins.get(), 1);

        // Also exercise `Future::poll` directly.
        let mut call = table.wait().unwrap();
        let call_num = call.number;
        assert!(!call.spun);
        #[cfg(not(feature = "shuttle"))]
        let clock = crate::io::time::Clock::default();
        assert!(Pin::new(&mut call).poll(&mut cx).is_pending());
        assert!(call.spun);
        #[cfg(not(feature = "shuttle"))]
        assert!(clock.now() >= Duration::from_micros(100));
        assert!(Pin::new(&mut call).poll(&mut cx).is_pending());
        table
            .answer(OwnerFrame::Committed { call: call_num })
            .unwrap();
        match Pin::new(&mut call).poll(&mut cx) {
            Poll::Ready(Ok(OwnerFrame::Committed { call })) => assert_eq!(call, call_num),
            other => panic!("expected Committed answer, got {other:?}"),
        }
    });
}
