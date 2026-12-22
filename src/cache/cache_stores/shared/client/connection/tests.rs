use super::*;
#[cfg(not(feature = "shuttle"))]
use crate::cache::cache_stores::shared::protocol::OwnerRegion;
#[cfg(not(feature = "shuttle"))]
use crate::cache::policy::FetchRuns;
#[cfg(not(feature = "shuttle"))]
use std::os::unix::net::UnixStream;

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
fn spans_lent_come_back_only_once_the_owner_ends_their_read() {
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
        drop(lent);
        assert_eq!(region.free_pages(), all - 2, "never ended, never free");
    });
}

/// The owner still lands a fetch from a span it was lent, whichever side closed the connection:
/// on Linux a freed span this large is punched, and would land as zeros.
#[cfg(not(feature = "shuttle"))]
#[test]
fn a_lent_span_keeps_its_bytes_for_the_owner_past_the_connection() {
    for owner_closes_first in [true, false] {
        let (owner_end, client_end) = UnixStream::pair().unwrap();
        let socket = FrameSocket::new(client_end).unwrap();
        // As once admitted: macOS can lose the wakeup of a shutdown.
        socket.set_read_timeout(Some(FrameSocket::RECHECK)).unwrap();
        let frames = FrameReceiver::new(socket.try_clone().unwrap());
        let region = ClientRegion::make().unwrap();
        let descriptor = region.descriptor().try_clone_to_owned().unwrap();
        let owner_region = OwnerRegion::accept(descriptor).unwrap();
        let reads = Arc::new(FetchRuns::default());
        let connection = OwnerConnection::start(socket, frames, Some(region), reads, 1).unwrap();

        let staged_bytes = vec![7; 4 << 20];
        let mut staged = connection.span(staged_bytes.len() as u64).unwrap();
        staged.copy_in(0, &staged_bytes);
        let staged_name = staged.name();
        connection.keep_until_ended(1, vec![staged]);
        if owner_closes_first {
            owner_end.shutdown(std::net::Shutdown::Both).unwrap();
            while !connection.owner_gone() {
                thread::yield_now();
            }
            assert!(connection.span(1).is_none(), "no span is lent to no owner");
        }
        drop(connection);

        let landed = owner_region.copy_staged(staged_name).unwrap();
        assert!(
            landed == staged_bytes,
            "owner closes first: {owner_closes_first}"
        );
    }
}
