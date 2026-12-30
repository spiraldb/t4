use super::*;
use crate::io::test_schedule::TestSchedule;

#[test]
fn successive_single_reads_wake_only_marked_tasks_on_the_worker() {
    use std::future::Future;
    use std::pin::Pin;
    use std::sync::Arc as StdArc;
    use std::task::Context;
    use std::task::Wake;

    #[cfg(feature = "shuttle")]
    use crate::io::file_system::FileSystem;
    #[cfg(not(feature = "shuttle"))]
    use crate::io::file_system::OpenFile;
    use crate::io::io_worker::IoWorker;
    use crate::io::sync::thread;

    struct RecordThread(mpsc::Sender<String>);

    impl Wake for RecordThread {
        fn wake(self: StdArc<Self>) {
            self.0
                .send(thread::current().name().unwrap().to_owned())
                .unwrap();
        }
    }

    TestSchedule::check(|| {
        #[cfg(feature = "shuttle")]
        let file = FileSystem::default()
            .open_cache_file(std::path::Path::new("qd1"), false)
            .unwrap();
        #[cfg(not(feature = "shuttle"))]
        let file = OpenFile::from(tempfile::tempfile().unwrap());
        file.set_size(crate::PAGE_SIZE_U64).unwrap();
        let worker = IoWorker::new(std::num::NonZeroU32::MIN, vec![file]).unwrap();
        let mut relayed = 0;
        for inline in [false, true, false, true] {
            let pause = worker.pausing_next_read();
            let page = AlignedBuf::new_zeroed(crate::PAGE_SIZE_NZ_U32).unwrap();
            let mut read = worker.read_at(page, FilePosition::new(0, 0)).unwrap();
            pause.wait_until_started();
            let (tx, rx) = mpsc::channel();
            let mut waker = Waker::from(StdArc::new(RecordThread(tx)));
            let expected = if inline {
                waker = WakerRelay::inline_safe_waker(waker);
                "t4-io-worker"
            } else {
                relayed += 1;
                "t4-io-waker"
            };
            assert!(
                Pin::new(&mut read)
                    .poll(&mut Context::from_waker(&waker))
                    .is_pending()
            );
            drop(waker);
            pause.resume();
            assert_eq!(rx.recv().unwrap(), expected);
            assert_eq!(worker.relayed_read_wakes(), relayed);
            let result = Pin::new(&mut read).poll(&mut Context::from_waker(Waker::noop()));
            assert!(matches!(
                result,
                std::task::Poll::Ready(Ok((_, crate::PAGE_SIZE)))
            ));
        }
    });
}
