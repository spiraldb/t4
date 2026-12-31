use std::future::Future;
use std::time::Duration;

use super::policy::Io;
use super::policy::IoEvent;
use super::policy::IoPhase;
use super::policy::ReadPolicy;
use crate::io::sync::catch_foreign_unwind;
use crate::io::time::Clock;

pub(super) struct IoReport<'r> {
    policy: &'r dyn ReadPolicy,
    io: Io<'r>,
    started: Duration,
    clock: Clock,
    ended: bool,
    answered: Duration,
}

impl<'r> IoReport<'r> {
    pub(super) fn start(policy: &'r dyn ReadPolicy, io: Io<'r>, clock: &Clock) -> Self {
        let report = Self {
            policy,
            io,
            started: clock.now(),
            clock: clock.clone(),
            ended: false,
            answered: Duration::ZERO,
        };
        report.report(IoPhase::Started);
        report
    }

    pub(super) fn answered(&mut self) {
        self.answered = self.clock.now().saturating_sub(self.started);
        self.report(IoPhase::Answered {
            after: self.answered,
        });
    }

    fn finished_at(&mut self, at: Duration) -> Duration {
        let bytes = self.io.bytes();
        self.ended = true;
        let after = at.saturating_sub(self.started);
        self.report(IoPhase::Finished { bytes, after });
        after
    }

    /// Only a successful commit completes a GET. Its transfer time excludes the commit.
    pub(super) fn landed(mut self, received_at: Duration, landing: Duration, waited: Duration) {
        let received = self.finished_at(received_at);
        self.report(IoPhase::Landed {
            answered: self.answered,
            received,
            landing,
            after: self.clock.now().saturating_sub(self.started),
            waited,
        });
    }

    pub(super) fn failed(mut self) {
        self.ended = true;
        self.report(IoPhase::Failed {
            after: self.clock.now().saturating_sub(self.started),
        });
    }

    pub(super) async fn awaiting<T, E>(
        mut self,
        io: impl Future<Output = Result<T, E>>,
    ) -> Result<T, E> {
        let done = io.await;
        match &done {
            Ok(_) => {
                self.finished_at(self.clock.now());
            }
            Err(_) => self.failed(),
        }
        done
    }

    fn report(&self, phase: IoPhase) {
        self.policy.on_io(&IoEvent::new(self.io.clone(), phase));
    }
}

impl Drop for IoReport<'_> {
    fn drop(&mut self) {
        if !self.ended {
            self.ended = true;
            let after = self.clock.now().saturating_sub(self.started);
            catch_foreign_unwind(|| self.report(IoPhase::Cancelled { after }));
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::AtomicUsize;
    use std::sync::atomic::Ordering;

    use super::*;
    use crate::cache::policy::LocatedRead;
    use crate::cache::policy::ReadPlan;
    use crate::io::test_schedule::TestSchedule;

    #[derive(Default)]
    struct PanickingPolicy {
        panic_on_start: bool,
        cancellations: AtomicUsize,
    }

    impl PanickingPolicy {
        fn start(&self, racer: u8) -> IoReport<'_> {
            let io = Io::Get {
                path: b"file",
                bytes: 0..1,
                racer,
            };
            IoReport::start(self, io, &Clock::default())
        }
    }

    impl ReadPolicy for PanickingPolicy {
        fn plan(&self, _: &LocatedRead<'_>) -> ReadPlan {
            unreachable!()
        }

        fn on_io(&self, event: &IoEvent<'_>) {
            match event.phase() {
                IoPhase::Started if self.panic_on_start => panic!("start"),
                IoPhase::Answered { .. } => panic!("answer"),
                IoPhase::Cancelled { .. } => {
                    self.cancellations.fetch_add(1, Ordering::Relaxed);
                    panic!("cancellation");
                }
                _ => {}
            }
        }
    }

    #[test]
    fn each_losing_racer_reports_cancellation_despite_policy_panics() {
        TestSchedule::once(|| {
            let policy = PanickingPolicy::default();
            drop(vec![policy.start(1), policy.start(2)]);
            assert_eq!(policy.cancellations.load(Ordering::Relaxed), 2);
        });
    }

    #[test]
    fn cancellation_preserves_the_original_start_panic() {
        TestSchedule::once(|| {
            let policy = PanickingPolicy {
                panic_on_start: true,
                ..Default::default()
            };
            let panic = std::panic::catch_unwind(|| drop(policy.start(0))).unwrap_err();
            assert_eq!(panic.downcast_ref::<&str>(), Some(&"start"));
            assert_eq!(policy.cancellations.load(Ordering::Relaxed), 1);
        });
    }

    #[test]
    fn cancellation_preserves_the_original_answer_panic() {
        TestSchedule::once(|| {
            let policy = PanickingPolicy::default();
            let panic = std::panic::catch_unwind(|| policy.start(0).answered()).unwrap_err();
            assert_eq!(panic.downcast_ref::<&str>(), Some(&"answer"));
            assert_eq!(policy.cancellations.load(Ordering::Relaxed), 1);
        });
    }
}
