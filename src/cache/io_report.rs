use crate::io::time::Clock;
use std::future::Future;
use std::time::Duration;

use super::policy::{Io, IoEvent, IoPhase, ReadPolicy};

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
        Self::start_at(policy, io, clock.now(), clock)
    }

    /// A late racer counts from its GET's first request, as the GET does.
    pub(super) fn start_at(
        policy: &'r dyn ReadPolicy,
        io: Io<'r>,
        started: Duration,
        clock: &Clock,
    ) -> Self {
        policy.on_io(&IoEvent::new(io.clone(), IoPhase::Started));
        Self {
            policy,
            io,
            started,
            clock: clock.clone(),
            ended: false,
            answered: Duration::ZERO,
        }
    }

    pub(super) fn answered(&mut self) {
        self.answered = self.clock.now().saturating_sub(self.started);
        self.report(IoPhase::Answered {
            after: self.answered,
        });
    }

    /// A forwarded GET can end at EOF before the requested end.
    /// Use the returned span for transfer samples once the headers arrive.
    pub(super) fn answered_range(&mut self, range: std::ops::Range<u64>) {
        if let Io::Get { bytes, .. } = &mut self.io {
            *bytes = range;
        }
        self.answered();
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
            self.report(IoPhase::Cancelled {
                after: self.clock.now().saturating_sub(self.started),
            });
        }
    }
}
