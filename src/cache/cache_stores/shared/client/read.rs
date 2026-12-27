use std::io;
use std::ops::Range;

use bytes::Bytes;
use futures_util::future::BoxFuture;

use super::connection::{OwnerConnection, WaitingCall};
use super::fetch::ClientFetch;
use super::read_number::ReadNumber;
use crate::PAGE_SIZE_U64;
use crate::cache::cache_stores::shared::protocol::{
    ClientFrame, FetchSpec, MOST_READ_BYTES, NextStep, OwnerFrame,
};
use crate::cache::cache_stores::{ReadRound, RoundEnd, RoundFetches, ServedOutput};
use crate::cache::policy::{FetchRuns, IoEvent, LocatedRead, ReadIntent, ReadPlan, ReadPolicy};
use crate::cache::read_output::ReadOutput;
use crate::cache::storage::{CacheableFile, FileVersion, LocatedRun, PathTable};
use crate::io::error::{Error, Result};

/// What a client's read keeps from round to round.
pub(in crate::cache::cache_stores::shared) struct ClientRead<'c> {
    number: std::sync::Arc<ReadNumber>,
    path: &'c [u8],
    version: FileVersion,
    asked: Range<u64>,
    intent: Option<ReadIntent>,
    reads: &'c dyn ReadPolicy,
}

pub(in crate::cache::cache_stores::shared) struct ClientRound<'c> {
    read: ClientRead<'c>,
    next: NextStep,
    /// Sent as the round starts: the owner holds it till the round's work is done, so that a
    /// read of hits is one round trip.
    finish: WaitingCall,
}

impl<'c> ClientRead<'c> {
    pub(in crate::cache::cache_stores::shared) async fn start(
        owner: std::sync::Arc<OwnerConnection>,
        path: &'c [u8],
        e_tag: &str,
        size: u64,
        range: Range<u64>,
        intent: Option<ReadIntent>,
        reads: &'c dyn ReadPolicy,
    ) -> Result<Option<ClientRound<'c>>> {
        if range.end - range.start > MOST_READ_BYTES
            || PathTable::cacheable(path, Some(e_tag), size).is_err()
        {
            return Ok(None);
        }
        let Some(number) = ReadNumber::try_take(std::sync::Arc::clone(&owner)) else {
            return Ok(None);
        };
        let output = ReadOutput::padded_len(&range)
            .ok()
            .and_then(|len| owner.span(len));
        let output = number.lend_output(output);
        let asked = range.clone();
        let read = number.number();
        let (started, finish) = owner.send_start_read(read, |call| ClientFrame::StartRead {
            call,
            read,
            path: Bytes::copy_from_slice(path),
            e_tag: e_tag.to_owned(),
            size,
            range,
            intent,
            output,
        })?;
        match started.for_read(read, reads).await? {
            OwnerFrame::Started { version, next, .. } => {
                let read = Self {
                    number: std::sync::Arc::new(number),
                    path,
                    version,
                    asked,
                    intent,
                    reads,
                };
                Ok(Some(ClientRound { read, next, finish }))
            }
            OwnerFrame::Uncacheable { .. } => Ok(None),
            answer => Err(Self::failed(&answer)),
        }
    }

    fn failed(answer: &OwnerFrame) -> Error {
        match answer {
            OwnerFrame::Failed { .. } => Error::Io(io::Error::other("the owner failed the read")),
            answer => OwnerConnection::unexpected(answer),
        }
    }

    async fn take_gets(&self, mut run: LocatedRun) -> Result<Vec<FetchSpec>> {
        let file = CacheableFile::named(self.path, self.version);
        let policy = ClientPolicy(self.reads);
        loop {
            let plan = run.planned_by(&policy, &file, self.intent);
            match self.number.take_gets(plan, self.reads).await? {
                OwnerFrame::Next {
                    next: NextStep::Plan(next),
                    ..
                } => run = next,
                OwnerFrame::Next {
                    next: NextStep::Fetch(specs),
                    ..
                } => return Ok(specs),
                answer => return Err(Self::failed(&answer)),
            }
        }
    }

    async fn finish(
        self,
        finish: WaitingCall,
    ) -> Result<RoundEnd<ClientRound<'c>, ClientOutput<'c>>> {
        match finish.for_read(self.number.number(), self.reads).await? {
            OwnerFrame::Retry { next, .. } => {
                let finish = self.number.retry_finish()?;
                let next = ClientRound {
                    read: self,
                    next,
                    finish,
                };
                Ok(RoundEnd::Retry(next))
            }
            OwnerFrame::Served { bytes, .. } => Ok(self.served(Served::InFrame(bytes))),
            OwnerFrame::ServedInSpan { asked, .. } => Ok(self.served(Served::InSpan(asked))),
            answer => Err(Self::failed(&answer)),
        }
    }

    fn served(self, served: Served) -> RoundEnd<ClientRound<'c>, ClientOutput<'c>> {
        RoundEnd::Served(ClientOutput { read: self, served })
    }
}

/// The owner validates incoming plans too, but cannot recover from an oversized frame.
struct ClientPolicy<'a>(&'a dyn ReadPolicy);

impl ReadPolicy for ClientPolicy<'_> {
    fn plan(&self, read: &LocatedRead<'_>) -> ReadPlan {
        let plan = self.0.plan(read);
        if ClientFrame::plan_fits(&plan) && read.accepts(&plan) {
            plan
        } else {
            FetchRuns::default().plan(read)
        }
    }

    fn on_io(&self, event: &IoEvent<'_>) {
        self.0.on_io(event);
    }
}

struct ClientOutput<'c> {
    read: ClientRead<'c>,
    served: Served,
}

enum Served {
    InFrame(Option<Bytes>),
    InSpan(Range<u64>),
}

impl ServedOutput for ClientOutput<'_> {
    /// Their address agrees with their file offset mod 4 KiB, as an owner's read's does.
    fn into_bytes(self: Box<Self>) -> Option<Bytes> {
        let read = &self.read;
        match self.served {
            Served::InFrame(served) => {
                let served = served?;
                let start = read.asked.start;
                let mut output = ReadOutput::new(start..start + served.len() as u64).ok()?;
                output.copy_in(start, &served);
                output.into_bytes()
            }
            Served::InSpan(asked) => {
                let at = usize::try_from(asked.start % PAGE_SIZE_U64).ok()?;
                let len = usize::try_from(asked.end - asked.start).ok()?;
                let span = read.number.clone_output()?;
                let within = read.asked.start <= asked.start && asked.end <= read.asked.end;
                let fits = (at + len) as u64 <= span.name().len();
                (within && fits).then(|| span.into_shared_bytes(at..at + len))
            }
        }
    }
}

impl<'c> ReadRound<'c> for ClientRound<'c> {
    fn plan_gets(self: Box<Self>) -> BoxFuture<'c, Result<RoundFetches<'c>>> {
        Box::pin(async move {
            let Self {
                read,
                next,
                mut finish,
            } = *self;
            let specs = match next {
                NextStep::Plan(run) => {
                    // Cold misses and in-flight waits settle over the network, never in 100 µs.
                    finish.disable_spin();
                    read.take_gets(run).await?
                }
                NextStep::Fetch(specs) => {
                    if !specs.is_empty() {
                        finish.disable_spin();
                    }
                    specs
                }
            };
            let file = read.number.file_key(read.version.id());
            let number = std::sync::Arc::clone(&read.number);
            let fetches = (0..).zip(specs).map(|(fetch, spec)| {
                ClientFetch::new(std::sync::Arc::clone(&number), fetch, spec, file)
            });
            Ok(RoundFetches::new(fetches, read.finish(finish)))
        })
    }
}
