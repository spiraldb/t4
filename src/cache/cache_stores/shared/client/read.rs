use std::io;
use std::ops::Range;

use bytes::Bytes;

use super::connection::OwnerConnection;
use super::connection::WaitingCall;
use super::fetch::ClientFetch;
use super::read_number::ReadNumber;
use crate::cache::cache_stores::ReadFallback;
use crate::cache::cache_stores::ReadStart;
use crate::cache::cache_stores::RoundEnd;
use crate::cache::cache_stores::shared::protocol::ClientFrame;
use crate::cache::cache_stores::shared::protocol::FetchSpec;
use crate::cache::cache_stores::shared::protocol::MOST_READ_BYTES;
use crate::cache::cache_stores::shared::protocol::NextStep;
use crate::cache::cache_stores::shared::protocol::OwnerFrame;
use crate::cache::policy::FetchRuns;
use crate::cache::policy::IoEvent;
use crate::cache::policy::LocatedRead;
use crate::cache::policy::ReadIntent;
use crate::cache::policy::ReadPlan;
use crate::cache::policy::ReadPolicy;
use crate::cache::read_output::ReadOutput;
use crate::cache::storage::CacheableFile;
use crate::cache::storage::FileVersion;
use crate::cache::storage::LocatedRun;
use crate::cache::storage::PathTable;
use crate::io::error::Error;
use crate::io::error::Result;

/// What a client's read keeps from round to round.
pub(in crate::cache::cache_stores::shared) struct ClientRead<'c> {
    number: std::sync::Arc<ReadNumber>,
    path: &'c [u8],
    version: FileVersion,
    asked: Range<u64>,
    intent: Option<ReadIntent>,
    reads: &'c dyn ReadPolicy,
}

pub(in crate::cache) struct ClientRound<'c> {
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
    ) -> Result<ReadStart<ClientRound<'c>>> {
        if !owner.has_region()
            || range.end - range.start > MOST_READ_BYTES
            || PathTable::cacheable(path, Some(e_tag), size).is_err()
        {
            return Ok(Err(ReadFallback::Uncacheable));
        }
        let output_len = ReadOutput::padded_len(&range).ok();
        let Some((number, [started, finish])) =
            ReadNumber::send_start_read(owner, output_len, |call, read, output| {
                ClientFrame::encode_start(call, read, (path, e_tag), size, &range, intent, output)
            })?
        else {
            return Ok(Err(ReadFallback::Uncacheable));
        };
        match started.for_read(number.number(), reads).await? {
            OwnerFrame::Started { version, next, .. } if version.size() == size => {
                // The owner serves the part of the range that the file holds.
                let end = range.end.min(size);
                let read = Self {
                    number: std::sync::Arc::new(number),
                    path,
                    version,
                    asked: range.start.min(end)..end,
                    intent,
                    reads,
                };
                Ok(Ok(ClientRound { read, next, finish }))
            }
            OwnerFrame::Bypass { .. } => Ok(Err(ReadFallback::Bypass(range))),
            OwnerFrame::Uncacheable { .. } => Ok(Err(ReadFallback::Uncacheable)),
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

    async fn finish(self, finish: WaitingCall) -> Result<RoundEnd<ClientRound<'c>, ClientOutput>> {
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

    fn served(self, served: Served) -> RoundEnd<ClientRound<'c>, ClientOutput> {
        RoundEnd::Served(ClientOutput {
            number: self.number,
            asked: self.asked,
            served,
        })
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

pub(in crate::cache) struct ClientOutput {
    number: std::sync::Arc<ReadNumber>,
    asked: Range<u64>,
    served: Served,
}

enum Served {
    InFrame(Option<Bytes>),
    InSpan(Range<u64>),
}

impl ClientOutput {
    /// Their address agrees with their file offset mod 4 KiB, as an owner's read's does.
    pub(in crate::cache::cache_stores) fn into_bytes(self) -> Option<Bytes> {
        match self.served {
            Served::InFrame(served) => {
                let served = served?;
                let start = self.asked.start;
                let end = start
                    .checked_add(served.len() as u64)
                    .filter(|&end| end == self.asked.end)?;
                let mut output = ReadOutput::new(start..end).ok()?;
                output.copy_in(start, &served);
                output.into_bytes()
            }
            Served::InSpan(asked) => {
                // The span holds the bytes from the start the client asked at.
                if asked != self.asked {
                    return None;
                }
                self.number.clone_output()?.into_output_bytes(asked)
            }
        }
    }
}

impl<'c> ClientRound<'c> {
    pub(in crate::cache::cache_stores) async fn plan_gets(
        self,
    ) -> Result<(
        impl Iterator<Item = ClientFetch>,
        impl Future<Output = Result<RoundEnd<Self, ClientOutput>>>,
    )> {
        let Self {
            read,
            next,
            mut finish,
        } = self;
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
        // A fetch can outlive its owner, and then names the path to retire.
        let path = if specs.is_empty() {
            Bytes::new()
        } else {
            Bytes::copy_from_slice(read.path)
        };
        let fetches = (0..).zip(specs).map(move |(fetch, spec)| {
            ClientFetch::new(
                std::sync::Arc::clone(&number),
                fetch,
                spec,
                file,
                path.clone(),
            )
        });
        Ok((fetches, read.finish(finish)))
    }
}
