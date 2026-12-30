//! Only the first pass is planned: every pass over the queries makes the same calls.
//! A `get_ranges` replays as one call, so the store under test merges ranges as under DataFusion.

use std::collections::BTreeMap;
use std::collections::btree_map::Entry;
use std::num::NonZeroUsize;
use std::ops::Range;
use std::sync::Arc;
use std::time::Duration;
use std::time::Instant;

use futures_util::TryStreamExt;
use object_store::ObjectStore;
use object_store::ObjectStoreExt;
use object_store::path::Path;

use crate::Error;
use crate::request_trace::RecordedRequest;
use crate::request_trace::RequestKind;
use crate::table_store::TableLocation;

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ReplayCall {
    GetRanges {
        object: Path,
        ranges: Vec<Range<u64>>,
    },
    Get {
        object: Path,
        range: Range<u64>,
    },
    Head {
        object: Path,
    },
    List {
        prefix: Path,
    },
}

impl ReplayCall {
    async fn make(&self, store: &dyn ObjectStore) -> Result<u64, Error> {
        match self {
            Self::GetRanges { object, ranges } => {
                let fetched = store.get_ranges(object, ranges).await?;
                for (range, bytes) in ranges.iter().zip(&fetched) {
                    Self::check_len(object, range, bytes.len())?;
                }
                Ok(ranges.iter().map(|range| range.end - range.start).sum())
            }
            Self::Get { object, range } => {
                let bytes = store.get_range(object, range.clone()).await?;
                Self::check_len(object, range, bytes.len())?;
                Ok(range.end - range.start)
            }
            Self::Head { object } => {
                store.head(object).await?;
                Ok(0)
            }
            Self::List { prefix } => {
                store.list(Some(prefix)).try_collect::<Vec<_>>().await?;
                Ok(0)
            }
        }
    }

    fn check_len(object: &Path, range: &Range<u64>, got: usize) -> Result<(), Error> {
        if got as u64 == range.end - range.start {
            return Ok(());
        }
        Err(format!("{object}: asked bytes {range:?}, got {got}").into())
    }
}

#[derive(Debug)]
pub struct QueryPlan {
    query: usize,
    setup: Vec<ReplayCall>,
    planning: Vec<ReplayCall>,
    tasks: Vec<Arc<[ReplayCall]>>,
}

impl QueryPlan {
    pub fn query(&self) -> usize {
        self.query
    }

    pub fn len(&self) -> usize {
        self.planning.len() + self.tasks.iter().map(|task| task.len()).sum::<usize>()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

#[derive(Debug)]
pub struct ReplayPlan {
    setup: Vec<ReplayCall>,
    queries: Vec<QueryPlan>,
}

struct TimedCall {
    issued: Duration,
    task: Option<u64>,
    call: ReplayCall,
}

type TracePass = (Option<usize>, usize);

impl ReplayPlan {
    pub fn new(trace: &[RecordedRequest], table: &TableLocation) -> Result<Self, Error> {
        let pass = trace
            .iter()
            .find_map(|request| Self::pass_and_query(request.query()))
            .map(|(pass, _)| pass);
        let selected_run = pass.and_then(|(run, _)| run);
        let mut setup = Vec::new();
        let mut cold_setups = BTreeMap::<usize, Vec<&RecordedRequest>>::new();
        let mut queries = BTreeMap::<usize, Vec<&RecordedRequest>>::new();
        for request in trace {
            if let Some((p, query)) = Self::pass_and_query(request.query()) {
                if Some(p) == pass {
                    queries.entry(query).or_default().push(request);
                }
            } else if selected_run.is_none() && request.query() == "setup" {
                setup.push(request);
            } else if let Some((run, query)) = Self::cold_setup(request.query())
                && Some(run) == selected_run
            {
                cold_setups.entry(query).or_default().push(request);
            }
        }
        let setup = Self::calls(&setup, table)?;
        let queries = queries
            .into_iter()
            .map(|(query, requests)| {
                let query_setup = cold_setups
                    .remove(&query)
                    .map(|reqs| Self::calls(&reqs, table))
                    .transpose()?
                    .unwrap_or_default();
                let mut planning = Vec::new();
                let mut tasks = BTreeMap::<u64, (Duration, Vec<ReplayCall>)>::new();
                for timed in Self::timed_calls(&requests, table)? {
                    match timed.task {
                        None => planning.push(timed.call),
                        Some(task) => tasks
                            .entry(task)
                            .or_insert_with(|| (timed.issued, Vec::new()))
                            .1
                            .push(timed.call),
                    }
                }
                let mut tasks: Vec<_> = tasks.into_values().collect();
                tasks.sort_by_key(|(first, _)| *first);
                Ok(QueryPlan {
                    query,
                    setup: query_setup,
                    planning,
                    tasks: tasks.into_iter().map(|(_, calls)| calls.into()).collect(),
                })
            })
            .collect::<Result<_, Error>>()?;
        Ok(Self { setup, queries })
    }

    fn calls(
        requests: &[&RecordedRequest],
        table: &TableLocation,
    ) -> Result<Vec<ReplayCall>, Error> {
        Ok(Self::timed_calls(requests, table)?
            .into_iter()
            .map(|timed| timed.call)
            .collect())
    }

    fn number(digits: &str) -> Option<usize> {
        (!digits.is_empty() && digits.bytes().all(|byte| byte.is_ascii_digit()))
            .then(|| digits.parse().ok())
            .flatten()
    }

    fn cold_setup(label: &str) -> Option<(usize, usize)> {
        let rest = label.strip_prefix('r')?.strip_suffix("setup")?;
        let (run, query) = rest.split_once('q')?;
        Some((Self::number(run)?, Self::number(query)?))
    }

    fn pass_and_query(label: &str) -> Option<(TracePass, usize)> {
        let (prefix, rest) = label.split_once('p')?;
        let run = if prefix.is_empty() {
            None
        } else {
            Some(Self::number(prefix.strip_prefix('r')?)?)
        };
        let (pass, query) = rest.split_once('q')?;
        Some(((run, Self::number(pass)?), Self::number(query)?))
    }

    fn timed_calls(
        requests: &[&RecordedRequest],
        table: &TableLocation,
    ) -> Result<Vec<TimedCall>, Error> {
        let mut batches = BTreeMap::<u64, TimedCall>::new();
        let mut calls = Vec::new();
        for request in requests {
            let timed = |call| TimedCall {
                issued: request.issued(),
                task: request.task(),
                call,
            };
            match (request.kind(), request.batch()) {
                (RequestKind::Range, Some(batch)) => {
                    let call = match batches.entry(batch) {
                        Entry::Occupied(call) => call.into_mut(),
                        Entry::Vacant(slot) => slot.insert(timed(ReplayCall::GetRanges {
                            object: table.counterpart(request.path())?,
                            ranges: Vec::new(),
                        })),
                    };
                    if let ReplayCall::GetRanges { ranges, .. } = &mut call.call {
                        ranges.push(request.range());
                    }
                }
                (RequestKind::Get, None) => calls.push(timed(ReplayCall::Get {
                    object: table.counterpart(request.path())?,
                    range: request.range(),
                })),
                (RequestKind::Head, _) => calls.push(timed(ReplayCall::Head {
                    object: table.counterpart(request.path())?,
                })),
                (RequestKind::List, _) => calls.push(timed(ReplayCall::List {
                    prefix: table.path()?,
                })),
                // A batch's GETs are the store's own doing; no trace holds a range outside one.
                _ => {}
            }
        }
        calls.extend(batches.into_values());
        calls.sort_by_key(|timed| timed.issued);
        Ok(calls)
    }

    pub fn select_queries(&self, only: &[usize]) -> (&[ReplayCall], Vec<&QueryPlan>) {
        let selected: Vec<_> = self
            .queries
            .iter()
            .filter(|query| !query.is_empty() && (only.is_empty() || only.contains(&query.query)))
            .collect();
        let setup = if !self.setup.is_empty() {
            self.setup.as_slice()
        } else {
            selected
                .first()
                .map_or(&[] as &[ReplayCall], |query| query.setup.as_slice())
        };
        (setup, selected)
    }
}

#[derive(Clone, Copy, Debug)]
pub struct CallTime {
    bytes: u64,
    latency: Duration,
}

impl CallTime {
    pub fn bytes(&self) -> u64 {
        self.bytes
    }

    pub fn latency(&self) -> Duration {
        self.latency
    }
}

#[derive(Debug)]
pub struct QueryReplay {
    elapsed: Duration,
    calls: Vec<CallTime>,
}

impl QueryReplay {
    pub fn elapsed(&self) -> Duration {
        self.elapsed
    }

    pub fn calls(&self) -> &[CallTime] {
        &self.calls
    }

    pub fn bytes(&self) -> u64 {
        self.calls.iter().map(CallTime::bytes).sum()
    }
}

pub struct Replayer {
    store: Arc<dyn ObjectStore>,
    copies: NonZeroUsize,
}

impl Replayer {
    pub fn new(store: Arc<dyn ObjectStore>, copies: NonZeroUsize) -> Self {
        Self { store, copies }
    }

    pub async fn sequence(&self, calls: &[ReplayCall]) -> Result<QueryReplay, Error> {
        let start = Instant::now();
        let calls = Self::in_order(self.store.as_ref(), calls).await?;
        Ok(QueryReplay {
            elapsed: start.elapsed(),
            calls,
        })
    }

    pub async fn query(&self, query: &QueryPlan) -> Result<QueryReplay, Error> {
        let start = Instant::now();
        let mut calls = Self::in_order(self.store.as_ref(), &query.planning).await?;
        let tasks: Vec<_> = (0..self.copies.get())
            .flat_map(|_| &query.tasks)
            .map(|task| {
                let store = Arc::clone(&self.store);
                let task = Arc::clone(task);
                tokio::spawn(async move { Self::in_order(store.as_ref(), &task).await })
            })
            .collect();
        for task in tasks {
            calls.extend(task.await??);
        }
        Ok(QueryReplay {
            elapsed: start.elapsed(),
            calls,
        })
    }

    async fn in_order(
        store: &dyn ObjectStore,
        calls: &[ReplayCall],
    ) -> Result<Vec<CallTime>, Error> {
        let mut times = Vec::with_capacity(calls.len());
        for call in calls {
            let start = Instant::now();
            let bytes = call.make(store).await?;
            times.push(CallTime {
                bytes,
                latency: start.elapsed(),
            });
        }
        Ok(times)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum CallSize {
    Under64KiB,
    Under1MiB,
    Under4MiB,
    Over4MiB,
}

impl CallSize {
    pub const ALL: [Self; 4] = [
        Self::Under64KiB,
        Self::Under1MiB,
        Self::Under4MiB,
        Self::Over4MiB,
    ];

    pub fn of(bytes: u64) -> Self {
        match bytes {
            0..0x1_0000 => Self::Under64KiB,
            0x1_0000..0x10_0000 => Self::Under1MiB,
            0x10_0000..0x40_0000 => Self::Under4MiB,
            _ => Self::Over4MiB,
        }
    }

    pub fn label(self) -> &'static str {
        match self {
            Self::Under64KiB => "< 64 KiB",
            Self::Under1MiB => "64 KiB - 1 MiB",
            Self::Under4MiB => "1 - 4 MiB",
            Self::Over4MiB => ">= 4 MiB",
        }
    }
}

#[cfg(test)]
mod tests {
    use object_store::memory::InMemory;

    use super::*;
    use crate::request_trace::RequestTrace;
    use crate::request_trace::TracedStore;

    #[tokio::test]
    async fn a_traced_workload_replays_as_traced() {
        let inner = Arc::new(InMemory::new());
        let object = Path::from("traced/data.parquet");
        inner.put(&object, vec![3; 8 << 20].into()).await.unwrap();
        let trace = Arc::new(RequestTrace::new());
        let traced: Arc<dyn ObjectStore> = Arc::new(TracedStore::new(inner, Arc::clone(&trace)));

        traced.head(&object).await.unwrap();
        trace.begin_query("p0q5");
        traced.head(&object).await.unwrap();
        let tasks: Vec<_> = [
            [0..10, 20..30],
            [(5 << 20)..(6 << 20), (7 << 20)..(7 << 20) + 1],
        ]
        .into_iter()
        .map(|ranges| {
            let (store, object) = (Arc::clone(&traced), object.clone());
            tokio::spawn(async move {
                store.get_ranges(&object, &ranges[..1]).await.unwrap();
                store.get_ranges(&object, &ranges).await.unwrap();
            })
        })
        .collect();
        for task in tasks {
            task.await.unwrap();
        }
        trace.begin_query("p1q5");
        traced.head(&object).await.unwrap();

        let mut csv = Vec::new();
        trace.write_csv(&mut csv).unwrap();
        let recorded = RecordedRequest::read_csv(csv.as_slice()).unwrap();
        let table = TableLocation::parse("gs://bucket/elsewhere/").unwrap();
        let plan = ReplayPlan::new(&recorded, &table).unwrap();

        let moved = Path::from("elsewhere/data.parquet");
        let (setup, selected) = plan.select_queries(&[]);
        assert_eq!(
            setup,
            [ReplayCall::Head {
                object: moved.clone()
            }]
        );
        assert_eq!(selected.len(), 1, "the first pass only");
        let query = selected[0];
        assert_eq!((query.query(), query.len()), (5, 5));
        assert_eq!(
            query.planning,
            [ReplayCall::Head {
                object: moved.clone()
            }]
        );
        let mut tasks: Vec<Vec<ReplayCall>> =
            query.tasks.iter().map(|task| task.to_vec()).collect();
        tasks.sort_by_key(|calls| format!("{calls:?}"));
        let one = |range: Range<u64>| vec![range];
        assert_eq!(
            tasks,
            [
                vec![
                    ReplayCall::GetRanges {
                        object: moved.clone(),
                        ranges: one(0..10)
                    },
                    ReplayCall::GetRanges {
                        object: moved.clone(),
                        ranges: vec![0..10, 20..30]
                    },
                ],
                vec![
                    ReplayCall::GetRanges {
                        object: moved.clone(),
                        ranges: one((5 << 20)..(6 << 20))
                    },
                    ReplayCall::GetRanges {
                        object: moved.clone(),
                        ranges: vec![(5 << 20)..(6 << 20), (7 << 20)..(7 << 20) + 1],
                    },
                ],
            ]
        );

        let target = Arc::new(InMemory::new());
        target.put(&moved, vec![3; 8 << 20].into()).await.unwrap();
        let replayer = Replayer::new(target, NonZeroUsize::new(2).unwrap());
        let replay = replayer.query(query).await.unwrap();
        assert_eq!(
            replay.calls().len(),
            1 + 2 * 4,
            "planning once, tasks twice"
        );
        assert_eq!(replay.bytes(), 2 * (10 + 20 + (1 << 20) + (1 << 20) + 1));
    }

    #[test]
    fn normal_and_cold_query_labels_select_one_run_and_pass() {
        for (label, run) in [("p0q1", None), ("r0p0q1", Some(0)), ("r12p0q1", Some(12))] {
            assert_eq!(ReplayPlan::pass_and_query(label), Some(((run, 0), 1)));
        }
        for label in ["r0q1setup", "rp0q1", "p+1q1", "r2p1q", "r1p0q1extra"] {
            assert_eq!(ReplayPlan::pass_and_query(label), None);
        }
    }

    #[test]
    fn cold_runs_preserve_selected_run_setup_and_do_not_merge_repeated_query_calls() {
        let table = TableLocation::parse("gs://bucket/data").unwrap();
        let trace = concat!(
            "header\n",
            "r0q1setup,head,,,\"data\",16,0,0,0,1,1\n",
            "r0p0q1,get,,,\"data\",16,0,4,1,2,1\n",
            "r0p1q1,get,,,\"data\",16,0,4,3,4,1\n",
            "r0q2setup,get,,,\"data\",16,4,16,5,6,1\n",
            "r0p0q2,get,,,\"data\",16,0,8,7,8,1\n",
            "r1q1setup,get,,,\"data\",16,8,16,9,10,1\n",
            "r1p0q1,head,,,\"data\",16,0,0,11,12,1\n",
        );
        let requests = RecordedRequest::read_csv(trace.as_bytes()).unwrap();
        let plan = ReplayPlan::new(&requests, &table).unwrap();
        let object = Path::from("data");
        let (setup, selected) = plan.select_queries(&[]);
        assert_eq!(
            setup,
            [ReplayCall::Head {
                object: object.clone()
            }]
        );
        let [first, second] = selected.as_slice() else {
            panic!("expected two queries")
        };
        assert_eq!((first.query(), first.len()), (1, 1));
        assert_eq!((second.query(), second.len()), (2, 1));
        let (second_setup, only_second) = plan.select_queries(&[2]);
        assert_eq!(only_second.len(), 1);
        assert_eq!(
            second_setup,
            [ReplayCall::Get {
                object,
                range: 4..16
            }]
        );
    }

    #[test]
    fn call_sizes_split_at_their_bounds() {
        let sizes: Vec<_> = [0, (64 << 10) - 1, 64 << 10, 1 << 20, (4 << 20) - 1, 4 << 20]
            .into_iter()
            .map(CallSize::of)
            .collect();
        use CallSize::*;
        assert_eq!(
            sizes,
            [
                Under64KiB, Under64KiB, Under1MiB, Under4MiB, Under4MiB, Over4MiB
            ]
        );
    }
}
