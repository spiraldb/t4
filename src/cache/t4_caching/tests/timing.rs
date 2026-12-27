use super::*;
use crate::io::time::Clock;

/// Move time at explicit I/O boundaries, and record exactly what the policy hears.
#[derive(Clone)]
struct TimedReads {
    clock: Clock,
    events: Arc<Mutex<Vec<IoPhase>>>,
}
impl ReadPolicy for TimedReads {
    fn plan(&self, read: &LocatedRead<'_>) -> ReadPlan {
        ReadPlan::new(vec![
            PlannedGet::once(read.blocks()).with_late_race(Duration::from_millis(25)),
        ])
    }
    fn on_io(&self, event: &IoEvent<'_>) {
        self.events.lock().unwrap().push(event.phase());
        match event.phase() {
            IoPhase::Started => self.clock.advance(Duration::from_millis(7)),
            IoPhase::Answered { .. } => self.clock.advance(Duration::from_millis(11)),
            _ => {}
        }
    }
}

#[test]
fn network_timings_come_from_the_builders_owned_clock() {
    crate::io::test_schedule::TestSchedule::check(|| {
        let clock = Clock::default();
        let reads = TimedReads {
            clock: clock.clone(),
            events: Arc::default(),
        };
        let inner = Arc::new(CountingStore::default());
        let dir = CacheDirectory::new();
        let store = dir
            .builder(&inner)
            .with_test_clock(clock)
            .with_read_policy(reads.clone())
            .build()
            .unwrap();
        let path = Path::from("a");
        let data = file_bytes(64, 9);
        put(inner.as_ref(), &path, &data);
        assert_eq!(get_range(&store, &path, 0..64), data);
        let events = reads.events.lock().unwrap();
        assert!(
            matches!(events[1], IoPhase::Answered { after } if after == Duration::from_millis(7))
        );
        assert!(
            matches!(events[2], IoPhase::Finished { after, .. } if after == Duration::from_millis(18))
        );
        assert!(
            matches!(events[3], IoPhase::Landed { received, landing, waited, .. }
            if received == Duration::from_millis(18) && landing == Duration::ZERO && waited == Duration::ZERO)
        );
    });
}

#[test]
fn a_late_timer_counts_the_first_poll_against_its_deadline() {
    crate::io::test_schedule::TestSchedule::once(|| {
        let clock = Clock::default();
        let inner = Arc::new(CountingStore::default());
        let dir = CacheDirectory::new();
        let store = dir
            .builder(&inner)
            .with_test_clock(clock.clone())
            .with_read_policy(TimedReads {
                clock,
                events: Arc::default(),
            })
            .with_sleep(|delay| {
                // Started and Answered took 7 ms and 11 ms before the body stalled.
                assert_eq!(delay, Duration::from_millis(7));
                Box::pin(std::future::ready(()))
            })
            .build()
            .unwrap();
        let path = Path::from("slow");
        let data = file_bytes(64, 9);
        put(inner.as_ref(), &path, &data);
        inner.stall_next_body(16);
        assert_eq!(get_range(&store, &path, 0..64), data);
        assert_eq!(
            inner.take_asked(),
            [Asked::Head, bounded(0..64), bounded(16..64)]
        );
    });
}

#[test]
fn untagged_reads_report_the_returned_range_at_eof() {
    crate::io::test_schedule::TestSchedule::once(|| {
        let inner = Arc::new(CountingStore::default());
        inner.on_get(|mem, path, options| {
            Box::pin(async move {
                let mut answer = mem.get_opts(path, options).await?;
                answer.meta.e_tag = None;
                answer.meta.version = None;
                Ok(answer)
            })
        });
        let dir = CacheDirectory::new();
        let reads = ScriptedReads::one_per_block();
        let store = dir
            .builder(&inner)
            .with_read_policy(reads.clone())
            .build()
            .unwrap();
        let path = Path::from("untagged");
        let data = file_bytes(64, 9);
        put(inner.as_ref(), &path, &data);
        let file = block_on(store.open(&path)).unwrap();
        let expected = data.slice(13..);
        assert_eq!(block_on(file.read(13..100, None)).unwrap(), expected);
        assert_eq!(get_range(&store, &path, 13..100), expected);
        let range = 13..100;
        assert_eq!(
            block_on(store.get_ranges(&path, std::slice::from_ref(&range))).unwrap(),
            [expected]
        );
        let landed: Vec<_> = reads
            .heard()
            .into_iter()
            .filter_map(|event| match event {
                Heard::Get {
                    bytes,
                    phase: "landed",
                    ..
                } => Some(bytes),
                _ => None,
            })
            .collect();
        assert_eq!(landed, vec![13..64; 3]);
    });
}
