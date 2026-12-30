use std::sync::Condvar;
use std::sync::Mutex;
use std::sync::MutexGuard;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;
use std::time::Duration;
use std::time::Instant;

use t4_bench::Error;
use t4_bench::host_counters::HostProbe;
use t4_bench::request_cost::RequestCounter;
use t4_bench::request_cost::RequestCounts;

pub(super) struct CpuAffinity {
    #[cfg(target_os = "linux")]
    cpus: Vec<usize>,
}

impl CpuAffinity {
    #[cfg(target_os = "linux")]
    pub(super) fn from_process() -> Result<Self, Error> {
        // SAFETY: `cpu_set_t` is zeroed by `CPU_ZERO`; `sched_getaffinity` writes within bounds.
        unsafe {
            let mut set = std::mem::MaybeUninit::<libc::cpu_set_t>::zeroed().assume_init();
            libc::CPU_ZERO(&mut set);
            if libc::sched_getaffinity(0, std::mem::size_of::<libc::cpu_set_t>(), &mut set) != 0 {
                return Err(
                    format!("sched_getaffinity: {}", std::io::Error::last_os_error()).into(),
                );
            }
            let max_cpus = usize::try_from(libc::CPU_SETSIZE).unwrap_or(1024);
            let cpus: Vec<usize> = (0..max_cpus)
                .filter(|&c| libc::CPU_ISSET(c, &set))
                .collect();
            if cpus.is_empty() {
                return Err("sched_getaffinity returned empty CPU set".into());
            }
            Ok(Self { cpus })
        }
    }

    #[cfg(not(target_os = "linux"))]
    pub(super) fn from_process() -> Result<Self, Error> {
        Ok(Self {})
    }

    #[cfg(target_os = "linux")]
    pub(super) fn pin_current_thread(&self, worker_id: usize) -> Result<(), Error> {
        let cpu = self.cpus[worker_id % self.cpus.len()];
        // SAFETY: `cpu` is a valid index from `CPU_ISSET`, updating only the calling thread.
        unsafe {
            let mut set = std::mem::MaybeUninit::<libc::cpu_set_t>::zeroed().assume_init();
            libc::CPU_ZERO(&mut set);
            libc::CPU_SET(cpu, &mut set);
            if libc::sched_setaffinity(0, std::mem::size_of::<libc::cpu_set_t>(), &set) != 0 {
                return Err(format!(
                    "sched_setaffinity({cpu}): {}",
                    std::io::Error::last_os_error()
                )
                .into());
            }
        }
        Ok(())
    }

    #[cfg(not(target_os = "linux"))]
    pub(super) fn pin_current_thread(&self, _worker_id: usize) -> Result<(), Error> {
        Ok(())
    }
}

#[derive(Clone, Copy)]
enum WorkerPhase {
    Ready,
    Done,
}

struct WorkerGateState {
    ready: usize,
    done: usize,
    go: bool,
    shutdown: bool,
}

pub(super) struct WorkerGate {
    expected: usize,
    aborted: AtomicBool,
    state: Mutex<WorkerGateState>,
    changed: Condvar,
}

impl WorkerGate {
    fn new(expected: usize) -> Self {
        Self {
            expected,
            aborted: AtomicBool::new(false),
            state: Mutex::new(WorkerGateState {
                ready: 0,
                done: 0,
                go: false,
                shutdown: false,
            }),
            changed: Condvar::new(),
        }
    }

    fn lock_state(&self) -> MutexGuard<'_, WorkerGateState> {
        self.state.lock().unwrap_or_else(|p| p.into_inner())
    }
    fn phase_guard(&self, phase: WorkerPhase) -> PhaseGuard<'_> {
        PhaseGuard {
            gate: self,
            phase,
            signaled: false,
        }
    }
    pub(super) fn is_aborted(&self) -> bool {
        self.aborted.load(Ordering::Acquire)
    }
    fn mark_aborted(&self) {
        self.aborted.store(true, Ordering::Release);
    }

    fn mark_phase(&self, phase: WorkerPhase) {
        let mut s = self.lock_state();
        match phase {
            WorkerPhase::Ready => s.ready += 1,
            WorkerPhase::Done => s.done += 1,
        }
        self.changed.notify_all();
    }

    fn wait_until(&self, ready: impl Fn(&WorkerGateState) -> bool) {
        let mut s = self.lock_state();
        while !ready(&s) {
            s = self.changed.wait(s).unwrap_or_else(|p| p.into_inner());
        }
    }

    fn wait_all(&self, phase: WorkerPhase) {
        self.wait_until(|s| match phase {
            WorkerPhase::Ready => s.ready >= self.expected,
            WorkerPhase::Done => s.done >= self.expected,
        });
    }

    fn release(&self, update: impl FnOnce(&mut WorkerGateState)) {
        let mut s = self.lock_state();
        update(&mut s);
        self.changed.notify_all();
    }

    fn abort_and_release(&self) {
        self.mark_aborted();
        self.release(|s| {
            s.go = true;
            s.shutdown = true;
        });
    }
}

struct PhaseGuard<'a> {
    gate: &'a WorkerGate,
    phase: WorkerPhase,
    signaled: bool,
}

impl PhaseGuard<'_> {
    fn signal(mut self) {
        self.signaled = true;
        self.gate.mark_phase(self.phase);
    }
}

impl Drop for PhaseGuard<'_> {
    fn drop(&mut self) {
        if !self.signaled {
            self.gate.mark_aborted();
            self.gate.mark_phase(self.phase);
        }
    }
}

struct CoordinatorGuard<'a> {
    gate: &'a WorkerGate,
    disarmed: bool,
}

impl Drop for CoordinatorGuard<'_> {
    fn drop(&mut self) {
        if !self.disarmed {
            self.gate.abort_and_release();
        }
    }
}

pub(super) struct MeasuredRun {
    latencies: Vec<u64>,
    elapsed: Duration,
    cpu_seconds: Option<f64>,
    counts: RequestCounts,
}

impl MeasuredRun {
    pub(super) fn counts(&self) -> RequestCounts {
        self.counts
    }

    pub(super) fn into_parts(self) -> (Vec<u64>, Duration, Option<f64>, RequestCounts) {
        (self.latencies, self.elapsed, self.cpu_seconds, self.counts)
    }
}

pub(super) struct PinnedWorkers<'a> {
    case_name: &'static str,
    worker_count: usize,
    affinity: &'a CpuAffinity,
}

impl<'a> PinnedWorkers<'a> {
    pub(super) fn new(
        case_name: &'static str,
        worker_count: usize,
        affinity: &'a CpuAffinity,
    ) -> Self {
        Self {
            case_name,
            worker_count,
            affinity,
        }
    }

    pub(super) fn run<S, Setup, AfterSetup, Measure>(
        &self,
        counter: &RequestCounter,
        probe: &HostProbe,
        total_ops: usize,
        setup: Setup,
        after_setup: AfterSetup,
        measure: Measure,
    ) -> Result<MeasuredRun, Error>
    where
        Setup: Fn(usize, &WorkerGate) -> Result<S, Error> + Sync,
        AfterSetup: FnOnce() -> Result<(), Error>,
        Measure: Fn(usize, &mut S, &mut Vec<u64>, &WorkerGate) -> Result<(), Error> + Sync,
    {
        let gate = WorkerGate::new(self.worker_count);
        let per_worker = total_ops.checked_div(self.worker_count).unwrap_or(0) + 1;
        let (setup, measure) = (&setup, &measure);

        std::thread::scope(|scope| -> Result<_, Error> {
            let mut coord_guard = CoordinatorGuard {
                gate: &gate,
                disarmed: false,
            };
            let mut workers = Vec::with_capacity(self.worker_count);
            for worker_id in 0..self.worker_count {
                let (gate, affinity) = (&gate, self.affinity);
                let spawned = std::thread::Builder::new().spawn_scoped(scope, move || {
                    let done_guard = gate.phase_guard(WorkerPhase::Done);
                    let ready_guard = gate.phase_guard(WorkerPhase::Ready);
                    let setup_res = affinity
                        .pin_current_thread(worker_id)
                        .and_then(|()| setup(worker_id, gate));
                    if setup_res.is_err() {
                        gate.mark_aborted();
                    }
                    let mut latencies = Vec::with_capacity(per_worker);
                    ready_guard.signal();
                    gate.wait_until(|s| s.go);

                    let mut state = match setup_res {
                        Ok(s) => s,
                        Err(e) => {
                            done_guard.signal();
                            return Err(e);
                        }
                    };
                    if !gate.is_aborted()
                        && let Err(e) = measure(worker_id, &mut state, &mut latencies, gate)
                    {
                        gate.mark_aborted();
                        done_guard.signal();
                        return Err(e);
                    }
                    done_guard.signal();
                    gate.wait_until(|s| s.shutdown);
                    drop(state);
                    Ok(latencies)
                });
                match spawned {
                    Ok(w) => workers.push(w),
                    Err(e) => {
                        coord_guard.disarmed = true;
                        gate.abort_and_release();
                        for w in workers {
                            let _ = w.join();
                        }
                        return Err(format!("{}: spawn {worker_id}: {e}", self.case_name).into());
                    }
                }
            }

            gate.wait_all(WorkerPhase::Ready);
            let after_err = if !gate.is_aborted() {
                after_setup().err().inspect(|_| gate.mark_aborted())
            } else {
                None
            };

            let counts_before = counter.counts();
            let counters_before = probe.sample();
            let started = Instant::now();
            gate.release(|s| s.go = true);
            gate.wait_all(WorkerPhase::Done);
            let elapsed = started.elapsed();
            let counts = counter.counts().since(&counts_before);
            let cpu_seconds = probe
                .sample()
                .zip(counters_before)
                .map(|(a, b)| a.since(&b))
                .map(|c| (c.user_cpu_ms() + c.system_cpu_ms()) as f64 / 1e3);
            gate.release(|s| s.shutdown = true);
            coord_guard.disarmed = true;

            let mut latencies = Vec::with_capacity(total_ops);
            let mut first_err: Option<Error> = None;
            for w in workers {
                match w.join() {
                    Ok(Ok(v)) => latencies.extend(v),
                    Ok(Err(e)) if first_err.is_none() => first_err = Some(e),
                    Ok(Err(_)) => {}
                    Err(_) if first_err.is_none() => {
                        first_err =
                            Some(format!("{}: worker thread panicked", self.case_name).into())
                    }
                    Err(_) => {}
                }
            }
            if let Some(e) = first_err.or(after_err) {
                return Err(e);
            }
            Ok(MeasuredRun {
                latencies,
                elapsed,
                cpu_seconds,
                counts,
            })
        })
    }
}
