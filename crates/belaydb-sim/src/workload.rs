//! Seeded workload simulation with crashing workers and a history checker.
//!
//! One thread drives everything, picking each next action from the seeded
//! generator, so a seed reproduces the exact sequence of engine calls. The
//! engine's own writer thread only ever has one request in flight, so it
//! adds no nondeterminism. The engine's retry jitter comes from a second
//! stream derived from the same seed (`Engine::with_rng`), so retry
//! deadlines replay exactly too.
//!
//! Workflow programs (M4) mix three kinds of step: plain steps, durable
//! sleeps (seeded durations, sometimes zero) and flaky steps that the
//! simulated external system fails with a seeded probability and that are
//! retried under a [`RetryPolicy`]. Each workflow's program is fixed for the
//! whole simulation, so replays call the same steps in the same order.
//!
//! Simulated faults: worker crashes at any point (including after a step's
//! side effect but before its checkpoint or failure is reported), wall-clock
//! jumps forward and backward, lease expiry, cancellation, and "zombie"
//! writes with a lease the worker already gave back.
//!
//! Every step execution increments a counter in a simulated "external
//! system", keyed by the step's idempotency key (G4). The checker verifies:
//! - G3: a step whose checkpoint was recorded never executes again, and its
//!   recorded outcome is returned byte-for-byte on every lookup.
//! - G6: every successful write under a lease uses the run's latest attempt,
//!   and a lease given back by a sleep, a scheduled retry or completion can
//!   never write again.
//! - G7: a run never reaches a second terminal state.
//! - G8: a run that suspended on a deadline is never claimed before it (by
//!   the simulated wall clock, which also jumps backward), and
//!   `next_wake_at` always equals the earliest pending deadline.
//! - Retries: failure counts go up by one per accepted failure, stay below
//!   `max_attempts`, and the give-up happens exactly at `max_attempts`.
//! - G10: replay never diverges (programs are deterministic, so any
//!   divergence is an engine bug).
//! - Liveness: after faults stop, every non-cancelled run completes, and its
//!   recorded history matches its program exactly.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::Duration;

use belaydb_core::{
    Clock, Engine, EngineConfig, EngineError, FailOutcome, Lease, ManualClock, Outcome, Payload,
    RandomSource, RetryPolicy, SLEEP_ENCODING, SleepOutcome, SplitMix64, StartOutcome, WorkerId,
    WorkflowId, WorkflowStatus, step_idempotency_key,
};
use belaydb_storage::{Store, StoreConfig, Synchronous};

use crate::SimEnv;

/// XOR-ed into the seed for the stream that generates workflow programs.
const PROGRAM_STREAM: u64 = 0xA5A5_5A5A_C3C3_3C3C;
/// XOR-ed into the seed for the engine's retry-jitter stream.
const ENGINE_RNG_STREAM: u64 = 0x0123_4567_89AB_CDEF;
/// Most steps in one program.
const MAX_STEPS: u64 = 5;
/// Most executions a flaky step's retry policy allows.
const MAX_ATTEMPTS: u64 = 4;

/// Shape of one simulation.
#[derive(Debug, Clone)]
pub struct WorkloadConfig {
    /// Workflow runs to start.
    pub workflows: usize,
    /// Simulated worker processes.
    pub workers: usize,
    /// Random actions before the fault-free drain phase.
    pub actions: usize,
    /// Lease length.
    pub lease: Duration,
    /// Probability (per mille) that a step execution crashes its worker
    /// after the side effect but before the checkpoint is recorded.
    pub crash_after_effect_permille: u64,
}

impl Default for WorkloadConfig {
    fn default() -> Self {
        Self {
            workflows: 6,
            workers: 3,
            actions: 250,
            lease: Duration::from_secs(30),
            crash_after_effect_permille: 100,
        }
    }
}

/// A broken guarantee, with the seed that reproduces it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Violation {
    /// Seed of the failing run.
    pub seed: u64,
    /// Which guarantee or check failed.
    pub guarantee: &'static str,
    /// What happened.
    pub detail: String,
    /// The last events before the violation.
    pub recent: Vec<String>,
}

impl std::fmt::Display for Violation {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        writeln!(
            f,
            "{} violated (seed {}): {}",
            self.guarantee, self.seed, self.detail
        )?;
        writeln!(f, "replay with SIM_SEED={}", self.seed)?;
        writeln!(f, "last events:")?;
        for e in &self.recent {
            writeln!(f, "  {e}")?;
        }
        Ok(())
    }
}

/// What a successful simulation exercised.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Report {
    /// Seed.
    pub seed: u64,
    /// Engine calls made.
    pub calls: u64,
    /// Worker crashes injected.
    pub crashes: u64,
    /// Step executions whose effect happened more than once (allowed by G4).
    pub duplicate_effects: u64,
    /// Writes rejected with LeaseLost.
    pub fenced_writes: u64,
    /// Runs completed (Ok or Err).
    pub completed: u64,
    /// Runs cancelled.
    pub cancelled: u64,
    /// Durable sleeps that suspended their run.
    pub sleeps_suspended: u64,
    /// Zero-length sleeps (recorded without suspending).
    pub zero_sleeps: u64,
    /// Failures that scheduled a retry.
    pub retries_scheduled: u64,
    /// Flaky steps whose retry budget ran out.
    pub gave_up: u64,
    /// Claims of a run that had a pending deadline (G8 checked on each).
    pub claimed_after_deadline: u64,
    /// Backward wall-clock jumps injected.
    pub backward_jumps: u64,
    /// Writes with a given-back lease, all rejected with LeaseLost.
    pub zombie_writes: u64,
    /// Hash of the event trace; equal seeds must give equal hashes.
    pub trace_hash: u64,
}

impl Report {
    /// Add another report's counters to this one (seed and hash are kept).
    pub fn add(&mut self, r: &Report) {
        self.calls += r.calls;
        self.crashes += r.crashes;
        self.duplicate_effects += r.duplicate_effects;
        self.fenced_writes += r.fenced_writes;
        self.completed += r.completed;
        self.cancelled += r.cancelled;
        self.sleeps_suspended += r.sleeps_suspended;
        self.zero_sleeps += r.zero_sleeps;
        self.retries_scheduled += r.retries_scheduled;
        self.gave_up += r.gave_up;
        self.claimed_after_deadline += r.claimed_after_deadline;
        self.backward_jumps += r.backward_jumps;
        self.zombie_writes += r.zombie_writes;
    }
}

/// What one step of a workflow program does.
#[derive(Debug, Clone, PartialEq, Eq)]
enum StepKind {
    /// Executes once and succeeds (unless its worker crashes).
    Plain,
    /// A durable sleep of this length.
    Sleep(Duration),
    /// Fails `fail_permille` of its executions; retried under `policy`.
    Flaky {
        policy: RetryPolicy,
        fail_permille: u64,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct StepSpec {
    name: String,
    kind: StepKind,
}

/// The programs of `count` workflows, determined by `seed` alone. A program
/// never changes during a simulation, so replays are deterministic (A5).
fn programs(seed: u64, count: usize) -> Vec<Vec<StepSpec>> {
    const NAMES: [&str; 4] = ["fetch", "charge", "notify", "archive"];
    let mut rng = SplitMix64::from_seed(seed ^ PROGRAM_STREAM);
    let mut pick = |bound: u64| rng.next_below(bound);
    (0..count)
        .map(|_| {
            let len = 1 + pick(MAX_STEPS);
            (0..len)
                .map(|_| {
                    let base = NAMES[usize::try_from(pick(4)).unwrap_or(0)];
                    match pick(100) {
                        0..=24 => {
                            // About one sleep in five has zero length.
                            let ms = if pick(5) == 0 { 0 } else { 1 + pick(40_000) };
                            StepSpec {
                                name: format!("sleep-{base}"),
                                kind: StepKind::Sleep(Duration::from_millis(ms)),
                            }
                        }
                        25..=54 => {
                            let max_attempts =
                                2 + u32::try_from(pick(MAX_ATTEMPTS - 1)).unwrap_or(0);
                            let initial = 100 + pick(3_000);
                            StepSpec {
                                name: format!("flaky-{base}"),
                                kind: StepKind::Flaky {
                                    policy: RetryPolicy {
                                        max_attempts,
                                        initial_backoff: Duration::from_millis(initial),
                                        max_backoff: Duration::from_millis(initial * 4),
                                    },
                                    fail_permille: 300 + pick(400),
                                },
                            }
                        }
                        _ => StepSpec {
                            name: base.to_string(),
                            kind: StepKind::Plain,
                        },
                    }
                })
                .collect()
        })
        .collect()
}

fn json(s: &str) -> Payload {
    Payload {
        bytes: s.as_bytes().to_vec(),
        encoding: "json".into(),
    }
}

fn sleep_marker(wake_at_ms: u64) -> Outcome {
    Outcome::Ok(Payload {
        bytes: wake_at_ms.to_string().into_bytes(),
        encoding: SLEEP_ENCODING.to_owned(),
    })
}

fn ms(d: Duration) -> u64 {
    u64::try_from(d.as_millis()).unwrap_or(u64::MAX)
}

struct Active {
    lease: Lease,
    run: usize,
    next_step: u32,
}

struct SimWorker {
    id: WorkerId,
    generation: u32,
    index: usize,
    active: Vec<Active>,
}

impl SimWorker {
    fn new(index: usize) -> Self {
        Self {
            id: worker_id(index, 0),
            generation: 0,
            index,
            active: Vec::new(),
        }
    }

    /// A crash loses all in-memory state; the restarted process is a new
    /// worker (DECISIONS D38).
    fn crash(&mut self) {
        self.active.clear();
        self.generation += 1;
        self.id = worker_id(self.index, self.generation);
    }
}

fn worker_id(index: usize, generation: u32) -> WorkerId {
    WorkerId::new(format!("worker{index}.{generation}"))
        .unwrap_or_else(|e| unreachable!("static worker id is valid: {e}"))
}

/// How many given-back leases to remember for zombie writes.
const MAX_ZOMBIES: usize = 16;

struct Sim {
    env: SimEnv,
    clock: Arc<ManualClock>,
    engine: Engine,
    cfg: WorkloadConfig,
    programs: Vec<Vec<StepSpec>>,
    workers: Vec<SimWorker>,
    started: Vec<WorkflowId>,
    /// Latest attempt handed out per run (G6 reference).
    latest_attempt: BTreeMap<usize, u32>,
    /// Steps whose checkpoint is recorded (G3 reference).
    recorded: BTreeSet<(usize, u32)>,
    /// The outcome each recorded step must have, byte for byte (G3).
    expected: BTreeMap<(usize, u32), Outcome>,
    /// Failures accepted by `fail_step` per step not yet recorded.
    failures: BTreeMap<(usize, u32), u32>,
    /// Deadline each suspended run must not be claimed before (G8).
    deadline: BTreeMap<usize, u64>,
    /// Leases given back by sleep, retry or completion: never valid again.
    zombies: Vec<(Lease, usize)>,
    /// Simulated external system: effect count per idempotency key.
    effects: BTreeMap<String, u64>,
    terminal: BTreeMap<usize, WorkflowStatus>,
    trace: Vec<String>,
    report: Report,
    _dir: tempfile::TempDir,
}

type SimResult<T> = Result<T, Violation>;

impl Sim {
    fn new(seed: u64, cfg: WorkloadConfig) -> Self {
        let env = SimEnv::new(seed);
        let clock = Arc::new(ManualClock::new(SimEnv::START_UNIX_MS));
        let dir = tempfile::tempdir().unwrap_or_else(|e| panic!("tempdir: {e}"));
        let mut store_cfg = StoreConfig::new(dir.path().join("sim.db"));
        // Durability against power loss is not what this simulation tests,
        // and per-commit fsync would make thousands of seeds too slow.
        store_cfg.synchronous = Synchronous::Normal;
        let store = Arc::new(Store::open(store_cfg).unwrap_or_else(|e| panic!("open: {e}")));
        // A separate stream for the engine's jitter, so the simulator's own
        // choices do not shift when the engine draws more or fewer numbers.
        let engine = Engine::new(
            store,
            clock.clone(),
            EngineConfig {
                lease_duration: cfg.lease,
                // Simulated crashes are frequent and innocent here; giving up
                // on such a run would break the liveness check. The limit is
                // covered by the model-based test.
                max_recoveries: u32::MAX,
                ..EngineConfig::default()
            },
        )
        .with_rng(SplitMix64::from_seed(seed ^ ENGINE_RNG_STREAM));
        let workers = (0..cfg.workers).map(SimWorker::new).collect();
        Self {
            env,
            clock,
            engine,
            programs: programs(seed, cfg.workflows),
            workers,
            started: Vec::new(),
            latest_attempt: BTreeMap::new(),
            recorded: BTreeSet::new(),
            expected: BTreeMap::new(),
            failures: BTreeMap::new(),
            deadline: BTreeMap::new(),
            zombies: Vec::new(),
            effects: BTreeMap::new(),
            terminal: BTreeMap::new(),
            trace: Vec::new(),
            report: Report {
                seed,
                ..Report::default()
            },
            cfg,
            _dir: dir,
        }
    }

    fn rand(&mut self, bound: u64) -> u64 {
        self.env.rng.next_below(bound)
    }

    fn pick(&mut self, len: usize) -> usize {
        usize::try_from(self.rand(len as u64)).unwrap_or(0)
    }

    fn now(&self) -> u64 {
        self.clock.now_unix_ms()
    }

    fn event(&mut self, e: String) {
        self.trace.push(e);
    }

    fn violation(&self, guarantee: &'static str, detail: String) -> Violation {
        let from = self.trace.len().saturating_sub(15);
        Violation {
            seed: self.report.seed,
            guarantee,
            detail,
            recent: self.trace[from..].to_vec(),
        }
    }

    fn unexpected(&self, context: &str, e: &EngineError) -> Violation {
        self.violation("unexpected-error", format!("{context}: {e}"))
    }

    fn run_index(&self, id: &WorkflowId) -> usize {
        self.started
            .iter()
            .position(|w| w == id)
            .unwrap_or(usize::MAX)
    }

    fn start(&mut self) -> SimResult<()> {
        let n = self.started.len();
        let id = WorkflowId::new(format!("run{n}"))
            .unwrap_or_else(|e| unreachable!("static id is valid: {e}"));
        self.report.calls += 1;
        match self.engine.start_workflow(&id, "flow", Some(json("{}"))) {
            Ok(StartOutcome::Started) => {
                self.event(format!("start {id}"));
                self.started.push(id);
                Ok(())
            }
            Ok(other) => Err(self.violation("G2", format!("fresh id {id} reported {other:?}"))),
            Err(e) => Err(self.unexpected("start", &e)),
        }
    }

    fn claim(&mut self, w: usize, limit: usize) -> SimResult<()> {
        let id = self.workers[w].id.clone();
        self.report.calls += 1;
        let leases = self
            .engine
            .claim(&id, limit)
            .map_err(|e| self.unexpected("claim", &e))?;
        // Single-threaded: the engine read this same clock value inside the
        // claim transaction.
        let now = self.now();
        for lease in leases {
            let run = self.run_index(&lease.workflow_id);
            let prev = self.latest_attempt.get(&run).copied().unwrap_or(0);
            if lease.attempt <= prev {
                return Err(self.violation(
                    "G6",
                    format!("attempt for run{run} went from {prev} to {}", lease.attempt),
                ));
            }
            if self.terminal.contains_key(&run) {
                return Err(self.violation("G7", format!("terminal run{run} was claimed")));
            }
            if let Some(due) = self.deadline.remove(&run) {
                if now < due {
                    return Err(self.violation(
                        "G8",
                        format!("run{run} claimed at {now}, before its deadline {due}"),
                    ));
                }
                self.report.claimed_after_deadline += 1;
            }
            self.latest_attempt.insert(run, lease.attempt);
            self.event(format!(
                "{id} claims run{run} attempt {} at {now}",
                lease.attempt
            ));
            self.workers[w].active.push(Active {
                lease,
                run,
                next_step: 0,
            });
        }
        Ok(())
    }

    /// The fencing reference check, applied to every write that succeeded.
    fn check_current(&self, run: usize, attempt: u32, what: &str) -> SimResult<()> {
        let latest = self.latest_attempt.get(&run).copied().unwrap_or(0);
        if attempt != latest {
            return Err(self.violation(
                "G6",
                format!(
                    "{what} for run{run} succeeded under attempt {attempt}, latest is {latest}"
                ),
            ));
        }
        Ok(())
    }

    /// The worker stops executing the run because it gave its lease back.
    /// The lease is kept as a zombie: any later write with it must fail.
    fn retire(&mut self, w: usize, slot: usize) {
        let a = self.workers[w].active.remove(slot);
        if self.zombies.len() == MAX_ZOMBIES {
            self.zombies.remove(0);
        }
        self.zombies.push((a.lease, a.run));
    }

    /// `next_wake_at` must equal the earliest deadline of a suspended,
    /// unfinished run: the engine's timer set and the reference agree.
    fn check_next_wake(&mut self) -> SimResult<()> {
        let want = self
            .deadline
            .iter()
            .filter(|(r, _)| !self.terminal.contains_key(r))
            .map(|(_, d)| *d)
            .min();
        self.report.calls += 1;
        let got = self
            .engine
            .next_wake_at()
            .map_err(|e| self.unexpected("next_wake_at", &e))?;
        if got != want {
            // Later than (or missing) the earliest deadline would let a
            // worker that sleeps until `next_wake_at` oversleep a timer.
            let guarantee = match (got, want) {
                (None, Some(_)) => "G8",
                (Some(g), Some(w)) if g > w => "G8",
                _ => "timer-reference",
            };
            return Err(self.violation(
                guarantee,
                format!("next_wake_at is {got:?}, earliest pending deadline is {want:?}"),
            ));
        }
        Ok(())
    }

    /// Advance one active run of worker `w` by one step (or complete it).
    fn step(&mut self, w: usize, slot: usize) -> SimResult<()> {
        let (run, idx) = {
            let a = &self.workers[w].active[slot];
            (a.run, a.next_step)
        };
        match self.programs[run].get(idx as usize).cloned() {
            None => self.complete(w, slot),
            Some(spec) => match spec.kind {
                StepKind::Sleep(d) => self.sleep_step(w, slot, &spec.name, d),
                _ => self.effect_step(w, slot, &spec),
            },
        }
    }

    fn complete(&mut self, w: usize, slot: usize) -> SimResult<()> {
        let (lease, run) = {
            let a = &self.workers[w].active[slot];
            (a.lease.clone(), a.run)
        };
        let wid = self.workers[w].id.clone();
        self.report.calls += 1;
        let ok = run % 5 != 4; // some runs finish with an error outcome
        let outcome = if ok {
            Outcome::Ok(json("\"done\""))
        } else {
            Outcome::Err(json("\"failed\""))
        };
        match self.engine.complete(&lease, outcome) {
            Ok(()) => {
                self.check_current(run, lease.attempt, "complete")?;
                let status = if ok {
                    WorkflowStatus::Completed
                } else {
                    WorkflowStatus::Failed
                };
                if let Some(prev) = self.terminal.insert(run, status) {
                    return Err(
                        self.violation("G7", format!("run{run} completed again after {prev:?}"))
                    );
                }
                self.report.completed += 1;
                self.event(format!("{wid} completes run{run}"));
                self.retire(w, slot);
            }
            Err(EngineError::LeaseLost { .. }) => {
                self.report.fenced_writes += 1;
                self.event(format!("{wid} fenced on complete run{run}"));
                self.workers[w].active.remove(slot);
            }
            Err(e) => return Err(self.unexpected("complete", &e)),
        }
        Ok(())
    }

    /// A durable sleep step. The worker calls `sleep` directly (no lookup
    /// first), so the engine's replay path for sleeps is exercised too.
    fn sleep_step(&mut self, w: usize, slot: usize, name: &str, d: Duration) -> SimResult<()> {
        let (lease, run, idx) = {
            let a = &self.workers[w].active[slot];
            (a.lease.clone(), a.run, a.next_step)
        };
        let wid = self.workers[w].id.clone();
        let now = self.now();
        let replay = self.recorded.contains(&(run, idx));
        self.report.calls += 1;
        match self.engine.sleep(&lease, idx, name, d) {
            Ok(SleepOutcome::Elapsed) => {
                self.check_current(run, lease.attempt, "sleep")?;
                if replay {
                    self.event(format!("{wid} replays sleep run{run} step {idx}"));
                } else if d.is_zero() {
                    self.recorded.insert((run, idx));
                    self.expected.insert((run, idx), sleep_marker(now));
                    self.report.zero_sleeps += 1;
                    self.event(format!("{wid} zero sleep run{run} step {idx}"));
                } else {
                    return Err(self.violation(
                        "G8",
                        format!(
                            "first sleep of {} ms at run{run} step {idx} returned Elapsed",
                            ms(d)
                        ),
                    ));
                }
                self.workers[w].active[slot].next_step += 1;
            }
            Ok(SleepOutcome::Sleeping { wake_at_ms }) => {
                self.check_current(run, lease.attempt, "sleep")?;
                if replay {
                    return Err(self.violation(
                        "G3",
                        format!("run{run} step {idx}: recorded sleep suspended the run again"),
                    ));
                }
                let want = now.saturating_add(ms(d));
                if wake_at_ms != want {
                    return Err(self.violation(
                        "G8",
                        format!(
                            "run{run} step {idx}: sleep deadline {wake_at_ms}, expected {want}"
                        ),
                    ));
                }
                self.recorded.insert((run, idx));
                self.expected.insert((run, idx), sleep_marker(wake_at_ms));
                self.deadline.insert(run, wake_at_ms);
                self.report.sleeps_suspended += 1;
                self.event(format!(
                    "{wid} sleeps run{run} step {idx} until {wake_at_ms}"
                ));
                self.retire(w, slot);
            }
            Err(EngineError::LeaseLost { .. }) => {
                self.report.fenced_writes += 1;
                self.event(format!("{wid} fenced on sleep run{run} step {idx}"));
                self.workers[w].active.remove(slot);
            }
            Err(EngineError::Divergence { .. }) => {
                return Err(self.violation("G10", format!("run{run} step {idx} diverged")));
            }
            Err(e) => return Err(self.unexpected("sleep", &e)),
        }
        Ok(())
    }

    /// A plain or flaky step: look up, execute, then record or report failure.
    fn effect_step(&mut self, w: usize, slot: usize, spec: &StepSpec) -> SimResult<()> {
        let (lease, run, idx) = {
            let a = &self.workers[w].active[slot];
            (a.lease.clone(), a.run, a.next_step)
        };
        let name = spec.name.as_str();
        let wid = self.workers[w].id.clone();
        self.report.calls += 1;
        match self.engine.lookup_step(&lease, idx, name) {
            Ok(Some(found)) => {
                if self.expected.get(&(run, idx)) != Some(&found) {
                    let want = self.expected.get(&(run, idx)).cloned();
                    return Err(self.violation(
                        "G3",
                        format!(
                            "run{run} step {idx}: lookup returned {found:?}, recorded {want:?}"
                        ),
                    ));
                }
                self.event(format!("{wid} replays run{run} step {idx}"));
                self.workers[w].active[slot].next_step += 1;
                return Ok(());
            }
            Ok(None) => {
                if self.recorded.contains(&(run, idx)) {
                    return Err(self.violation(
                        "G3",
                        format!("run{run} step {idx}: recorded checkpoint is missing"),
                    ));
                }
            }
            Err(EngineError::Divergence { .. }) => {
                return Err(self.violation("G10", format!("run{run} step {idx} diverged")));
            }
            Err(e) => return Err(self.unexpected("lookup", &e)),
        }

        // Execute the step: the side effect happens in the outside world.
        let key = step_idempotency_key(&lease.workflow_id, lease.round, idx);
        let count = self.effects.entry(key).or_insert(0);
        *count += 1;
        if *count > 1 {
            self.report.duplicate_effects += 1;
        }
        self.event(format!("{wid} executes run{run} step {idx} ({name})"));

        // Crash after the effect, before the result (success or failure) is
        // reported: the engine never hears of this execution.
        if self.rand(1000) < self.cfg.crash_after_effect_permille {
            self.event(format!(
                "{wid} crashes before reporting run{run} step {idx}"
            ));
            self.report.crashes += 1;
            self.workers[w].crash();
            return Ok(());
        }

        if let StepKind::Flaky {
            policy,
            fail_permille,
        } = &spec.kind
            && self.rand(1000) < *fail_permille
        {
            return self.report_failure(w, slot, name, policy);
        }

        self.report.calls += 1;
        let result = Outcome::Ok(json(&format!("\"{name}-result\"")));
        match self.engine.record_step(&lease, idx, name, result.clone()) {
            Ok(()) => {
                self.check_current(run, lease.attempt, "record_step")?;
                self.recorded.insert((run, idx));
                self.expected.insert((run, idx), result);
                self.failures.remove(&(run, idx));
                self.event(format!("{wid} records run{run} step {idx}"));
                self.workers[w].active[slot].next_step += 1;
            }
            Err(EngineError::LeaseLost { .. }) => {
                self.report.fenced_writes += 1;
                self.event(format!("{wid} fenced on run{run} step {idx}"));
                self.workers[w].active.remove(slot);
            }
            Err(e) => return Err(self.unexpected("record_step", &e)),
        }
        Ok(())
    }

    /// The external system failed a flaky step; report it with `fail_step`.
    fn report_failure(
        &mut self,
        w: usize,
        slot: usize,
        name: &str,
        policy: &RetryPolicy,
    ) -> SimResult<()> {
        let (lease, run, idx) = {
            let a = &self.workers[w].active[slot];
            (a.lease.clone(), a.run, a.next_step)
        };
        let wid = self.workers[w].id.clone();
        let now = self.now();
        let before = self.failures.get(&(run, idx)).copied().unwrap_or(0);
        let error = json(&format!("\"{name}-error\""));
        self.report.calls += 1;
        match self
            .engine
            .fail_step(&lease, idx, name, error.clone(), policy)
        {
            Ok(FailOutcome::RetryScheduled {
                failures,
                wake_at_ms,
            }) => {
                self.check_current(run, lease.attempt, "fail_step")?;
                if failures != before + 1 || failures >= policy.max_attempts {
                    return Err(self.violation(
                        "retry",
                        format!(
                            "run{run} step {idx}: retry scheduled as failure {failures} after \
                             {before} accepted failures, max_attempts {}",
                            policy.max_attempts
                        ),
                    ));
                }
                // Equal jitter: between half and all of the capped
                // exponential delay, never immediate.
                let shift = (failures - 1).min(63);
                let full = ms(policy.initial_backoff)
                    .saturating_mul(1u64 << shift)
                    .min(ms(policy.max_backoff));
                let waited = wake_at_ms.saturating_sub(now);
                if wake_at_ms <= now || !(full / 2..=full).contains(&waited) {
                    return Err(self.violation(
                        "retry",
                        format!(
                            "run{run} step {idx}: retry {failures} at {wake_at_ms} (now {now}), \
                             expected a delay in {}..={full} ms",
                            full / 2
                        ),
                    ));
                }
                self.failures.insert((run, idx), failures);
                self.deadline.insert(run, wake_at_ms);
                self.report.retries_scheduled += 1;
                self.event(format!(
                    "{wid} fails run{run} step {idx} ({failures}), retry at {wake_at_ms}"
                ));
                self.retire(w, slot);
            }
            Ok(FailOutcome::GaveUp { attempts }) => {
                self.check_current(run, lease.attempt, "fail_step")?;
                if attempts != policy.max_attempts || before + 1 != policy.max_attempts {
                    return Err(self.violation(
                        "retry",
                        format!(
                            "run{run} step {idx}: gave up after {attempts} attempts \
                             ({before} accepted failures before), max_attempts {}",
                            policy.max_attempts
                        ),
                    ));
                }
                self.recorded.insert((run, idx));
                self.expected.insert((run, idx), Outcome::Err(error));
                self.failures.remove(&(run, idx));
                self.report.gave_up += 1;
                self.event(format!(
                    "{wid} gives up run{run} step {idx} after {attempts}"
                ));
                // The lease is kept: the workflow continues with the error.
                self.workers[w].active[slot].next_step += 1;
            }
            Err(EngineError::LeaseLost { .. }) => {
                self.report.fenced_writes += 1;
                self.event(format!("{wid} fenced on fail run{run} step {idx}"));
                self.workers[w].active.remove(slot);
            }
            Err(e) => return Err(self.unexpected("fail_step", &e)),
        }
        Ok(())
    }

    fn renew(&mut self, w: usize, slot: usize) -> SimResult<()> {
        let (lease, run) = {
            let a = &self.workers[w].active[slot];
            (a.lease.clone(), a.run)
        };
        self.report.calls += 1;
        match self.engine.renew(&lease) {
            Ok(renewed) => {
                self.check_current(run, lease.attempt, "renew")?;
                self.workers[w].active[slot].lease = renewed;
            }
            Err(EngineError::LeaseLost { .. }) => {
                self.report.fenced_writes += 1;
                self.workers[w].active.remove(slot);
            }
            Err(e) => return Err(self.unexpected("renew", &e)),
        }
        Ok(())
    }

    /// A buggy or slow worker writes with a lease it already gave back (by
    /// sleeping, scheduling a retry or completing). That lease is never
    /// valid again, whatever the clock says: the run's lease owner was
    /// cleared (or the run is finished), and any re-claim bumps the attempt.
    fn zombie_write(&mut self) -> SimResult<()> {
        if self.zombies.is_empty() {
            return Ok(());
        }
        let i = self.pick(self.zombies.len());
        let (lease, run) = self.zombies[i].clone();
        let spec = self.programs[run][0].clone();
        let policy = RetryPolicy {
            max_attempts: 2,
            initial_backoff: Duration::from_millis(1),
            max_backoff: Duration::from_millis(1),
        };
        let kind = self.rand(6);
        self.report.calls += 1;
        let result = match kind {
            0 => self.engine.renew(&lease).map(|_| ()),
            1 => self.engine.release(&lease),
            2 => self
                .engine
                .complete(&lease, Outcome::Ok(json("\"zombie\""))),
            3 => self
                .engine
                .fail_step(&lease, 0, &spec.name, json("1"), &policy)
                .map(|_| ()),
            4 => self
                .engine
                .sleep(&lease, 0, &spec.name, Duration::from_secs(1))
                .map(|_| ()),
            _ => self
                .engine
                .record_step(&lease, 0, &spec.name, Outcome::Ok(json("1"))),
        };
        match result {
            Err(EngineError::LeaseLost { .. }) => {
                self.report.zombie_writes += 1;
                self.event(format!(
                    "zombie write {kind} on run{run} attempt {} fenced",
                    lease.attempt
                ));
                Ok(())
            }
            Ok(()) => Err(self.violation(
                "G6",
                format!(
                    "zombie write {kind} on run{run} succeeded with given-back lease \
                     (attempt {}, owner {})",
                    lease.attempt, lease.owner
                ),
            )),
            Err(e) => Err(self.unexpected("zombie write", &e)),
        }
    }

    fn cancel(&mut self, run: usize) -> SimResult<()> {
        let id = self.started[run].clone();
        self.report.calls += 1;
        match self.engine.cancel(&id) {
            Ok(()) => {
                match self.terminal.get(&run) {
                    None => {
                        self.terminal.insert(run, WorkflowStatus::Cancelled);
                        self.deadline.remove(&run);
                        self.report.cancelled += 1;
                    }
                    Some(WorkflowStatus::Cancelled) => {}
                    Some(other) => {
                        return Err(self.violation(
                            "G7",
                            format!("cancel succeeded on run{run} already {other:?}"),
                        ));
                    }
                }
                self.event(format!("cancel run{run}"));
            }
            Err(EngineError::AlreadyFinished { .. }) => {
                if matches!(
                    self.terminal.get(&run),
                    None | Some(WorkflowStatus::Cancelled)
                ) {
                    return Err(self.violation(
                        "G7",
                        format!("cancel of run{run} refused but the run is not finished"),
                    ));
                }
            }
            Err(e) => return Err(self.unexpected("cancel", &e)),
        }
        Ok(())
    }

    fn time_jump(&mut self) {
        // One jump in four goes backward (NTP correction, VM restore). G8
        // must hold anyway: deadlines are compared with the wall clock at
        // claim time, so a backward jump only delays wake-ups.
        if self.rand(4) == 0 {
            let back = self.rand(20_000);
            let to = self.now().saturating_sub(back);
            self.clock.set_wall_ms(to);
            self.report.backward_jumps += 1;
            self.event(format!("time -{back}ms"));
        } else {
            let ms = self.rand(25_000);
            self.clock.advance(Duration::from_millis(ms));
            self.event(format!("time +{ms}ms"));
        }
    }

    fn random_action(&mut self) -> SimResult<()> {
        let w = self.pick(self.workers.len());
        match self.rand(104) {
            0..=9 if self.started.len() < self.cfg.workflows => self.start(),
            0..=24 => {
                let limit = 1 + self.pick(2);
                self.claim(w, limit)
            }
            25..=69 => {
                if self.workers[w].active.is_empty() {
                    let limit = 1 + self.pick(2);
                    return self.claim(w, limit);
                }
                let slot = self.pick(self.workers[w].active.len());
                self.step(w, slot)
            }
            70..=77 => {
                if self.workers[w].active.is_empty() {
                    return Ok(());
                }
                let slot = self.pick(self.workers[w].active.len());
                self.renew(w, slot)
            }
            78..=81 => {
                self.report.crashes += 1;
                let id = self.workers[w].id.clone();
                self.event(format!("{id} crashes"));
                self.workers[w].crash();
                Ok(())
            }
            82..=97 => {
                self.time_jump();
                Ok(())
            }
            98..=101 => self.zombie_write(),
            _ => {
                if self.started.is_empty() {
                    return Ok(());
                }
                let run = self.pick(self.started.len());
                self.cancel(run)
            }
        }
    }

    /// Faults stop; every run must now reach a terminal state.
    fn drain(&mut self) -> SimResult<()> {
        while self.started.len() < self.cfg.workflows {
            self.start()?;
        }
        // Faults stop here: no more crashes, cancels or random actions.
        // Flaky steps still fail, but each gives up after max_attempts.
        self.cfg.crash_after_effect_permille = 0;
        for w in &mut self.workers {
            w.active.clear(); // abandon everything; leases will expire
        }
        let lease_ms = ms(self.cfg.lease);
        self.clock.advance(Duration::from_millis(lease_ms));
        self.event("drain".into());
        // Each round either claims something or moves time forward. A run
        // suspends at most once per sleep and max_attempts-1 times per flaky
        // step, so this bound leaves ample room.
        let per_run = usize::try_from(MAX_STEPS * MAX_ATTEMPTS).unwrap_or(usize::MAX);
        let max_rounds = self.cfg.workflows * (2 * per_run + 4) + 20;
        let all = self.cfg.workflows;
        for _ in 0..max_rounds {
            if self.terminal.len() == self.started.len() {
                return Ok(());
            }
            self.claim(0, all)?;
            let claimed = !self.workers[0].active.is_empty();
            while !self.workers[0].active.is_empty() {
                self.step(0, 0)?;
            }
            self.check_next_wake()?;
            if claimed {
                continue;
            }
            // Nothing claimable: sleep until the next timer like a real
            // worker would, or let a crashed worker's lease expire.
            let now = self.now();
            self.report.calls += 1;
            let next = self
                .engine
                .next_wake_at()
                .map_err(|e| self.unexpected("next_wake_at", &e))?;
            let wait = match next {
                Some(t) if t > now => t - now,
                _ => lease_ms,
            };
            self.clock.advance(Duration::from_millis(wait));
            self.event(format!("drain waits {wait}ms"));
        }
        let missing: Vec<_> = (0..self.started.len())
            .filter(|r| !self.terminal.contains_key(r))
            .collect();
        Err(self.violation("liveness", format!("runs never finished: {missing:?}")))
    }

    /// Stored state must match the reference after the drain.
    fn final_check(&mut self) -> SimResult<()> {
        for run in 0..self.started.len() {
            let id = self.started[run].clone();
            let info = self
                .engine
                .get(&id)
                .map_err(|e| self.unexpected("get", &e))?
                .ok_or_else(|| self.violation("G1", format!("run{run} disappeared")))?;
            let expected = self.terminal.get(&run).copied();
            if Some(info.status) != expected {
                return Err(self.violation(
                    "G7",
                    format!("run{run} stored {:?}, expected {expected:?}", info.status),
                ));
            }
            let history = self
                .engine
                .history(&id)
                .map_err(|e| self.unexpected("history", &e))?;
            let prog: Vec<String> = self.programs[run].iter().map(|s| s.name.clone()).collect();
            let names: Vec<String> = history.iter().map(|(_, n, _)| n.clone()).collect();
            let ok = if info.status == WorkflowStatus::Cancelled {
                prog.starts_with(&names)
            } else {
                names == prog
            };
            if !ok {
                return Err(self.violation(
                    "G10",
                    format!("run{run} history {names:?} does not match program {prog:?}"),
                ));
            }
            // Every recorded outcome is exactly what was recorded: results,
            // sleep deadlines, and the error of a step that gave up (G3).
            for (pos, (step, _, outcome)) in history.iter().enumerate() {
                let idx = step.index();
                let want = self.expected.get(&(run, idx));
                if !step.branch().is_empty()
                    || usize::try_from(idx).ok() != Some(pos)
                    || want != Some(outcome)
                {
                    return Err(self.violation(
                        "G3",
                        format!(
                            "run{run} history entry {pos} is step {step} with {outcome:?}, \
                             expected {want:?}"
                        ),
                    ));
                }
            }
        }
        self.check_next_wake()
    }
}

fn fnv1a(trace: &[String]) -> u64 {
    let mut h: u64 = 0xcbf2_9ce4_8422_2325;
    for e in trace {
        for b in e.bytes().chain(std::iter::once(b'\n')) {
            h ^= u64::from(b);
            h = h.wrapping_mul(0x0100_0000_01b3);
        }
    }
    h
}

/// Run one seeded simulation and check every guarantee listed above.
pub fn run(seed: u64, cfg: WorkloadConfig) -> Result<Report, Violation> {
    let mut sim = Sim::new(seed, cfg);
    for _ in 0..sim.cfg.actions {
        sim.random_action()?;
        sim.check_next_wake()?;
    }
    sim.drain()?;
    sim.final_check()?;
    sim.report.trace_hash = fnv1a(&sim.trace);
    Ok(sim.report.clone())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn programs_are_deterministic_and_nonempty() {
        for seed in 0..20 {
            let a = programs(seed, 10);
            assert_eq!(a, programs(seed, 10));
            assert!(a.iter().all(|p| !p.is_empty()));
        }
    }

    #[test]
    fn programs_mix_sleeps_flaky_and_plain_steps() {
        let all: Vec<StepSpec> = (0..20).flat_map(|s| programs(s, 10)).flatten().collect();
        let zero = all
            .iter()
            .filter(|s| s.kind == StepKind::Sleep(Duration::ZERO))
            .count();
        let sleeps = all
            .iter()
            .filter(|s| matches!(s.kind, StepKind::Sleep(_)))
            .count();
        let flaky = all
            .iter()
            .filter(|s| matches!(s.kind, StepKind::Flaky { .. }))
            .count();
        assert!(zero > 0 && sleeps > zero && flaky > 0 && sleeps + flaky < all.len());
    }
}
