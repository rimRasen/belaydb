//! Seeded workload simulation with crashing workers and a history checker.
//!
//! One thread drives everything, picking each next action from the seeded
//! generator, so a seed reproduces the exact sequence of engine calls. The
//! engine's own writer thread only ever has one request in flight, so it
//! adds no nondeterminism.
//!
//! Simulated faults: worker crashes at any point (including after a step's
//! side effect but before its checkpoint is recorded), wall-clock jumps
//! forward, lease expiry, and cancellation. Not simulated here: power loss
//! and torn writes (fault-injecting file layer, later in M3).
//!
//! Every step execution increments a counter in a simulated "external
//! system", keyed by the step's idempotency key (G4). The checker verifies:
//! - G3: a step whose checkpoint was recorded never executes again.
//! - G6: every successful write under a lease uses the run's latest attempt.
//! - G7: a run never reaches a second terminal state.
//! - G10: replay never diverges (programs are deterministic, so any
//!   divergence is an engine bug).
//! - Liveness: after faults stop, every non-cancelled run completes, and its
//!   recorded history matches its program exactly.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::Duration;

use belaydb_core::{
    Engine, EngineConfig, EngineError, Lease, ManualClock, Outcome, Payload, RandomSource,
    StartOutcome, WorkerId, WorkflowId, WorkflowStatus, step_idempotency_key,
};
use belaydb_storage::{Store, StoreConfig, Synchronous};

use crate::SimEnv;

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
    /// Hash of the event trace; equal seeds must give equal hashes.
    pub trace_hash: u64,
}

/// The deterministic program of workflow number `n`: its step names.
fn program(n: usize) -> Vec<String> {
    const NAMES: [&str; 4] = ["fetch", "charge", "notify", "archive"];
    (0..=(n % NAMES.len()))
        .map(|i| NAMES[(n + i) % NAMES.len()].to_string())
        .collect()
}

fn json(s: &str) -> Payload {
    Payload {
        bytes: s.as_bytes().to_vec(),
        encoding: "json".into(),
    }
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

struct Sim {
    env: SimEnv,
    clock: Arc<ManualClock>,
    engine: Engine,
    cfg: WorkloadConfig,
    workers: Vec<SimWorker>,
    started: Vec<WorkflowId>,
    /// Latest attempt handed out per run (G6 reference).
    latest_attempt: BTreeMap<usize, u32>,
    /// Steps whose checkpoint is recorded (G3 reference).
    recorded: BTreeSet<(usize, u32)>,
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
        let engine = Engine::new(
            store,
            clock.clone(),
            EngineConfig {
                lease_duration: cfg.lease,
            },
        );
        let workers = (0..cfg.workers).map(SimWorker::new).collect();
        Self {
            env,
            clock,
            engine,
            workers,
            started: Vec::new(),
            latest_attempt: BTreeMap::new(),
            recorded: BTreeSet::new(),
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

    fn claim(&mut self, w: usize) -> SimResult<()> {
        let limit = 1 + self.pick(2);
        let id = self.workers[w].id.clone();
        self.report.calls += 1;
        let leases = self
            .engine
            .claim(&id, limit)
            .map_err(|e| self.unexpected("claim", &e))?;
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
            self.latest_attempt.insert(run, lease.attempt);
            self.event(format!("{id} claims run{run} attempt {}", lease.attempt));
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

    /// Advance one active run of worker `w` by one step (or complete it).
    fn step(&mut self, w: usize, slot: usize) -> SimResult<()> {
        let (lease, run, idx) = {
            let a = &self.workers[w].active[slot];
            (a.lease.clone(), a.run, a.next_step)
        };
        let prog = program(run);
        let wid = self.workers[w].id.clone();

        if idx as usize == prog.len() {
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
                        return Err(self
                            .violation("G7", format!("run{run} completed again after {prev:?}")));
                    }
                    self.report.completed += 1;
                    self.event(format!("{wid} completes run{run}"));
                    self.workers[w].active.remove(slot);
                }
                Err(EngineError::LeaseLost { .. }) => {
                    self.report.fenced_writes += 1;
                    self.event(format!("{wid} fenced on complete run{run}"));
                    self.workers[w].active.remove(slot);
                }
                Err(e) => return Err(self.unexpected("complete", &e)),
            }
            return Ok(());
        }

        let name = prog[idx as usize].clone();
        self.report.calls += 1;
        match self.engine.lookup_step(&lease.workflow_id, idx, &name) {
            Ok(Some(_)) => {
                self.event(format!("{wid} replays run{run} step {idx}"));
                self.workers[w].active[slot].next_step += 1;
                return Ok(());
            }
            Ok(None) => {}
            Err(EngineError::Divergence { .. }) => {
                return Err(self.violation("G10", format!("run{run} step {idx} diverged")));
            }
            Err(e) => return Err(self.unexpected("lookup", &e)),
        }

        // Execute the step: the side effect happens in the outside world.
        if self.recorded.contains(&(run, idx)) {
            return Err(self.violation(
                "G3",
                format!("run{run} step {idx} executed again after its checkpoint was recorded"),
            ));
        }
        let key = step_idempotency_key(&lease.workflow_id, idx);
        let count = self.effects.entry(key).or_insert(0);
        *count += 1;
        if *count > 1 {
            self.report.duplicate_effects += 1;
        }
        self.event(format!("{wid} executes run{run} step {idx} ({name})"));

        if self.rand(1000) < self.cfg.crash_after_effect_permille {
            self.event(format!(
                "{wid} crashes before recording run{run} step {idx}"
            ));
            self.report.crashes += 1;
            self.workers[w].crash();
            return Ok(());
        }

        self.report.calls += 1;
        let result = format!("\"{name}-result\"");
        match self
            .engine
            .record_step(&lease, idx, &name, Outcome::Ok(json(&result)))
        {
            Ok(()) => {
                self.check_current(run, lease.attempt, "record_step")?;
                self.recorded.insert((run, idx));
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

    fn cancel(&mut self, run: usize) -> SimResult<()> {
        let id = self.started[run].clone();
        self.report.calls += 1;
        match self.engine.cancel(&id) {
            Ok(()) => {
                match self.terminal.get(&run) {
                    None => {
                        self.terminal.insert(run, WorkflowStatus::Cancelled);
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

    fn random_action(&mut self) -> SimResult<()> {
        let w = self.pick(self.workers.len());
        match self.rand(100) {
            0..=9 if self.started.len() < self.cfg.workflows => self.start(),
            0..=24 => self.claim(w),
            25..=69 => {
                if self.workers[w].active.is_empty() {
                    return self.claim(w);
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
                let ms = self.rand(25_000);
                self.clock.advance(Duration::from_millis(ms));
                self.event(format!("time +{ms}ms"));
                Ok(())
            }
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
        self.cfg.crash_after_effect_permille = 0;
        for w in &mut self.workers {
            w.active.clear(); // abandon everything; leases will expire
        }
        let lease_ms = u64::try_from(self.cfg.lease.as_millis()).unwrap_or(u64::MAX);
        self.clock.advance(Duration::from_millis(lease_ms));
        self.event("drain".into());
        let max_rounds = self.cfg.workflows * 20 + 20;
        for _ in 0..max_rounds {
            if self.terminal.len() == self.started.len() {
                return Ok(());
            }
            self.claim(0)?;
            while !self.workers[0].active.is_empty() {
                self.step(0, 0)?;
            }
            // Let any lease still held by a crashed worker expire.
            self.clock.advance(Duration::from_millis(lease_ms));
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
            let names: Vec<String> = history.into_iter().map(|(_, n, _)| n).collect();
            let prog = program(run);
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
        }
        Ok(())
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
        for n in 0..10 {
            assert_eq!(program(n), program(n));
            assert!(!program(n).is_empty());
        }
    }
}
