//! Seeded simulation of messages, child workflows and queues together (M8).
//!
//! Workers that crash, stall and lose their leases execute random programs
//! that sleep, send, wait, and start children, in queues with limits, while
//! time jumps and runs are cancelled and retried. Every engine call is
//! compared with an exact reference ([`model`]); in the end every run must
//! have finished and every message must be accounted for. Some steps say "not
//! yet" or fail before they end (G18).
//!
//! It is separate from [`crate::workload`], which covers steps, retries and
//! sleeps with weaker, independent checks (DECISIONS D148).

mod model;

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::Duration;

use belaydb_core::{
    ChildStart, Clock, Engine, EngineConfig, EngineError, EngineResult, FailOutcome, Lease,
    ManualClock, Outcome, ParkOutcome, PostponeOutcome, PruneFilter, QueueLimits, RandomSource,
    RateLimit, RetryPolicy, RunFilter, SendOutcome, SleepOutcome, SplitMix64, StartOutcome,
    StepPos, WaitOutcome, WorkerId, WorkflowId, WorkflowStatus,
};
use belaydb_storage::{Store, StoreConfig, Synchronous};

use crate::SimEnv;
use crate::workload::Violation;
use model::{Model, Sent, Want, text};

const LEASE_MS: u64 = 10_000;
const ROOTS: usize = 8;
const ACTIONS: usize = 400;
const WORKERS: usize = 3;
/// Children start no children below this depth.
const MAX_DEPTH: usize = 2;
const TOPICS: [&str; 2] = ["a", "b"];
const KEYS: [&str; 3] = ["k0", "k1", "k2"];
const QUEUES: [&str; 2] = ["narrow", "slow"];

fn ms(d: Duration) -> u64 {
    u64::try_from(d.as_millis()).unwrap_or(u64::MAX)
}

/// What a successful simulation exercised.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Report {
    /// Messages taken by a step.
    pub taken: u64,
    /// Sends recognized by their key.
    pub duplicates: u64,
    /// Sends to a run that had finished or never existed.
    pub undeliverable: u64,
    /// Waits that ended at their deadline.
    pub timeouts: u64,
    /// Sleeps in branches that ended.
    pub naps: u64,
    /// Runs suspended by a wait.
    pub parked: u64,
    /// Calls of `park` that found something had arrived.
    pub not_parked: u64,
    /// Children started.
    pub children: u64,
    /// Results of children received.
    pub joined: u64,
    /// Descendants cancelled together with a run.
    pub cancelled_below: u64,
    /// Due runs that a claim left alone because of their queue's limits.
    pub held_back: u64,
    /// Writes refused because the lease was lost.
    pub fenced: u64,
    /// Failed runs that were retried.
    pub retried: u64,
    /// Runs deleted.
    pub pruned: u64,
    /// Runs that went on in a fresh round.
    pub rounds: u64,
    /// Lookups by a worker that was still in an earlier round.
    pub stale_lookups: u64,
    /// Times a step said "not yet".
    pub postponed: u64,
    /// Steps that said so until their time was over.
    pub looked_too_long: u64,
    /// Replays that reached such a step before it was due.
    pub not_due: u64,
    /// Steps that failed too often in a row while looking.
    pub gave_up: u64,
    /// Hash of the event trace; equal seeds must give equal hashes.
    pub trace_hash: u64,
}

impl Report {
    /// The counters, by name.
    pub fn counters(&self) -> [(&'static str, u64); 20] {
        [
            ("taken", self.taken),
            ("duplicates", self.duplicates),
            ("undeliverable", self.undeliverable),
            ("timeouts", self.timeouts),
            ("naps", self.naps),
            ("parked", self.parked),
            ("not_parked", self.not_parked),
            ("children", self.children),
            ("joined", self.joined),
            ("cancelled_below", self.cancelled_below),
            ("held_back", self.held_back),
            ("fenced", self.fenced),
            ("retried", self.retried),
            ("pruned", self.pruned),
            ("rounds", self.rounds),
            ("stale_lookups", self.stale_lookups),
            ("postponed", self.postponed),
            ("looked_too_long", self.looked_too_long),
            ("not_due", self.not_due),
            ("gave_up", self.gave_up),
        ]
    }
}

#[derive(Debug, Clone)]
enum Step {
    Work,
    Sleep(u64),
    Send {
        to: usize,
        topic: &'static str,
        key: Option<&'static str>,
    },
    Spawn {
        queue: Option<&'static str>,
    },
    /// Wait for the child started at this step.
    Join(u32, Option<u64>),
    Recv(&'static str, Option<u64>),
    /// Two branches that wait at the same time.
    RecvTwice([(&'static str, Option<u64>); 2]),
    /// One branch waits when another one suspends the run until a fixed time,
    /// as the delay before a retry does.
    RecvAndSleep(&'static str, u64),
    /// Two branches that sleep at the same time.
    NapTwice([u64; 2]),
    /// One branch waits while another one sleeps.
    RecvAndNap(&'static str, Option<u64>, u64),
    /// Says "not yet" until something outside is ready, at most for this time.
    Look(Option<u64>),
    /// One branch looks while another one waits, which can wake the run early.
    LookAndRecv(Option<u64>, &'static str, Option<u64>),
}

fn root(n: usize) -> String {
    format!("r{n}")
}

/// How many rounds the run `id` has before it ends.
fn rounds(id: &str) -> u32 {
    [1, 1, 2, 3][(fnv1a(id.bytes()) >> 8) as usize % 4]
}

/// The IDs of children that the parent didn't name.
fn child_id(id: &str, round: u32, at: u32) -> String {
    match round {
        1 => format!("{id}/{at}"),
        _ => format!("{id}/r{round}-{at}"),
    }
}

/// The program of the run `id` in one round. It depends only on the seed, the
/// ID and the round, so every replay sees the same one (A5).
fn program(seed: u64, id: &str, round: u32, looks: bool) -> Vec<Step> {
    let salt = u64::from(round - 1) << 32;
    let mut rng = SplitMix64::from_seed(seed ^ salt ^ fnv1a(id.bytes()));
    let mut pick = |n: usize| usize::try_from(rng.next_below(n as u64)).unwrap_or(0);
    let depth = id.matches('/').count();
    let mut steps = Vec::new();
    for i in 0..1 + pick(5) {
        let timeout = |n: usize| (n > 0).then_some(n as u64 * 4_000);
        let nap = |n: usize| 1 + n as u64;
        // What no arm names waits for a child, if there is one.
        steps.push(match pick(if looks { 24 } else { 20 }) {
            0 => Step::Work,
            1 | 2 => Step::Sleep(1 + pick(15_000) as u64),
            3 | 4 => Step::Send {
                // Sometimes a run that never exists.
                to: pick(ROOTS + 1),
                topic: TOPICS[pick(2)],
                key: KEYS.get(pick(6)).copied(),
            },
            5..=7 if depth < MAX_DEPTH => Step::Spawn {
                queue: QUEUES.get(pick(4)).copied(),
            },
            8 | 9 => Step::Recv(TOPICS[pick(2)], timeout(pick(5))),
            12 => Step::RecvAndSleep(TOPICS[pick(2)], 1 + pick(15_000) as u64),
            13 => Step::NapTwice([nap(pick(15_000)), nap(pick(15_000))]),
            14 | 15 => Step::RecvAndNap(TOPICS[pick(2)], timeout(pick(5)), nap(pick(15_000))),
            20 | 21 => Step::Look(timeout(pick(5))),
            22 | 23 => Step::LookAndRecv(timeout(pick(5)), TOPICS[pick(2)], timeout(pick(5))),
            10 => Step::RecvTwice([
                (TOPICS[pick(2)], timeout(pick(5))),
                (TOPICS[pick(2)], timeout(pick(5))),
            ]),
            _ => {
                let spawned = steps.iter().rposition(|s| matches!(s, Step::Spawn { .. }));
                match spawned {
                    Some(at) if i > 0 => {
                        Step::Join(u32::try_from(at).unwrap_or(0), timeout(pick(5)))
                    }
                    _ => Step::Work,
                }
            }
        });
    }
    steps
}

/// How a step that looks left its run.
enum Looked {
    /// It is to be executed again later. The lease is kept.
    NotYet,
    /// It has an outcome.
    Over,
    /// The run was given back for a retry.
    Suspended,
}

struct Active {
    lease: Lease,
    id: String,
    next: u32,
}

struct Sim {
    seed: u64,
    /// Whether programs have steps that say "not yet".
    looks: bool,
    rng: SplitMix64,
    clock: Arc<ManualClock>,
    engine: Engine,
    model: Model,
    roots: usize,
    /// Per worker, the runs it executes.
    workers: Vec<Vec<Active>>,
    /// Leases given back or lost.
    zombies: Vec<Lease>,
    /// Bodies of all messages accepted, by destination.
    sent: BTreeMap<String, Vec<String>>,
    /// Those that a run took in the rounds before its current one.
    taken_before: BTreeMap<String, Vec<String>>,
    bodies: u64,
    draining: bool,
    trace: Vec<String>,
    report: Report,
    _dir: tempfile::TempDir,
}

type SimResult<T> = Result<T, Violation>;

fn wid(id: &str) -> WorkflowId {
    WorkflowId::new(id).unwrap_or_else(|e| unreachable!("{e}"))
}

impl Sim {
    fn new(seed: u64, looks: bool) -> Self {
        let dir = tempfile::tempdir().unwrap_or_else(|e| panic!("tempdir: {e}"));
        let clock = Arc::new(ManualClock::new(SimEnv::START_UNIX_MS));
        let mut config = StoreConfig::new(dir.path().join("flows.db"));
        config.synchronous = Synchronous::Normal; // speed; power loss is tested elsewhere
        let store = Store::open(config).unwrap_or_else(|e| panic!("open: {e}"));
        let engine = Engine::new(
            Arc::new(store),
            clock.clone(),
            EngineConfig {
                lease_duration: Duration::from_millis(LEASE_MS),
                max_recoveries: u32::MAX, // simulated crashes are innocent
                ..EngineConfig::default()
            },
        );
        Self {
            seed,
            looks,
            rng: SplitMix64::from_seed(seed),
            clock,
            engine,
            model: Model::default(),
            roots: 0,
            workers: (0..WORKERS).map(|_| Vec::new()).collect(),
            zombies: Vec::new(),
            sent: BTreeMap::new(),
            taken_before: BTreeMap::new(),
            bodies: 0,
            draining: false,
            trace: Vec::new(),
            report: Report::default(),
            _dir: dir,
        }
    }

    fn pick(&mut self, n: usize) -> usize {
        usize::try_from(self.rng.next_below(n as u64)).unwrap_or(0)
    }

    fn now(&self) -> u64 {
        self.clock.now_unix_ms()
    }

    fn violation(&self, guarantee: &'static str, detail: String) -> Violation {
        Violation {
            seed: self.seed,
            guarantee,
            detail,
            recent: self.trace[self.trace.len().saturating_sub(25)..].to_vec(),
        }
    }

    /// Compare what the engine did with what the reference says.
    fn expect<T: PartialEq + std::fmt::Debug>(
        &mut self,
        guarantee: &'static str,
        what: String,
        got: EngineResult<T>,
        want: T,
    ) -> SimResult<T> {
        self.trace.push(format!("{} {what} -> {got:?}", self.now()));
        match got {
            Ok(got) if got == want => Ok(got),
            got => Err(self.violation(guarantee, format!("{what}: {got:?}, expected {want:?}"))),
        }
    }

    fn worker(&self, w: usize) -> WorkerId {
        WorkerId::new(format!("w{w}")).unwrap_or_else(|e| unreachable!("{e}"))
    }

    fn new_body(&mut self) -> String {
        self.bodies += 1;
        self.bodies.to_string()
    }

    fn set_queue(&mut self, name: &'static str) -> SimResult<()> {
        let limits = if name == QUEUES[0] {
            QueueLimits {
                max_running: Some(1 + u32::try_from(self.pick(2)).unwrap_or(0)),
                rate: None,
            }
        } else {
            QueueLimits {
                max_running: (self.pick(2) == 0).then_some(3),
                rate: Some(RateLimit {
                    limit: 1 + u32::try_from(self.pick(2)).unwrap_or(0),
                    period: Duration::from_millis(8_000),
                }),
            }
        };
        self.model.queues.insert(name, limits);
        let got = self.engine.set_queue(name, limits);
        self.expect("G12", format!("set {name} {limits:?}"), got, ())
    }

    fn start(&mut self) -> SimResult<()> {
        let (id, now) = (root(self.roots), self.now());
        self.roots += 1;
        let choice = self.pick(4);
        let queue = QUEUES.get(choice).copied();
        let got = match queue {
            Some(q) => self.engine.start_in_queue(&wid(&id), "flow", None, q),
            None => self.engine.start_workflow(&wid(&id), "flow", None),
        };
        self.model.start(&id, queue, None, now);
        self.expect("G2", format!("start {id}"), got, StartOutcome::Started)?;
        Ok(())
    }

    fn claim(&mut self, w: usize, limit: usize) -> SimResult<()> {
        let now = self.now();
        let (want, held_back) = self.model.claim(limit, now, now + LEASE_MS);
        self.report.held_back += held_back;
        let leases = self.engine.claim(&self.worker(w), limit);
        let got = leases.as_ref().map(|leases| {
            let id = |l: &Lease| l.workflow_id.as_str().to_owned();
            leases.iter().map(id).collect::<Vec<_>>()
        });
        let got = got.map_err(|e| EngineError::Corrupt(e.to_string()));
        self.expect("G8/G9/G12", format!("w{w} claims {limit}"), got, want)?;
        for lease in leases.unwrap_or_default() {
            let id = lease.workflow_id.as_str().to_owned();
            let attempt = self.model.run(&id).attempt;
            self.expect("G6", format!("attempt of {id}"), Ok(lease.attempt), attempt)?;
            let round = self.model.run(&id).round;
            let input = (round > 1).then(|| text("json", &round.to_string()));
            let got = (lease.round, lease.input.clone());
            self.expect("G17", format!("round of {id}"), Ok(got), (round, input))?;
            self.workers[w].push(Active { lease, id, next: 0 });
        }
        // G12 once more, straight from the database's own count.
        for info in self.engine.queues().unwrap_or_default() {
            let want = self.model.running_in(&info.name) as u64;
            self.expect(
                "G12",
                format!("running in {}", info.name),
                Ok(info.running),
                want,
            )?;
        }
        Ok(())
    }

    fn drop_active(&mut self, w: usize, slot: usize) {
        let gone = self.workers[w].remove(slot);
        self.zombies.push(gone.lease);
        if self.zombies.len() > 16 {
            self.zombies.remove(0);
        }
    }

    /// One step of a run that worker `w` believes to hold.
    fn step(&mut self, w: usize, slot: usize) -> SimResult<()> {
        // Lost to another worker, finished there, and deleted since.
        if !self.model.runs.contains_key(&self.workers[w][slot].id) {
            return self.stale_write(w, slot, 0);
        }
        let active = &self.workers[w][slot];
        let (id, next, lease) = (active.id.clone(), active.next, active.lease.clone());
        let now = self.now();
        let Some(step) = program(self.seed, &id, lease.round, self.looks)
            .get(next as usize)
            .cloned()
        else {
            return self.complete(w, slot);
        };
        let pos = StepPos::from(next);
        // Branches are numbered per run; two per step at most.
        let in_branch = |i: u32| {
            let branch = (2 * next + i).to_string();
            StepPos::new(&branch, 0).unwrap_or_else(|e| unreachable!("{e}"))
        };
        let mut nap = None;
        let waits: Vec<(StepPos, Want, Option<u64>)> = match step {
            Step::Recv(topic, t) => vec![(pos.clone(), Want::Topic(topic), t)],
            Step::Join(at, t) => vec![(pos.clone(), Want::Run(child_id(&id, lease.round, at)), t)],
            Step::RecvTwice(both) => (0u32..)
                .zip(both)
                .map(|(i, (topic, t))| (in_branch(i), Want::Topic(topic), t))
                .collect(),
            Step::RecvAndSleep(topic, d) => {
                nap = Some((in_branch(1), d));
                vec![(in_branch(0), Want::Topic(topic), None)]
            }
            Step::NapTwice(both) => (0u32..)
                .zip(both)
                .map(|(i, d)| (in_branch(i), Want::Time, Some(d)))
                .collect(),
            Step::RecvAndNap(topic, t, d) => vec![
                (in_branch(0), Want::Topic(topic), t),
                (in_branch(1), Want::Time, Some(d)),
            ],
            Step::Look(t) => vec![(pos.clone(), Want::Look, t)],
            Step::LookAndRecv(look, topic, t) => vec![
                (in_branch(0), Want::Look, look),
                (in_branch(1), Want::Topic(topic), t),
            ],
            _ => Vec::new(),
        };
        if !waits.is_empty() {
            return self.wait_step(w, slot, &waits, nap);
        }
        // G3: what is recorded is found, exactly.
        if self.lookup(&lease, &pos)?.is_some() {
            self.workers[w][slot].next += 1;
            return Ok(());
        }
        if !self.model.holds(&id, lease.attempt, now) {
            return self.stale_write(w, slot, next);
        }
        match step {
            Step::Sleep(d) => {
                let wake_at_ms = now + d;
                self.model.sleep(&id, &pos, wake_at_ms);
                let got = self
                    .engine
                    .sleep(&lease, pos, "s", Duration::from_millis(d));
                let want = SleepOutcome::Sleeping { wake_at_ms };
                self.expect("G8", format!("w{w} {id} sleeps {d}"), got, want)?;
                self.drop_active(w, slot);
                return Ok(());
            }
            Step::Send { to, topic, key } => {
                let (to, body) = (root(to), self.new_body());
                let want = self.model.send_step(&id, &pos, &to, topic, &body, key);
                let payload = text("json", &body);
                let got = self
                    .engine
                    .send_step(&lease, pos, "s", &wid(&to), topic, payload, key);
                let what = format!("w{w} {id} sends {body} ({topic}, {key:?}) to {to}");
                match self.expect("G9", what, got, want)? {
                    Outcome::Err(_) => self.report.undeliverable += 1,
                    Outcome::Ok(p) if p.bytes == b"sent" => {
                        self.sent.entry(to).or_default().push(body);
                    }
                    Outcome::Ok(_) => self.report.duplicates += 1,
                }
            }
            Step::Spawn { queue } => {
                let child = child_id(&id, lease.round, next);
                let want = self.model.spawn(&id, &pos, &child, queue, now);
                let start = ChildStart {
                    id: None,
                    name: "flow".into(),
                    input: None,
                    queue: queue.map(str::to_owned),
                };
                let got = self.engine.start_child(&lease, pos, "s", start);
                self.expect("G13", format!("w{w} {id} starts {child}"), got, want)?;
                self.report.children += 1;
            }
            _ => {
                let outcome = Outcome::Ok(text("json", "0"));
                self.model.work(&id, &pos, outcome.clone());
                let got = self.engine.record_step(&lease, pos, "s", outcome);
                self.expect("G3", format!("w{w} {id} works at {next}"), got, ())?;
            }
        }
        self.workers[w][slot].next += 1;
        Ok(())
    }

    /// What is recorded is found, exactly (G3). A worker that is still in an
    /// earlier round is refused: the step of the same place in the present
    /// round isn't its step (G10). It can't hold the run, so `None` leads its
    /// caller to a stale write.
    fn lookup(&mut self, lease: &Lease, pos: &StepPos) -> SimResult<Option<Outcome>> {
        let id = lease.workflow_id.as_str();
        let run = self.model.run(id);
        let (round, want) = (run.round, run.steps.get(pos).cloned());
        let got = self.engine.lookup_step(lease, pos.clone(), "s");
        let what = format!("lookup {id} {pos}");
        if lease.round == round {
            return self.expect("G3", what, got, want);
        }
        self.report.stale_lookups += 1;
        let refused = matches!(got, Err(EngineError::LeaseLost { .. }));
        self.expect("G10", what, Ok(refused), true)?;
        Ok(None)
    }

    fn wait_step(
        &mut self,
        w: usize,
        slot: usize,
        waits: &[(StepPos, Want, Option<u64>)],
        nap: Option<(StepPos, u64)>,
    ) -> SimResult<()> {
        let (id, lease) = {
            let active = &self.workers[w][slot];
            (active.id.clone(), active.lease.clone())
        };
        let mut waiting = Vec::new();
        for (pos, want, timeout) in waits {
            if self.lookup(&lease, pos)?.is_some() {
                continue;
            }
            let now = self.now();
            if !self.model.holds(&id, lease.attempt, now) {
                return self.stale_write(w, slot, pos.clone());
            }
            if *want == Want::Look {
                match self.look(w, slot, pos, *timeout)? {
                    Looked::NotYet => waiting.push(pos.clone()),
                    Looked::Over => {}
                    Looked::Suspended => return Ok(()),
                }
                continue;
            }
            let expected = self.model.wait(&id, pos, want, *timeout, now);
            let limit = timeout.map(Duration::from_millis);
            let (guarantee, got) = match want {
                Want::Topic(topic) => (
                    "G9",
                    self.engine.recv(&lease, pos.clone(), "s", topic, limit),
                ),
                Want::Run(target) => (
                    "G13",
                    self.engine
                        .wait_run(&lease, pos.clone(), "s", &wid(target), limit),
                ),
                Want::Time => (
                    "G8",
                    self.engine
                        .begin_sleep(&lease, pos.clone(), "s", limit.unwrap_or_default()),
                ),
                Want::Look => unreachable!("handled above"),
            };
            let what = format!("w{w} {id} at {pos} waits for {want:?}");
            match (self.expect(guarantee, what, got, expected)?, want) {
                (WaitOutcome::Waiting { .. }, _) => waiting.push(pos.clone()),
                (WaitOutcome::Done(Outcome::Err(e)), _) if e.encoding == "belaydb.timeout" => {
                    self.report.timeouts += 1;
                }
                (_, Want::Topic(_)) => self.report.taken += 1,
                (_, Want::Run(_)) => self.report.joined += 1,
                (_, Want::Time | Want::Look) => self.report.naps += 1,
            }
            // The world moves on between two calls of a worker.
            if !self.draining && self.pick(4) == 0 {
                self.outside_send(false)?;
            }
        }
        if let Some((pos, d)) = nap
            && !self.model.run(&id).steps.contains_key(&pos)
        {
            let wake_at_ms = self.now() + d;
            self.model.sleep(&id, &pos, wake_at_ms);
            let got = self
                .engine
                .sleep(&lease, pos, "s", Duration::from_millis(d));
            let want = SleepOutcome::Sleeping { wake_at_ms };
            self.expect("G8", format!("w{w} {id} sleeps {d} in a branch"), got, want)?;
            self.drop_active(w, slot);
            return Ok(());
        }
        if waiting.is_empty() {
            self.workers[w][slot].next += 1;
            return Ok(());
        }
        if !self.draining && self.pick(4) == 0 {
            return Ok(()); // another branch is busy: ask again later
        }
        let want = self.model.park(&id, &waiting, self.now());
        let got = self.engine.park(&lease, &waiting);
        match self.expect("G9/G13", format!("w{w} parks {id}"), got, want)? {
            ParkOutcome::Parked { .. } => {
                self.report.parked += 1;
                self.drop_active(w, slot);
            }
            ParkOutcome::Ready => self.report.not_parked += 1,
        }
        Ok(())
    }

    /// Execute a step that looks, unless it isn't due (G18). What it finds is
    /// chance, as in the world outside: a result, nothing yet, or a failure.
    fn look(
        &mut self,
        w: usize,
        slot: usize,
        pos: &StepPos,
        timeout: Option<u64>,
    ) -> SimResult<Looked> {
        let active = &self.workers[w][slot];
        let (id, lease, now) = (active.id.clone(), active.lease.clone(), self.now());
        let want = self.model.postponed_until(&id, pos, now);
        let got = self.engine.postponed_until(&lease, pos.clone());
        self.expect("G18", format!("w{w} {id} at {pos} is due?"), got, want)?;
        if want.is_some() {
            self.report.not_due += 1;
            return Ok(Looked::NotYet);
        }
        let error = || text("json", "\"too long\"");
        let found = if self.draining { 0 } else { self.pick(8) };
        match found {
            0 | 1 => {
                let outcome = Outcome::Ok(text("json", "0"));
                let attempts = self.model.looked(&id, pos, outcome.clone());
                let got = self
                    .engine
                    .record_step(&lease, pos.clone(), "s", outcome)
                    .and_then(|()| self.engine.find_step(&lease, pos.clone(), "s"))
                    .map(|step| step.map(|s| s.attempts));
                let what = format!("w{w} {id} finds something at {pos}");
                self.expect("G18", what, got, Some(attempts))?;
                Ok(Looked::Over)
            }
            2 | 3 => {
                // Without a delay, or its jitter could not be predicted.
                let policy = RetryPolicy {
                    max_attempts: 2,
                    initial_backoff: Duration::ZERO,
                    max_backoff: Duration::ZERO,
                };
                let failed = Outcome::Err(error());
                let want = self.model.fail(&id, pos, failed, policy.max_attempts, now);
                let got = self
                    .engine
                    .fail_step(&lease, pos.clone(), "s", error(), &policy);
                let what = format!("w{w} {id} fails to look at {pos}");
                if let FailOutcome::GaveUp { .. } = self.expect("G18", what, got, want)? {
                    self.report.gave_up += 1;
                    return Ok(Looked::Over);
                }
                self.drop_active(w, slot);
                Ok(Looked::Suspended)
            }
            _ => {
                let delay = self.pick(6_000) as u64;
                let limit = timeout.map(|t| (t, Outcome::Err(error())));
                let want = self.model.postpone(&id, pos, delay, limit, now);
                let got = self.engine.postpone_step(
                    &lease,
                    pos.clone(),
                    "s",
                    Duration::from_millis(delay),
                    timeout.map(|t| (Duration::from_millis(t), error())),
                );
                let what = format!("w{w} {id} at {pos} says not yet: {delay}, {timeout:?}");
                if let PostponeOutcome::TimedOut { .. } = self.expect("G18", what, got, want)? {
                    self.report.looked_too_long += 1;
                    return Ok(Looked::Over);
                }
                self.report.postponed += 1;
                Ok(Looked::NotYet)
            }
        }
    }

    /// G6: the lease isn't valid any more, so any write must be refused.
    fn stale_write(&mut self, w: usize, slot: usize, pos: impl Into<StepPos>) -> SimResult<()> {
        let lease = self.workers[w][slot].lease.clone();
        self.refused(&lease, pos.into())?;
        self.drop_active(w, slot);
        Ok(())
    }

    fn refused(&mut self, lease: &Lease, pos: StepPos) -> SimResult<()> {
        let kind = self.pick(if self.looks { 10 } else { 9 });
        let to = wid(&root(0));
        let got = match kind {
            0 => self.engine.recv(lease, pos, "s", "a", None).map(|_| ()),
            1 => self
                .engine
                .send_step(lease, pos, "s", &to, "a", text("json", "stale"), None)
                .map(|_| ()),
            2 => {
                let start = ChildStart {
                    id: None,
                    name: "flow".into(),
                    input: None,
                    queue: None,
                };
                self.engine.start_child(lease, pos, "s", start).map(|_| ())
            }
            3 => self
                .engine
                .wait_run(lease, pos, "s", &wid("other"), None)
                .map(|_| ()),
            4 => self.engine.park(lease, &[pos]).map(|_| ()),
            5 => self.engine.renew(lease).map(|_| ()),
            7 => self
                .engine
                .continue_as_new(lease, Some(text("json", "stale"))),
            6 => self
                .engine
                .begin_sleep(lease, pos, "s", Duration::from_secs(1))
                .map(|_| ()),
            9 => self
                .engine
                .postpone_step(lease, pos, "s", Duration::ZERO, None)
                .map(|_| ()),
            _ => self
                .engine
                .complete(lease, Outcome::Ok(text("json", "stale"))),
        };
        let what = format!("stale write {kind} on {}", lease.workflow_id);
        let lost = if self.model.runs.contains_key(lease.workflow_id.as_str()) {
            matches!(got, Err(EngineError::LeaseLost { .. }))
        } else {
            matches!(got, Err(EngineError::NotFound(_)))
        };
        self.report.fenced += 1;
        self.expect("G6", what, Ok(lost), true).map(|_| ())
    }

    fn complete(&mut self, w: usize, slot: usize) -> SimResult<()> {
        let active = &self.workers[w][slot];
        let (id, lease) = (active.id.clone(), active.lease.clone());
        if !self.model.holds(&id, lease.attempt, self.now()) {
            return self.stale_write(w, slot, 99);
        }
        if lease.round < rounds(&id) {
            // The messages taken in this round leave with its history.
            let steps = self.model.next_round(&id);
            let taken = steps.iter().filter_map(message_body);
            self.taken_before
                .entry(id.clone())
                .or_default()
                .extend(taken);
            let input = text("json", &(lease.round + 1).to_string());
            let got = self.engine.continue_as_new(&lease, Some(input));
            self.expect("G17", format!("w{w} goes on with {id}"), got, ())?;
            self.report.rounds += 1;
            self.drop_active(w, slot);
            return Ok(());
        }
        let output = text("json", &format!("\"{id}\""));
        let (status, outcome) = if fnv1a(id.bytes()) % 4 == 0 {
            (WorkflowStatus::Failed, Outcome::Err(output))
        } else {
            (WorkflowStatus::Completed, Outcome::Ok(output))
        };
        let now = self.now();
        self.model.finish(&id, status, Some(outcome.clone()), now);
        let got = self.engine.complete(&lease, outcome);
        self.expect("G7", format!("w{w} ends {id} {status:?}"), got, ())?;
        self.drop_active(w, slot);
        Ok(())
    }

    fn any_run(&mut self) -> Option<String> {
        let n = self.model.runs.len();
        (n > 0).then(|| {
            let i = self.pick(n);
            self.model.runs.keys().nth(i).cloned().unwrap_or_default()
        })
    }

    fn outside_send(&mut self, no_key: bool) -> SimResult<()> {
        let Some(to) = self.any_run() else {
            return Ok(());
        };
        let topic = TOPICS[self.pick(2)];
        let key = KEYS.get(self.pick(6)).copied().filter(|_| !no_key);
        self.send_to(&to, topic, key)
    }

    fn send_to(
        &mut self,
        to: &str,
        topic: &'static str,
        key: Option<&'static str>,
    ) -> SimResult<()> {
        let body = self.new_body();
        let want = self.model.send(to, topic, &body, key);
        let got = match self.engine.send(&wid(to), topic, text("json", &body), key) {
            Ok(SendOutcome::Sent) => Ok(Sent::New),
            Ok(SendOutcome::Duplicate) => Ok(Sent::Duplicate),
            Err(EngineError::NotFound(_)) => Ok(Sent::NotFound),
            Err(EngineError::AlreadyFinished { status, .. }) => Ok(Sent::Finished(status)),
            Err(e) => Err(e),
        };
        let what = format!("send {body} ({topic}, {key:?}) to {to}");
        match self.expect("G9", what, got, want)? {
            Sent::New => self.sent.entry(to.to_owned()).or_default().push(body),
            Sent::Duplicate => self.report.duplicates += 1,
            _ => self.report.undeliverable += 1,
        }
        Ok(())
    }

    fn cancel(&mut self) -> SimResult<()> {
        let Some(id) = self.any_run() else {
            return Ok(());
        };
        if self.model.run(&id).status == WorkflowStatus::Pending {
            let now = self.now();
            self.report.cancelled_below += self.model.cancel(&id, now);
            let got = self.engine.cancel(&wid(&id));
            self.expect("G13", format!("cancel {id}"), got, ())?;
        }
        Ok(())
    }

    fn retry(&mut self) -> SimResult<()> {
        let failed = |(id, r): (&String, &model::Run)| {
            (r.status == WorkflowStatus::Failed).then(|| id.clone())
        };
        let failed: Vec<String> = self.model.runs.iter().filter_map(failed).collect();
        if failed.is_empty() {
            return Ok(());
        }
        let id = failed[self.pick(failed.len())].clone();
        self.model.retry_failed(&id);
        self.report.retried += 1;
        let got = self.engine.retry_failed(&wid(&id));
        self.expect("G7", format!("retry {id}"), got, ())
    }

    fn prune(&mut self) -> SimResult<()> {
        let older_than = self.pick(8_000) as u64;
        let failed = self.pick(2) == 0;
        let now = self.now();
        let gone = self.model.prune(older_than, failed, now);
        for id in &gone {
            self.sent.remove(id);
            self.taken_before.remove(id);
        }
        self.report.pruned += gone.len() as u64;
        let filter = PruneFilter {
            older_than: Duration::from_millis(older_than),
            failed,
        };
        let got = self.engine.prune(&filter).map(|p| (p.runs, p.more));
        let what = format!("prune {older_than} {failed}");
        self.expect("G14", what, got, (gone.len() as u64, false))?;
        let all = RunFilter {
            state: None,
            name: None,
            limit: usize::MAX,
        };
        let left = self.engine.run_ids(&all).map(|ids| {
            let ids = ids.iter().map(|id| id.as_str().to_owned());
            ids.collect::<BTreeSet<_>>()
        });
        let want = self.model.runs.keys().cloned().collect();
        self.expect("G14", "runs left".into(), left, want)?;
        Ok(())
    }

    fn check_next_wake(&mut self) -> SimResult<()> {
        let want = self.model.next_wake(self.now());
        let got = self.engine.next_wake_at();
        self.expect("G8/G12", "next_wake_at".into(), got, want)?;
        self.trace.pop(); // noise
        Ok(())
    }

    fn random_action(&mut self) -> SimResult<()> {
        let w = self.pick(WORKERS);
        match self.pick(100) {
            0..=9 if self.roots < ROOTS => self.start(),
            0..=19 => {
                let limit = 1 + self.pick(3);
                self.claim(w, limit)
            }
            20..=69 => match self.workers[w].len() {
                0 => self.claim(w, 2),
                n => {
                    let slot = self.pick(n);
                    self.step(w, slot)
                }
            },
            70..=76 => self.outside_send(false),
            77..=80 if !self.workers[w].is_empty() => {
                let slot = self.pick(self.workers[w].len());
                let lease = self.workers[w][slot].lease.clone();
                let (id, now) = (lease.workflow_id.as_str().to_owned(), self.now());
                if !self.model.holds(&id, lease.attempt, now) {
                    return self.stale_write(w, slot, 0);
                }
                self.model.renew(&id, now + LEASE_MS);
                let got = self.engine.renew(&lease).map(|l| l.expires_at_ms);
                self.expect("G6", format!("w{w} renews {id}"), got, now + LEASE_MS)?;
                Ok(())
            }
            81..=83 => {
                self.trace.push(format!("w{w} crashes"));
                while !self.workers[w].is_empty() {
                    self.drop_active(w, 0);
                }
                Ok(())
            }
            84..=85 if !self.zombies.is_empty() => {
                // Given back or lost. Only a crash leaves a lease valid.
                let i = self.pick(self.zombies.len());
                let lease = self.zombies[i].clone();
                let id = lease.workflow_id.as_str().to_owned();
                if self.model.holds(&id, lease.attempt, self.now()) {
                    return Ok(());
                }
                self.refused(&lease, StepPos::from(0))
            }
            86..=87 => self.cancel(),
            88..=89 => self.retry(),
            90 => {
                let queue = QUEUES[self.pick(2)];
                self.set_queue(queue)
            }
            91 => {
                let back = self.pick(5_000) as u64;
                self.clock.set_wall_ms(self.now() - back);
                self.trace.push(format!("time -{back}"));
                Ok(())
            }
            92 => self.prune(),
            _ => {
                let forward = self.pick(6_000) as u64;
                self.clock.advance(Duration::from_millis(forward));
                self.trace.push(format!("time +{forward}"));
                Ok(())
            }
        }
    }

    /// Faults stop. Every run must finish: whoever waits without end for a
    /// message gets one, and nothing else is needed.
    fn drain(&mut self) -> SimResult<()> {
        self.draining = true;
        while self.roots < ROOTS {
            self.start()?;
        }
        for w in 0..WORKERS {
            while !self.workers[w].is_empty() {
                self.drop_active(w, 0);
            }
        }
        for round in 0..2_000 {
            let unfinished: Vec<String> = self
                .model
                .runs
                .iter()
                .filter(|(_, r)| r.status == WorkflowStatus::Pending)
                .map(|(id, _)| id.clone())
                .collect();
            if unfinished.is_empty() {
                return Ok(());
            }
            self.claim(0, 5)?;
            let idle = self.workers[0].is_empty();
            while !self.workers[0].is_empty() {
                self.step(0, 0)?;
            }
            self.check_next_wake()?;
            if idle {
                let now = self.now();
                match self.model.next_wake(now).filter(|t| *t > now) {
                    // One millisecond early: nothing may be claimable yet.
                    Some(t) if round % 4 == 0 && t - now > 1 => {
                        self.clock.advance(Duration::from_millis(t - now - 1));
                    }
                    Some(t) if round % 4 != 3 => {
                        self.clock.advance(Duration::from_millis(t - now));
                    }
                    _ => {
                        self.clock.advance(Duration::from_millis(LEASE_MS));
                        for id in unfinished {
                            for topic in TOPICS {
                                self.send_to(&id, topic, None)?;
                            }
                        }
                    }
                }
            }
        }
        Err(self.violation("liveness", "some runs never finished".into()))
    }

    /// From what is stored alone: every message accepted was taken by exactly
    /// one step of its destination or is still unread (G9), and the runs are
    /// exactly those the reference knows (G13).
    fn final_check(&mut self) -> SimResult<()> {
        let error = |e: EngineError| EngineError::Corrupt(e.to_string());
        let stored = self.engine.list(None, usize::MAX).map_err(error);
        let mut stored: Vec<_> = match stored {
            Ok(runs) => runs
                .into_iter()
                .map(|r| {
                    let parent = r.parent_id.map(|p| p.as_str().to_owned());
                    (r.id.as_str().to_owned(), r.status, parent)
                })
                .collect(),
            Err(e) => return Err(self.violation("G13", e.to_string())),
        };
        stored.sort_by(|a, b| a.0.cmp(&b.0));
        let want: Vec<_> = self
            .model
            .runs
            .iter()
            .map(|(id, r)| (id.clone(), r.status, r.parent.clone()))
            .collect();
        self.expect("G7/G13", "all runs".into(), Ok(stored), want)?;
        for (id, mut sent) in std::mem::take(&mut self.sent) {
            let run = match self.engine.inspect(&wid(&id)) {
                Ok(Some(run)) => run,
                other => return Err(self.violation("G1", format!("{id}: {other:?}"))),
            };
            let mut taken: Vec<String> = run
                .steps
                .iter()
                .filter_map(|s| message_body(&s.outcome))
                .chain(self.taken_before.remove(&id).unwrap_or_default())
                .collect();
            let unread: u64 = run.unread.iter().map(|(_, n)| n).sum();
            let count = taken.len() as u64 + unread;
            self.expect(
                "G9",
                format!("messages of {id}"),
                Ok(count),
                sent.len() as u64,
            )?;
            taken.sort();
            sent.sort();
            let distinct = taken.windows(2).all(|w| w[0] != w[1]);
            let known = taken.iter().all(|b| sent.binary_search(b).is_ok());
            self.expect("G9", format!("bodies of {id}"), Ok(distinct && known), true)?;
        }
        Ok(())
    }
}

/// The message that a step took, if it took one.
fn message_body(outcome: &Outcome) -> Option<String> {
    match outcome {
        // Work steps record "0"; results of children are strings.
        Outcome::Ok(p) if p.encoding == "json" => {
            Some(String::from_utf8_lossy(&p.bytes).into_owned())
        }
        _ => None,
    }
    .filter(|body| body != "0" && !body.starts_with('"'))
}

fn fnv1a(bytes: impl Iterator<Item = u8>) -> u64 {
    bytes.fold(0xcbf2_9ce4_8422_2325, |h, b| {
        (h ^ u64::from(b)).wrapping_mul(0x0100_0000_01b3)
    })
}

/// Run one seeded simulation. Everything in it follows from the seed.
pub fn run(seed: u64) -> Result<Report, Violation> {
    simulate(seed, true)
}

/// As [`run`], but as it was before programs had steps that say "not yet". For
/// seeds from that time that found a bug: with other programs they would show
/// something else.
pub fn run_without_looks(seed: u64) -> Result<Report, Violation> {
    simulate(seed, false)
}

fn simulate(seed: u64, looks: bool) -> Result<Report, Violation> {
    let mut sim = Sim::new(seed, looks);
    for queue in QUEUES {
        sim.set_queue(queue)?;
    }
    for _ in 0..ACTIONS {
        sim.random_action()?;
        sim.check_next_wake()?;
    }
    sim.drain()?;
    sim.final_check()?;
    sim.report.trace_hash = fnv1a(sim.trace.iter().flat_map(|e| e.bytes()));
    Ok(sim.report)
}
