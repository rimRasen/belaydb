//! Helpers shared by the crash-loop and power-loss tests: spawning and
//! killing `crash-writer`, collecting what it acknowledged, and checking that
//! against the database.

// Each test binary uses a different subset of these helpers.
#![allow(dead_code, missing_docs)]

use std::collections::{BTreeMap, BTreeSet};
use std::io::{BufRead, BufReader, Read};
use std::path::Path;
use std::process::{Child, Command, Stdio};
use std::sync::Arc;
use std::thread::JoinHandle;
use std::time::Duration;

mod families;
pub mod lazyfs;
mod loops;
pub mod opening;

use belaydb_core::{Engine, EngineConfig, Outcome, SystemClock, WorkflowStatus};
use belaydb_crashtest::{
    Ack, ENCODING, Event, LOOP_ROUNDS, LOOP_STEPS, Slot, WORKFLOW_NAME, expected_bytes,
    expected_payload, is_transactional, run_id, run_number, step_name,
};
use belaydb_storage::{Store, StoreConfig, StoreResult};

/// Each writer process numbers its workflow runs from its own block, so a run
/// that was stored but never acknowledged (killed before printing) can never
/// collide with a later process's runs. A process starts far fewer than this.
pub const RUNS_PER_PROCESS: u64 = 1_000_000_000;

/// `first-run` argument of the `n`-th writer process, counted from 0.
pub fn first_run(n: u64) -> u64 {
    (n + 1) * RUNS_PER_PROCESS
}

/// The writer's `synchronous` setting.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Sync {
    Full,
    Normal,
}

impl Sync {
    pub fn as_env(self) -> &'static str {
        match self {
            Sync::Full => "full",
            Sync::Normal => "normal",
        }
    }
}

/// Everything acknowledged so far and still expected in the database.
#[derive(Debug, Default)]
pub struct Acked {
    runs: BTreeMap<u64, RunAcks>,
    families: BTreeSet<(u64, Event)>,
    loops: BTreeSet<(u64, u32)>,
}

#[derive(Debug, Default)]
struct RunAcks {
    started: bool,
    steps: BTreeSet<u32>,
    completed: bool,
}

impl Acked {
    /// Add one acknowledgement. False if it was already there: the engine
    /// then accepted the same start, step or completion twice, which G2, G3
    /// and G7 rule out unless the first one was lost.
    #[must_use]
    pub fn insert(&mut self, ack: Ack) -> bool {
        match ack {
            Ack::Started(run) => !std::mem::replace(&mut self.run(run).started, true),
            Ack::Step(run, idx) => self.run(run).steps.insert(idx),
            Ack::Completed(run) => !std::mem::replace(&mut self.run(run).completed, true),
            Ack::Family(n, event) => self.families.insert((n, event)),
            Ack::Loop(n, progress) => self.loops.insert((n, progress)),
        }
    }

    /// Stop expecting `ack`, after it was reported lost.
    pub fn forget(&mut self, ack: Ack) {
        match ack {
            Ack::Started(run) => self.run(run).started = false,
            Ack::Step(run, idx) => {
                self.run(run).steps.remove(&idx);
            }
            Ack::Completed(run) => self.run(run).completed = false,
            Ack::Family(n, event) => {
                self.families.remove(&(n, event));
            }
            Ack::Loop(n, progress) => {
                self.loops.remove(&(n, progress));
            }
        }
    }

    /// The newest family of which everything was acknowledged.
    pub fn newest_family(&self) -> Option<u64> {
        let all = |n| Event::ALL.iter().all(|&e| self.families.contains(&(n, e)));
        self.families
            .iter()
            .rev()
            .map(|&(n, _)| n)
            .find(|&n| all(n))
    }

    /// The newest loop that was completed.
    pub fn newest_loop(&self) -> Option<u64> {
        let last = LOOP_ROUNDS * (LOOP_STEPS + 1);
        let mut done = self.loops.iter().rev().filter(|&&(_, p)| p == last);
        done.next().map(|&(n, _)| n)
    }

    /// The newest run whose start, steps and completion were acknowledged,
    /// and whose step 0 is transactional or not.
    pub fn newest_completed(&self, transactional: bool) -> Option<u64> {
        let whole = |a: &RunAcks| a.started && a.steps.contains(&0) && a.completed;
        self.runs
            .iter()
            .rev()
            .find(|&(&run, a)| whole(a) && is_transactional(run, 0) == transactional)
            .map(|(&run, _)| run)
    }

    fn run(&mut self, run: u64) -> &mut RunAcks {
        self.runs.entry(run).or_default()
    }
}

/// How many acknowledgements of each kind.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct Counts {
    pub started: u64,
    pub steps: u64,
    /// Those of `steps` that wrote to the user's tables (G5).
    pub transactional: u64,
    pub completed: u64,
    /// By the event's number.
    pub family: [u64; Event::ALL.len()],
    /// Loops that went on in their next round (G17).
    pub rounds: u64,
    /// Loops that completed.
    pub loops: u64,
}

impl Counts {
    pub fn of(acks: &[Ack]) -> Self {
        let mut counts = Self::default();
        acks.iter().for_each(|&a| counts.add(a));
        counts
    }

    pub fn add(&mut self, ack: Ack) {
        match ack {
            Ack::Started(_) => self.started += 1,
            Ack::Step(run, idx) => {
                self.steps += 1;
                self.transactional += u64::from(is_transactional(run, idx));
            }
            Ack::Completed(_) => self.completed += 1,
            Ack::Family(_, event) => self.family[event as usize] += 1,
            Ack::Loop(_, p) if p == LOOP_ROUNDS * (LOOP_STEPS + 1) => self.loops += 1,
            Ack::Loop(_, p) => self.rounds += u64::from(p > 0 && p % (LOOP_STEPS + 1) == 0),
        }
    }

    /// Whether every kind occurred. If not, some guarantee went untested.
    pub fn all_kinds(&self) -> bool {
        self.started > 0
            && self.steps > self.transactional
            && self.transactional > 0
            && self.completed > 0
            && !self.family.contains(&0)
            && self.rounds > 0
            && self.loops > 0
    }
}

impl std::fmt::Display for Counts {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "{} started, {} steps ({} transactional), {} completed, {} new rounds, {} loops",
            self.started, self.steps, self.transactional, self.completed, self.rounds, self.loops
        )?;
        for (event, n) in Event::ALL.iter().zip(self.family) {
            if n > 0 {
                write!(f, ", {n} {event:?}")?;
            }
        }
        Ok(())
    }
}

/// Counts per kind plus the first few, for failure messages.
pub fn summarize(acks: &[Ack]) -> String {
    let first: Vec<_> = acks.iter().take(8).map(Ack::to_string).collect();
    format!("{} (first: {})", Counts::of(acks), first.join(", "))
}

/// Whether `ack`, printed by the writer process whose runs start at
/// `first_run`, is about a run that an earlier process started.
pub fn is_resumed(ack: Ack, first_run: u64) -> bool {
    match ack {
        Ack::Started(_) | Ack::Loop(_, 0) => false,
        Ack::Step(run, _) | Ack::Completed(run) | Ack::Family(run, _) | Ack::Loop(run, _) => {
            run < first_run
        }
    }
}

/// Spawn the writer, let it run `run_ms`, kill it, return what it
/// acknowledged. A writer that ended before that hit an error, which is a
/// failure in its own right.
pub fn run_once(db: &Path, first_run: u64, run_ms: u64, sync: Sync) -> Result<Vec<Ack>, String> {
    match run_until_killed(db, first_run, run_ms, sync)? {
        (acks, None) => Ok(acks),
        (_, Some(early)) => Err(format!(
            "crash-writer exited on its own before the kill: {early}"
        )),
    }
}

/// Like [`run_once`], but a writer that ended on its own is no error: its
/// status and stderr come with the calls it had acknowledged by then.
pub fn run_until_killed(
    db: &Path,
    first_run: u64,
    run_ms: u64,
    sync: Sync,
) -> Result<(Vec<Ack>, Option<String>), String> {
    let mut child = Command::new(env!("CARGO_BIN_EXE_crash-writer"))
        .arg(db)
        .arg(first_run.to_string())
        .env("CRASH_WRITER_SYNC", sync.as_env())
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .map_err(|e| format!("spawn crash-writer: {e}"))?;
    let stdout = child.stdout.take().ok_or("no stdout pipe")?;
    let stderr = child.stderr.take().ok_or("no stderr pipe")?;
    // Drain both pipes on their own threads so the child never blocks on a
    // full pipe; a blocked child would make the kill land at a less
    // interesting moment.
    let out_reader = std::thread::spawn(move || read_acks(stdout));
    let err_reader = std::thread::spawn(move || {
        let mut s = String::new();
        let _ = BufReader::new(stderr).read_to_string(&mut s);
        s
    });

    // Look every few milliseconds, so that a writer whose file system is gone
    // doesn't cost the whole time.
    let mut early_exit = None;
    for left in (0..=run_ms).rev().step_by(5) {
        early_exit = child.try_wait().map_err(|e| format!("try_wait: {e}"))?;
        if early_exit.is_some() {
            break;
        }
        sleep_ms(left.min(5));
    }
    kill(&mut child)?;
    let acks = join(out_reader)??;
    let stderr_text = join(err_reader)?;
    Ok((
        acks,
        early_exit.map(|status| format!("{status}: {stderr_text}")),
    ))
}

pub fn kill(child: &mut Child) -> Result<(), String> {
    // Child::kill is SIGKILL on Unix and TerminateProcess on Windows: no
    // destructors, no Store::drop, no chance to flush anything.
    if let Err(e) = child.kill() {
        // InvalidInput means it already exited; reported by the caller.
        if e.kind() != std::io::ErrorKind::InvalidInput {
            return Err(format!("kill: {e}"));
        }
    }
    // Reap it, so the next run never overlaps with this one.
    child.wait().map_err(|e| format!("wait: {e}"))?;
    Ok(())
}

/// Read stdout until EOF. Only complete lines count: a line cut short by the
/// kill was never fully printed and so was never acknowledged to the parent.
pub fn read_acks(stdout: impl Read) -> Result<Vec<Ack>, String> {
    let mut reader = BufReader::new(stdout);
    let mut acks = Vec::new();
    let mut line = Vec::new();
    loop {
        line.clear();
        let n = reader
            .read_until(b'\n', &mut line)
            .map_err(|e| format!("read stdout: {e}"))?;
        if n == 0 || line.last() != Some(&b'\n') {
            return Ok(acks);
        }
        line.pop();
        let line = std::str::from_utf8(&line).map_err(|e| format!("stdout not utf-8: {e}"))?;
        acks.push(line.parse()?);
    }
}

/// Runs that [`verify`] also reads back one by one through the engine.
const API_SAMPLE: usize = 50;

/// Reopen the database, check it, and return the acknowledged calls whose
/// effect is not in it.
///
/// `Err` means worse than a lost write: the database does not open, fails
/// `PRAGMA integrity_check`, or holds content nobody wrote.
///
/// Reads both tables in bulk, because the power-loss test calls this after
/// every cut on a growing database. The content check therefore covers every
/// stored row, acknowledged or not. The newest [`API_SAMPLE`] acknowledged
/// runs are read again through `Engine::get` and `Engine::history`, which is
/// how a user would see them.
pub fn verify(db: &Path, acked: &Acked) -> Result<Vec<Ack>, String> {
    let store = Store::open(StoreConfig::new(db)).map_err(|e| format!("reopen failed: {e}"))?;
    let (stored, families, loops) = store
        .read(|c| Ok((read_all(c)?, families::read_all(c)?, loops::read_all(c)?)))
        .map_err(|e| format!("verification read failed: {e}"))?;
    let (stored, families, loops) = (stored?, families?, loops?);

    let mut missing = Vec::new();
    for (&run, acks) in &acked.runs {
        let found = stored.get(&run);
        if acks.started && found.is_none() {
            missing.push(Ack::Started(run));
        }
        for &idx in &acks.steps {
            if !found.is_some_and(|f| f.steps.contains(&idx)) {
                missing.push(Ack::Step(run, idx));
            }
        }
        if acks.completed && !found.is_some_and(|f| f.completed) {
            missing.push(Ack::Completed(run));
        }
    }
    let lost = acked.families.difference(&families);
    missing.extend(lost.map(|&(n, event)| Ack::Family(n, event)));
    let lost = |&&(n, p): &&(u64, u32)| loops.get(&n).is_none_or(|&stored| stored < p);
    let lost = acked.loops.iter().filter(lost);
    missing.extend(lost.map(|&(n, progress)| Ack::Loop(n, progress)));

    let engine = Engine::new(
        Arc::new(store),
        Arc::new(SystemClock::new()),
        EngineConfig::default(),
    );
    for &run in acked.runs.keys().rev().take(API_SAMPLE) {
        if let Some(found) = stored.get(&run) {
            check_through_engine(&engine, run, found).map_err(|e| format!("w{run}: {e}"))?;
        }
    }
    Ok(missing)
}

/// A run as found in the database, its content already checked.
#[derive(Debug, Default)]
struct Found {
    steps: BTreeSet<u32>,
    completed: bool,
}

/// Every run in the database. The outer error is SQLite's, the inner one says
/// what is wrong with the content.
fn read_all(
    c: &belaydb_storage::rusqlite::Connection,
) -> StoreResult<Result<BTreeMap<u64, Found>, String>> {
    let integrity: String = c.query_row("PRAGMA integrity_check", [], |r| r.get(0))?;
    if integrity != "ok" {
        return Ok(Err(format!("PRAGMA integrity_check: {integrity}")));
    }

    let mut stored: BTreeMap<u64, Found> = BTreeMap::new();
    let mut st = c.prepare(
        "SELECT id, name, input, input_encoding, status, output, output_encoding FROM workflows
         WHERE id NOT LIKE 'p%' AND id NOT LIKE 'l%'",
    )?;
    let mut rows = st.query([])?;
    while let Some(r) = rows.next()? {
        let id: String = r.get(0)?;
        let Some(run) = run_number(&id) else {
            return Ok(Err(format!("run {id:?} was never started")));
        };
        let completed = r.get::<_, String>(4)? == "completed";
        let intact = r.get::<_, String>(1)? == WORKFLOW_NAME
            && is_payload(r.get(2)?, r.get(3)?, run, Slot::Input)
            && (!completed || is_payload(r.get(5)?, r.get(6)?, run, Slot::Output));
        if !intact {
            return Ok(Err(format!("run {id} has a wrong name, input or output")));
        }
        let found = Found {
            completed,
            ..Found::default()
        };
        stored.insert(run, found);
    }

    let mut st = c.prepare(
        "SELECT workflow_id, branch, idx, name, outcome, payload, encoding FROM steps
         WHERE workflow_id NOT LIKE 'p%' AND workflow_id NOT LIKE 'l%'",
    )?;
    let mut rows = st.query([])?;
    while let Some(r) = rows.next()? {
        let (id, branch, idx): (String, String, u32) = (r.get(0)?, r.get(1)?, r.get(2)?);
        let Some((run, found)) =
            run_number(&id).and_then(|run| stored.get_mut(&run).map(|found| (run, found)))
        else {
            return Ok(Err(format!("step {idx} belongs to no run: {id:?}")));
        };
        let intact = branch.is_empty()
            && r.get::<_, String>(3)? == step_name(idx)
            && r.get::<_, String>(4)? == "ok"
            && is_payload(r.get(5)?, r.get(6)?, run, Slot::Step(idx));
        if !intact {
            return Ok(Err(format!(
                "step {branch:?}/{idx} of {id} has a wrong position, name or result"
            )));
        }
        found.steps.insert(idx);
    }
    Ok(check_effects(c, &stored)?.map(|()| stored))
}

/// G5: the user's tables show exactly the transactional steps that are
/// recorded, each once.
fn check_effects(
    c: &belaydb_storage::rusqlite::Connection,
    stored: &BTreeMap<u64, Found>,
) -> StoreResult<Result<(), String>> {
    let recorded: Vec<(u64, u32)> = stored
        .iter()
        .flat_map(|(&run, found)| found.steps.iter().map(move |&idx| (run, idx)))
        .filter(|&(run, idx)| is_transactional(run, idx))
        .collect();
    let exists: i64 = c.query_row(
        "SELECT count(*) FROM sqlite_schema WHERE name IN ('effects', 'total')",
        [],
        |r| r.get(0),
    )?;
    if exists == 0 && recorded.is_empty() {
        return Ok(Ok(())); // killed before the tables were created
    }
    let mut st = c.prepare("SELECT run, idx FROM effects ORDER BY run, idx")?;
    let effects = st
        .query_map([], |r| Ok((r.get::<_, i64>(0)? as u64, r.get(1)?)))?
        .collect::<Result<Vec<(u64, u32)>, _>>()?;
    let total: i64 = c.query_row("SELECT n FROM total", [], |r| r.get(0))?;
    if effects != recorded || total != recorded.len() as i64 {
        let (left, right): (BTreeSet<_>, BTreeSet<_>) =
            (effects.iter().collect(), recorded.iter().collect());
        return Ok(Err(format!(
            "{} transactional steps are recorded, but the user's tables have {} rows and the \
             total {total}; only in one of them: {:?}",
            recorded.len(),
            effects.len(),
            left.symmetric_difference(&right)
                .take(8)
                .collect::<Vec<_>>(),
        )));
    }
    Ok(Ok(()))
}

fn is_payload(bytes: Option<Vec<u8>>, encoding: Option<String>, run: u64, slot: Slot) -> bool {
    encoding.as_deref() == Some(ENCODING) && bytes == Some(expected_bytes(run, slot))
}

/// `Engine::get` and `Engine::history` must report exactly what the tables
/// hold.
fn check_through_engine(engine: &Engine, run: u64, found: &Found) -> Result<(), String> {
    let id = run_id(run).map_err(|e| e.to_string())?;
    let ok = |slot| {
        expected_payload(run, slot)
            .map(Outcome::Ok)
            .map_err(|e| e.to_string())
    };

    let history = engine.history(&id).map_err(|e| format!("history: {e}"))?;
    let mut expected = Vec::new();
    for &idx in &found.steps {
        expected.push((idx.into(), step_name(idx), ok(Slot::Step(idx))?));
    }
    if history != expected {
        return Err(format!("Engine::history returned {history:?}"));
    }

    let info = engine
        .get(&id)
        .map_err(|e| format!("get: {e}"))?
        .ok_or("Engine::get does not find the run")?;
    let completed = info.status == WorkflowStatus::Completed;
    if completed != found.completed || (completed && info.outcome != Some(ok(Slot::Output)?)) {
        return Err(format!("Engine::get returned {info:?}"));
    }
    Ok(())
}

pub fn join<T>(handle: JoinHandle<T>) -> Result<T, String> {
    handle
        .join()
        .map_err(|_| "reader thread panicked".to_owned())
}

/// Seed from the environment variable `var`, else from the wall clock so
/// each run explores different kill timings.
pub fn seed(var: &str) -> u64 {
    if let Some(s) = env_u64(var) {
        return s;
    }
    // Test-only: picking a fresh seed does not affect engine determinism; the
    // seed is printed so the run can be replayed.
    #[allow(clippy::disallowed_methods)]
    let now = std::time::SystemTime::now();
    now.duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos() as u64)
        .unwrap_or(0)
}

/// Test-only real sleep: the harness deliberately lets a real process run for
/// real time. Kill timing is still chosen by the seeded RNG; the exact
/// instruction the kill lands on is up to the OS scheduler and is not
/// replayable, which is inherent to real-process crash testing.
#[allow(clippy::disallowed_methods)]
pub fn sleep_ms(ms: u64) {
    std::thread::sleep(Duration::from_millis(ms));
}

pub fn env_u64(name: &str) -> Option<u64> {
    let raw = std::env::var(name).ok()?;
    match raw.trim().parse() {
        Ok(n) => Some(n),
        Err(e) => panic!("{name}={raw:?} is not a u64: {e}"),
    }
}
