//! `crash-writer <db-path> <first-run>`: the victim process of the crash-loop
//! and power-loss tests (`tests/crash_loop.rs`, `tests/power_loss.rs`).
//!
//! Opens one [`Engine`] and runs workflows on it from several threads until
//! it is killed. Each thread loops: `start_workflow` for a new run (`w{n}`,
//! counting up from `first-run`), `claim` one run, `record_step` for each of
//! its steps, `complete`. Several threads are used so that writes queue up
//! behind each other and the store groups them into shared transactions: the
//! crash then lands in the middle of real group commits.
//!
//! Every second run number also starts a family (see [`Event`]): a parent that
//! starts a child, takes a message from outside and one from the child, and
//! waits for the child's result. While it waits, the run is parked.
//!
//! Every fourth starts a loop, which goes through several rounds with
//! `continue_as_new`.
//!
//! `claim` hands out the oldest runnable run, so a thread often executes
//! another thread's run, or one that an earlier, killed process left behind.
//! It then replays: steps already recorded are looked up, compared with the
//! only correct result, and not recorded again.
//!
//! Protocol: after a call returned `Ok`, and only then, the matching
//! [`Ack`] line is printed to stdout and flushed. Every line the parent reads
//! is therefore something the guarantees say must survive the crash. Calls
//! that took effect but were not printed when the kill landed may or may not
//! be in the database; the tests do not care.
//!
//! Losing a lease is normal here (the lease is short, see [`LEASE`]): the
//! thread drops the run and claims another. Any other error is fatal: it is
//! reported on stderr and the process exits with status 2, so the parent can
//! tell "died on its own" from "was killed".
//!
//! `CRASH_WRITER_SYNC=normal` opens the store with `synchronous=NORMAL`
//! instead of the default `FULL`. Only the power-loss negative control uses
//! it, to show the power-loss test can detect lost writes.

use std::io::Write;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use belaydb_core::{
    ChildStart, Engine, EngineConfig, EngineError, EngineResult, Lease, Outcome, ParkOutcome,
    SplitMix64, StartOutcome, StepCall, StepPos, SystemClock, WaitOutcome, WorkerId,
};
use belaydb_crashtest::{
    Ack, CHILD_NAME, Event, LOOP_NAME, LOOP_ROUNDS, LOOP_STEPS, OUTSIDE, PARENT_NAME, REPLY, Slot,
    WORKFLOW_NAME, child_id, expected_payload, family_member, is_transactional, loop_id,
    loop_number, parent_id, run_id, run_number, step_count, step_name,
};
use belaydb_storage::{SqlParams, Store, StoreConfig, Synchronous};

/// Concurrent worker threads. Enough to make batches of more than one write
/// common, few enough to start quickly.
const THREADS: usize = 4;

/// Much shorter than the default 30 s, so that within one test later
/// processes take over the runs that killed ones held, and resume them from
/// their recorded steps. Still far longer than a run takes.
const LEASE: Duration = Duration::from_millis(500);

fn main() {
    let mut args = std::env::args().skip(1);
    let (Some(path), Some(first), None) = (args.next(), args.next(), args.next()) else {
        fail("usage: crash-writer <db-path> <first-run>");
    };
    let first: u64 = match first.parse() {
        Ok(n) => n,
        Err(e) => fail(&format!("bad first-run {first:?}: {e}")),
    };

    // Default config on purpose: synchronous=FULL is what the guarantees are
    // stated for. (Under a process crash NORMAL would also be enough, but
    // the harness should test the configuration users get.)
    let mut config = StoreConfig::new(path);
    match std::env::var("CRASH_WRITER_SYNC").as_deref() {
        Err(_) | Ok("full") => {}
        Ok("normal") => config.synchronous = Synchronous::Normal,
        Ok(other) => fail(&format!(
            "CRASH_WRITER_SYNC={other:?}: expected full or normal"
        )),
    }
    let store = match Store::open(config) {
        Ok(s) => Arc::new(s),
        Err(e) => fail(&format!("open failed: {e}")),
    };
    let engine = Engine::new(
        store,
        Arc::new(SystemClock::new()),
        EngineConfig {
            lease_duration: LEASE,
            ..EngineConfig::default()
        },
    );

    if let Err(e) = create_tables(&engine) {
        fail(&format!("creating the user's tables failed: {e}"));
    }

    let next_run = Arc::new(AtomicU64::new(first));
    let threads: Vec<_> = (0..THREADS)
        .map(|_| {
            let (engine, next_run) = (engine.clone(), Arc::clone(&next_run));
            std::thread::spawn(move || work_forever(&engine, &next_run))
        })
        .collect();
    for t in threads {
        // work_forever never returns normally; a panic in it is a bug.
        if t.join().is_err() {
            fail("worker thread panicked");
        }
    }
}

fn work_forever(engine: &Engine, next_run: &AtomicU64) -> ! {
    let worker = WorkerId::random(&mut SplitMix64::from_entropy());
    loop {
        let run = next_run.fetch_add(1, Ordering::Relaxed);
        if let Err(e) = start(engine, run) {
            fail(&format!("start of w{run} failed: {e}"));
        }
        if run.is_multiple_of(2)
            && let Err(e) = start_family(engine, run)
        {
            fail(&format!("start of family {run} failed: {e}"));
        }
        if run % 4 == 1
            && let Err(e) = start_loop(engine, run)
        {
            fail(&format!("start of loop {run} failed: {e}"));
        }
        // Until nothing is left: a parked parent becomes claimable again.
        loop {
            let leases = match engine.claim(&worker, 1) {
                Ok(leases) => leases,
                Err(e) => fail(&format!("claim failed: {e}")),
            };
            let Some(lease) = leases.first() else { break };
            let id = lease.workflow_id.as_str();
            let done = match (family_member(id), loop_number(id)) {
                (Some((n, false)), _) => execute_parent(engine, lease, n),
                (Some((n, true)), _) => execute_child(engine, lease, n),
                (None, Some(n)) => execute_round(engine, lease, n),
                (None, None) => execute(engine, lease),
            };
            match done {
                Ok(()) | Err(EngineError::LeaseLost { .. }) => {}
                Err(e) => fail(&format!("run {} failed: {e}", lease.workflow_id)),
            }
        }
    }
}

/// Tables of the user, for the transactional steps.
fn create_tables(engine: &Engine) -> EngineResult<()> {
    let tx = engine.begin_transaction()?;
    for sql in [
        // No constraint that would hide a second execution.
        "CREATE TABLE IF NOT EXISTS effects (run INTEGER, idx INTEGER)",
        "CREATE TABLE IF NOT EXISTS total (n INTEGER)",
        "CREATE TABLE IF NOT EXISTS laps (run INTEGER, round INTEGER)",
        "INSERT INTO total SELECT 0 WHERE NOT EXISTS (SELECT 1 FROM total)",
    ] {
        tx.execute(sql, SqlParams::Positional(vec![]))?;
    }
    tx.commit(|_| Ok(()))
}

/// Record a step together with its effect on the user's tables (G5).
fn transactional_step(engine: &Engine, lease: &Lease, run: u64, idx: u32) -> EngineResult<()> {
    let tx = engine.begin_step(lease, idx, &*step_name(idx))?;
    let row = vec![(run as i64).into(), i64::from(idx).into()];
    tx.execute(
        "INSERT INTO effects VALUES (?, ?)",
        SqlParams::Positional(row),
    )?;
    tx.execute("UPDATE total SET n = n + 1", SqlParams::Positional(vec![]))?;
    tx.commit(expected_payload(run, Slot::Step(idx))?)
}

fn start(engine: &Engine, run: u64) -> EngineResult<()> {
    let input = expected_payload(run, Slot::Input)?;
    match engine.start_workflow(&run_id(run)?, WORKFLOW_NAME, Some(input))? {
        StartOutcome::Started => acknowledge(Ack::Started(run)),
        // Run numbers are never reused, so nobody can have started it.
        StartOutcome::AlreadyExists { .. } => fail(&format!("new run w{run} already exists")),
    }
    Ok(())
}

/// Execute a run from its beginning, as an SDK would: recorded steps are
/// looked up, the others executed and recorded.
fn execute(engine: &Engine, lease: &Lease) -> EngineResult<()> {
    let id = &lease.workflow_id;
    let Some(run) = run_number(id.as_str()) else {
        fail(&format!("claimed a run nobody started: {id}"));
    };
    if lease.input != Some(expected_payload(run, Slot::Input)?) {
        fail(&format!("{id} was claimed with a wrong input"));
    }
    for idx in 0..step_count(run) {
        let result = Outcome::Ok(expected_payload(run, Slot::Step(idx))?);
        match engine.lookup_step(lease, idx, &step_name(idx))? {
            None => {
                if is_transactional(run, idx) {
                    transactional_step(engine, lease, run, idx)?;
                } else {
                    engine.record_step(lease, idx, &step_name(idx), result)?;
                }
                acknowledge(Ack::Step(run, idx));
            }
            Some(recorded) if recorded == result => {}
            Some(_) => fail(&format!("step {idx} of {id} replayed a wrong result")),
        }
    }
    engine.complete(lease, Outcome::Ok(expected_payload(run, Slot::Output)?))?;
    acknowledge(Ack::Completed(run));
    Ok(())
}

/// Start a parent and send it the message from outside. If the kill lands in
/// between, the parent waits for ever, which is right.
fn start_family(engine: &Engine, n: u64) -> EngineResult<()> {
    let input = expected_payload(n, Slot::ParentInput)?;
    engine.start_workflow(&parent_id(n)?, PARENT_NAME, Some(input))?;
    acknowledge(Ack::Family(n, Event::ParentStarted));
    let message = expected_payload(n, Slot::Message)?;
    engine.send(&parent_id(n)?, OUTSIDE, message, Some("key"))?;
    acknowledge(Ack::Family(n, Event::Sent));
    Ok(())
}

fn execute_parent(engine: &Engine, lease: &Lease, n: u64) -> EngineResult<()> {
    let id = &lease.workflow_id;
    if engine.lookup_step(lease, 0, "child")?.is_none() {
        let child = ChildStart {
            id: None,
            name: CHILD_NAME.into(),
            input: Some(expected_payload(n, Slot::ChildInput)?),
            queue: None,
        };
        engine.start_child(lease, 0, StepCall::new("child", None), child)?;
        acknowledge(Ack::Family(n, Event::ChildStarted));
    }
    let child = child_id(n)?;
    let waits = [
        (1, "outside", Slot::Message, Event::Taken),
        (2, "reply", Slot::Reply, Event::ReplyTaken),
        (3, "join", Slot::ChildOutput, Event::Joined),
    ];
    for (idx, name, slot, event) in waits {
        let expected = Outcome::Ok(expected_payload(n, slot)?);
        let recorded = engine.lookup_step(lease, idx, name)?;
        let is_new = recorded.is_none();
        let got = match recorded {
            Some(outcome) => outcome,
            None => loop {
                let asked = match event {
                    Event::Taken => engine.recv(lease, idx, name, OUTSIDE, None)?,
                    Event::ReplyTaken => engine.recv(lease, idx, name, REPLY, None)?,
                    _ => engine.wait_run(lease, idx, name, &child, None)?,
                };
                match asked {
                    WaitOutcome::Done(outcome) => break outcome,
                    WaitOutcome::Waiting { .. } => {}
                }
                if let ParkOutcome::Parked { .. } = engine.park(lease, &[StepPos::from(idx)])? {
                    return Ok(());
                }
            },
        };
        if got != expected {
            fail(&format!("step {idx} of {id} got something nobody sent"));
        }
        if is_new {
            acknowledge(Ack::Family(n, event));
        }
    }
    let output = expected_payload(n, Slot::ParentOutput)?;
    engine.complete(lease, Outcome::Ok(output))?;
    acknowledge(Ack::Family(n, Event::ParentDone));
    Ok(())
}

fn execute_child(engine: &Engine, lease: &Lease, n: u64) -> EngineResult<()> {
    if engine.lookup_step(lease, 0, "send")?.is_none() {
        let reply = expected_payload(n, Slot::Reply)?;
        let call = StepCall::new("send", None);
        engine.send_step(lease, 0, call, &parent_id(n)?, REPLY, reply, None)?;
        acknowledge(Ack::Family(n, Event::Replied));
    }
    let output = expected_payload(n, Slot::ChildOutput)?;
    engine.complete(lease, Outcome::Ok(output))?;
    acknowledge(Ack::Family(n, Event::ChildDone));
    Ok(())
}

fn start_loop(engine: &Engine, n: u64) -> EngineResult<()> {
    let input = expected_payload(n, Slot::LoopInput(1))?;
    engine.start_workflow(&loop_id(n)?, LOOP_NAME, Some(input))?;
    acknowledge(Ack::Loop(n, 0));
    Ok(())
}

/// Execute one round of a loop and switch to the next one (G17).
fn execute_round(engine: &Engine, lease: &Lease, n: u64) -> EngineResult<()> {
    let (id, round) = (&lease.workflow_id, lease.round);
    if lease.input != Some(expected_payload(n, Slot::LoopInput(round))?) {
        fail(&format!("{id} was claimed with a wrong input for {round}"));
    }
    let before = (round - 1) * (LOOP_STEPS + 1);
    for idx in 0..LOOP_STEPS {
        let result = expected_payload(n, Slot::LoopStep(round, idx))?;
        match engine.lookup_step(lease, idx, "lap")? {
            Some(recorded) if recorded == Outcome::Ok(result.clone()) => continue,
            Some(_) => fail(&format!("step {idx} of {id} is not from round {round}")),
            None if idx == 0 => {
                let tx = engine.begin_step(lease, idx, "lap")?;
                let row = vec![(n as i64).into(), i64::from(round).into()];
                tx.execute("INSERT INTO laps VALUES (?, ?)", SqlParams::Positional(row))?;
                tx.commit(result)?;
            }
            None => engine.record_step(lease, idx, "lap", Outcome::Ok(result))?,
        }
        acknowledge(Ack::Loop(n, before + idx + 1));
    }
    if round < LOOP_ROUNDS {
        let input = expected_payload(n, Slot::LoopInput(round + 1))?;
        engine.continue_as_new(lease, Some(input))?;
    } else {
        let output = expected_payload(n, Slot::LoopOutput)?;
        engine.complete(lease, Outcome::Ok(output))?;
    }
    acknowledge(Ack::Loop(n, before + LOOP_STEPS + 1));
    Ok(())
}

/// Tell the parent. One write of the whole line under the stdout lock, then
/// flush, so lines from different threads never interleave.
fn acknowledge(ack: Ack) {
    let mut out = std::io::stdout().lock();
    if let Err(e) = out
        .write_all(format!("{ack}\n").as_bytes())
        .and_then(|()| out.flush())
    {
        fail(&format!("stdout: {e}"));
    }
}

fn fail(msg: &str) -> ! {
    eprintln!("crash-writer: {msg}");
    std::process::exit(2);
}
