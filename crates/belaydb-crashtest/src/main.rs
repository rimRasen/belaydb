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
    Engine, EngineConfig, EngineError, EngineResult, Lease, Outcome, SplitMix64, StartOutcome,
    SystemClock, WorkerId,
};
use belaydb_crashtest::{
    Ack, Slot, WORKFLOW_NAME, expected_payload, run_id, run_number, step_count, step_name,
};
use belaydb_storage::{Store, StoreConfig, Synchronous};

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
        // Nothing to claim is fine: another thread took this run already.
        let leases = match engine.claim(&worker, 1) {
            Ok(leases) => leases,
            Err(e) => fail(&format!("claim failed: {e}")),
        };
        for lease in leases {
            match execute(engine, &lease) {
                Ok(()) | Err(EngineError::LeaseLost { .. }) => {}
                Err(e) => fail(&format!("run {} failed: {e}", lease.workflow_id)),
            }
        }
    }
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
        match engine.lookup_step(id, idx, &step_name(idx))? {
            None => {
                engine.record_step(lease, idx, &step_name(idx), result)?;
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
