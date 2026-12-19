//! Real-process crash loop for the storage layer.
//!
//! Checks the durability half of G1 (durable start) and G3 (checkpoint
//! durability) at the storage level: once `Store::write` has acknowledged a
//! write, that write survives the writing process being killed at an
//! arbitrary moment, including in the middle of a group commit, during open
//! or during the first migration.
//!
//! Scope: this covers **process crashes only** (SIGKILL on Unix,
//! `TerminateProcess` on Windows). The OS page cache survives such a kill, so
//! this does not show that data reaches the disk. Power loss and torn or
//! reordered writes need a fault-injecting file system (LazyFS, PLAN.md §9)
//! and are not tested here.
//!
//! Environment:
//! - `CRASHTEST_SEED`: seed to replay a run (printed on failure).
//! - `CRASHTEST_ITERATIONS`: number of kill/restart cycles (default 15).

#![allow(missing_docs)]

use std::collections::BTreeSet;
use std::io::{BufRead, BufReader, Read};
use std::path::Path;
use std::process::{Child, Command, Stdio};
use std::thread::JoinHandle;
use std::time::Duration;

use belaydb_core::{RandomSource, SplitMix64};
use belaydb_storage::{Store, StoreConfig};

const DEFAULT_ITERATIONS: u64 = 15;
const MIN_RUN_MS: u64 = 20;
const MAX_RUN_MS: u64 = 300;

/// Each run writes ids from its own block, so a write that committed but was
/// never acknowledged (killed before printing) can never collide with the
/// next run's ids. A run writes far fewer than this many rows in 300 ms.
const IDS_PER_RUN: u64 = 1_000_000_000;

/// G1, G3: every write acknowledged before a process kill is present after
/// reopening, and the database passes `PRAGMA integrity_check`.
#[test]
fn g1_g3_acknowledged_writes_survive_process_kill() {
    let seed = seed();
    let iterations = env_u64("CRASHTEST_ITERATIONS").unwrap_or(DEFAULT_ITERATIONS);
    // Printed up front too, so a hang (e.g. a stuck child) can be replayed.
    eprintln!("crash loop: seed={seed} iterations={iterations}");
    if let Err(msg) = run(seed, iterations) {
        panic!("{msg}\nreplay with CRASHTEST_SEED={seed} CRASHTEST_ITERATIONS={iterations}");
    }
}

fn run(seed: u64, iterations: u64) -> Result<(), String> {
    let dir = tempfile::tempdir().map_err(|e| format!("tempdir: {e}"))?;
    let db = dir.path().join("crash.db");
    let mut rng = SplitMix64::from_seed(seed);

    let mut acked = BTreeSet::new();
    let mut kills = 0u64;
    // Runs killed before acknowledging anything (still starting up or
    // opening). Useful coverage of crash-during-open, but if every run is
    // like that the test proves nothing, so it is reported and checked.
    let mut silent_runs = 0u64;
    for i in 0..iterations {
        let run_ms = MIN_RUN_MS + rng.next_below(MAX_RUN_MS - MIN_RUN_MS + 1);
        let start_id = (i + 1) * IDS_PER_RUN;
        let ids = run_once(&db, start_id, run_ms).map_err(|e| format!("iteration {i}: {e}"))?;
        if ids.is_empty() {
            silent_runs += 1;
        }
        for id in ids {
            if !acked.insert(id.clone()) {
                return Err(format!("iteration {i}: id {id} acknowledged twice"));
            }
        }
        kills += 1;
    }

    if acked.is_empty() {
        return Err(format!(
            "no write was acknowledged in {kills} runs; the harness tested nothing"
        ));
    }

    let missing = verify(&db, &acked)?;
    if !missing.is_empty() {
        let sample: Vec<_> = missing.iter().take(10).collect();
        return Err(format!(
            "{} of {} acknowledged ids missing after {kills} kills (first: {sample:?})",
            missing.len(),
            acked.len()
        ));
    }
    eprintln!(
        "crash loop: ok, {} acknowledged ids all present after {kills} kills \
         ({silent_runs} runs killed before their first ack) (seed={seed})",
        acked.len()
    );
    Ok(())
}

/// Spawn the writer, let it run `run_ms`, kill it, return the ids it
/// acknowledged.
fn run_once(db: &Path, start_id: u64, run_ms: u64) -> Result<Vec<String>, String> {
    let mut child = Command::new(env!("CARGO_BIN_EXE_crash-writer"))
        .arg(db)
        .arg(start_id.to_string())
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
    let out_reader = std::thread::spawn(move || read_acked_ids(stdout));
    let err_reader = std::thread::spawn(move || {
        let mut s = String::new();
        let _ = BufReader::new(stderr).read_to_string(&mut s);
        s
    });

    sleep_ms(run_ms);

    // The writer only ever stops by being killed; if it already exited, it
    // hit an error, and that is a failure in its own right.
    let early_exit = child.try_wait().map_err(|e| format!("try_wait: {e}"))?;
    kill(&mut child)?;
    let ids = join(out_reader)??;
    let stderr_text = join(err_reader)?;
    if let Some(status) = early_exit {
        return Err(format!(
            "crash-writer exited on its own ({status}) before the kill: {stderr_text}"
        ));
    }
    Ok(ids)
}

fn kill(child: &mut Child) -> Result<(), String> {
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
fn read_acked_ids(stdout: impl Read) -> Result<Vec<String>, String> {
    let mut reader = BufReader::new(stdout);
    let mut ids = Vec::new();
    let mut line = Vec::new();
    loop {
        line.clear();
        let n = reader
            .read_until(b'\n', &mut line)
            .map_err(|e| format!("read stdout: {e}"))?;
        if n == 0 || line.last() != Some(&b'\n') {
            return Ok(ids);
        }
        line.pop();
        let id = String::from_utf8(line.clone()).map_err(|e| format!("stdout not utf-8: {e}"))?;
        ids.push(id);
    }
}

/// Reopen the store, check its integrity, and return acknowledged ids that
/// are not in it.
fn verify(db: &Path, acked: &BTreeSet<String>) -> Result<Vec<String>, String> {
    let store = Store::open(StoreConfig::new(db)).map_err(|e| format!("reopen failed: {e}"))?;
    let (integrity, present) = store
        .read(|c| {
            let integrity: String = c.query_row("PRAGMA integrity_check", [], |r| r.get(0))?;
            let mut st = c.prepare("SELECT id FROM workflows")?;
            let present = st
                .query_map([], |r| r.get::<_, String>(0))?
                .collect::<Result<BTreeSet<_>, _>>()?;
            Ok((integrity, present))
        })
        .map_err(|e| format!("verification read failed: {e}"))?;
    if integrity != "ok" {
        return Err(format!("PRAGMA integrity_check: {integrity}"));
    }
    Ok(acked.difference(&present).cloned().collect())
}

fn join<T>(handle: JoinHandle<T>) -> Result<T, String> {
    handle
        .join()
        .map_err(|_| "reader thread panicked".to_owned())
}

/// Seed from `CRASHTEST_SEED`, else from the wall clock so each run explores
/// different kill timings.
fn seed() -> u64 {
    if let Some(s) = env_u64("CRASHTEST_SEED") {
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
fn sleep_ms(ms: u64) {
    std::thread::sleep(Duration::from_millis(ms));
}

fn env_u64(name: &str) -> Option<u64> {
    let raw = std::env::var(name).ok()?;
    match raw.trim().parse() {
        Ok(n) => Some(n),
        Err(e) => panic!("{name}={raw:?} is not a u64: {e}"),
    }
}
