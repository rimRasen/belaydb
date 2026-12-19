//! Helpers shared by the crash-loop and power-loss tests: spawning and
//! killing `crash-writer`, collecting the ids it acknowledged, and checking
//! them against the database.

// Each test binary uses a different subset of these helpers.
#![allow(dead_code, missing_docs)]

use std::collections::BTreeSet;
use std::io::{BufRead, BufReader, Read};
use std::path::Path;
use std::process::{Child, Command, Stdio};
use std::thread::JoinHandle;
use std::time::Duration;

use belaydb_storage::{Store, StoreConfig};

/// Each run writes ids from its own block, so a write that committed but was
/// never acknowledged (killed before printing) can never collide with the
/// next run's ids. A run writes far fewer than this many rows.
pub const IDS_PER_RUN: u64 = 1_000_000_000;

/// The writer's `synchronous` setting.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Sync {
    Full,
    Normal,
}

impl Sync {
    fn as_env(self) -> &'static str {
        match self {
            Sync::Full => "full",
            Sync::Normal => "normal",
        }
    }
}

/// Spawn the writer, let it run `run_ms`, kill it, return the ids it
/// acknowledged.
pub fn run_once(db: &Path, start_id: u64, run_ms: u64, sync: Sync) -> Result<Vec<String>, String> {
    let mut child = Command::new(env!("CARGO_BIN_EXE_crash-writer"))
        .arg(db)
        .arg(start_id.to_string())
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
pub fn read_acked_ids(stdout: impl Read) -> Result<Vec<String>, String> {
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
pub fn verify(db: &Path, acked: &BTreeSet<String>) -> Result<Vec<String>, String> {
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
