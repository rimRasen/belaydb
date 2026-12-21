//! The engine on a damaged database file.
//!
//! Each case takes a small valid database, damages it at random (flipped
//! bytes, overwritten ranges, truncation, lost or misplaced pages), opens it
//! and calls every engine operation. The property: every call returns, `Ok`
//! or `Err`. Nothing panics, nothing hangs, and the writer thread survives.
//!
//! What this does not claim: that damage is always *noticed*. SQLite has no
//! page checksums by default, so a flipped byte inside a payload reads back as
//! a different payload. The durability guarantees (G1, G3) assume a disk that
//! keeps what it was given; this test is about failing cleanly when it did
//! not, as G11 asks for setups that void them ("loud, never silent") as far
//! as SQLite can tell. The `-wal` file is not damaged either: its frames are
//! checksummed by SQLite.
//!
//! Environment:
//! - `CORRUPTION_CASES`: number of cases (default 200).
//! - `CORRUPTION_SEED`: seed (default 1). Each case depends only on the seed
//!   and its number.
//! - `CORRUPTION_CASE`: run only this case, to replay a failure.

#![allow(clippy::unwrap_used, missing_docs)]

use std::path::Path;
use std::sync::mpsc;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use belaydb_core::{
    Engine, EngineConfig, EngineError, EngineResult, FailOutcome, Lease, ManualClock, Outcome,
    Payload, RandomSource, RetryPolicy, SleepOutcome, SplitMix64, StepPos, WorkerId, WorkflowId,
    WorkflowStatus,
};
use belaydb_storage::{Store, StoreConfig, StoreError, Synchronous};

const DEFAULT_CASES: u64 = 200;
const DEFAULT_SEED: u64 = 1;

/// When the database is built, and when the damaged copy is used. In between,
/// short leases and timers run out and long ones do not.
const BUILT_AT: u64 = 1_767_225_600_000; // 2026-01-01T00:00:00Z
const USED_AT: u64 = BUILT_AT + 600_000;
const SHORT: Duration = Duration::from_secs(1);
const LONG: Duration = Duration::from_secs(86_400);

/// A case takes milliseconds. One that takes this long hangs.
const HANG: Duration = Duration::from_secs(60);

const PAGE: usize = 4096;

fn env_u64(name: &str) -> Option<u64> {
    let raw = std::env::var(name).ok()?;
    Some(
        raw.trim()
            .parse()
            .unwrap_or_else(|e| panic!("{name}={raw:?} is not a u64: {e}")),
    )
}

fn wid(s: &str) -> WorkflowId {
    WorkflowId::new(s).unwrap()
}

fn data(len: usize, fill: u8) -> Payload {
    Payload::new(vec![fill; len], "raw").unwrap()
}

fn engine_at(path: &Path, now: u64, lease: Duration) -> EngineResult<Engine> {
    let mut config = StoreConfig::new(path);
    // Thousands of cases; none of them is about surviving a power cut.
    config.synchronous = Synchronous::Normal;
    config.busy_timeout = Duration::from_millis(200);
    let store = Arc::new(Store::open(config)?);
    Ok(Engine::new(
        store,
        Arc::new(ManualClock::new(now)),
        EngineConfig {
            lease_duration: lease,
            ..EngineConfig::default()
        },
    )
    .with_rng(SplitMix64::from_seed(0)))
}

fn retry(delay: Duration) -> RetryPolicy {
    RetryPolicy {
        max_attempts: 3,
        initial_backoff: delay,
        max_backoff: delay,
    }
}

/// An intact database, and leases on some of its runs that are still valid at
/// [`USED_AT`], so that calls made under a lease can be tried even when the
/// damage makes `claim` fail.
struct Template {
    bytes: Vec<u8>,
    held: Vec<Lease>,
}

/// Runs of the template that are leased, one per call that needs a lease and
/// may give it up.
const HELD: [&str; 6] = ["renew", "record", "sleep", "fail", "complete", "release"];

fn template() -> Template {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("template.db");
    let mut held = Vec::new();
    {
        // An engine has one lease duration, so the database is built in two
        // sittings: first the leases and timers that must still hold at
        // USED_AT, then a lease that must not.
        let e = engine_at(&path, BUILT_AT, LONG).unwrap();
        // Only one run is ever runnable while this runs, so `claim` returns
        // the run just started.
        let begin = |id: &str| -> Lease {
            e.start_workflow(&wid(id), "flow", Some(data(40, 1)))
                .unwrap();
            let mut leases = e.claim(&WorkerId::new("builder").unwrap(), 1).unwrap();
            assert_eq!(leases.len(), 1);
            let lease = leases.remove(0);
            assert_eq!(lease.workflow_id, wid(id));
            // One result in three is too large to be stored inline, so there
            // are overflow pages to damage.
            for i in 0..3 {
                let len = if i == 1 { 5_000 } else { 60 };
                e.record_step(&lease, i, "step", Outcome::Ok(data(len, i as u8)))
                    .unwrap();
            }
            let branch = StepPos::new("0", 0).unwrap();
            e.record_step(&lease, branch, "parallel", Outcome::Ok(data(60, 9)))
                .unwrap();
            lease
        };
        for i in 0..12 {
            let lease = begin(&format!("done-{i:02}"));
            e.complete(&lease, Outcome::Ok(data(100, 2))).unwrap();
        }
        let failed = begin("failed");
        e.record_step(&failed, 3, "step", Outcome::Err(data(30, 3)))
            .unwrap();
        e.complete(&failed, Outcome::Err(data(30, 3))).unwrap();
        begin("cancelled");
        e.cancel(&wid("cancelled")).unwrap();
        for (id, duration) in [("asleep", LONG), ("woken", SHORT)] {
            let slept = e.sleep(&begin(id), 3, "nap", duration).unwrap();
            assert!(matches!(slept, SleepOutcome::Sleeping { .. }));
        }
        for (id, delay) in [("retry-later", LONG), ("retry-due", SHORT)] {
            let failed = e
                .fail_step(&begin(id), 3, "flaky", data(30, 4), &retry(delay))
                .unwrap();
            assert!(matches!(failed, FailOutcome::RetryScheduled { .. }));
        }
        for id in HELD {
            held.push(begin(id));
        }
    }
    {
        let e = engine_at(&path, BUILT_AT, SHORT).unwrap();
        e.start_workflow(&wid("abandoned"), "flow", None).unwrap();
        let abandoned = e.claim(&WorkerId::new("dead").unwrap(), 1).unwrap();
        assert_eq!(abandoned.len(), 1);
        for i in 0..4 {
            e.start_workflow(&wid(&format!("free-{i}")), "flow", Some(data(40, 1)))
                .unwrap();
        }
    }
    // Closing the last connection moved the WAL into the file and deleted it.
    assert!(!dir.path().join("template.db-wal").exists());
    let bytes = std::fs::read(&path).unwrap();
    assert_eq!(bytes.len() % PAGE, 0);
    assert!(bytes.len() / PAGE > 20, "{} bytes", bytes.len());
    Template { bytes, held }
}

/// Damage `db` in one random way; returns a description for the report.
fn damage(db: &mut Vec<u8>, rng: &mut SplitMix64) -> String {
    let len = db.len();
    let pages = len / PAGE;
    let below = |rng: &mut SplitMix64, n: usize| rng.next_below(n as u64) as usize;
    let flip = |db: &mut Vec<u8>, at: usize, rng: &mut SplitMix64| {
        // Never a no-op: the mask is not zero.
        db[at] ^= 1 + rng.next_below(255) as u8;
    };
    match rng.next_below(8) {
        0 => {
            let n = 1 + below(rng, 16);
            let first = below(rng, len);
            flip(db, first, rng);
            for _ in 1..n {
                let at = below(rng, len);
                flip(db, at, rng);
            }
            format!("{n} bytes flipped anywhere")
        }
        // Page 1 holds the file header and the schema; sparing it lets the
        // file open, so the damage is met by the operations.
        1 => {
            let n = 1 + below(rng, 64);
            for _ in 0..n {
                let at = PAGE + below(rng, len - PAGE);
                flip(db, at, rng);
            }
            format!("{n} bytes flipped after page 1")
        }
        // The start of a page is its B-tree header and cell pointers, where
        // damage misleads SQLite most.
        2 => {
            let page = 1 + below(rng, pages - 1);
            let n = 1 + below(rng, 8);
            for _ in 0..n {
                let at = page * PAGE + below(rng, 64);
                flip(db, at, rng);
            }
            format!("{n} bytes flipped at the start of page {}", page + 1)
        }
        3 => {
            let at = below(rng, 100);
            flip(db, at, rng);
            format!("byte {at} of the file header flipped")
        }
        4 => {
            let start = below(rng, len);
            let end = (start + 1 + below(rng, 2 * PAGE)).min(len);
            for b in &mut db[start..end] {
                *b = rng.next_u64() as u8;
            }
            format!("bytes {start}..{end} overwritten with noise")
        }
        5 => {
            let keep = below(rng, len);
            db.truncate(keep);
            format!("truncated to {keep} bytes")
        }
        6 => {
            let page = below(rng, pages);
            db[page * PAGE..(page + 1) * PAGE].fill(0);
            format!("page {} zeroed", page + 1)
        }
        // A misdirected write: valid content, wrong place.
        _ => {
            let from = below(rng, pages);
            let to = (from + 1 + below(rng, pages - 1)) % pages;
            db.copy_within(from * PAGE..(from + 1) * PAGE, to * PAGE);
            format!("page {} overwritten with page {}", to + 1, from + 1)
        }
    }
}

/// What the operations of one case returned.
#[derive(Debug, Default)]
struct Calls {
    ok: u64,
    errors: Vec<String>,
    /// Errors that mean something inside the engine panicked.
    panics: Vec<String>,
}

impl Calls {
    fn check<T>(&mut self, call: &str, result: EngineResult<T>) -> Option<T> {
        match result {
            Ok(v) => {
                self.ok += 1;
                Some(v)
            }
            Err(e) => {
                let text = format!("{call}: {e}");
                match e {
                    // The writer thread only stops early if it panicked
                    // outside an operation.
                    EngineError::Store(
                        StoreError::OperationPanicked(_) | StoreError::WriterStopped,
                    ) => self.panics.push(text),
                    _ => self.errors.push(text),
                }
                None
            }
        }
    }
}

/// Call every engine operation. On an intact database all of them succeed
/// (checked first by the test), so any error in a case is due to the damage.
fn call_everything(e: &Engine, held: &[Lease]) -> Calls {
    let mut c = Calls::default();
    let ok = || Outcome::Ok(data(200, 7));

    c.check("list", e.list(None, 1_000));
    for status in [WorkflowStatus::Pending, WorkflowStatus::Failed] {
        c.check("list by status", e.list(Some(status), 5));
    }
    for id in ["done-00", "failed", "asleep", "retry-due", "abandoned"] {
        c.check("get", e.get(&wid(id)));
        c.check("history", e.history(&wid(id)));
    }
    for i in 0..3 {
        c.check("lookup_step", e.lookup_step(&wid("done-05"), i, "step"));
    }
    c.check(
        "lookup_step of a failing step",
        e.lookup_step(&wid("retry-due"), 3, "flaky"),
    );
    c.check("recorded_from", e.recorded_from(&wid("done-06"), 1));
    c.check("next_wake_at", e.next_wake_at());

    c.check("start new", e.start_workflow(&wid("new"), "flow", None));
    c.check(
        "start existing",
        e.start_workflow(&wid("done-03"), "flow", Some(data(40, 1))),
    );
    let [renew, record, sleep, fail, complete, release] = held else {
        panic!("template must hold one lease per run in HELD");
    };
    c.check("renew", e.renew(renew));
    for i in 3..6 {
        c.check("record_step", e.record_step(record, i, "step", ok()));
    }
    let in_branch = StepPos::new("1.0", 0).unwrap();
    c.check(
        "record_step in a branch",
        e.record_step(record, in_branch, "step", ok()),
    );
    c.check("sleep", e.sleep(sleep, 3, "nap", LONG));
    let policy = retry(LONG);
    c.check(
        "fail_step",
        e.fail_step(fail, 3, "flaky", data(9, 1), &policy),
    );
    c.check("complete", e.complete(complete, ok()));
    c.check("release", e.release(release));
    c.check("retry_failed", e.retry_failed(&wid("failed")));
    c.check("cancel", e.cancel(&wid("asleep")));

    // Runnable now: free, woken, abandoned, due for a retry, and the ones
    // just released or retried. Drive them to the end like a worker.
    let worker = WorkerId::new("worker").unwrap();
    for _ in 0..4 {
        let claimed = c.check("claim", e.claim(&worker, 4));
        for lease in claimed.into_iter().flatten() {
            let id = &lease.workflow_id;
            c.check("history of claimed", e.history(id));
            c.check(
                "record_step of claimed",
                e.record_step(&lease, 50, "late", ok()),
            );
            c.check("complete claimed", e.complete(&lease, ok()));
        }
    }
    c.check("next_wake_at again", e.next_wake_at());
    c.check("list again", e.list(None, 1_000));
    c
}

enum CaseResult {
    NotOpened(String),
    Opened(Calls),
}

/// One case, on its own thread so that a panic or a hang can be reported with
/// the case that caused it.
fn run_case(template: &Arc<Template>, seed: u64, case: u64) -> Result<CaseResult, String> {
    let description = Arc::new(Mutex::new(String::from("not damaged yet")));
    let (tx, rx) = mpsc::channel();
    let thread = {
        let (template, description) = (Arc::clone(template), Arc::clone(&description));
        std::thread::spawn(move || {
            // Mixed through the generator once, so that neighbouring seeds
            // and cases share nothing.
            let mut mix = SplitMix64::from_seed(seed);
            let mut rng = SplitMix64::from_seed(mix.next_u64().wrapping_add(case));
            let mut bytes = template.bytes.clone();
            let mut what = damage(&mut bytes, &mut rng);
            if rng.next_below(4) == 0 && bytes.len() >= 3 * PAGE {
                bytes.truncate(bytes.len() / PAGE * PAGE);
                what = format!("{what}; {}", damage(&mut bytes, &mut rng));
            }
            *description.lock().unwrap() = what;

            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("damaged.db");
            std::fs::write(&path, &bytes).unwrap();
            let result = match engine_at(&path, USED_AT, LONG) {
                Err(e) => CaseResult::NotOpened(e.to_string()),
                Ok(engine) => CaseResult::Opened(call_everything(&engine, &template.held)),
            };
            // The engine is closed by now, which must not hang either.
            let _ = tx.send(result);
        })
    };
    let received = rx.recv_timeout(HANG);
    let what = description
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .clone();
    match received {
        Ok(CaseResult::Opened(calls)) if !calls.panics.is_empty() => Err(format!(
            "panic inside the engine: {:?} ({what})",
            calls.panics
        )),
        Ok(result) => Ok(result),
        // The thread is stuck and cannot be stopped; it ends with the process.
        Err(mpsc::RecvTimeoutError::Timeout) => {
            Err(format!("no answer after {HANG:?}: a call hangs ({what})"))
        }
        Err(mpsc::RecvTimeoutError::Disconnected) => {
            let panic = thread.join().err();
            let message = panic.as_ref().and_then(|p| {
                p.downcast_ref::<String>()
                    .map(String::as_str)
                    .or_else(|| p.downcast_ref::<&str>().copied())
            });
            Err(format!(
                "a call panicked: {} ({what})",
                message.unwrap_or("?")
            ))
        }
    }
}

/// G11 in spirit (void assumptions are loud, never silent): on a damaged
/// database every operation returns, and damage that SQLite can detect comes
/// back as an error, never as a panic or a hang.
#[test]
fn g11_damaged_database_never_panics_or_hangs() {
    let seed = env_u64("CORRUPTION_SEED").unwrap_or(DEFAULT_SEED);
    let only = env_u64("CORRUPTION_CASE");
    let cases = match only {
        Some(case) => case..case + 1,
        None => 0..env_u64("CORRUPTION_CASES").unwrap_or(DEFAULT_CASES),
    };
    // Printed up front too: if SQLite itself crashed the process, there would
    // be no failure message.
    eprintln!("corruption: seed={seed} cases={cases:?}");
    let template = Arc::new(template());

    // Without damage everything succeeds, so errors below mean something.
    {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("intact.db");
        std::fs::write(&path, &template.bytes).unwrap();
        let engine = engine_at(&path, USED_AT, LONG).unwrap();
        let calls = call_everything(&engine, &template.held);
        assert!(calls.errors.is_empty(), "{:?}", calls.errors);
        assert!(calls.panics.is_empty(), "{:?}", calls.panics);
    }

    let (mut opened, mut opened_with_errors, mut calls_ok, mut calls_err) = (0u64, 0u64, 0, 0);
    let total = cases.end - cases.start;
    for case in cases {
        if case % 1_000 == 999 {
            eprintln!("corruption: seed={seed}, {} cases done", case + 1);
        }
        match run_case(&template, seed, case) {
            Err(problem) => panic!(
                "seed {seed}, case {case}: {problem}\n\
                 replay with CORRUPTION_SEED={seed} CORRUPTION_CASE={case}"
            ),
            Ok(CaseResult::NotOpened(e)) => {
                if only.is_some() {
                    eprintln!("open failed: {e}");
                }
            }
            Ok(CaseResult::Opened(calls)) => {
                if only.is_some() {
                    eprintln!("{calls:#?}");
                }
                opened += 1;
                opened_with_errors += u64::from(!calls.errors.is_empty());
                calls_ok += calls.ok;
                calls_err += calls.errors.len() as u64;
            }
        }
    }
    eprintln!(
        "corruption: ok, {total} cases, {opened} opened, {opened_with_errors} of those with at \
         least one error; calls: {calls_ok} ok, {calls_err} errors (seed={seed})"
    );
    // Both outcomes must be common, or the damage is too weak or too strong
    // to test the operations.
    if total >= 100 {
        assert!(opened * 2 >= total, "only {opened} of {total} opened");
        assert!(
            opened_with_errors * 5 >= opened,
            "only {opened_with_errors} of {opened} opened cases saw an error"
        );
    }
}
