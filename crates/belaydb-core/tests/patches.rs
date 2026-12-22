//! `patched`: changing workflow code while runs are unfinished (D197).
#![allow(clippy::unwrap_used)]

mod common;

use std::time::Duration;

use belaydb_core::{EngineError, FailOutcome, Lease, Outcome, PruneFilter, RetryPolicy, StepPos};
use common::{Fixture, fixture, json, wid, worker};

fn at(branch: &str, index: u32) -> StepPos {
    StepPos::new(branch, index).unwrap()
}

fn record(f: &Fixture, lease: &Lease, pos: StepPos) {
    f.engine
        .record_step(lease, pos, "step", Outcome::Ok(json("1")))
        .unwrap();
}

fn patched(f: &Fixture, lease: &Lease, pos: StepPos, child: u32) -> bool {
    f.engine.patched(lease, pos, child, "p").unwrap()
}

#[test]
fn g15_a_new_run_takes_the_new_code_and_keeps_to_it() {
    let f = fixture();
    let lease = f.running("w");
    assert!(patched(&f, &lease, at("", 0), 0));
    // The new code goes on; a replay after a crash must get the same answer.
    record(&f, &lease, at("", 0));
    record(&f, &lease, at("0", 0));
    assert!(patched(&f, &lease, at("", 0), 0));
    // Another change at the same place is a question of its own.
    assert!(!f.engine.patched(&lease, at("", 0), 0, "later").unwrap());
    let details = f.engine.inspect(&wid("w")).unwrap().unwrap();
    assert_eq!(details.patches, [(at("", 0), "p".to_owned())]);
    f.engine.release(&lease).unwrap();
    let f = f.reopen();
    let lease = f.claim_only("w");
    assert!(patched(&f, &lease, at("", 0), 0));
}

#[test]
fn a_run_that_was_past_the_point_keeps_the_old_code() {
    let f = fixture();
    let lease = f.running("w");
    record(&f, &lease, at("", 0));
    record(&f, &lease, at("", 1));
    assert!(!patched(&f, &lease, at("", 0), 0));
    assert!(!patched(&f, &lease, at("", 1), 0));
    // It ended exactly before this point: both codes can go on from here.
    assert!(patched(&f, &lease, at("", 2), 0));
}

#[test]
fn a_failed_attempt_a_sleep_and_a_wait_count_as_past_the_point() {
    let f = fixture();
    let policy = RetryPolicy {
        max_attempts: 3,
        initial_backoff: Duration::from_secs(1),
        max_backoff: Duration::from_secs(1),
    };
    let lease = f.running("failed");
    f.engine
        .fail_step(&lease, at("", 0), "step", json("\"e\""), &policy)
        .unwrap();
    f.advance(3600);
    let lease = f.claim_only("failed");
    assert!(!patched(&f, &lease, at("", 0), 0));
    f.finish(&lease, "1");

    let lease = f.running("sleeps");
    f.engine
        .begin_sleep(&lease, at("", 0), "sleep", Duration::from_secs(9))
        .unwrap();
    assert!(!patched(&f, &lease, at("", 0), 0));
    f.finish(&lease, "1");

    let lease = f.running("waits");
    f.engine
        .recv(&lease, at("", 0), "recv", "topic", None)
        .unwrap();
    assert!(!patched(&f, &lease, at("", 0), 0));
}

#[test]
fn branches_started_from_the_point_on_count_too() {
    let f = fixture();
    let lease = f.running("w");
    // The old code began with two parallel branches; the second started more.
    record(&f, &lease, at("0", 0));
    record(&f, &lease, at("1.10", 0));
    assert!(!patched(&f, &lease, at("", 0), 0));
    assert!(!patched(&f, &lease, at("", 0), 1));
    // After both branches were started, nothing is stored yet.
    assert!(patched(&f, &lease, at("", 0), 2));
    // The same inside a branch. 10 is not 1, and "10" is not below "1".
    assert!(!patched(&f, &lease, at("1", 0), 2));
    assert!(!patched(&f, &lease, at("1", 0), 10));
    assert!(patched(&f, &lease, at("1", 0), 11));
    record(&f, &lease, at("10", 0));
    assert!(patched(&f, &lease, at("1", 1), 11));
    // Branch 20 is not a child of branch 2.
    record(&f, &lease, at("20", 0));
    assert!(patched(&f, &lease, at("2", 0), 0));
    // What other branches did says nothing about this one.
    assert!(patched(&f, &lease, at("0", 1), 0));
}

#[test]
fn only_the_owner_may_ask() {
    let f = fixture();
    let old = f.running("w");
    f.advance(3600);
    let new = f.engine.claim(&worker("other"), 1).unwrap().remove(0);
    let refused = f.engine.patched(&old, at("", 0), 0, "p");
    assert!(matches!(refused, Err(EngineError::LeaseLost { .. })));
    // The refused question left nothing behind.
    record(&f, &new, at("", 0));
    assert!(!patched(&f, &new, at("", 0), 0));
}

#[test]
fn g14_pruning_a_run_forgets_its_answers() {
    let f = fixture();
    let lease = f.running("w");
    assert!(patched(&f, &lease, at("", 0), 0));
    f.finish(&lease, "1");
    f.advance(7200);
    let filter = PruneFilter {
        older_than: Duration::from_secs(3600),
        failed: false,
    };
    assert_eq!(f.engine.prune(&filter).unwrap().runs, 1);
    assert!(f.engine.get(&wid("w")).unwrap().is_none());
    // The same ID again is a new run, not one with an old "yes".
    let lease = f.running("w");
    record(&f, &lease, at("", 0));
    assert!(!patched(&f, &lease, at("", 0), 0));
}

/// A step that failed for good is history too, even after `retry_failed` took
/// its record away: it may have had an effect, so the run must call the same
/// step again, with the same key, and not the one that replaced it.
#[test]
fn a_retried_run_keeps_the_old_code_at_the_step_that_failed() {
    let f = fixture();
    let lease = f.running("step");
    let no_retry = RetryPolicy::no_retry();
    f.engine
        .fail_step(&lease, at("", 0), "step", json("\"e\""), &no_retry)
        .unwrap();
    f.engine
        .complete(&lease, Outcome::Err(json("\"e\"")))
        .unwrap();
    f.engine.retry_failed(&wid("step")).unwrap();
    let lease = f.claim_only("step");
    assert!(!patched(&f, &lease, at("", 0), 0));
    f.finish(&lease, "1");

    // One branch waits for its retry when another one fails the run.
    let lease = f.running("branch");
    let retry = RetryPolicy {
        max_attempts: 2,
        ..no_retry
    };
    f.engine
        .fail_step(&lease, at("0", 0), "step", json("\"e\""), &retry)
        .unwrap();
    let lease = f.claim_only("branch");
    f.engine
        .complete(&lease, Outcome::Err(json("\"e\"")))
        .unwrap();
    f.engine.retry_failed(&wid("branch")).unwrap();
    let lease = f.claim_only("branch");
    assert!(!patched(&f, &lease, at("0", 0), 0));
    assert!(!patched(&f, &lease, at("", 0), 0));
    // It had come to this step, not past it.
    assert!(patched(&f, &lease, at("0", 1), 0));
}

// ---------------------------------------------------------------------------
// Random runs: old code, then new code, killed and failed at random points.

struct Random(u64);

impl Random {
    fn below(&mut self, n: u64) -> u64 {
        // SplitMix64
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        (z ^ (z >> 31)) % n
    }
}

/// One piece of a branch's code.
#[derive(Clone, Debug)]
enum Code {
    Step(String),
    /// Branches, executed one after the other here. The order of their steps
    /// in time doesn't matter to the engine.
    Branches(Vec<Vec<Code>>),
    /// `if patched(name) { new } else { old }`
    Change(String, Vec<Code>, Vec<Code>),
}

fn write_code(r: &mut Random, depth: u32, names: &mut u32) -> Vec<Code> {
    let n = r.below(4);
    (0..n)
        .map(|_| {
            if depth > 0 && r.below(3) == 0 {
                let branches = 1 + r.below(3);
                Code::Branches(
                    (0..branches)
                        .map(|_| write_code(r, depth - 1, names))
                        .collect(),
                )
            } else {
                *names += 1;
                Code::Step(format!("s{names}"))
            }
        })
        .collect()
}

/// The next version: some stretches of the code are replaced under `patched`.
fn change_code(r: &mut Random, old: &[Code], depth: u32, names: &mut u32) -> Vec<Code> {
    let mut new = Vec::new();
    let mut rest = old;
    loop {
        if r.below(3) == 0 {
            let replaced = usize::try_from(r.below(rest.len() as u64 + 1)).unwrap();
            *names += 1;
            new.push(Code::Change(
                format!("p{names}"),
                write_code(r, depth, names),
                rest[..replaced].to_vec(),
            ));
            rest = &rest[replaced..];
        }
        let Some((next, after)) = rest.split_first() else {
            return new;
        };
        new.push(match next {
            Code::Branches(b) => Code::Branches(
                b.iter()
                    .map(|code| change_code(r, code, depth.saturating_sub(1), names))
                    .collect(),
            ),
            other => other.clone(),
        });
        rest = after;
    }
}

enum Stop {
    /// The process died, or the run waits for a retry.
    Gone,
    /// A step failed for good.
    Failed,
}

struct Execution<'a> {
    f: &'a Fixture,
    lease: &'a Lease,
    r: &'a mut Random,
    /// The step that ever ended at a position: it may have had an effect.
    started: &'a mut std::collections::BTreeMap<StepPos, String>,
    /// Every answer of `patched` so far.
    answers: &'a mut std::collections::BTreeMap<(StepPos, String), bool>,
}

impl Execution<'_> {
    fn branch(&mut self, path: &str, code: &[Code]) -> Result<(), Stop> {
        let (mut step, mut child) = (0, 0);
        self.go(path, code, &mut step, &mut child)
    }

    fn go(
        &mut self,
        path: &str,
        code: &[Code],
        step: &mut u32,
        child: &mut u32,
    ) -> Result<(), Stop> {
        for piece in code {
            match piece {
                Code::Step(name) => {
                    let pos = at(path, *step);
                    *step += 1;
                    self.step(pos, name)?;
                }
                Code::Branches(branches) => {
                    let first = *child;
                    *child += u32::try_from(branches.len()).unwrap();
                    for (n, code) in (first..).zip(branches) {
                        let path = if path.is_empty() {
                            n.to_string()
                        } else {
                            format!("{path}.{n}")
                        };
                        self.branch(&path, code)?;
                    }
                }
                Code::Change(name, new, old) => {
                    let pos = at(path, *step);
                    let yes = self
                        .f
                        .engine
                        .patched(self.lease, pos.clone(), *child, name)
                        .unwrap();
                    let first = *self
                        .answers
                        .entry((pos.clone(), name.clone()))
                        .or_insert(yes);
                    assert_eq!(yes, first, "{name} at {pos} changed its answer");
                    self.go(path, if yes { new } else { old }, step, child)?;
                }
            }
        }
        Ok(())
    }

    fn step(&mut self, pos: StepPos, name: &str) -> Result<(), Stop> {
        let run = &self.lease.workflow_id;
        if let Some(found) = self.f.engine.lookup_step(run, pos.clone(), name).unwrap() {
            return match found {
                Outcome::Ok(_) => Ok(()),
                Outcome::Err(_) => Err(Stop::Failed),
            };
        }
        if let Some(before) = self.started.get(&pos) {
            assert_eq!(before, name, "another step had been started at {pos}");
        }
        let engine = &self.f.engine;
        let fate = self.r.below(10);
        if fate == 0 {
            // Died inside the step. The engine can't know that it was started.
            return Err(Stop::Gone);
        }
        self.started.insert(pos.clone(), name.to_owned());
        match fate {
            1 => {
                let policy = RetryPolicy {
                    max_attempts: 2,
                    initial_backoff: Duration::from_millis(1),
                    max_backoff: Duration::from_millis(1),
                };
                match engine
                    .fail_step(self.lease, pos, name, json("\"e\""), &policy)
                    .unwrap()
                {
                    FailOutcome::RetryScheduled { .. } => Err(Stop::Gone),
                    FailOutcome::GaveUp { .. } => Err(Stop::Failed),
                }
            }
            _ => {
                engine
                    .record_step(self.lease, pos, name, Outcome::Ok(json("1")))
                    .unwrap();
                Ok(())
            }
        }
    }
}

/// With `patched` around every change, a run never diverges, never gets two
/// answers to one question, and never starts another step where one was
/// already started. `lookup_step` fails the test if history doesn't fit.
fn one_random_run(f: &Fixture, seed: u64) -> (bool, bool) {
    let mut r = Random(seed);
    let mut names = 0;
    let old = write_code(&mut r, 2, &mut names);
    let new = change_code(&mut r, &old, 2, &mut names);
    let newest = change_code(&mut r, &new, 2, &mut names);
    let (mut started, mut answers) = Default::default();
    let id = format!("run-{seed}");
    f.start(&id);
    let deploys = [r.below(4), 4 + r.below(4)];
    for round in 0.. {
        assert!(round < 1000, "the run never ends");
        f.advance(3600);
        let lease = f.claim_only(&id);
        let code = match round {
            n if n < deploys[0] => &old,
            n if n < deploys[1] => &new,
            _ => &newest,
        };
        let end = Execution {
            f,
            lease: &lease,
            r: &mut r,
            started: &mut started,
            answers: &mut answers,
        }
        .branch("", code);
        match end {
            Ok(()) => {
                f.finish(&lease, "1");
                break;
            }
            Err(Stop::Gone) => {}
            Err(Stop::Failed) => {
                let error = Outcome::Err(json("\"e\""));
                f.engine.complete(&lease, error).unwrap();
                f.engine.retry_failed(&wid(&id)).unwrap();
            }
        }
    }
    let answered = |a| answers.values().any(|x| *x == a);
    (answered(true), answered(false))
}

#[test]
fn g15_random_runs_keep_their_code_through_two_changes() {
    let first = std::env::var("BELAYDB_PATCH_SEED").map_or(0, |s| s.parse().unwrap());
    let count = std::env::var("BELAYDB_PATCH_RUNS").map_or(400, |s| s.parse().unwrap());
    let f = fixture();
    let (mut yes, mut no) = (0, 0);
    for seed in first..first + count {
        let run = std::panic::AssertUnwindSafe(|| one_random_run(&f, seed));
        let (y, n) = std::panic::catch_unwind(run).unwrap_or_else(|_| {
            panic!("failed with BELAYDB_PATCH_SEED={seed} BELAYDB_PATCH_RUNS=1")
        });
        yes += u64::from(y);
        no += u64::from(n);
    }
    // Both answers must occur often, or the test would prove nothing.
    assert!(
        count < 100 || (yes > count / 10 && no > count / 10),
        "{yes} {no}"
    );
}
