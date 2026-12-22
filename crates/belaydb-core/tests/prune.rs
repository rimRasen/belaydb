//! G14: deleting finished runs.
#![allow(clippy::unwrap_used)]

mod common;

use std::time::Duration;

use belaydb_core::{
    CHILD_ENCODING, ChildStart, Lease, Outcome, PruneFilter, QueueLimits, RateLimit, StartOutcome,
    WaitOutcome,
};
use common::{Fixture, fixture, json, marker, wid};

const HOUR: u64 = 3600;

/// Prune everything that ended an hour ago; how many runs went.
fn prune(f: &Fixture, failed: bool) -> u64 {
    let filter = PruneFilter {
        older_than: Duration::from_secs(HOUR),
        failed,
    };
    let before = left(f);
    let counted = f.engine.prunable(&filter).unwrap();
    assert_eq!(left(f), before, "counting deletes nothing");
    let mut runs = 0;
    loop {
        let pruned = f.engine.prune(&filter).unwrap();
        runs += pruned.runs;
        if !pruned.more {
            assert_eq!(runs, counted);
            return runs;
        }
    }
}

fn left(f: &Fixture) -> Vec<String> {
    let mut ids: Vec<String> = f
        .engine
        .run_ids(&belaydb_core::RunFilter {
            state: None,
            name: None,
            limit: usize::MAX,
        })
        .unwrap()
        .iter()
        .map(ToString::to_string)
        .collect();
    ids.sort();
    ids
}

fn fail(f: &Fixture, lease: &Lease) {
    let error = Outcome::Err(json("\"no\""));
    f.engine.complete(lease, error).unwrap();
}

fn spawn(f: &Fixture, parent: &Lease, step: u32, id: &str) {
    let child = ChildStart {
        id: Some(wid(id)),
        name: "flow".into(),
        input: Some(json("{}")),
        queue: None,
    };
    let started = f.engine.start_child(parent, step, "child", child).unwrap();
    assert_eq!(started, Outcome::Ok(marker(CHILD_ENCODING, id)));
}

/// Rows of all tables that belong to runs.
fn rows(f: &Fixture) -> i64 {
    f.engine
        .store()
        .read(|c| {
            Ok(c.query_row(
                "SELECT (SELECT count(*) FROM steps) + (SELECT count(*) FROM messages)
                      + (SELECT count(*) FROM waits)
                      + (SELECT count(*) FROM step_failures)",
                [],
                |r| r.get(0),
            )?)
        })
        .unwrap()
}

/// G14: only what ended long enough ago, completely, and it stays deleted.
#[test]
fn g14_only_finished_and_old_runs_go() {
    let f = fixture();
    let old = f.running("old");
    f.engine
        .record_step(&old, 0, "s", Outcome::Ok(json("1")))
        .unwrap();
    f.engine
        .send(&wid("old"), "t", json("1"), Some("key"))
        .unwrap();
    f.finish(&old, "1");
    let failed = f.running("failed");
    fail(&f, &failed);
    f.start("cancelled");
    f.engine.cancel(&wid("cancelled")).unwrap();
    f.start("waiting");
    f.advance(HOUR - 1);
    assert_eq!(prune(&f, true), 0);
    let young = f.claim_only("waiting");
    f.start("new");
    f.finish(&young, "1");
    f.advance(1);

    assert_eq!(prune(&f, false), 2);
    assert_eq!(left(&f), ["failed", "new", "waiting"]);
    assert_eq!(rows(&f), 0);
    let f = f.reopen();
    assert_eq!(prune(&f, true), 1);
    assert_eq!(left(&f), ["new", "waiting"]);

    // The ID is free again (D189), and nothing of the old run is left in it.
    f.start("old");
    let info = f.engine.get(&wid("old")).unwrap().unwrap();
    assert_eq!(info.attempt, 0);
    assert_eq!(f.engine.history(&wid("old")).unwrap(), []);
}

/// G14: a child goes with its parent, never before, and the parent not before
/// its last descendant.
#[test]
fn g14_families_go_together() {
    let f = fixture();
    let p = f.running("p");
    spawn(&f, &p, 0, "c");
    let c = f.claim_only("c");
    spawn(&f, &c, 0, "g");
    f.finish(&c, "2");
    f.advance(2 * HOUR);
    assert_eq!(prune(&f, true), 0, "p may still ask for the result");

    let p = f.claim().into_iter().find(|l| l.workflow_id == wid("p"));
    f.finish(&p.unwrap(), "1");
    f.advance(2 * HOUR);
    assert_eq!(prune(&f, true), 0, "g has not finished");
    let g = f.claim().into_iter().find(|l| l.workflow_id == wid("g"));
    fail(&f, &g.unwrap());
    f.advance(HOUR - 1);
    assert_eq!(prune(&f, true), 0, "g has just finished");
    f.advance(1);
    assert_eq!(prune(&f, false), 0, "g has failed");
    assert_eq!(prune(&f, true), 3);
    assert_eq!(left(&f), [""; 0]);
}

/// G14: a run that somebody else waits for, or has as a child that it did not
/// start itself, is kept until that run can't ask any more.
#[test]
fn g14_results_that_are_needed_stay() {
    let f = fixture();
    let shared = f.running("shared");
    let p = f.running("p");
    spawn(&f, &p, 0, "shared"); // exists: counts as its child
    f.finish(&shared, "7");
    f.advance(2 * HOUR);
    assert_eq!(prune(&f, true), 0);
    let p = f.claim_only("p");
    let got = f.engine.wait_run(&p, 1, "wait", &wid("shared"), None);
    assert_eq!(got.unwrap(), WaitOutcome::Done(Outcome::Ok(json("7"))));
    fail(&f, &p); // may be retried, and then ask again
    f.advance(2 * HOUR);
    assert_eq!(prune(&f, false), 0);
    // First p, which is what keeps the other one.
    assert_eq!(prune(&f, true) + prune(&f, true), 2);
}

/// G14: a run that waits for another one finds its result.
#[test]
fn g14_a_waiting_run_gets_its_result() {
    let f = fixture();
    let target = f.running("target");
    let w = f.running("w");
    let wait = |lease: &Lease| f.engine.wait_run(lease, 0, "wait", &wid("target"), None);
    assert!(matches!(wait(&w).unwrap(), WaitOutcome::Waiting { .. }));
    f.engine.park(&w, &[common::at(0)]).unwrap();
    f.finish(&target, "7");
    f.advance(2 * HOUR);
    assert_eq!(prune(&f, true), 0);
    let w = f.claim_only("w");
    assert_eq!(wait(&w).unwrap(), WaitOutcome::Done(Outcome::Ok(json("7"))));
    assert_eq!(prune(&f, true), 1);
}

/// G12, G14: a deleted run would no longer count for the rate limit.
#[test]
fn g14_starts_that_count_for_a_rate_stay() {
    let f = fixture();
    let limits = QueueLimits {
        max_running: None,
        rate: Some(RateLimit {
            limit: 1,
            period: Duration::from_secs(5 * HOUR),
        }),
    };
    f.engine.set_queue("q", limits).unwrap();
    for id in ["a", "b"] {
        let started = f.engine.start_in_queue(&wid(id), "flow", None, "q");
        assert_eq!(started.unwrap(), StartOutcome::Started);
        f.advance(1);
    }
    f.finish(&f.claim_only("a"), "1");
    f.advance(2 * HOUR);
    assert_eq!(prune(&f, true), 0);
    assert_eq!(f.claim(), []);
    f.advance(3 * HOUR);
    assert_eq!(prune(&f, true), 1);
    f.claim_only("b");
}

/// D190: more than one batch, by number of runs and by their size.
#[test]
fn g14_batches() {
    let f = fixture();
    for i in 0..230 {
        let lease = f.running(&format!("run-{i}"));
        if i < 3 {
            for step in 0..1500 {
                let one = Outcome::Ok(json("1"));
                f.engine.record_step(&lease, step, "s", one).unwrap();
            }
        }
        f.finish(&lease, "1");
    }
    f.advance(HOUR);
    let filter = PruneFilter {
        older_than: Duration::from_secs(HOUR),
        failed: false,
    };
    let mut sizes = Vec::new();
    loop {
        let pruned = f.engine.prune(&filter).unwrap();
        sizes.push(pruned.runs);
        if !pruned.more {
            break;
        }
    }
    assert_eq!(sizes, [2, 100, 100, 28]);
    assert_eq!((left(&f).len(), rows(&f)), (0, 0));
}

/// G14: a run that is retried at the same moment is either deleted before, and
/// the retry says so, or kept.
#[test]
fn g14_a_retry_wins_or_loses_cleanly() {
    let f = fixture();
    let filter = PruneFilter {
        older_than: Duration::ZERO,
        failed: true,
    };
    for i in 0..300 {
        let id = format!("run-{i}");
        fail(&f, &f.running(&id));
        let start = std::sync::Barrier::new(2);
        let retried = std::thread::scope(|s| {
            let retry = s.spawn(|| {
                start.wait();
                f.engine.retry_failed(&wid(&id)).is_ok()
            });
            start.wait();
            f.engine.prune(&filter).unwrap();
            retry.join().unwrap()
        });
        assert_eq!(left(&f).contains(&id), retried, "{id}");
        if retried {
            f.engine.cancel(&wid(&id)).unwrap();
            prune_now(&f, &filter);
        }
    }
}

fn prune_now(f: &Fixture, filter: &PruneFilter) {
    while f.engine.prune(filter).unwrap().more {}
}
