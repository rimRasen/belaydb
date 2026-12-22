//! G13: runs started by other runs, and waiting for a run's result.
#![allow(clippy::unwrap_used)]

mod common;

use std::time::Duration;

use belaydb_core::{
    CANCELLED_ENCODING, CHILD_CONFLICT_ENCODING, CHILD_ENCODING, ChildStart, EngineError, Lease,
    NOT_FOUND_ENCODING, Outcome, ParkOutcome, StepPos, TIMEOUT_ENCODING, WaitOutcome,
    WorkflowStatus,
};
use common::{Fixture, T0, at, fixture, ids, json, marker, wid};

fn child(id: Option<&str>) -> ChildStart {
    ChildStart {
        id: id.map(wid),
        name: "flow".into(),
        input: Some(json("{}")),
        queue: None,
    }
}

fn spawn(f: &Fixture, lease: &Lease, step: impl Into<StepPos>, id: Option<&str>) -> Outcome {
    f.engine
        .start_child(lease, step, "child", child(id))
        .unwrap()
}

fn started(id: &str) -> Outcome {
    Outcome::Ok(marker(CHILD_ENCODING, id))
}

fn wait(f: &Fixture, lease: &Lease, step: u32, target: &str) -> WaitOutcome {
    f.engine
        .wait_run(lease, step, "wait", &wid(target), None)
        .unwrap()
}

const FOREVER: WaitOutcome = WaitOutcome::Waiting { deadline_ms: None };

fn status(f: &Fixture, id: &str) -> WorkflowStatus {
    f.engine.get(&wid(id)).unwrap().unwrap().status
}

/// G13: one call starts one child. The checkpoint is there if and only if the
/// child is, and a replay finds both.
#[test]
fn g13_child_and_checkpoint_are_one() {
    let f = fixture();
    let lease = f.running("p");
    assert_eq!(spawn(&f, &lease, 0, None), started("p/0"));
    let f = f.reopen();
    let again = f.engine.start_child(&lease, 0, "child", child(None));
    assert!(matches!(
        again,
        Err(EngineError::StepAlreadyRecorded { .. })
    ));
    let info = f.engine.get(&wid("p/0")).unwrap().unwrap();
    assert_eq!(info.parent_id, Some(wid("p")));
    let recorded = f.engine.lookup_step(&wid("p"), 0, "child").unwrap();
    assert_eq!(recorded, Some(started("p/0")));

    // Refused as a whole: an unknown queue records no step either.
    let bad = ChildStart {
        queue: Some("nope".into()),
        ..child(None)
    };
    let refused = f.engine.start_child(&lease, 1, "child", bad);
    assert!(matches!(refused, Err(EngineError::QueueNotFound(_))));
    assert_eq!(f.engine.lookup_step(&wid("p"), 1, "child").unwrap(), None);
    assert_eq!(f.engine.get(&wid("p/1")).unwrap(), None);
}

/// Default IDs never collide between branches and grandchildren.
#[test]
fn default_child_ids_are_distinct() {
    let f = fixture();
    let p = f.running("p");
    assert_eq!(spawn(&f, &p, 1, None), started("p/1"));
    let c = f.claim_only("p/1");
    assert_eq!(spawn(&f, &c, 2, None), started("p/1/2"));
    let branch = StepPos::new("1", 2).unwrap();
    assert_eq!(spawn(&f, &p, branch, None), started("p/1-2"));
}

/// A given ID follows the rule of `start` (G2): the same run is attached to,
/// another one is an error that becomes part of the history.
#[test]
fn child_with_a_known_id() {
    let f = fixture();
    let p = f.running("p");
    f.start("x");
    assert_eq!(spawn(&f, &p, 0, Some("x")), started("x"));
    assert_eq!(f.engine.get(&wid("x")).unwrap().unwrap().parent_id, None);
    let other = ChildStart {
        input: Some(json("1")),
        ..child(Some("x"))
    };
    let conflict = f.engine.start_child(&p, 1, "child", other).unwrap();
    assert_eq!(conflict, Outcome::Err(marker(CHILD_CONFLICT_ENCODING, "x")));
    let own = f.engine.start_child(&p, 2, "child", child(Some("p")));
    assert!(matches!(own, Err(EngineError::InvalidArgument(_))));
    let own = f.engine.wait_run(&p, 2, "wait", &wid("p"), None);
    assert!(matches!(own, Err(EngineError::InvalidArgument(_))));
}

/// G13: however the child ends, the suspended parent is claimable at once,
/// not before, and gets exactly that result.
#[test]
fn g13_parent_gets_the_result_of_its_child() {
    let endings: [(&str, WaitOutcome); 3] = [
        ("ok", WaitOutcome::Done(Outcome::Ok(json("42")))),
        ("err", WaitOutcome::Done(Outcome::Err(json("\"no\"")))),
        (
            "cancel",
            WaitOutcome::Done(Outcome::Err(marker(CANCELLED_ENCODING, "p/0"))),
        ),
    ];
    for (ending, want) in endings {
        let f = fixture();
        let p = f.running("p");
        spawn(&f, &p, 0, None);
        assert_eq!(wait(&f, &p, 1, "p/0"), FOREVER);
        assert!(matches!(
            f.engine.park(&p, &[at(1)]),
            Ok(ParkOutcome::Parked { wake_at_ms: None })
        ));
        let f = f.reopen();
        let c = f.claim_only("p/0");
        match ending {
            "ok" => f.finish(&c, "42"),
            "err" => f.engine.complete(&c, Outcome::Err(json("\"no\""))).unwrap(),
            _ => f.engine.cancel(&wid("p/0")).unwrap(),
        }
        let f = f.reopen();
        let p = f.claim_only("p");
        assert_eq!(wait(&f, &p, 1, "p/0"), want, "{ending}");
    }
}

/// G13: a child that ends between `wait_run` and `park` is not missed, one
/// that ended before is seen at once, and a missing run is an error.
#[test]
fn g13_no_end_is_missed() {
    let f = fixture();
    let p = f.running("p");
    spawn(&f, &p, 0, None);
    let c = f.claim_only("p/0");
    assert_eq!(wait(&f, &p, 1, "p/0"), FOREVER);
    f.finish(&c, "42");
    assert_eq!(f.engine.park(&p, &[at(1)]).unwrap(), ParkOutcome::Ready);
    let result = WaitOutcome::Done(Outcome::Ok(json("42")));
    assert_eq!(wait(&f, &p, 1, "p/0"), result);
    assert_eq!(wait(&f, &p, 2, "p/0"), result);
    let missing = marker(NOT_FOUND_ENCODING, "nobody");
    assert_eq!(
        wait(&f, &p, 3, "nobody"),
        WaitOutcome::Done(Outcome::Err(missing))
    );
}

#[test]
fn waiting_for_a_run_can_time_out() {
    let f = fixture();
    let p = f.running("p");
    f.start("x");
    f.claim_only("x");
    let wait = |lease: &Lease| {
        let ten = Some(Duration::from_secs(10));
        f.engine.wait_run(lease, 0, "wait", &wid("x"), ten).unwrap()
    };
    let deadline_ms = Some(T0 + 10_000);
    assert_eq!(wait(&p), WaitOutcome::Waiting { deadline_ms });
    f.engine.park(&p, &[at(0)]).unwrap();
    f.advance(10);
    let p = f.claim_only("p");
    let timeout = marker(TIMEOUT_ENCODING, &(T0 + 10_000).to_string());
    assert_eq!(wait(&p), WaitOutcome::Done(Outcome::Err(timeout)));
}

/// G13: cancelling reaches unfinished children and grandchildren, fences
/// their workers, and stops at a child that had finished. Runs that were only
/// attached to are left alone.
#[test]
fn g13_cancel_reaches_unfinished_descendants() {
    let f = fixture();
    f.start("other");
    let _other = f.claim_only("other");
    let p = f.running("p");
    spawn(&f, &p, 0, None);
    spawn(&f, &p, 1, None);
    spawn(&f, &p, 2, Some("other"));
    let children = f.claim();
    assert_eq!(ids(&children), ["p/0", "p/1"]);
    spawn(&f, &children[0], 0, None);
    spawn(&f, &children[1], 0, None);
    f.finish(&children[1], "1");

    f.engine.cancel(&wid("p")).unwrap();
    for id in ["p", "p/0", "p/0/0"] {
        assert_eq!(status(&f, id), WorkflowStatus::Cancelled, "{id}");
    }
    assert_eq!(status(&f, "p/1"), WorkflowStatus::Completed);
    assert_eq!(status(&f, "p/1/0"), WorkflowStatus::Pending);
    assert_eq!(status(&f, "other"), WorkflowStatus::Pending);
    let late = f.engine.complete(&children[0], Outcome::Ok(json("1")));
    assert!(matches!(late, Err(EngineError::LeaseLost { .. })));
}

/// D143: a parent that completes or fails leaves its children running.
#[test]
fn finishing_a_parent_leaves_its_children() {
    let f = fixture();
    let p = f.running("p");
    spawn(&f, &p, 0, None);
    f.finish(&p, "1");
    assert_eq!(status(&f, "p/0"), WorkflowStatus::Pending);
    f.claim_only("p/0");
}

/// D142: retrying a parent that failed on its child waits for the child again.
#[test]
fn retry_failed_waits_for_the_child_again() {
    let f = fixture();
    let p = f.running("p");
    spawn(&f, &p, 0, None);
    let fail = |lease: &Lease| f.engine.complete(lease, Outcome::Err(json("1"))).unwrap();
    fail(&f.claim_only("p/0"));
    wait(&f, &p, 1, "p/0");
    fail(&p);
    f.engine.retry_failed(&wid("p/0")).unwrap();
    f.finish(&f.claim_only("p/0"), "42");
    f.engine.retry_failed(&wid("p")).unwrap();
    let p = f.claim_only("p");
    let result = WaitOutcome::Done(Outcome::Ok(json("42")));
    assert_eq!(wait(&f, &p, 1, "p/0"), result);
}
