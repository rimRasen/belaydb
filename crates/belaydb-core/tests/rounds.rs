//! `continue_as_new`: a run goes on in a fresh round (G17, D211).
#![allow(clippy::unwrap_used)]

mod common;

use std::time::Duration;

use belaydb_core::{
    ChildStart, EngineError, Outcome, StartOutcome, StepPos, WaitOutcome, WorkflowStatus,
    step_idempotency_key,
};
use common::{at, fixture, json, wid};

#[test]
fn g17_a_new_round_has_the_new_input_and_no_history() {
    let f = fixture();
    let lease = f.running("w");
    assert_eq!(lease.round, 1);
    let step = Outcome::Ok(json("1"));
    f.engine.record_step(&lease, 0, "a", step.clone()).unwrap();
    let branch = StepPos::new("0", 0).unwrap();
    f.engine.record_step(&lease, branch, "b", step).unwrap();
    assert!(f.engine.patched(&lease, at(1), 1, "p").unwrap());
    f.engine
        .continue_as_new(&lease, Some(json("\"next\"")))
        .unwrap();
    // The old lease is over (G6), and nothing of the round is left.
    let late = f
        .engine
        .record_step(&lease, 1, "late", Outcome::Ok(json("1")));
    assert!(
        matches!(late, Err(EngineError::LeaseLost { .. })),
        "{late:?}"
    );
    let f = f.reopen();
    assert!(f.engine.history(&wid("w")).unwrap().is_empty());
    let details = f.engine.inspect(&wid("w")).unwrap().unwrap();
    assert!(details.patches.is_empty());
    assert_eq!(
        (details.info.round, details.info.status),
        (2, WorkflowStatus::Pending)
    );
    let next = f.claim_only("w");
    assert_eq!((next.round, next.attempt), (2, lease.attempt + 1));
    assert_eq!(next.input, Some(json("\"next\"")));
    f.finish(&next, "7");
}

#[test]
fn g17_needs_the_lease_and_changes_nothing_without_it() {
    let f = fixture();
    let old = f.running("w");
    f.engine
        .record_step(&old, 0, "a", Outcome::Ok(json("1")))
        .unwrap();
    f.advance(3600);
    let new = f.claim_only("w");
    let refused = f.engine.continue_as_new(&old, None);
    assert!(
        matches!(refused, Err(EngineError::LeaseLost { .. })),
        "{refused:?}"
    );
    assert_eq!(f.engine.history(&wid("w")).unwrap().len(), 1);
    assert_eq!(new.round, 1);
}

#[test]
fn g4_steps_and_children_of_another_round_have_other_ids() {
    let f = fixture();
    let child = || ChildStart {
        id: None,
        name: "kid".into(),
        input: None,
        queue: None,
    };
    let first = f.running("w");
    f.engine.start_child(&first, 0, "kid", child()).unwrap();
    f.engine.continue_as_new(&first, None).unwrap();
    let claimed = f.claim();
    let second = claimed.iter().find(|l| l.workflow_id == wid("w")).unwrap();
    f.engine.start_child(second, 0, "kid", child()).unwrap();
    for id in ["w/0", "w/r2-0"] {
        assert!(f.engine.get(&wid(id)).unwrap().is_some(), "{id}");
    }
    let key = |round| step_idempotency_key(&wid("w"), round, 0);
    assert_eq!((key(1).as_str(), key(2).as_str()), ("1:w:0", "1:w:r2:0"));
    // Children of every round are still below the run (G13).
    f.engine.cancel(&wid("w")).unwrap();
    for id in ["w/0", "w/r2-0"] {
        let info = f.engine.get(&wid(id)).unwrap().unwrap();
        assert_eq!(info.status, WorkflowStatus::Cancelled, "{id}");
    }
}

#[test]
fn g2_starting_again_compares_with_the_input_of_the_first_round() {
    let f = fixture();
    for (id, input) in [("a", Some(json("1"))), ("b", None)] {
        f.engine
            .start_workflow(&wid(id), "flow", input.clone())
            .unwrap();
        for next in ["2", "3"] {
            let lease = f.claim_only(id);
            f.engine.continue_as_new(&lease, Some(json(next))).unwrap();
        }
        let same = |input| match f.engine.start_workflow(&wid(id), "flow", input).unwrap() {
            StartOutcome::AlreadyExists { same_input, .. } => same_input,
            StartOutcome::Started => panic!("started twice"),
        };
        assert!(same(input) && !same(Some(json("3"))), "{id}");
        let lease = f.claim_only(id);
        f.finish(&lease, "0");
    }
}

#[test]
fn g9_g13_unread_messages_and_waiting_parents_stay() {
    let f = fixture();
    let parent = f.running("parent");
    let run = f.running("w");
    let hour = Some(Duration::from_secs(3600));
    let waits = f
        .engine
        .wait_run(&parent, 0, "wait", &wid("w"), hour)
        .unwrap();
    assert!(matches!(waits, WaitOutcome::Waiting { .. }));
    f.engine.park(&parent, &[at(0)]).unwrap();
    f.engine.send(&wid("w"), "t", json("5"), None).unwrap();
    f.engine.continue_as_new(&run, None).unwrap();
    // The parent doesn't wake: the run it waits for has not ended.
    let run = f.claim_only("w");
    let got = f.engine.recv(&run, 0, "recv", "t", hour).unwrap();
    assert!(matches!(got, WaitOutcome::Done(Outcome::Ok(p)) if p == json("5")));
    f.finish(&run, "9");
    let parent = f.claim_only("parent");
    let got = f
        .engine
        .wait_run(&parent, 0, "wait", &wid("w"), hour)
        .unwrap();
    assert!(matches!(got, WaitOutcome::Done(Outcome::Ok(p)) if p == json("9")));
}

/// A worker that stalled in round 1 replays on after another one went on to
/// round 2. The step at the same position there is not the one it asks for.
#[test]
fn g10_a_stale_worker_never_gets_a_result_of_a_later_round() {
    let f = fixture();
    let old = f.running("w");
    assert_eq!(f.engine.lookup_step(&old, 0, "a").unwrap(), None);
    f.advance(3600);
    let new = f.claim_only("w");
    f.engine.continue_as_new(&new, None).unwrap();
    let second = f.claim_only("w");
    let two = Outcome::Ok(json("2"));
    for step in [0, 1] {
        f.engine
            .record_step(&second, step, "a", two.clone())
            .unwrap();
    }
    let lost = |e: EngineError| assert!(matches!(e, EngineError::LeaseLost { .. }), "{e}");
    lost(f.engine.lookup_step(&old, 0, "a").unwrap_err());
    lost(f.engine.lookup_step(&old, 7, "a").unwrap_err());
    lost(f.engine.recorded_from(&old, 0).unwrap_err());
    // In the same round, a lost lease may still read (G3).
    assert_eq!(
        f.engine.lookup_step(&second, 0, "a").unwrap(),
        Some(two.clone())
    );
    // Asking by ID means the round the run is in now.
    assert_eq!(f.engine.lookup_step(&wid("w"), 0, "a").unwrap(), Some(two));
}

/// A wait that its code gave up, as a race of two waits does. In the next round
/// another step may stand in its place.
#[test]
fn g10_a_wait_of_the_round_before_is_forgotten() {
    let f = fixture();
    let lease = f.running("w");
    f.engine.recv(&lease, 0, "recv:a", "a", None).unwrap();
    let details = f.engine.inspect(&wid("w")).unwrap().unwrap();
    assert_eq!(details.waiting.len(), 1);
    f.engine.continue_as_new(&lease, None).unwrap();
    let details = f.engine.inspect(&wid("w")).unwrap().unwrap();
    assert!(details.waiting.is_empty());
    let next = f.claim_only("w");
    f.engine
        .record_step(&next, 0, "other", Outcome::Ok(json("1")))
        .unwrap();
}
