//! A step that says "not yet" and is executed again later (G18, D217).
#![allow(clippy::unwrap_used)]

mod common;

use std::time::Duration;

use belaydb_core::{
    EngineError, EngineResult, FailOutcome, Lease, NotYetSoFar, Outcome, ParkOutcome,
    PostponeOutcome, RetryPolicy, RunState, StepPos, WaitOutcome, step_idempotency_key,
};
use belaydb_storage::SqlParams;
use common::{Fixture, T0, at, fixture, json, wid};

const MINUTE: Duration = Duration::from_secs(60);

fn not_yet(f: &Fixture, lease: &Lease, step: impl Into<StepPos>) -> EngineResult<PostponeOutcome> {
    f.engine.postpone_step(lease, step, "look", MINUTE, None)
}

fn not_yet_within(f: &Fixture, lease: &Lease, minutes: u32) -> PostponeOutcome {
    let limit = Some((MINUTE * minutes, json("\"too late\"")));
    f.engine
        .postpone_step(lease, 0, "look", MINUTE, limit)
        .unwrap()
}

fn fail(f: &Fixture, lease: &Lease, max_attempts: u32) -> FailOutcome {
    let policy = RetryPolicy {
        max_attempts,
        initial_backoff: Duration::ZERO,
        max_backoff: Duration::ZERO,
    };
    f.engine
        .fail_step(lease, 0, "look", json("\"oops\""), &policy)
        .unwrap()
}

/// Say "not yet" and give the run back, as an SDK does.
fn park(f: &Fixture, lease: &Lease) {
    let parked = f.engine.park(lease, &[at(0)]).unwrap();
    assert!(matches!(parked, ParkOutcome::Parked { .. }), "{parked:?}");
}

#[test]
fn g18_a_parked_run_comes_back_when_the_step_is_due() {
    let f = fixture();
    let lease = f.running("w");
    assert_eq!(f.engine.postponed_until(&lease, 0).unwrap(), None);
    let until_ms = T0 + 60_000;
    assert_eq!(
        not_yet(&f, &lease, 0).unwrap(),
        PostponeOutcome::Postponed { until_ms }
    );
    // The lease is kept until the run is parked.
    assert_eq!(f.engine.postponed_until(&lease, 0).unwrap(), Some(until_ms));
    f.engine.renew(&lease).unwrap();
    park(&f, &lease);

    let f = f.reopen();
    let info = f.engine.get(&wid("w")).unwrap().unwrap();
    assert_eq!(info.state, RunState::Sleeping);
    assert_eq!(f.engine.next_wake_at().unwrap(), Some(until_ms));
    f.clock.advance(MINUTE - Duration::from_millis(1));
    assert!(f.claim().is_empty());
    f.clock.advance(Duration::from_millis(1));
    let lease = f.claim_only("w");
    assert_eq!(f.engine.lookup_step(&lease, 0, "look").unwrap(), None);
    assert_eq!(f.engine.postponed_until(&lease, 0).unwrap(), None);
    f.engine
        .record_step(&lease, 0, "look", Outcome::Ok(json("1")))
        .unwrap();
    f.finish(&lease, "1");
}

/// A message wakes the run early, for another branch. The step waits on.
#[test]
fn g18_an_early_wake_up_does_not_make_the_step_due() {
    let f = fixture();
    let lease = f.running("w");
    let (look, recv) = (StepPos::new("0", 0).unwrap(), StepPos::new("1", 0).unwrap());
    not_yet(&f, &lease, look.clone()).unwrap();
    let got = f.engine.recv(&lease, recv.clone(), "recv", "a", None);
    assert_eq!(got.unwrap(), WaitOutcome::Waiting { deadline_ms: None });
    let both = [look.clone(), recv.clone()];
    f.engine.park(&lease, &both).unwrap();
    f.advance(20);
    f.engine.send(&wid("w"), "a", json("7"), None).unwrap();

    let lease = f.claim_only("w");
    assert_eq!(
        f.engine.postponed_until(&lease, look.clone()).unwrap(),
        Some(T0 + 60_000)
    );
    let got = f.engine.recv(&lease, recv, "recv", "a", None).unwrap();
    assert_eq!(got, WaitOutcome::Done(Outcome::Ok(json("7"))));
    f.engine.park(&lease, std::slice::from_ref(&look)).unwrap();
    f.advance(40);
    let lease = f.claim_only("w");
    assert_eq!(f.engine.postponed_until(&lease, look).unwrap(), None);
}

/// The history doesn't grow, and the number of looks is kept.
#[test]
fn g18_a_thousand_looks_are_one_step() {
    let f = fixture();
    f.start("w");
    for look in 1..=1000 {
        let lease = f.claim_only("w");
        not_yet(&f, &lease, 0).unwrap();
        park(&f, &lease);
        let run = f.engine.inspect(&wid("w")).unwrap().unwrap();
        assert!(run.steps.is_empty() && run.retrying.is_empty());
        assert_eq!(run.waiting.len(), 1);
        assert!(!run.waiting[0].is_sleep);
        let so_far = NotYetSoFar {
            attempts: look,
            since_ms: T0,
        };
        assert_eq!(run.waiting[0].not_yet, Some(so_far));
        f.advance(60);
    }
    let lease = f.claim_only("w");
    f.engine
        .record_step(&lease, 0, "look", Outcome::Ok(json("1")))
        .unwrap();
    let run = f.engine.inspect(&wid("w")).unwrap().unwrap();
    assert!(run.waiting.is_empty());
    assert_eq!(run.steps.len(), 1);
    assert_eq!(run.steps[0].attempts, 1001);
    // It has one key, however often it was executed (G4).
    assert_eq!(step_idempotency_key(&wid("w"), lease.round, 0), "1:w:0");
}

#[test]
fn g18_retries_count_the_failures_since_the_last_not_yet() {
    let f = fixture();
    f.start("w");
    for _ in 0..5 {
        let lease = f.claim_only("w");
        let failed = fail(&f, &lease, 2);
        assert!(matches!(
            failed,
            FailOutcome::RetryScheduled { failures: 1, .. }
        ));
        // While it waits for its retry, it is listed once.
        let run = f.engine.inspect(&wid("w")).unwrap().unwrap();
        assert_eq!((run.retrying.len(), run.waiting.len()), (1, 0));
        let lease = f.claim_only("w");
        not_yet(&f, &lease, 0).unwrap();
        park(&f, &lease);
        f.advance(60);
    }
    let lease = f.claim_only("w");
    fail(&f, &lease, 2);
    let lease = f.claim_only("w");
    // Two in a row are too many. All twelve executions are counted.
    assert_eq!(fail(&f, &lease, 2), FailOutcome::GaveUp { attempts: 12 });
    let steps = f.engine.inspect(&wid("w")).unwrap().unwrap().steps;
    assert_eq!(steps[0].attempts, 12);
}

/// The time runs from the first "not yet", through failures and restarts, and
/// the last look is due at its end.
#[test]
fn g18_the_time_limit_counts_from_the_first_not_yet() {
    let f = fixture();
    let lease = f.running("w");
    f.advance(10); // before it said anything: doesn't count
    let start = T0 + 10_000;
    let until = |ms| PostponeOutcome::Postponed {
        until_ms: start + ms,
    };
    let limit = || Some((Duration::from_secs(90), json("\"too late\"")));
    let say = |f: &Fixture, lease: &Lease| {
        f.engine
            .postpone_step(lease, 0, "look", MINUTE, limit())
            .unwrap()
    };
    assert_eq!(say(&f, &lease), until(60_000));
    park(&f, &lease);
    let f = f.reopen();
    f.advance(60);
    let lease = f.claim_only("w");
    fail(&f, &lease, 9);
    let lease = f.claim_only("w");
    assert_eq!(say(&f, &lease), until(90_000));
    park(&f, &lease);
    f.advance(30);
    let lease = f.claim_only("w");
    assert_eq!(say(&f, &lease), PostponeOutcome::TimedOut { attempts: 4 });
    let error = Outcome::Err(json("\"too late\""));
    let found = f.engine.find_step(&lease, 0, "look").unwrap().unwrap();
    assert_eq!((found.outcome, found.attempts), (error, 4));
    // The run goes on with it.
    f.finish(&lease, "1");
}

/// Nobody looked for a long time. An answer that is there now still counts.
#[test]
fn g18_a_late_last_look_may_succeed() {
    let f = fixture();
    let lease = f.running("w");
    not_yet_within(&f, &lease, 2);
    park(&f, &lease);
    f.advance(3600);
    let lease = f.claim_only("w");
    assert_eq!(f.engine.postponed_until(&lease, 0).unwrap(), None);
    f.engine
        .record_step(&lease, 0, "look", Outcome::Ok(json("1")))
        .unwrap();
}

/// The limit is that of the latest call, so new code can extend a wait.
#[test]
fn g18_a_later_call_can_extend_the_time() {
    let f = fixture();
    let lease = f.running("w");
    not_yet_within(&f, &lease, 1);
    f.advance(20);
    f.engine.renew(&lease).unwrap();
    f.advance(25);
    let lease = f.engine.renew(&lease).unwrap();
    f.advance(15);
    let more = not_yet_within(&f, &lease, 3);
    let until_ms = T0 + 120_000;
    assert_eq!(more, PostponeOutcome::Postponed { until_ms });
}

/// With no time at all, the first "not yet" is the last.
#[test]
fn g18_a_limit_of_zero_ends_at_once() {
    let f = fixture();
    let lease = f.running("w");
    let ended = not_yet_within(&f, &lease, 0);
    assert_eq!(ended, PostponeOutcome::TimedOut { attempts: 1 });
}

#[test]
fn g6_g18_a_lost_lease_or_a_finished_step_refuses_it() {
    let f = fixture();
    let old = f.running("w");
    f.advance(31);
    let lease = f.claim_only("w");
    let refused = not_yet(&f, &old, 0);
    assert!(
        matches!(refused, Err(EngineError::LeaseLost { .. })),
        "{refused:?}"
    );
    f.engine
        .record_step(&lease, 0, "look", Outcome::Ok(json("1")))
        .unwrap();
    let refused = not_yet(&f, &lease, 0);
    assert!(
        matches!(refused, Err(EngineError::StepAlreadyRecorded { .. })),
        "{refused:?}"
    );
}

#[test]
fn g10_g18_another_step_at_its_place_is_a_divergence() {
    let f = fixture();
    let lease = f.running("w");
    not_yet(&f, &lease, 0).unwrap();
    let looked = f.engine.lookup_step(&lease, 0, "other").map(|_| ());
    let ran = f
        .engine
        .postpone_step(&lease, 0, "other", MINUTE, None)
        .map(|_| ());
    for got in [looked, ran] {
        assert!(
            matches!(got, Err(EngineError::Divergence { .. })),
            "{got:?}"
        );
    }
    // And the code was here before, for `patched` (G15).
    assert!(!f.engine.patched(&lease, 0, 0, "p").unwrap());
}

/// Same name, other kind of step: neither takes over the other's deadline.
#[test]
fn g18_a_sleep_of_the_same_name_is_another_wait() {
    let f = fixture();
    let lease = f.running("w");
    not_yet(&f, &lease, 0).unwrap();
    let second = Duration::from_secs(1);
    let sleep = f.engine.begin_sleep(&lease, 0, "look", second).unwrap();
    let deadline_ms = Some(T0 + 1_000);
    assert_eq!(sleep, WaitOutcome::Waiting { deadline_ms });
    assert_eq!(f.engine.postponed_until(&lease, 0).unwrap(), None);

    f.advance(5);
    not_yet(&f, &lease, 1).unwrap();
    f.engine.recv(&lease, 2, "look", "a", None).unwrap();
    not_yet(&f, &lease, 2).unwrap();
    f.engine.park(&lease, &[at(1), at(2)]).unwrap();
    // Not woken by the topic that the third step used to wait for.
    f.engine.send(&wid("w"), "a", json("1"), None).unwrap();
    assert!(f.claim().is_empty());
}

#[test]
fn g18_cancelling_and_new_rounds_end_the_wait() {
    let f = fixture();
    let lease = f.running("w");
    not_yet(&f, &lease, 0).unwrap();
    f.engine.continue_as_new(&lease, None).unwrap();
    // A worker still in the old round learns that it isn't in it any more.
    let stale = f.engine.postponed_until(&lease, 0);
    assert!(matches!(stale, Err(EngineError::LeaseLost { .. })));
    let lease = f.claim_only("w");
    assert_eq!(f.engine.postponed_until(&lease, 0).unwrap(), None);
    f.advance(5);
    // A new wait, whose time begins now.
    let until_ms = T0 + 65_000;
    let again = not_yet_within(&f, &lease, 1);
    assert_eq!(again, PostponeOutcome::Postponed { until_ms });
    park(&f, &lease);
    f.engine.cancel(&wid("w")).unwrap();
    f.advance(3600);
    assert!(f.claim().is_empty());
    let run = f.engine.inspect(&wid("w")).unwrap().unwrap();
    assert!(run.waiting.is_empty());
}

/// Saying "not yet" is progress: it doesn't add up to "loses its worker" (G4).
#[test]
fn g4_g18_a_not_yet_resets_the_recoveries() {
    let f = fixture();
    f.running("w");
    f.advance(31);
    let lease = f.claim_only("w");
    let recoveries = || f.engine.get(&wid("w")).unwrap().unwrap().recoveries;
    assert_eq!(recoveries(), 1);
    not_yet(&f, &lease, 0).unwrap();
    assert_eq!(recoveries(), 0);
}

/// After the time ran out and the run failed, retrying it waits anew.
#[test]
fn g7_g18_retrying_the_run_starts_the_wait_again() {
    let f = fixture();
    let lease = f.running("w");
    not_yet_within(&f, &lease, 0);
    f.engine
        .complete(&lease, Outcome::Err(json("\"too late\"")))
        .unwrap();
    f.advance(600);
    f.engine.retry_failed(&wid("w")).unwrap();
    let lease = f.claim_only("w");
    assert_eq!(f.engine.lookup_step(&lease, 0, "look").unwrap(), None);
    let until_ms = T0 + 660_000;
    let again = not_yet_within(&f, &lease, 1);
    assert_eq!(again, PostponeOutcome::Postponed { until_ms });
}

/// Its SQL is undone like that of a failed step, and the next look commits.
#[test]
fn g5_g18_a_transaction_step_can_say_it() {
    let f = fixture();
    let lease = f.running("w");
    let tx = f.engine.begin_step(&lease, 0, "look").unwrap();
    tx.execute(
        "CREATE TABLE seen (n INTEGER)",
        SqlParams::Positional(Vec::new()),
    )
    .unwrap();
    drop(tx);
    not_yet(&f, &lease, 0).unwrap();
    let tx = f.engine.begin_step(&lease, 0, "look").unwrap();
    // It would fail if the table were there.
    tx.execute(
        "CREATE TABLE seen (n INTEGER)",
        SqlParams::Positional(Vec::new()),
    )
    .unwrap();
    tx.commit(json("1")).unwrap();
    let step = f.engine.find_step(&lease, 0, "look").unwrap().unwrap();
    assert_eq!(step.attempts, 2);
}
