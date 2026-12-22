//! Limits that keep one bad run, step or payload from harming the rest:
//! recovery attempts, payload size, and divergence found before user code runs.

#![allow(clippy::unwrap_used, missing_docs)]

use std::sync::Arc;
use std::time::Duration;

use belaydb_core::{
    Engine, EngineConfig, EngineError, Lease, ManualClock, Outcome, Payload,
    RECOVERY_LIMIT_ENCODING, RetryPolicy, StepCall, StepPos, WorkerId, WorkflowId, WorkflowStatus,
};
use belaydb_storage::{Store, StoreConfig};

const LEASE: Duration = Duration::from_secs(30);

struct Fixture {
    clock: Arc<ManualClock>,
    engine: Engine,
    // Last, so that the database is closed before its folder is deleted.
    _dir: tempfile::TempDir,
}

fn fixture_with(config: EngineConfig) -> Fixture {
    let dir = tempfile::tempdir().unwrap();
    let clock = Arc::new(ManualClock::new(1_767_225_600_000));
    let store = Arc::new(Store::open(StoreConfig::new(dir.path().join("e.db"))).unwrap());
    let engine = Engine::new(store, clock.clone(), config);
    Fixture {
        _dir: dir,
        clock,
        engine,
    }
}

fn fixture() -> Fixture {
    fixture_with(EngineConfig::default())
}

fn wid(s: &str) -> WorkflowId {
    WorkflowId::new(s).unwrap()
}

fn json(s: impl Into<Vec<u8>>) -> Payload {
    Payload::new(s, "json").unwrap()
}

fn claim(f: &Fixture) -> Option<Lease> {
    let w = WorkerId::new("w").unwrap();
    f.engine.claim(&w, 1).unwrap().pop()
}

/// Claim, then let the lease run out, as when the worker process dies.
/// False once the run is no longer handed out.
fn claim_and_crash(f: &Fixture) -> bool {
    let claimed = claim(f).is_some();
    f.clock.advance(LEASE);
    claimed
}

/// A step that kills its process reports nothing, so its retry budget is
/// never used. Without a limit on recoveries it would crash workers forever.
#[test]
fn a_run_that_keeps_killing_its_worker_is_given_up() {
    let f = fixture();
    f.engine
        .start_workflow(&wid("poison"), "flow", None)
        .unwrap();
    let mut claims = 0;
    let given_up = loop {
        let worker = WorkerId::new("w").unwrap();
        let claimed = f.engine.claim_reporting(&worker, 1).unwrap();
        if claimed.leases.is_empty() {
            break claimed.given_up;
        }
        assert_eq!(claimed.given_up, []);
        claims += 1;
        assert!(claims < 200, "still being claimed after {claims} crashes");
        f.clock.advance(LEASE);
    };
    // Reported once, by the claim that did it.
    assert_eq!(given_up, [(wid("poison"), "flow".to_owned())]);
    let info = f.engine.get(&wid("poison")).unwrap().unwrap();
    assert_eq!(info.status, WorkflowStatus::Failed);
    assert!(matches!(info.outcome, Some(Outcome::Err(_))));
}

/// G10: the same step with other arguments must not get the recorded outcome.
/// Without a fingerprint on either side there is nothing to compare.
#[test]
fn g10_outcome_is_not_returned_for_other_arguments() {
    let f = fixture();
    let id = wid("wf");
    f.engine.start_workflow(&id, "flow", None).unwrap();
    let lease = claim(&f).unwrap();
    let call = |print: &'static [u8]| StepCall::new("s", Some(print));
    let ok = Outcome::Ok(json("1"));
    f.engine
        .record_step(&lease, 0, call(b"a"), ok.clone())
        .unwrap();
    f.engine.record_step(&lease, 1, "s", ok.clone()).unwrap();
    let find = |step: u32, call: StepCall<'static>| f.engine.lookup_step(&id, step, call);
    assert_eq!(find(0, call(b"a")).unwrap(), Some(ok.clone()));
    assert!(matches!(
        find(0, call(b"b")),
        Err(EngineError::ArgumentsChanged { .. })
    ));
    assert_eq!(find(0, "s".into()).unwrap(), Some(ok.clone()));
    assert_eq!(find(1, call(b"b")).unwrap(), Some(ok));
    // Another name is reported as that, whatever the arguments.
    assert!(matches!(
        find(0, StepCall::new("t", Some(b"a"))),
        Err(EngineError::Divergence { .. })
    ));

    // A failure is an outcome too, once it is final. Before that, corrected
    // arguments are welcome.
    let policy = RetryPolicy {
        max_attempts: 2,
        initial_backoff: Duration::ZERO,
        max_backoff: Duration::ZERO,
    };
    f.engine
        .fail_step(&lease, 2, call(b"a"), json("1"), &policy)
        .unwrap();
    assert_eq!(find(2, call(b"b")).unwrap(), None);
    let lease = claim(&f).unwrap();
    f.engine
        .fail_step(&lease, 2, call(b"b"), json("2"), &policy)
        .unwrap();
    assert!(find(2, call(b"b")).unwrap().is_some());
    assert!(find(2, call(b"a")).is_err());

    for bad in [&[][..], &[0; 65]] {
        let step = StepCall::new("s", Some(bad));
        let got = f
            .engine
            .record_step(&lease, 3, step, Outcome::Ok(json("1")));
        assert!(matches!(got, Err(EngineError::InvalidArgument(_))));
    }
}

/// G10: a step waiting for its retry already has a name in the history. The
/// lookup must report a different name there *before* the SDK runs the step,
/// or the wrong step's side effects happen first.
#[test]
fn g10_lookup_detects_divergence_at_a_step_waiting_for_retry() {
    let f = fixture();
    let id = wid("wf");
    f.engine.start_workflow(&id, "flow", None).unwrap();
    let lease = claim(&f).unwrap();
    let policy = RetryPolicy {
        max_attempts: 3,
        initial_backoff: Duration::ZERO,
        max_backoff: Duration::ZERO,
    };
    f.engine
        .fail_step(&lease, 0, "charge", json("\"boom\""), &policy)
        .unwrap();
    assert!(f.engine.lookup_step(&id, 0, "charge").unwrap().is_none());
    assert!(matches!(
        f.engine.lookup_step(&id, 0, "refund"),
        Err(EngineError::Divergence { .. })
    ));
}

/// Payloads above the limit (2 MiB by default) are refused wherever one can
/// enter the database, and nothing is recorded.
#[test]
fn oversized_payloads_are_refused_everywhere() {
    let f = fixture();
    let limit = 2 * 1024 * 1024;
    let ok = || json(vec![b'1'; limit]);
    let big = || json(vec![b'1'; limit + 1]);
    let id = wid("wf");
    assert!(f.engine.start_workflow(&id, "flow", Some(big())).is_err());
    assert!(f.engine.get(&id).unwrap().is_none());
    f.engine.start_workflow(&id, "flow", Some(ok())).unwrap();
    let lease = claim(&f).unwrap();
    let e = &f.engine;
    assert!(e.record_step(&lease, 0, "s", Outcome::Ok(big())).is_err());
    assert!(
        e.fail_step(&lease, 0, "s", big(), &RetryPolicy::no_retry())
            .is_err()
    );
    assert!(e.complete(&lease, Outcome::Ok(big())).is_err());
    assert!(e.history(&id).unwrap().is_empty());
    e.record_step(&lease, 0, "s", Outcome::Ok(ok())).unwrap();
    e.complete(&lease, Outcome::Ok(ok())).unwrap();
}

/// Progress resets the count: only crashes in a row without a finished step,
/// sleep or reported failure count towards the limit.
#[test]
fn recoveries_are_counted_since_the_last_progress() {
    let f = fixture_with(EngineConfig {
        max_recoveries: 3,
        ..EngineConfig::default()
    });
    let id = wid("wf");
    f.engine.start_workflow(&id, "flow", None).unwrap();
    for step in 0..5 {
        for _ in 0..3 {
            assert!(claim_and_crash(&f));
        }
        let lease = claim(&f).expect("the third recovery is still allowed");
        f.engine
            .record_step(&lease, step, "s", Outcome::Ok(json("1")))
            .unwrap();
        // Handing the run back is neither progress nor a crash.
        f.engine.release(&lease).unwrap();
    }
    // First claim (free) + 3 recoveries, then the run is given up.
    assert_eq!((0..9).take_while(|_| claim_and_crash(&f)).count(), 4);
    match f.engine.get(&id).unwrap().unwrap().outcome {
        Some(Outcome::Err(p)) => {
            assert_eq!(p.encoding, RECOVERY_LIMIT_ENCODING);
            assert_eq!(p.bytes, b"3");
        }
        other => panic!("{other:?}"),
    }
}

/// G7: only an explicit retry leaves a terminal state, and only `failed`.
/// Finished steps are kept; the failure that ended the run is not.
#[test]
fn g7_retry_failed_continues_where_the_run_failed() {
    let f = fixture();
    let id = wid("wf");
    let e = &f.engine;
    assert!(matches!(e.retry_failed(&id), Err(EngineError::NotFound(_))));
    e.start_workflow(&id, "flow", None).unwrap();
    assert!(matches!(
        e.retry_failed(&id),
        Err(EngineError::NotFailed { .. })
    ));
    let old = claim(&f).unwrap();
    let step = |n, name, o| e.record_step(&old, n, name, o).unwrap();
    step(0, "a", Outcome::Ok(json("1")));
    step(1, "handled", Outcome::Err(json("2")));
    step(2, "b", Outcome::Ok(json("3")));
    step(3, "fatal", Outcome::Err(json("4")));
    e.complete(&old, Outcome::Err(json("5"))).unwrap();

    e.retry_failed(&id).unwrap();
    let info = e.get(&id).unwrap().unwrap();
    assert_eq!((info.status, info.outcome), (WorkflowStatus::Pending, None));
    let names: Vec<_> = e.history(&id).unwrap().into_iter().map(|s| s.1).collect();
    assert_eq!(names, ["a", "handled", "b"]);
    // G6: the lease from before cannot write again.
    assert!(matches!(
        e.record_step(&old, 3, "fatal", Outcome::Ok(json("1"))),
        Err(EngineError::LeaseLost { .. })
    ));
    let lease = claim(&f).unwrap();
    e.record_step(&lease, 3, "fatal", Outcome::Ok(json("6")))
        .unwrap();
    e.complete(&lease, Outcome::Ok(json("7"))).unwrap();
    assert!(matches!(
        e.retry_failed(&id),
        Err(EngineError::NotFailed { .. })
    ));
}

/// G10: finds recorded steps the code no longer calls, per branch.
#[test]
fn g10_recorded_from_finds_steps_beyond_an_index() {
    let f = fixture();
    let id = wid("wf");
    f.engine.start_workflow(&id, "flow", None).unwrap();
    let lease = claim(&f).unwrap();
    let branch = |i| StepPos::new("0", i).unwrap();
    let ok = || Outcome::Ok(json("1"));
    f.engine.record_step(&lease, 0, "a", ok()).unwrap();
    f.engine.record_step(&lease, 1, "b", ok()).unwrap();
    f.engine.record_step(&lease, branch(5), "c", ok()).unwrap();
    let from = |p: StepPos| f.engine.recorded_from(&id, p).unwrap();
    assert_eq!(from(1.into()), Some((1.into(), "b".to_owned())));
    assert_eq!(from(2.into()), None);
    assert_eq!(from(branch(0)), Some((branch(5), "c".to_owned())));
}
