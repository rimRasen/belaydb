//! Engine state-machine tests: one scenario per guarantee, then a
//! model-based property test comparing the engine with a reference model.

#![allow(clippy::unwrap_used, missing_docs)]

use std::sync::Arc;
use std::time::Duration;

use belaydb_core::{
    Engine, EngineConfig, EngineError, FailOutcome, Lease, ManualClock, Outcome, Payload,
    RetryPolicy, SleepOutcome, SplitMix64, StartOutcome, StepCall, StepPos, WorkerId, WorkflowId,
    WorkflowStatus,
};
use belaydb_storage::rusqlite::params;
use belaydb_storage::{Store, StoreConfig};

const T0: u64 = 1_767_225_600_000; // 2026-01-01T00:00:00Z
const LEASE: Duration = Duration::from_secs(30);

struct Fixture {
    path: std::path::PathBuf,
    clock: Arc<ManualClock>,
    engine: Engine,
    // Last, so that the database is closed before its folder is deleted.
    _dir: tempfile::TempDir,
}

fn fixture() -> Fixture {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("engine.db");
    let clock = Arc::new(ManualClock::new(T0));
    let engine = engine_at(&path, &clock);
    Fixture {
        _dir: dir,
        path,
        clock,
        engine,
    }
}

/// Low enough for the model-based test to reach it often.
const MAX_RECOVERIES: u32 = 2;

fn engine_at(path: &std::path::Path, clock: &Arc<ManualClock>) -> Engine {
    let store = Arc::new(Store::open(StoreConfig::new(path)).unwrap());
    Engine::new(
        store,
        clock.clone(),
        EngineConfig {
            lease_duration: LEASE,
            max_recoveries: MAX_RECOVERIES,
            ..EngineConfig::default()
        },
    )
}

fn wid(s: &str) -> WorkflowId {
    WorkflowId::new(s).unwrap()
}

fn worker(s: &str) -> WorkerId {
    WorkerId::new(s).unwrap()
}

fn json(s: &str) -> Payload {
    Payload::new(s.as_bytes(), "json").unwrap()
}

fn claim_one(f: &Fixture, w: &str) -> Lease {
    let mut leases = f.engine.claim(&worker(w), 1).unwrap();
    assert_eq!(leases.len(), 1, "expected a claim for {w}");
    leases.remove(0)
}

/// G1, G2: a started run survives reopening; starting it again changes nothing.
#[test]
fn g1_g2_start_is_durable_and_idempotent() {
    let f = fixture();
    let id = wid("order-1");
    assert_eq!(
        f.engine
            .start_workflow(&id, "charge", Some(json("{\"amount\":5}")))
            .unwrap(),
        StartOutcome::Started
    );
    assert_eq!(
        f.engine.start_workflow(&id, "refund", None).unwrap(),
        StartOutcome::AlreadyExists {
            name: "charge".into(),
            status: WorkflowStatus::Pending,
            same_input: false,
        }
    );
    assert!(matches!(
        f.engine
            .start_workflow(&id, "charge", Some(json("{\"amount\":5}")))
            .unwrap(),
        StartOutcome::AlreadyExists {
            same_input: true,
            ..
        }
    ));
    drop(f.engine);
    let engine = engine_at(&f.path, &f.clock);
    let info = engine.get(&id).unwrap().unwrap();
    assert_eq!(info.name, "charge");
    assert_eq!(info.status, WorkflowStatus::Pending);
    assert_eq!(engine.list(None, 10).unwrap().len(), 1);
}

/// G2 as a race: four engines with their own connections to one file start the
/// same IDs at the same moment. Exactly one of them is told that it started
/// the run, and its input is the one that is stored.
#[test]
fn g2_only_one_of_several_racing_starts_wins() {
    const RUNS: usize = 100;
    let f = fixture();
    let engines: Vec<Engine> = (0..4).map(|_| engine_at(&f.path, &f.clock)).collect();
    let barrier = std::sync::Barrier::new(engines.len());
    // For each engine, the runs that it was told it started.
    let won: Vec<Vec<usize>> = std::thread::scope(|scope| {
        let starters: Vec<_> = engines
            .iter()
            .enumerate()
            .map(|(who, engine)| {
                let barrier = &barrier;
                scope.spawn(move || {
                    let start = |run: usize| {
                        barrier.wait();
                        let input = Some(json(&who.to_string()));
                        let id = wid(&format!("order-{run}"));
                        engine.start_workflow(&id, "charge", input).unwrap()
                            == StartOutcome::Started
                    };
                    (0..RUNS).filter(|run| start(*run)).collect()
                })
            })
            .collect();
        starters.into_iter().map(|t| t.join().unwrap()).collect()
    });
    let mut starters = vec![Vec::new(); RUNS];
    for (who, runs) in won.iter().enumerate() {
        runs.iter().for_each(|run| starters[*run].push(who));
    }
    for (run, who) in starters.iter().enumerate() {
        assert_eq!(who.len(), 1, "order-{run} was started by {who:?}");
        let id = wid(&format!("order-{run}"));
        let stored = f.engine.inspect(&id).unwrap().unwrap();
        assert_eq!(stored.input, Some(json(&who[0].to_string())), "order-{run}");
    }
    assert_eq!(f.engine.list(None, usize::MAX).unwrap().len(), RUNS);
    // Else it was no race.
    assert!(won.iter().filter(|runs| !runs.is_empty()).count() > 1);
}

/// G3, G10: the same index in different branches is a different step, for
/// checkpoints, failure counts and sleeps, also after reopening; history
/// lists branches in numeric order.
#[test]
fn g3_g10_branches_have_their_own_positions() {
    let f = fixture();
    let id = wid("wf");
    let at = |branch: &str, index: u32| StepPos::new(branch, index).unwrap();
    f.engine.start_workflow(&id, "flow", None).unwrap();
    let a = claim_one(&f, "a");
    for branch in ["10", "2", "", "2.0"] {
        f.engine
            .record_step(
                &a,
                at(branch, 0),
                "s",
                Outcome::Ok(json(&format!("{branch:?}"))),
            )
            .unwrap();
    }
    let policy = RetryPolicy {
        max_attempts: 2,
        initial_backoff: Duration::ZERO,
        max_backoff: Duration::ZERO,
    };
    assert!(matches!(
        f.engine
            .fail_step(&a, at("2", 1), "s", json("1"), &policy)
            .unwrap(),
        FailOutcome::RetryScheduled { failures: 1, .. }
    ));
    // Another branch's failure at the same index has its own budget.
    let a = claim_one(&f, "a");
    assert!(matches!(
        f.engine
            .fail_step(&a, at("10", 1), "s", json("1"), &policy)
            .unwrap(),
        FailOutcome::RetryScheduled { failures: 1, .. }
    ));
    let a = claim_one(&f, "a");
    f.engine
        .sleep(&a, at("2.0", 1), "nap", Duration::from_secs(1))
        .unwrap();

    drop(f.engine);
    let engine = engine_at(&f.path, &f.clock);
    let order: Vec<String> = engine
        .history(&id)
        .unwrap()
        .iter()
        .map(|(p, _, _)| p.to_string())
        .collect();
    assert_eq!(order, ["0", "2/0", "2.0/0", "2.0/1", "10/0"]);
    for branch in ["10", "2", "", "2.0"] {
        assert_eq!(
            engine.lookup_step(&id, at(branch, 0), "s").unwrap(),
            Some(Outcome::Ok(json(&format!("{branch:?}"))))
        );
    }
    assert_eq!(engine.lookup_step(&id, at("3", 0), "s").unwrap(), None);
}

/// G3: once recorded, a checkpoint is returned byte-for-byte and can never
/// be recorded again, even after reopening.
#[test]
fn g3_checkpoint_is_returned_and_never_rerecorded() {
    let f = fixture();
    let id = wid("wf");
    f.engine.start_workflow(&id, "flow", None).unwrap();
    let lease = claim_one(&f, "w1");

    assert_eq!(f.engine.lookup_step(&id, 0, "fetch").unwrap(), None);
    let bytes = vec![0u8, 255, 10, 13, 0];
    let out = Outcome::Ok(Payload::new(bytes.clone(), "raw").unwrap());
    f.engine
        .record_step(&lease, 0, "fetch", out.clone())
        .unwrap();

    assert_eq!(
        f.engine.lookup_step(&id, 0, "fetch").unwrap(),
        Some(out.clone())
    );
    assert!(matches!(
        f.engine.record_step(&lease, 0, "fetch", out.clone()),
        Err(EngineError::StepAlreadyRecorded { step, .. }) if step == StepPos::from(0)
    ));

    // Empty payloads and error outcomes round-trip too.
    let err = Outcome::Err(Payload::new(Vec::new(), "json").unwrap());
    f.engine
        .record_step(&lease, 1, "charge", err.clone())
        .unwrap();

    drop(f.engine);
    let engine = engine_at(&f.path, &f.clock);
    assert_eq!(engine.lookup_step(&id, 0, "fetch").unwrap(), Some(out));
    assert_eq!(engine.lookup_step(&id, 1, "charge").unwrap(), Some(err));
    assert_eq!(engine.history(&id).unwrap().len(), 2);
}

/// G6: after a lease expires and another worker claims the run, the old
/// worker cannot write anything (fencing by attempt number).
#[test]
fn g6_expired_lease_is_fenced_off() {
    let f = fixture();
    let id = wid("wf");
    f.engine.start_workflow(&id, "flow", None).unwrap();
    let a = claim_one(&f, "a");
    assert_eq!(a.attempt, 1);
    assert!(
        f.engine.claim(&worker("b"), 5).unwrap().is_empty(),
        "still leased"
    );

    f.clock.advance(LEASE);
    // Exactly at expiry the lease is no longer valid.
    assert!(matches!(
        f.engine.record_step(&a, 0, "s", Outcome::Ok(json("1"))),
        Err(EngineError::LeaseLost { attempt: 1, .. })
    ));
    let b = claim_one(&f, "b");
    assert_eq!(b.attempt, 2);

    for res in [
        f.engine.record_step(&a, 0, "s", Outcome::Ok(json("1"))),
        f.engine.renew(&a).map(|_| ()),
        f.engine.release(&a),
        f.engine.complete(&a, Outcome::Ok(json("1"))),
    ] {
        assert!(matches!(res, Err(EngineError::LeaseLost { .. })), "{res:?}");
    }
    f.engine
        .record_step(&b, 0, "s", Outcome::Ok(json("2")))
        .unwrap();
    f.engine.complete(&b, Outcome::Ok(json("done"))).unwrap();
}

/// G6: renewing keeps the lease; releasing lets another worker claim at once.
#[test]
fn g6_renew_and_release() {
    let f = fixture();
    let id = wid("wf");
    f.engine.start_workflow(&id, "flow", None).unwrap();
    let a = claim_one(&f, "a");
    f.clock.advance(Duration::from_secs(20));
    let a = f.engine.renew(&a).unwrap();
    f.clock.advance(Duration::from_secs(20)); // 40 s after claim, 20 s after renew
    f.engine
        .record_step(&a, 0, "s", Outcome::Ok(json("1")))
        .unwrap();
    f.engine.release(&a).unwrap();
    let b = claim_one(&f, "b");
    assert_eq!(b.attempt, 2);
}

/// G6 under clock jumps: whichever way the wall clock jumps, at most one
/// lease is valid, because writes are fenced by attempt number stored in
/// the database, not by anyone's clock.
#[test]
fn g6_holds_across_wall_clock_jumps() {
    let f = fixture();
    let id = wid("wf");
    f.engine.start_workflow(&id, "flow", None).unwrap();
    let a = claim_one(&f, "a");

    // Backward jump: A's lease looks valid for longer; nobody else can claim.
    f.clock.set_wall_ms(T0 - 60_000);
    assert!(f.engine.claim(&worker("b"), 1).unwrap().is_empty());
    f.engine
        .record_step(&a, 0, "s", Outcome::Ok(json("1")))
        .unwrap();

    // Forward jump: A's lease expires early; B takes over and A is fenced.
    f.clock.set_wall_ms(T0 + 3_600_000);
    let b = claim_one(&f, "b");
    assert!(matches!(
        f.engine.record_step(&a, 1, "t", Outcome::Ok(json("1"))),
        Err(EngineError::LeaseLost { .. })
    ));
    f.engine
        .record_step(&b, 1, "t", Outcome::Ok(json("2")))
        .unwrap();
}

/// G7: a terminal state never changes.
#[test]
fn g7_terminal_state_is_final() {
    let f = fixture();
    let id = wid("wf");
    f.engine.start_workflow(&id, "flow", None).unwrap();
    let a = claim_one(&f, "a");
    f.engine
        .complete(&a, Outcome::Err(json("\"boom\"")))
        .unwrap();

    let info = f.engine.get(&id).unwrap().unwrap();
    assert_eq!(info.status, WorkflowStatus::Failed);
    assert_eq!(info.outcome, Some(Outcome::Err(json("\"boom\""))));
    assert_eq!(info.lease_owner, None);

    assert!(matches!(
        f.engine.cancel(&id),
        Err(EngineError::AlreadyFinished {
            status: WorkflowStatus::Failed,
            ..
        })
    ));
    assert!(matches!(
        f.engine.complete(&a, Outcome::Ok(json("1"))),
        Err(EngineError::LeaseLost { .. })
    ));
    assert!(f.engine.claim(&worker("b"), 5).unwrap().is_empty());
    assert_eq!(
        f.engine.get(&id).unwrap().unwrap().status,
        WorkflowStatus::Failed
    );
}

/// Cancelling fences the running worker and is idempotent.
#[test]
fn cancel_fences_worker_and_is_idempotent() {
    let f = fixture();
    let id = wid("wf");
    f.engine.start_workflow(&id, "flow", None).unwrap();
    let a = claim_one(&f, "a");
    f.engine.cancel(&id).unwrap();
    f.engine.cancel(&id).unwrap();
    assert!(matches!(
        f.engine.record_step(&a, 0, "s", Outcome::Ok(json("1"))),
        Err(EngineError::LeaseLost { .. })
    ));
    assert_eq!(
        f.engine.get(&id).unwrap().unwrap().status,
        WorkflowStatus::Cancelled
    );
    assert!(matches!(
        f.engine.cancel(&wid("nope")),
        Err(EngineError::NotFound(_))
    ));
}

/// G10: calling a different step at a recorded position is an error, on
/// lookup and on record; history is never returned for the wrong step.
#[test]
fn g10_divergence_is_detected() {
    let f = fixture();
    let id = wid("wf");
    f.engine.start_workflow(&id, "flow", None).unwrap();
    let a = claim_one(&f, "a");
    f.engine
        .record_step(&a, 0, "fetch_user", Outcome::Ok(json("{}")))
        .unwrap();
    match f.engine.lookup_step(&id, 0, "send_email") {
        Err(EngineError::Divergence {
            step,
            recorded,
            called,
            ..
        }) => {
            assert_eq!(step, StepPos::from(0));
            assert_eq!(recorded, "fetch_user");
            assert_eq!(called, "send_email");
        }
        other => panic!("expected divergence, got {other:?}"),
    }
    assert!(matches!(
        f.engine
            .record_step(&a, 0, "send_email", Outcome::Ok(json("{}"))),
        Err(EngineError::Divergence { .. })
    ));
}

/// A run with a future timer is not claimable until the timer is due.
#[test]
fn sleeping_runs_are_not_claimed_until_due() {
    let f = fixture();
    let id = wid("wf");
    f.engine.start_workflow(&id, "flow", None).unwrap();
    let wake = i64::try_from(T0 + 10_000).unwrap();
    f.engine
        .store()
        .write(move |c| {
            c.execute(
                "UPDATE workflows SET wake_at_ms = ?1 WHERE id = 'wf'",
                params![wake],
            )?;
            Ok(())
        })
        .unwrap();
    assert!(f.engine.claim(&worker("a"), 1).unwrap().is_empty());
    f.clock.advance(Duration::from_millis(9_999));
    assert!(f.engine.claim(&worker("a"), 1).unwrap().is_empty());
    f.clock.advance(Duration::from_millis(1));
    assert_eq!(f.engine.claim(&worker("a"), 1).unwrap().len(), 1);
}

#[test]
fn claim_takes_oldest_first_and_respects_limit() {
    let f = fixture();
    for (i, id) in ["c", "a", "b"].iter().enumerate() {
        f.engine.start_workflow(&wid(id), "flow", None).unwrap();
        if i == 0 {
            f.clock.advance(Duration::from_millis(1)); // "c" is strictly oldest
        }
    }
    let got: Vec<_> = f
        .engine
        .claim(&worker("w"), 2)
        .unwrap()
        .into_iter()
        .map(|l| l.workflow_id.to_string())
        .collect();
    assert_eq!(got, vec!["c", "a"]); // then by id among equal timestamps
    assert_eq!(f.engine.claim(&worker("w"), 0).unwrap().len(), 0);
}

#[test]
fn invalid_arguments_are_rejected() {
    let f = fixture();
    assert!(matches!(
        f.engine.start_workflow(&wid("x"), "", None),
        Err(EngineError::InvalidArgument(_))
    ));
    assert!(Payload::new(vec![1], "").is_err());
}

fn started_and_claimed(f: &Fixture, id: &str) -> Lease {
    f.engine.start_workflow(&wid(id), "flow", None).unwrap();
    claim_one(f, "w")
}

/// G8: a durable sleep suspends the run, gives the lease back, is never
/// claimable before its deadline, and is claimable from the deadline on.
#[test]
fn g8_sleep_suspends_until_deadline() {
    let f = fixture();
    let lease = started_and_claimed(&f, "wf");
    let out = f
        .engine
        .sleep(&lease, 0, "nap", Duration::from_secs(60))
        .unwrap();
    assert_eq!(
        out,
        SleepOutcome::Sleeping {
            wake_at_ms: T0 + 60_000
        }
    );
    // Lease given back: the sleeping worker can no longer write.
    assert!(matches!(
        f.engine.record_step(&lease, 1, "s", Outcome::Ok(json("1"))),
        Err(EngineError::LeaseLost { .. })
    ));
    assert_eq!(f.engine.next_wake_at().unwrap(), Some(T0 + 60_000));

    f.clock.advance(Duration::from_millis(59_999));
    assert!(
        f.engine.claim(&worker("w2"), 5).unwrap().is_empty(),
        "woke early"
    );
    f.clock.advance(Duration::from_millis(1));
    let resumed = claim_one(&f, "w2");
    assert_eq!(resumed.attempt, 2);
    assert_eq!(
        f.engine.next_wake_at().unwrap(),
        None,
        "timer cleared on claim"
    );

    // Replay reaches the same sleep: it is over now.
    assert_eq!(
        f.engine
            .sleep(&resumed, 0, "nap", Duration::from_secs(60))
            .unwrap(),
        SleepOutcome::Elapsed
    );
    f.engine
        .record_step(&resumed, 1, "after", Outcome::Ok(json("1")))
        .unwrap();
}

/// G8 survives a restart: the deadline is stored, not held in memory.
#[test]
fn g8_sleep_survives_reopen() {
    let f = fixture();
    let lease = started_and_claimed(&f, "wf");
    f.engine
        .sleep(&lease, 0, "nap", Duration::from_secs(10))
        .unwrap();
    drop(f.engine);
    let engine = engine_at(&f.path, &f.clock);
    assert!(engine.claim(&worker("w"), 1).unwrap().is_empty());
    f.clock.advance(Duration::from_secs(10));
    assert_eq!(engine.claim(&worker("w"), 1).unwrap().len(), 1);
}

/// G8 uses wall-clock time: a backward clock jump delays waking, it never
/// makes it early.
#[test]
fn g8_backward_clock_jump_never_wakes_early() {
    let f = fixture();
    let lease = started_and_claimed(&f, "wf");
    f.engine
        .sleep(&lease, 0, "nap", Duration::from_secs(10))
        .unwrap();
    f.clock.advance(Duration::from_secs(20)); // past the deadline...
    f.clock.set_wall_ms(T0 + 5_000); // ...then the wall clock is corrected back
    assert!(f.engine.claim(&worker("w"), 1).unwrap().is_empty());
    f.clock.set_wall_ms(T0 + 10_000);
    assert_eq!(f.engine.claim(&worker("w"), 1).unwrap().len(), 1);
}

#[test]
fn zero_sleep_is_recorded_and_does_not_suspend() {
    let f = fixture();
    let lease = started_and_claimed(&f, "wf");
    assert_eq!(
        f.engine.sleep(&lease, 0, "nap", Duration::ZERO).unwrap(),
        SleepOutcome::Elapsed
    );
    // Still holding the lease, and the sleep is in the history.
    f.engine
        .record_step(&lease, 1, "next", Outcome::Ok(json("1")))
        .unwrap();
    assert_eq!(f.engine.history(&wid("wf")).unwrap().len(), 2);
}

/// G10 covers sleeps too: a different step where the sleep was recorded is
/// a divergence.
#[test]
fn g10_sleep_divergence_is_detected() {
    let f = fixture();
    let lease = started_and_claimed(&f, "wf");
    f.engine
        .record_step(&lease, 0, "fetch", Outcome::Ok(json("1")))
        .unwrap();
    assert!(matches!(
        f.engine.sleep(&lease, 0, "nap", Duration::from_secs(1)),
        Err(EngineError::Divergence { .. })
    ));
}

fn retry_policy(max: u32) -> RetryPolicy {
    RetryPolicy {
        max_attempts: max,
        initial_backoff: Duration::from_secs(1),
        max_backoff: Duration::from_secs(8),
    }
}

/// Retries back off, survive crashes (the failure count is durable), and
/// after `max_attempts` failures the error becomes the step's outcome.
#[test]
fn retries_back_off_and_give_up_after_max_attempts() {
    let f = fixture();
    let policy = retry_policy(3);
    let mut lease = started_and_claimed(&f, "wf");

    for failure in 1..=2u32 {
        let out = f
            .engine
            .fail_step(&lease, 0, "charge", json("\"timeout\""), &policy)
            .unwrap();
        let FailOutcome::RetryScheduled {
            failures,
            wake_at_ms,
        } = out
        else {
            panic!("expected a retry, got {out:?}");
        };
        assert_eq!(failures, failure);
        // Equal jitter: between half and all of 1 s * 2^(failure-1).
        let full = 1_000u64 << (failure - 1);
        let waited = wake_at_ms - current_ms(&f);
        assert!(
            (full / 2..=full).contains(&waited),
            "failure {failure}: waited {waited} ms, expected {}..={full}",
            full / 2
        );
        assert!(
            f.engine.claim(&worker("w"), 1).unwrap().is_empty(),
            "retried early"
        );
        f.clock.advance(Duration::from_millis(waited));
        lease = claim_one(&f, "w");
        assert_eq!(f.engine.lookup_step(&wid("wf"), 0, "charge").unwrap(), None);
    }

    // Third failure spends the budget: recorded as the step's error outcome.
    assert_eq!(
        f.engine
            .fail_step(&lease, 0, "charge", json("\"timeout\""), &policy)
            .unwrap(),
        FailOutcome::GaveUp { attempts: 3 }
    );
    assert_eq!(
        f.engine.lookup_step(&wid("wf"), 0, "charge").unwrap(),
        Some(Outcome::Err(json("\"timeout\"")))
    );
    // Lease kept: the workflow continues with the error.
    f.engine
        .record_step(&lease, 1, "notify", Outcome::Ok(json("1")))
        .unwrap();
}

fn current_ms(f: &Fixture) -> u64 {
    use belaydb_core::Clock;
    f.clock.now_unix_ms()
}

/// A success after failures records how many executions it took, and the
/// failure count is cleared.
#[test]
fn success_after_retry_records_attempts() {
    let f = fixture();
    let lease = started_and_claimed(&f, "wf");
    let FailOutcome::RetryScheduled { wake_at_ms, .. } = f
        .engine
        .fail_step(&lease, 0, "charge", json("1"), &retry_policy(5))
        .unwrap()
    else {
        panic!("expected retry")
    };
    f.clock
        .advance(Duration::from_millis(wake_at_ms - current_ms(&f)));
    let lease = claim_one(&f, "w");
    f.engine
        .record_step(&lease, 0, "charge", Outcome::Ok(json("2")))
        .unwrap();
    let attempts: i64 = f
        .engine
        .store()
        .read(|c| {
            Ok(c.query_row(
                "SELECT attempts FROM steps WHERE workflow_id = 'wf' AND idx = 0",
                [],
                |r| r.get(0),
            )?)
        })
        .unwrap();
    assert_eq!(attempts, 2);
    let left: i64 = f
        .engine
        .store()
        .read(|c| Ok(c.query_row("SELECT count(*) FROM step_failures", [], |r| r.get(0))?))
        .unwrap();
    assert_eq!(left, 0);
}

/// A failure under a different name at the same index is a divergence, and
/// a stale worker cannot report failures (G6).
#[test]
fn fail_step_checks_divergence_and_lease() {
    let f = fixture();
    let lease = started_and_claimed(&f, "wf");
    f.engine
        .fail_step(&lease, 0, "charge", json("1"), &retry_policy(5))
        .unwrap();
    // The lease was given back when the retry was scheduled.
    assert!(matches!(
        f.engine
            .fail_step(&lease, 0, "charge", json("1"), &retry_policy(5)),
        Err(EngineError::LeaseLost { .. })
    ));
    f.clock.advance(Duration::from_secs(10));
    let lease = claim_one(&f, "w");
    assert!(matches!(
        f.engine
            .fail_step(&lease, 0, "refund", json("1"), &retry_policy(5)),
        Err(EngineError::Divergence { .. })
    ));
    assert!(matches!(
        f.engine.fail_step(
            &lease,
            0,
            "charge",
            json("1"),
            &RetryPolicy {
                max_attempts: 0,
                ..retry_policy(1)
            }
        ),
        Err(EngineError::InvalidArgument(_))
    ));
}

/// The same seed gives the same retry delays (simulator replays rely on it).
#[test]
fn retry_jitter_is_seed_deterministic() {
    let delays = |seed| {
        let f = fixture();
        let engine = f.engine.clone().with_rng(SplitMix64::from_seed(seed));
        let lease = started_and_claimed(&f, "wf");
        match engine
            .fail_step(&lease, 0, "s", json("1"), &retry_policy(5))
            .unwrap()
        {
            FailOutcome::RetryScheduled { wake_at_ms, .. } => wake_at_ms,
            other => panic!("{other:?}"),
        }
    };
    assert_eq!(delays(1), delays(1));
}

/// Cancelling a sleeping run clears its timer.
#[test]
fn cancel_clears_timer() {
    let f = fixture();
    let lease = started_and_claimed(&f, "wf");
    f.engine
        .sleep(&lease, 0, "nap", Duration::from_secs(60))
        .unwrap();
    f.engine.cancel(&wid("wf")).unwrap();
    assert_eq!(f.engine.next_wake_at().unwrap(), None);
}

mod model {
    //! Reference model: the guarantees written as the simplest possible
    //! in-memory code. Random operation sequences must give the same
    //! results on the model and on the real engine.
    //!
    //! Covers G3, G6, G7, G10 (M2) and, since M4, G8: durable sleep, retries
    //! with backoff, timers, `next_wake_at` and wall-clock jumps in both
    //! directions (decisions/agent-MM-model-test-m4.md).

    use super::*;
    use belaydb_core::SLEEP_ENCODING;
    use proptest::prelude::*;
    use std::collections::BTreeMap;

    const IDS: [&str; 3] = ["w0", "w1", "w2"];
    const WORKERS: [&str; 2] = ["alice", "bob"];
    const STEP_NAMES: [&str; 2] = ["fetch", "send"];
    /// Fingerprints of a step's arguments; the first means that there is none.
    const PRINTS: [Option<&[u8]>; 3] = [None, Some(b"a"), Some(b"b")];

    /// Retry policies the `Fail` op picks from. Backoffs are small enough
    /// that one or two `Advance` ops (up to 40 s each) cross them, so runs
    /// both wake up and stay asleep. The last one is invalid on purpose.
    fn policy(choice: usize) -> RetryPolicy {
        let p = |max, initial_ms, cap_ms| RetryPolicy {
            max_attempts: max,
            initial_backoff: Duration::from_millis(initial_ms),
            max_backoff: Duration::from_millis(cap_ms),
        };
        match choice {
            0 => p(1, 0, 0),          // never retry
            1 => p(2, 0, 0),          // retry with zero delay: timer due at once
            2 => p(3, 1_000, 4_000),  // 0.5..1 s, then 1..2 s
            3 => p(4, 5_000, 12_000), // 2.5..5 s, 5..10 s, 6..12 s (capped)
            _ => p(0, 1_000, 1_000),  // invalid: max_attempts 0
        }
    }
    const POLICIES: usize = 5;

    /// Bounds of the engine's equal-jitter delay after failure number
    /// `failures` (1-based): `[full/2, full]`, where `full` is the doubled
    /// initial backoff capped at `max_backoff`. Reproduced here because
    /// `RetryPolicy::delay_ms` is crate-private; written independently of it.
    fn delay_bounds(p: &RetryPolicy, failures: u32) -> (u64, u64) {
        let initial = u64::try_from(p.initial_backoff.as_millis()).unwrap();
        let cap = u64::try_from(p.max_backoff.as_millis()).unwrap();
        let mut full = initial;
        for _ in 1..failures {
            full = full.saturating_mul(2).min(cap);
        }
        let full = full.min(cap);
        (full / 2, full)
    }

    #[derive(Debug, Clone)]
    enum Op {
        Start(usize),
        Claim(usize, usize),
        Advance(u64),
        /// Wall clock jumps back by this many ms (NTP correction).
        WallBack(u64),
        /// Worker, run, position, name, and the index of a fingerprint.
        Record(usize, usize, u32, usize, usize),
        Sleep(usize, usize, u32, usize, u64),
        Fail(usize, usize, u32, usize, usize, usize),
        Lookup(usize, u32, usize, usize),
        NextWake,
        Complete(usize, usize, bool),
        Cancel(usize),
        RetryFailed(usize),
        Renew(usize, usize),
        Release(usize, usize),
    }

    fn op() -> impl Strategy<Value = Op> {
        let id = 0..IDS.len();
        let w = 0..WORKERS.len();
        let s = 0..3u32;
        let n = 0..STEP_NAMES.len();
        let a = 0..PRINTS.len();
        prop_oneof![
            3 => id.clone().prop_map(Op::Start),
            3 => (w.clone(), 1..3usize).prop_map(|(w, n)| Op::Claim(w, n)),
            2 => (0..40_000u64).prop_map(Op::Advance),
            1 => (0..60_000u64).prop_map(Op::WallBack),
            5 => (w.clone(), id.clone(), s.clone(), n.clone(), a.clone())
                .prop_map(|(w, i, s, n, a)| Op::Record(w, i, s, n, a)),
            3 => (w.clone(), id.clone(), s.clone(), n.clone(),
                  prop_oneof![1 => Just(0u64), 3 => 1..30_000u64])
                .prop_map(|(w, i, s, n, d)| Op::Sleep(w, i, s, n, d)),
            4 => (w.clone(), id.clone(), s.clone(), n.clone(), 0..POLICIES, a.clone())
                .prop_map(|(w, i, s, n, p, a)| Op::Fail(w, i, s, n, p, a)),
            2 => (id.clone(), s, n, a).prop_map(|(i, s, n, a)| Op::Lookup(i, s, n, a)),
            1 => Just(Op::NextWake),
            2 => (w.clone(), id.clone(), any::<bool>()).prop_map(|(w, i, ok)| Op::Complete(w, i, ok)),
            1 => id.clone().prop_map(Op::Cancel),
            2 => id.clone().prop_map(Op::RetryFailed),
            1 => (w.clone(), id.clone()).prop_map(|(w, i)| Op::Renew(w, i)),
            1 => (w, id).prop_map(|(w, i)| Op::Release(w, i)),
        ]
    }

    /// Mostly single random operations, plus short sequences for states that
    /// independent random picks almost never reach: many crashes in a row, a
    /// failed run that is retried, and a recorded step called with other
    /// arguments. Planted bugs in all three went unnoticed without them.
    fn ops() -> impl Strategy<Value = Vec<Op>> {
        let lease_ms = u64::try_from(LEASE.as_millis()).unwrap();
        let (id, w) = (0..IDS.len(), 0..WORKERS.len());
        let crash_loop = (id.clone(), w.clone(), 1..6usize).prop_map(move |(i, w, crashes)| {
            let mut ops = vec![Op::Start(i)];
            for _ in 0..crashes {
                ops.extend([Op::Claim(w, IDS.len()), Op::Advance(lease_ms)]);
            }
            ops
        });
        let fail_and_retry = (id, w, 0..3u32, 0..STEP_NAMES.len()).prop_map(|(i, w, s, n)| {
            vec![
                Op::Start(i),
                Op::Claim(w, IDS.len()),
                Op::Fail(w, i, s, n, 0, 0),
                Op::Complete(w, i, false),
                Op::RetryFailed(i),
            ]
        });
        let (id, w, a) = (0..IDS.len(), 0..WORKERS.len(), 0..PRINTS.len());
        let look_up_again = (id, w, 0..3u32, 0..STEP_NAMES.len(), a.clone(), a).prop_map(
            |(i, w, s, n, recorded, called)| {
                vec![
                    Op::Start(i),
                    Op::Claim(w, IDS.len()),
                    Op::Record(w, i, s, n, recorded),
                    Op::Lookup(i, s, n, called),
                ]
            },
        );
        let group = prop_oneof![
            20 => op().prop_map(|o| vec![o]),
            1 => look_up_again,
            1 => crash_loop,
            1 => fail_and_retry,
        ];
        prop::collection::vec(group, 1..70).prop_map(|groups| groups.concat())
    }

    /// What kind of checkpoint a step holds.
    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    enum Kind {
        Ok,
        Err,
        /// A durable sleep, with its recorded deadline.
        Sleep(u64),
    }

    fn call(name: usize, print: usize) -> StepCall<'static> {
        StepCall::new(STEP_NAMES[name], PRINTS[print])
    }

    fn kind_of(o: &Outcome) -> Kind {
        match o {
            Outcome::Ok(p) if p.encoding == SLEEP_ENCODING => {
                Kind::Sleep(std::str::from_utf8(&p.bytes).unwrap().parse().unwrap())
            }
            Outcome::Ok(_) => Kind::Ok,
            Outcome::Err(_) => Kind::Err,
        }
    }

    /// What an operation did, compared between model and engine.
    #[derive(Debug, Clone, PartialEq, Eq)]
    enum Res {
        Ok,
        Claimed(Vec<(String, u32)>),
        Found(Option<(String, Kind)>),
        Elapsed,
        Sleeping(u64),
        RetryScheduled(u32, u64),
        GaveUp(u32),
        NextWake(Option<u64>),
        LeaseLost,
        Divergence,
        ArgumentsChanged,
        AlreadyRecorded,
        NotFound,
        AlreadyFinished,
        NotFailed,
        InvalidArgument,
    }

    fn classify<T>(r: Result<T, EngineError>) -> Res {
        match r {
            Ok(_) => Res::Ok,
            Err(EngineError::LeaseLost { .. }) => Res::LeaseLost,
            Err(EngineError::Divergence { .. }) => Res::Divergence,
            Err(EngineError::ArgumentsChanged { .. }) => Res::ArgumentsChanged,
            Err(EngineError::StepAlreadyRecorded { .. }) => Res::AlreadyRecorded,
            Err(EngineError::NotFound(_)) => Res::NotFound,
            Err(EngineError::AlreadyFinished { .. }) => Res::AlreadyFinished,
            Err(EngineError::NotFailed { .. }) => Res::NotFailed,
            Err(EngineError::InvalidArgument(_)) => Res::InvalidArgument,
            Err(e) => panic!("unexpected engine error: {e}"),
        }
    }

    #[derive(Debug, Clone)]
    struct Step {
        name: usize,
        /// Index into `PRINTS`.
        print: usize,
        kind: Kind,
        attempts: u32,
    }

    #[derive(Debug, Clone)]
    struct Run {
        created: u64,
        status: WorkflowStatus,
        attempt: u32,
        lease: Option<(usize, u32, u64)>, // worker, attempt, expires
        steps: BTreeMap<u32, Step>,       // index -> checkpoint
        /// Step index -> (step name, failures so far) for steps that failed
        /// and are waiting for a retry.
        failures: BTreeMap<u32, (usize, u32)>,
        /// Deadline of the timer the run is suspended on. A run has at most
        /// one: suspending gives the lease back, and nothing can suspend it
        /// again before a claim, which clears the timer.
        timer: Option<u64>,
        /// Takeovers of an expired lease since the last progress.
        recoveries: u32,
    }

    /// Model's answer to `fail_step` before the engine's random delay is known.
    enum FailWant {
        Res(Res),
        Retry { failures: u32, lo: u64, hi: u64 },
    }

    #[derive(Debug, Default)]
    struct Model {
        now: u64,
        runs: BTreeMap<usize, Run>,
    }

    impl Model {
        fn lease_ok(&self, id: usize, w: usize, attempt: u32) -> Result<(), Res> {
            let run = self.runs.get(&id).ok_or(Res::NotFound)?;
            match run.lease {
                Some((lw, la, exp))
                    if run.status == WorkflowStatus::Pending
                        && lw == w
                        && la == attempt
                        && exp > self.now =>
                {
                    Ok(())
                }
                _ => Err(Res::LeaseLost),
            }
        }

        /// Nothing recorded at `s` yet: returns earlier failures of step `n`
        /// there. A checkpoint with the same name is `AlreadyRecorded`; a
        /// checkpoint or a pending failure under another name is a
        /// divergence (G3, G10).
        fn slot(run: &Run, s: u32, n: usize) -> Result<u32, Res> {
            if let Some(step) = run.steps.get(&s) {
                return Err(if step.name == n {
                    Res::AlreadyRecorded
                } else {
                    Res::Divergence
                });
            }
            match run.failures.get(&s) {
                None => Ok(0),
                Some(&(name, _)) if name != n => Err(Res::Divergence),
                Some(&(_, count)) => Ok(count),
            }
        }

        fn checkpoint(run: &mut Run, s: u32, n: usize, a: usize, kind: Kind, attempts: u32) {
            run.steps.insert(
                s,
                Step {
                    name: n,
                    print: a,
                    kind,
                    attempts,
                },
            );
            run.failures.remove(&s);
            run.recoveries = 0;
        }

        fn claim(&mut self, w: usize, limit: usize) -> Vec<(String, u32)> {
            let now = self.now;
            for r in self.runs.values_mut() {
                let abandoned = r.lease.is_some_and(|(_, _, exp)| exp <= now);
                if abandoned && r.recoveries >= MAX_RECOVERIES {
                    Self::finish(r, WorkflowStatus::Failed);
                }
            }
            let mut runnable: Vec<(u64, &str, usize)> = self
                .runs
                .iter()
                .filter(|(_, r)| {
                    r.status == WorkflowStatus::Pending
                        && r.lease.is_none_or(|(_, _, exp)| exp <= now)
                        // G8: never claimable before the deadline.
                        && r.timer.is_none_or(|t| t <= now)
                })
                .map(|(i, r)| (r.created, IDS[*i], *i))
                .collect();
            runnable.sort();
            runnable.truncate(limit);
            let lease_ms = u64::try_from(LEASE.as_millis()).unwrap();
            runnable
                .into_iter()
                .map(|(_, name, i)| {
                    let r = self.runs.get_mut(&i).unwrap();
                    r.attempt += 1;
                    r.recoveries += u32::from(r.lease.is_some());
                    r.lease = Some((w, r.attempt, now + lease_ms));
                    r.timer = None;
                    (name.to_string(), r.attempt)
                })
                .collect()
        }

        fn sleep(&mut self, i: usize, w: usize, attempt: u32, s: u32, n: usize, d: u64) -> Res {
            if let Err(e) = self.lease_ok(i, w, attempt) {
                return e;
            }
            let now = self.now;
            let run = self.runs.get_mut(&i).unwrap();
            match Self::slot(run, s, n) {
                // Replay after waking: the sleep (or any step of that name)
                // is already in the history.
                Err(Res::AlreadyRecorded) => Res::Elapsed,
                Err(e) => e,
                Ok(_) => {
                    let wake = now + d;
                    Self::checkpoint(run, s, n, 0, Kind::Sleep(wake), 1);
                    if d == 0 {
                        Res::Elapsed
                    } else {
                        run.timer = Some(wake);
                        run.lease = None;
                        Res::Sleeping(wake)
                    }
                }
            }
        }

        #[allow(clippy::too_many_arguments)] // mirrors fail_step
        fn fail(
            &mut self,
            i: usize,
            w: usize,
            attempt: u32,
            s: u32,
            n: usize,
            a: usize,
            p: &RetryPolicy,
        ) -> FailWant {
            // The policy is validated before anything else, lease included.
            if p.max_attempts == 0 || p.max_backoff < p.initial_backoff {
                return FailWant::Res(Res::InvalidArgument);
            }
            if let Err(e) = self.lease_ok(i, w, attempt) {
                return FailWant::Res(e);
            }
            let run = self.runs.get_mut(&i).unwrap();
            let failures = match Self::slot(run, s, n) {
                Err(e) => return FailWant::Res(e),
                Ok(prev) => prev + 1,
            };
            if failures >= p.max_attempts {
                // Budget spent: the error is the step's outcome, lease kept.
                Self::checkpoint(run, s, n, a, Kind::Err, failures);
                return FailWant::Res(Res::GaveUp(failures));
            }
            run.failures.insert(s, (n, failures));
            run.recoveries = 0;
            run.lease = None;
            let (lo, hi) = delay_bounds(p, failures);
            // `timer` is set by the harness to the engine's actual deadline.
            FailWant::Retry { failures, lo, hi }
        }

        fn next_wake(&self) -> Option<u64> {
            self.runs
                .values()
                .filter(|r| r.status == WorkflowStatus::Pending)
                .filter_map(|r| r.timer)
                .min()
        }

        fn finish(run: &mut Run, status: WorkflowStatus) {
            run.status = status;
            run.lease = None;
            run.timer = None;
            run.failures.clear();
        }

        /// Back to pending; a failure that ends a branch's history is
        /// forgotten, so that step runs again.
        fn retry_failed(&mut self, i: usize) -> Res {
            let Some(run) = self.runs.get_mut(&i) else {
                return Res::NotFound;
            };
            if run.status != WorkflowStatus::Failed {
                return Res::NotFailed;
            }
            // Step 0 is the main line; 1 and 2 are the branch (see `pos`).
            for branch in [&[0][..], &[1, 2][..]] {
                let last = branch.iter().rev().find(|s| run.steps.contains_key(s));
                if let Some(s) = last
                    && run.steps[s].kind == Kind::Err
                {
                    run.steps.remove(s);
                }
            }
            run.status = WorkflowStatus::Pending;
            run.recoveries = 0;
            Res::Ok
        }
    }

    /// Where the model's step `s` lives in the engine: steps 0 and 1 share
    /// index 0 on the main line and in a branch, so a query that forgets the
    /// branch disagrees with the model. Same order as the plain numbers.
    fn pos(s: u32) -> StepPos {
        match s {
            0 => StepPos::from(0),
            1 => StepPos::new("0", 0).unwrap(),
            _ => StepPos::new("0", 1).unwrap(),
        }
    }

    fn unpos(p: &StepPos) -> u32 {
        (0..3).find(|s| pos(*s) == *p).unwrap()
    }

    /// Stored per-run state the public API does not expose: step attempts,
    /// pending failure counts and timers.
    type Stored = (Vec<(u32, String, u32)>, Vec<(u32, String, u32)>, Vec<u64>);

    fn stored(engine: &Engine, id: &str) -> Stored {
        engine
            .store()
            .read(|c| {
                let rows = |sql: &str| -> belaydb_storage::rusqlite::Result<Vec<(u32, String, u32)>> {
                    let mut st = c.prepare(sql)?;
                    st.query_map(params![id], |r| {
                        let p = StepPos::new(&r.get::<_, String>(0)?, r.get(1)?).unwrap();
                        Ok((unpos(&p), r.get(2)?, r.get(3)?))
                    })?
                    .collect()
                };
                let steps = rows("SELECT branch, idx, name, attempts FROM steps WHERE workflow_id = ?1 ORDER BY branch, idx")?;
                let failures = rows(
                    "SELECT branch, idx, name, failures FROM step_failures WHERE workflow_id = ?1 ORDER BY branch, idx",
                )?;
                let mut st = c.prepare("SELECT wake_at_ms FROM workflows WHERE id = ?1 AND wake_at_ms IS NOT NULL")?;
                let timers = st
                    .query_map(params![id], |r| r.get::<_, i64>(0))?
                    .map(|t| t.map(|t| u64::try_from(t).unwrap()))
                    .collect::<Result<Vec<_>, _>>()?;
                Ok((steps, failures, timers))
            })
            .unwrap()
    }

    proptest! {
        // 64 cases by default; `PROPTEST_CASES` asks for more (nightly CI).
        #![proptest_config(ProptestConfig {
            cases: std::env::var("PROPTEST_CASES").ok().and_then(|v| v.parse().ok()).unwrap_or(64),
            ..ProptestConfig::default()
        })]

        #[test]
        fn engine_matches_reference_model(
            seed in any::<u64>(),
            ops in ops(),
        ) {
            let f = fixture();
            // Seeded retry jitter, so a failing case replays exactly.
            let e = f.engine.clone().with_rng(SplitMix64::from_seed(seed));
            let mut m = Model { now: T0, ..Model::default() };
            // Leases the harness holds, per (worker, workflow).
            let mut held: BTreeMap<(usize, usize), Lease> = BTreeMap::new();
            let lease_ms = u64::try_from(LEASE.as_millis()).unwrap();

            for (step, op) in ops.iter().enumerate() {
                let (got, want) = match op.clone() {
                    Op::Start(i) => {
                        let got = match e.start_workflow(&wid(IDS[i]), "flow", None).unwrap() {
                            StartOutcome::Started => Res::Ok,
                            StartOutcome::AlreadyExists { .. } => Res::AlreadyRecorded,
                        };
                        let want = match m.runs.entry(i) {
                            std::collections::btree_map::Entry::Occupied(_) => Res::AlreadyRecorded,
                            std::collections::btree_map::Entry::Vacant(slot) => {
                                slot.insert(Run {
                                    created: m.now,
                                    status: WorkflowStatus::Pending,
                                    attempt: 0,
                                    lease: None,
                                    steps: BTreeMap::new(),
                                    failures: BTreeMap::new(),
                                    timer: None, recoveries: 0,
                                });
                                Res::Ok
                            }
                        };
                        (got, want)
                    }
                    Op::Claim(w, n) => {
                        let leases = e.claim(&worker(WORKERS[w]), n).unwrap();
                        let got = Res::Claimed(leases.iter().map(|l| (l.workflow_id.to_string(), l.attempt)).collect());
                        for l in leases {
                            let i = IDS.iter().position(|x| *x == l.workflow_id.as_str()).unwrap();
                            prop_assert_eq!(l.expires_at_ms, m.now + lease_ms);
                            held.insert((w, i), l);
                        }
                        (got, Res::Claimed(m.claim(w, n)))
                    }
                    Op::Advance(ms) => {
                        f.clock.advance(Duration::from_millis(ms));
                        m.now += ms;
                        (Res::Ok, Res::Ok)
                    }
                    Op::WallBack(ms) => {
                        m.now -= ms;
                        f.clock.set_wall_ms(m.now);
                        (Res::Ok, Res::Ok)
                    }
                    Op::Record(w, i, s, n, a) => {
                        let Some(lease) = held.get(&(w, i)) else { continue };
                        let got = classify(e.record_step(lease, pos(s), call(n, a), Outcome::Ok(json("1"))));
                        let want = match m.lease_ok(i, w, lease.attempt) {
                            Err(e) => e,
                            Ok(()) => {
                                let run = m.runs.get_mut(&i).unwrap();
                                match Model::slot(run, s, n) {
                                    Err(e) => e,
                                    Ok(prev) => {
                                        // Executions it took: earlier failures + this one.
                                        Model::checkpoint(run, s, n, a, Kind::Ok, prev + 1);
                                        Res::Ok
                                    }
                                }
                            }
                        };
                        (got, want)
                    }
                    Op::Sleep(w, i, s, n, d) => {
                        let Some(lease) = held.get(&(w, i)) else { continue };
                        let got = match e.sleep(lease, pos(s), STEP_NAMES[n], Duration::from_millis(d)) {
                            Ok(SleepOutcome::Elapsed) => Res::Elapsed,
                            Ok(SleepOutcome::Sleeping { wake_at_ms }) => Res::Sleeping(wake_at_ms),
                            Err(err) => classify::<()>(Err(err)),
                        };
                        (got, m.sleep(i, w, lease.attempt, s, n, d))
                    }
                    Op::Fail(w, i, s, n, p, a) => {
                        let Some(lease) = held.get(&(w, i)) else { continue };
                        let policy = policy(p);
                        let got = match e.fail_step(lease, pos(s), call(n, a), json("\"boom\""), &policy) {
                            Ok(FailOutcome::RetryScheduled { failures, wake_at_ms }) => {
                                Res::RetryScheduled(failures, wake_at_ms)
                            }
                            Ok(FailOutcome::GaveUp { attempts }) => Res::GaveUp(attempts),
                            Err(err) => classify::<()>(Err(err)),
                        };
                        let want = match m.fail(i, w, lease.attempt, s, n, a, &policy) {
                            FailWant::Res(r) => r,
                            FailWant::Retry { failures, lo, hi } => {
                                let (lo, hi) = (m.now + lo, m.now + hi);
                                // The delay is random: accept the engine's
                                // deadline if it lies within the equal-jitter
                                // bounds, then adopt it so later claims and
                                // next_wake_at compare exactly.
                                let wake = match &got {
                                    Res::RetryScheduled(_, wake_at) => {
                                        prop_assert!(
                                            (lo..=hi).contains(wake_at),
                                            "op #{} {:?}: retry at {} outside {}..={}", step, op, wake_at, lo, hi
                                        );
                                        *wake_at
                                    }
                                    _ => lo,
                                };
                                m.runs.get_mut(&i).unwrap().timer = Some(wake);
                                Res::RetryScheduled(failures, wake)
                            }
                        };
                        (got, want)
                    }
                    Op::Lookup(i, s, n, a) => {
                        let got = match e.lookup_step(&wid(IDS[i]), pos(s), call(n, a)) {
                            Ok(found) => Res::Found(found.map(|o| (STEP_NAMES[n].to_string(), kind_of(&o)))),
                            Err(err) => classify::<()>(Err(err)),
                        };
                        // A pending failure is not an outcome yet, but its
                        // name counts (G10).
                        let run = m.runs.get(&i);
                        let failed = run.and_then(|r| r.failures.get(&s));
                        let want = match run.and_then(|r| r.steps.get(&s)) {
                            None if failed.is_some_and(|(name, _)| *name != n) => Res::Divergence,
                            None => Res::Found(None),
                            Some(rec) if rec.name == n && a != 0 && rec.print != 0 && rec.print != a => {
                                Res::ArgumentsChanged
                            }
                            Some(rec) if rec.name == n => Res::Found(Some((STEP_NAMES[n].to_string(), rec.kind))),
                            Some(_) => Res::Divergence,
                        };
                        (got, want)
                    }
                    Op::NextWake => (Res::NextWake(e.next_wake_at().unwrap()), Res::NextWake(m.next_wake())),
                    Op::Complete(w, i, ok) => {
                        let Some(lease) = held.get(&(w, i)) else { continue };
                        let outcome = if ok { Outcome::Ok(json("1")) } else { Outcome::Err(json("1")) };
                        let got = classify(e.complete(lease, outcome));
                        let want = match m.lease_ok(i, w, lease.attempt) {
                            Err(e) => e,
                            Ok(()) => {
                                let status = if ok { WorkflowStatus::Completed } else { WorkflowStatus::Failed };
                                Model::finish(m.runs.get_mut(&i).unwrap(), status);
                                Res::Ok
                            }
                        };
                        (got, want)
                    }
                    Op::Cancel(i) => {
                        let got = classify(e.cancel(&wid(IDS[i])));
                        let want = match m.runs.get_mut(&i) {
                            None => Res::NotFound,
                            Some(r) => match r.status {
                                WorkflowStatus::Cancelled => Res::Ok,
                                WorkflowStatus::Pending => {
                                    Model::finish(r, WorkflowStatus::Cancelled);
                                    Res::Ok
                                }
                                _ => Res::AlreadyFinished,
                            },
                        };
                        (got, want)
                    }
                    Op::RetryFailed(i) => {
                        (classify(e.retry_failed(&wid(IDS[i]))), m.retry_failed(i))
                    }
                    Op::Renew(w, i) => {
                        let Some(lease) = held.get(&(w, i)).cloned() else { continue };
                        let got = match e.renew(&lease) {
                            Ok(renewed) => {
                                prop_assert_eq!(renewed.expires_at_ms, m.now + lease_ms);
                                held.insert((w, i), renewed);
                                Res::Ok
                            }
                            Err(err) => classify::<()>(Err(err)),
                        };
                        let want = match m.lease_ok(i, w, lease.attempt) {
                            Err(e) => e,
                            Ok(()) => {
                                let now = m.now;
                                let run = m.runs.get_mut(&i).unwrap();
                                run.lease = Some((w, lease.attempt, now + lease_ms));
                                Res::Ok
                            }
                        };
                        (got, want)
                    }
                    Op::Release(w, i) => {
                        let Some(lease) = held.get(&(w, i)) else { continue };
                        let got = classify(e.release(lease));
                        let want = match m.lease_ok(i, w, lease.attempt) {
                            Err(e) => e,
                            Ok(()) => { m.runs.get_mut(&i).unwrap().lease = None; Res::Ok }
                        };
                        (got, want)
                    }
                };
                prop_assert_eq!(&got, &want, "op #{} {:?}", step, op);

                // Stored state must match the model after every operation.
                prop_assert_eq!(e.next_wake_at().unwrap(), m.next_wake(), "next_wake_at after op #{}", step);
                for (i, run) in &m.runs {
                    let id = IDS[*i];
                    let info = e.get(&wid(id)).unwrap().unwrap();
                    prop_assert_eq!(info.status, run.status, "status of {} after op #{}", id, step);
                    prop_assert_eq!(info.attempt, run.attempt, "attempt of {} after op #{}", id, step);
                    prop_assert_eq!(
                        info.lease_owner.as_deref(),
                        run.lease.map(|(w, _, _)| WORKERS[w]),
                        "lease owner of {} after op #{}", id, step
                    );
                    prop_assert_eq!(
                        info.lease_expires_at_ms,
                        run.lease.map(|(_, _, exp)| exp),
                        "lease expiry of {} after op #{}", id, step
                    );
                    // History, sleeps and given-up steps included.
                    let history: Vec<(u32, String, Kind)> = e
                        .history(&wid(id))
                        .unwrap()
                        .iter()
                        .map(|(s, name, o)| (unpos(s), name.clone(), kind_of(o)))
                        .collect();
                    let want_history: Vec<(u32, String, Kind)> = run
                        .steps
                        .iter()
                        .map(|(s, st)| (*s, STEP_NAMES[st.name].to_string(), st.kind))
                        .collect();
                    prop_assert_eq!(history, want_history, "history of {} after op #{}", id, step);
                    let (steps, failures, timers) = stored(&e, id);
                    let want_steps: Vec<(u32, String, u32)> = run
                        .steps
                        .iter()
                        .map(|(s, st)| (*s, STEP_NAMES[st.name].to_string(), st.attempts))
                        .collect();
                    let want_failures: Vec<(u32, String, u32)> = run
                        .failures
                        .iter()
                        .map(|(s, (n, c))| (*s, STEP_NAMES[*n].to_string(), *c))
                        .collect();
                    prop_assert_eq!(steps, want_steps, "step attempts of {} after op #{}", id, step);
                    prop_assert_eq!(failures, want_failures, "failure counts of {} after op #{}", id, step);
                    prop_assert_eq!(timers, run.timer.into_iter().collect::<Vec<_>>(), "timers of {} after op #{}", id, step);
                }
            }
        }
    }
}
