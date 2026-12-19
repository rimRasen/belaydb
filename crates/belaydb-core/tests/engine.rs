//! Engine state-machine tests: one scenario per guarantee, then a
//! model-based property test comparing the engine with a reference model.

#![allow(clippy::unwrap_used, missing_docs)]

use std::sync::Arc;
use std::time::Duration;

use belaydb_core::{
    Engine, EngineConfig, EngineError, FailOutcome, Lease, ManualClock, Outcome, Payload,
    RetryPolicy, SleepOutcome, SplitMix64, StartOutcome, WorkerId, WorkflowId, WorkflowStatus,
};
use belaydb_storage::rusqlite::params;
use belaydb_storage::{Store, StoreConfig};

const T0: u64 = 1_767_225_600_000; // 2026-01-01T00:00:00Z
const LEASE: Duration = Duration::from_secs(30);

struct Fixture {
    _dir: tempfile::TempDir,
    path: std::path::PathBuf,
    clock: Arc<ManualClock>,
    engine: Engine,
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

fn engine_at(path: &std::path::Path, clock: &Arc<ManualClock>) -> Engine {
    let store = Arc::new(Store::open(StoreConfig::new(path)).unwrap());
    Engine::new(
        store,
        clock.clone(),
        EngineConfig {
            lease_duration: LEASE,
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
            status: WorkflowStatus::Pending
        }
    );
    drop(f.engine);
    let engine = engine_at(&f.path, &f.clock);
    let info = engine.get(&id).unwrap().unwrap();
    assert_eq!(info.name, "charge");
    assert_eq!(info.status, WorkflowStatus::Pending);
    assert_eq!(engine.list(None, 10).unwrap().len(), 1);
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
        Err(EngineError::StepAlreadyRecorded { index: 0, .. })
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
            index: 0,
            recorded,
            called,
            ..
        }) => {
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
                "INSERT INTO timers (workflow_id, idx, wake_at_ms) VALUES ('wf', 0, ?1)",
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

    use super::*;
    use proptest::prelude::*;
    use std::collections::BTreeMap;

    const IDS: [&str; 3] = ["w0", "w1", "w2"];
    const WORKERS: [&str; 2] = ["alice", "bob"];
    const STEP_NAMES: [&str; 2] = ["fetch", "send"];

    #[derive(Debug, Clone)]
    enum Op {
        Start(usize),
        Claim(usize, usize),
        Advance(u64),
        Record(usize, usize, u32, usize),
        Lookup(usize, u32, usize),
        Complete(usize, usize, bool),
        Cancel(usize),
        Renew(usize, usize),
        Release(usize, usize),
    }

    fn op() -> impl Strategy<Value = Op> {
        let id = 0..IDS.len();
        let w = 0..WORKERS.len();
        prop_oneof![
            3 => id.clone().prop_map(Op::Start),
            3 => (w.clone(), 1..3usize).prop_map(|(w, n)| Op::Claim(w, n)),
            2 => (0..40_000u64).prop_map(Op::Advance),
            5 => (w.clone(), id.clone(), 0..3u32, 0..STEP_NAMES.len())
                .prop_map(|(w, i, s, n)| Op::Record(w, i, s, n)),
            2 => (id.clone(), 0..3u32, 0..STEP_NAMES.len())
                .prop_map(|(i, s, n)| Op::Lookup(i, s, n)),
            2 => (w.clone(), id.clone(), any::<bool>()).prop_map(|(w, i, ok)| Op::Complete(w, i, ok)),
            1 => id.clone().prop_map(Op::Cancel),
            1 => (w.clone(), id.clone()).prop_map(|(w, i)| Op::Renew(w, i)),
            1 => (w, id).prop_map(|(w, i)| Op::Release(w, i)),
        ]
    }

    /// What an operation did, compared between model and engine.
    #[derive(Debug, Clone, PartialEq, Eq)]
    enum Res {
        Ok,
        Claimed(Vec<(String, u32)>),
        Found(Option<String>),
        LeaseLost,
        Divergence,
        AlreadyRecorded,
        NotFound,
        AlreadyFinished,
    }

    fn classify<T>(r: Result<T, EngineError>) -> Res {
        match r {
            Ok(_) => Res::Ok,
            Err(EngineError::LeaseLost { .. }) => Res::LeaseLost,
            Err(EngineError::Divergence { .. }) => Res::Divergence,
            Err(EngineError::StepAlreadyRecorded { .. }) => Res::AlreadyRecorded,
            Err(EngineError::NotFound(_)) => Res::NotFound,
            Err(EngineError::AlreadyFinished { .. }) => Res::AlreadyFinished,
            Err(e) => panic!("unexpected engine error: {e}"),
        }
    }

    #[derive(Debug, Clone)]
    struct Run {
        created: u64,
        status: WorkflowStatus,
        attempt: u32,
        lease: Option<(usize, u32, u64)>, // worker, attempt, expires
        steps: BTreeMap<u32, usize>,      // index -> step name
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

        fn claim(&mut self, w: usize, limit: usize) -> Vec<(String, u32)> {
            let now = self.now;
            let mut runnable: Vec<(u64, &str, usize)> = self
                .runs
                .iter()
                .filter(|(_, r)| {
                    r.status == WorkflowStatus::Pending
                        && r.lease.is_none_or(|(_, _, exp)| exp <= now)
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
                    r.lease = Some((w, r.attempt, now + lease_ms));
                    (name.to_string(), r.attempt)
                })
                .collect()
        }
    }

    proptest! {
        #![proptest_config(ProptestConfig { cases: 64, ..ProptestConfig::default() })]

        #[test]
        fn engine_matches_reference_model(ops in prop::collection::vec(op(), 1..80)) {
            let f = fixture();
            let mut m = Model { now: T0, ..Model::default() };
            // Leases the harness holds, per (worker, workflow).
            let mut held: BTreeMap<(usize, usize), Lease> = BTreeMap::new();
            let lease_ms = u64::try_from(LEASE.as_millis()).unwrap();

            for (step, op) in ops.iter().enumerate() {
                let (got, want) = match op.clone() {
                    Op::Start(i) => {
                        let got = match f.engine.start_workflow(&wid(IDS[i]), "flow", None).unwrap() {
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
                                });
                                Res::Ok
                            }
                        };
                        (got, want)
                    }
                    Op::Claim(w, n) => {
                        let leases = f.engine.claim(&worker(WORKERS[w]), n).unwrap();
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
                    Op::Record(w, i, s, n) => {
                        let Some(lease) = held.get(&(w, i)) else { continue };
                        let got = classify(f.engine.record_step(lease, s, STEP_NAMES[n], Outcome::Ok(json("1"))));
                        let want = match m.lease_ok(i, w, lease.attempt) {
                            Err(e) => e,
                            Ok(()) => {
                                let run = m.runs.get_mut(&i).unwrap();
                                match run.steps.get(&s) {
                                    Some(&rec) if rec == n => Res::AlreadyRecorded,
                                    Some(_) => Res::Divergence,
                                    None => { run.steps.insert(s, n); Res::Ok }
                                }
                            }
                        };
                        (got, want)
                    }
                    Op::Lookup(i, s, n) => {
                        let got = match f.engine.lookup_step(&wid(IDS[i]), s, STEP_NAMES[n]) {
                            Ok(found) => Res::Found(found.map(|_| STEP_NAMES[n].to_string())),
                            Err(e) => classify::<()>(Err(e)),
                        };
                        let want = match m.runs.get(&i).and_then(|r| r.steps.get(&s)) {
                            None => Res::Found(None),
                            Some(&rec) if rec == n => Res::Found(Some(STEP_NAMES[n].to_string())),
                            Some(_) => Res::Divergence,
                        };
                        (got, want)
                    }
                    Op::Complete(w, i, ok) => {
                        let Some(lease) = held.get(&(w, i)) else { continue };
                        let outcome = if ok { Outcome::Ok(json("1")) } else { Outcome::Err(json("1")) };
                        let got = classify(f.engine.complete(lease, outcome));
                        let want = match m.lease_ok(i, w, lease.attempt) {
                            Err(e) => e,
                            Ok(()) => {
                                let run = m.runs.get_mut(&i).unwrap();
                                run.status = if ok { WorkflowStatus::Completed } else { WorkflowStatus::Failed };
                                run.lease = None;
                                Res::Ok
                            }
                        };
                        (got, want)
                    }
                    Op::Cancel(i) => {
                        let got = classify(f.engine.cancel(&wid(IDS[i])));
                        let want = match m.runs.get_mut(&i) {
                            None => Res::NotFound,
                            Some(r) => match r.status {
                                WorkflowStatus::Cancelled => Res::Ok,
                                WorkflowStatus::Pending => {
                                    r.status = WorkflowStatus::Cancelled;
                                    r.lease = None;
                                    Res::Ok
                                }
                                _ => Res::AlreadyFinished,
                            },
                        };
                        (got, want)
                    }
                    Op::Renew(w, i) => {
                        let Some(lease) = held.get(&(w, i)).cloned() else { continue };
                        let got = match f.engine.renew(&lease) {
                            Ok(renewed) => {
                                prop_assert_eq!(renewed.expires_at_ms, m.now + lease_ms);
                                held.insert((w, i), renewed);
                                Res::Ok
                            }
                            Err(e) => classify::<()>(Err(e)),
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
                        let got = classify(f.engine.release(lease));
                        let want = match m.lease_ok(i, w, lease.attempt) {
                            Err(e) => e,
                            Ok(()) => { m.runs.get_mut(&i).unwrap().lease = None; Res::Ok }
                        };
                        (got, want)
                    }
                };
                prop_assert_eq!(&got, &want, "op #{} {:?}", step, op);

                // Stored state must match the model after every operation.
                for (i, run) in &m.runs {
                    let info = f.engine.get(&wid(IDS[*i])).unwrap().unwrap();
                    prop_assert_eq!(info.status, run.status, "status of {} after op #{}", IDS[*i], step);
                    prop_assert_eq!(info.attempt, run.attempt, "attempt of {} after op #{}", IDS[*i], step);
                    prop_assert_eq!(
                        info.lease_owner.as_deref(),
                        run.lease.map(|(w, _, _)| WORKERS[w]),
                        "lease owner of {} after op #{}", IDS[*i], step
                    );
                    prop_assert_eq!(
                        f.engine.history(&wid(IDS[*i])).unwrap().len(),
                        run.steps.len()
                    );
                }
            }
        }
    }
}
