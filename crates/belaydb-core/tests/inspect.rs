//! The reads that operator tools are built on: run states, filters, counts and
//! the details of one run.

#![allow(clippy::unwrap_used, missing_docs)]

use std::sync::Arc;
use std::time::Duration;

use belaydb_core::{
    Engine, EngineConfig, Lease, ManualClock, Outcome, Payload, RetryPolicy, RunFilter, RunState,
    StepPos, WorkerId, WorkflowId,
};
use belaydb_storage::{Store, StoreConfig};

const T0: u64 = 1_767_225_600_000;
const LEASE: Duration = Duration::from_secs(30);

fn wid(s: &str) -> WorkflowId {
    WorkflowId::new(s).unwrap()
}

fn json(s: &str) -> Payload {
    Payload::new(s, "json").unwrap()
}

struct Fixture {
    clock: Arc<ManualClock>,
    engine: Engine,
    // Last, so that the database is closed before its folder is deleted.
    _dir: tempfile::TempDir,
}

impl Fixture {
    fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let clock = Arc::new(ManualClock::new(T0));
        let store = Arc::new(Store::open(StoreConfig::new(dir.path().join("e.db"))).unwrap());
        let engine = Engine::new(store, clock.clone(), EngineConfig::default());
        Self {
            _dir: dir,
            clock,
            engine,
        }
    }

    /// Start a run and claim it. Only for runs that are the only ready one.
    fn begin(&self, id: &str, name: &str) -> Lease {
        self.engine
            .start_workflow(&wid(id), name, Some(json("[1]")))
            .unwrap();
        let worker = WorkerId::new("w").unwrap();
        let lease = self.engine.claim(&worker, 1).unwrap().pop().unwrap();
        assert_eq!(lease.workflow_id, wid(id));
        lease
    }

    fn ids(&self, state: Option<RunState>, name: Option<&str>, limit: usize) -> Vec<String> {
        let filter = RunFilter {
            state,
            name: name.map(str::to_owned),
            limit,
        };
        let runs = self.engine.list_runs(&filter).unwrap();
        for run in &runs {
            assert!(state.is_none_or(|s| s == run.state), "{run:?}");
            assert_eq!(self.engine.get(&run.id).unwrap().as_ref(), Some(run));
        }
        let ids: Vec<_> = runs.into_iter().map(|r| r.id).collect();
        assert_eq!(self.engine.run_ids(&filter).unwrap(), ids);
        ids.iter().map(|id| id.as_str().to_owned()).collect()
    }
}

/// The state is worked out twice, in SQL to filter and in Rust to report.
/// `Fixture::ids` checks that they agree.
#[test]
fn runs_are_listed_and_counted_by_state() {
    let f = Fixture::new();
    let e = &f.engine;
    e.complete(&f.begin("done", "a"), Outcome::Ok(json("1")))
        .unwrap();
    f.clock.advance(Duration::from_millis(1));
    e.complete(&f.begin("bad", "b"), Outcome::Err(json("2")))
        .unwrap();
    f.begin("gone", "a");
    e.cancel(&wid("gone")).unwrap();
    let hour = Duration::from_secs(3600);
    e.sleep(&f.begin("nap", "a"), 0, "zzz", hour).unwrap();
    f.begin("busy", "b");
    e.start_workflow(&wid("new"), "a", None).unwrap();

    for (state, id) in [
        (RunState::Ready, "new"),
        (RunState::Running, "busy"),
        (RunState::Sleeping, "nap"),
        (RunState::Completed, "done"),
        (RunState::Failed, "bad"),
        (RunState::Cancelled, "gone"),
    ] {
        assert_eq!(f.ids(Some(state), None, 10), [id], "{state}");
    }
    // Newest first; equal times by id, descending.
    let all = ["new", "nap", "gone", "busy", "bad", "done"];
    assert_eq!(f.ids(None, None, 10), all);
    assert_eq!(f.ids(None, None, 2), all[..2]);
    assert_eq!(f.ids(None, Some("b"), 10), ["busy", "bad"]);
    assert_eq!(f.ids(Some(RunState::Ready), Some("b"), 10), [""; 0]);
    let one = |name: &str, state| (name.to_owned(), state, 1);
    assert_eq!(
        e.count_runs().unwrap(),
        [
            one("a", RunState::Ready),
            one("a", RunState::Sleeping),
            one("a", RunState::Completed),
            one("a", RunState::Cancelled),
            one("b", RunState::Running),
            one("b", RunState::Failed),
        ]
    );

    // An expired lease means that nobody is running it, also at the very
    // millisecond at which `claim` would hand it out.
    f.clock.advance(LEASE);
    assert_eq!(f.ids(Some(RunState::Running), None, 10), [""; 0]);
    assert_eq!(f.ids(Some(RunState::Ready), None, 10), ["new", "busy"]);
    f.clock.advance(hour - LEASE);
    assert_eq!(f.ids(Some(RunState::Sleeping), None, 10), [""; 0]);
}

#[test]
fn inspect_shows_steps_and_pending_retries() {
    let f = Fixture::new();
    let e = &f.engine;
    assert_eq!(e.inspect(&wid("nope")).unwrap(), None);
    let policy = RetryPolicy {
        max_attempts: 3,
        initial_backoff: Duration::from_secs(10),
        max_backoff: Duration::from_secs(10),
    };
    let lease = f.begin("r", "flow");
    e.fail_step(&lease, 0, "flaky", json("\"e1\""), &policy)
        .unwrap();
    f.clock.advance(Duration::from_secs(10));
    let worker = WorkerId::new("w2").unwrap();
    let lease = e.claim(&worker, 1).unwrap().pop().unwrap();
    e.record_step(&lease, 0, "flaky", Outcome::Ok(json("7")))
        .unwrap();
    let branch = StepPos::new("10", 0).unwrap();
    e.record_step(&lease, branch.clone(), "p", Outcome::Err(json("8")))
        .unwrap();
    e.fail_step(&lease, 1, "later", json("\"e2\""), &policy)
        .unwrap();

    let run = e.inspect(&wid("r")).unwrap().unwrap();
    assert_eq!(run.info.state, RunState::Sleeping);
    assert_eq!(run.info.attempt, 2);
    let wake = run.info.wake_at_ms.unwrap();
    assert!((T0 + 15_000..=T0 + 20_000).contains(&wake), "{wake}");
    assert_eq!(run.input, Some(json("[1]")));
    let steps: Vec<_> = run
        .steps
        .iter()
        .map(|s| (s.pos.clone(), s.name.as_str(), s.attempts, s.finished_at_ms))
        .collect();
    assert_eq!(
        steps,
        [
            (0.into(), "flaky", 2, T0 + 10_000),
            (branch, "p", 1, T0 + 10_000)
        ]
    );
    assert_eq!(run.steps[1].outcome, Outcome::Err(json("8")));
    let [retry] = &run.retrying[..] else {
        panic!("{:?}", run.retrying)
    };
    assert_eq!((retry.pos.clone(), retry.failures), (1.into(), 1));
    assert_eq!(retry.last_error, json("\"e2\""));
}
