//! A real database in a temporary folder, with a clock the test moves.
#![allow(dead_code, clippy::unwrap_used)]

use std::sync::Arc;
use std::time::Duration;

use belaydb_core::{
    Engine, EngineConfig, Lease, ManualClock, Outcome, Payload, StepPos, WorkerId, WorkflowId,
};
use belaydb_storage::{Store, StoreConfig};

pub const T0: u64 = 1_800_000_000_000;
pub const LEASE: Duration = Duration::from_secs(30);

pub struct Fixture {
    path: std::path::PathBuf,
    pub clock: Arc<ManualClock>,
    pub engine: Engine,
    // Last, so that the database is closed before its folder is deleted.
    _dir: tempfile::TempDir,
}

pub fn fixture() -> Fixture {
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
    let config = EngineConfig {
        lease_duration: LEASE,
        ..EngineConfig::default()
    };
    Engine::new(store, clock.clone(), config)
}

impl Fixture {
    /// Close the database and open it again, as after a restart.
    pub fn reopen(self) -> Self {
        let Fixture {
            _dir,
            path,
            clock,
            engine,
        } = self;
        drop(engine);
        let engine = engine_at(&path, &clock);
        Fixture {
            _dir,
            path,
            clock,
            engine,
        }
    }

    pub fn start(&self, id: &str) {
        self.engine
            .start_workflow(&wid(id), "flow", Some(json("{}")))
            .unwrap();
    }

    /// Start `id` and claim it. Nothing else may be claimable.
    pub fn running(&self, id: &str) -> Lease {
        self.start(id);
        self.claim_only(id)
    }

    /// Claim everything there is: it must be exactly the run `id`.
    pub fn claim_only(&self, id: &str) -> Lease {
        let mut leases = self.claim();
        assert_eq!(ids(&leases), [id]);
        leases.remove(0)
    }

    pub fn claim(&self) -> Vec<Lease> {
        self.engine.claim(&worker("w"), 100).unwrap()
    }

    pub fn advance(&self, seconds: u64) {
        self.clock.advance(Duration::from_secs(seconds));
    }

    pub fn finish(&self, lease: &Lease, output: &str) {
        self.engine
            .complete(lease, Outcome::Ok(json(output)))
            .unwrap();
    }
}

pub fn ids(leases: &[Lease]) -> Vec<&str> {
    leases.iter().map(|l| l.workflow_id.as_str()).collect()
}

pub fn wid(s: &str) -> WorkflowId {
    WorkflowId::new(s).unwrap()
}

pub fn worker(s: &str) -> WorkerId {
    WorkerId::new(s).unwrap()
}

pub fn json(s: &str) -> Payload {
    Payload::new(s.as_bytes(), "json").unwrap()
}

pub fn at(index: u32) -> StepPos {
    StepPos::from(index)
}

pub fn marker(encoding: &str, text: &str) -> Payload {
    Payload::new(text.as_bytes(), encoding).unwrap()
}
