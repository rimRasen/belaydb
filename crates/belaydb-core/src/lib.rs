//! Core of the durable execution engine: the workflow state machine.
//!
//! Architecture rule: nondeterminism enters only through the [`Clock`] and
//! [`RandomSource`] traits, and storage only through `belaydb-storage`, so
//! the deterministic simulator (`belaydb-sim`) can drive the engine with fake
//! time and seeded randomness against real SQLite. `clippy.toml` bans the
//! std calls that would bypass the traits. (DECISIONS D9, D33.)

mod calendar;
pub mod clock;
mod engine;
mod error;
pub mod rng;
mod types;

pub use clock::{Clock, ManualClock, SystemClock};
pub use engine::{
    CANCELLED_ENCODING, CHILD_CONFLICT_ENCODING, CHILD_ENCODING, ChildStart, Engine, EngineConfig,
    NOT_FOUND_ENCODING, PruneFilter, Pruned, QueueInfo, QueueLimits, RECOVERY_LIMIT_ENCODING,
    RateLimit, SEND_ENCODING, SLEEP_ENCODING, StepTransaction, TIMEOUT_ENCODING,
    UNDELIVERABLE_ENCODING,
};
pub use error::{EngineError, EngineResult};
pub use rng::{RandomSource, SplitMix64};
pub use types::{
    Claimed, FailOutcome, Lease, MAX_FINGERPRINT_LEN, MAX_ID_LEN, NotYetSoFar, Outcome,
    ParkOutcome, Payload, PostponeOutcome, RetryPolicy, RetryingStep, RunDetails, RunFilter,
    RunRef, RunState, Schedule, ScheduleInfo, SendOutcome, SleepOutcome, StartOutcome, StepCall,
    StepPos, StepRecord, WaitOutcome, WaitingStep, WorkerId, WorkflowId, WorkflowInfo,
    WorkflowStatus, step_idempotency_key,
};
