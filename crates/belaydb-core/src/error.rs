//! Engine errors.

use crate::types::{StepPos, WorkflowId, WorkflowStatus};
use belaydb_storage::StoreError;

/// Result alias for engine operations.
pub type EngineResult<T> = Result<T, EngineError>;

/// Everything the engine API can fail with.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum EngineError {
    /// Storage failed. [`StoreError::is_retryable`] says whether to retry.
    #[error(transparent)]
    Store(#[from] StoreError),

    /// The caller's lease is no longer valid: it expired, another worker
    /// claimed the run, or the run left the pending state (G6). The worker
    /// must stop executing this run.
    #[error("lease on workflow {workflow_id} is no longer held (attempt {attempt})")]
    LeaseLost {
        /// The run.
        workflow_id: WorkflowId,
        /// The attempt (fencing token) the caller held.
        attempt: u32,
    },

    /// Workflow code called a different step than the one recorded at this
    /// position: the code changed or is not deterministic (G10).
    #[error(
        "workflow {workflow_id} diverged at step {step}: history has {recorded:?}, code called {called:?}"
    )]
    Divergence {
        /// The run.
        workflow_id: WorkflowId,
        /// Step position.
        step: StepPos,
        /// Step name stored in the history.
        recorded: String,
        /// Step name the code asked for now.
        called: String,
    },

    /// Workflow code called the step recorded at this position, but with other
    /// arguments, so its outcome belongs to another call (G10). The arguments
    /// themselves are not known to the engine.
    #[error(
        "workflow {workflow_id} diverged at step {step}: {name:?} was recorded with other arguments than the code passes now"
    )]
    ArgumentsChanged {
        /// The run.
        workflow_id: WorkflowId,
        /// Step position.
        step: StepPos,
        /// The step's name.
        name: String,
    },

    /// This step position already has a checkpoint (G3).
    #[error("step {step} of workflow {workflow_id} is already recorded")]
    StepAlreadyRecorded {
        /// The run.
        workflow_id: WorkflowId,
        /// Step position.
        step: StepPos,
    },

    /// No run with this ID.
    #[error("workflow {0} not found")]
    NotFound(WorkflowId),

    /// The run is in a terminal state and cannot change (G7).
    #[error("workflow {workflow_id} is already {status:?}")]
    AlreadyFinished {
        /// The run.
        workflow_id: WorkflowId,
        /// Its terminal status.
        status: WorkflowStatus,
    },

    /// Only a failed run can be retried.
    #[error("workflow {workflow_id} is {status:?}, not failed")]
    NotFailed {
        /// The run.
        workflow_id: WorkflowId,
        /// Its current status.
        status: WorkflowStatus,
    },

    /// A payload is over [`crate::EngineConfig::max_payload_bytes`]. Nothing
    /// was recorded.
    #[error(
        "payload of {size} bytes is over the limit of {limit}; store large data elsewhere and pass a reference to it"
    )]
    PayloadTooLarge {
        /// Size of the refused payload.
        size: usize,
        /// The configured limit.
        limit: usize,
    },

    /// No queue with this name: create it first ([`crate::Engine::set_queue`]).
    #[error("queue {0:?} does not exist")]
    QueueNotFound(String),

    /// An argument was invalid (empty ID, too long, ...).
    #[error("invalid argument: {0}")]
    InvalidArgument(String),

    /// The database holds a value the engine never writes.
    #[error("database holds unexpected data: {0}")]
    Corrupt(String),
}

impl From<belaydb_storage::rusqlite::Error> for EngineError {
    fn from(e: belaydb_storage::rusqlite::Error) -> Self {
        EngineError::Store(StoreError::Sqlite(e))
    }
}
