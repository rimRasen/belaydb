//! Value types shared by the engine API.

use crate::error::{EngineError, EngineResult};
use crate::rng::RandomSource;

/// Longest accepted workflow ID, worker ID, name or encoding tag, in bytes.
pub const MAX_ID_LEN: usize = 255;

fn validate(kind: &'static str, s: &str) -> EngineResult<()> {
    if s.is_empty() {
        return Err(EngineError::InvalidArgument(format!(
            "{kind} must not be empty"
        )));
    }
    if s.len() > MAX_ID_LEN {
        return Err(EngineError::InvalidArgument(format!(
            "{kind} is {} bytes; the limit is {MAX_ID_LEN}",
            s.len()
        )));
    }
    if s.chars().any(char::is_control) {
        return Err(EngineError::InvalidArgument(format!(
            "{kind} must not contain control characters"
        )));
    }
    Ok(())
}

/// Caller-chosen identifier of a workflow run. Starting the same ID twice
/// never creates two runs (G2), so it doubles as an idempotency key.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct WorkflowId(String);

impl WorkflowId {
    /// Validate and wrap an ID: 1 to 255 bytes, no control characters.
    pub fn new(id: impl Into<String>) -> EngineResult<Self> {
        let id = id.into();
        validate("workflow id", &id)?;
        Ok(Self(id))
    }

    /// The ID as a string.
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl std::fmt::Display for WorkflowId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

/// Identifies one worker process. Random per process: after a restart a
/// worker is a new worker, and its predecessor's leases simply expire.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct WorkerId(String);

impl WorkerId {
    /// Validate and wrap a worker ID.
    pub fn new(id: impl Into<String>) -> EngineResult<Self> {
        let id = id.into();
        validate("worker id", &id)?;
        Ok(Self(id))
    }

    /// A random 128-bit worker ID in hex.
    pub fn random(rng: &mut dyn RandomSource) -> Self {
        Self(format!("{:016x}{:016x}", rng.next_u64(), rng.next_u64()))
    }

    /// The ID as a string.
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl std::fmt::Display for WorkerId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

/// Opaque user data plus the name of its encoding (e.g. "json"). The core
/// never looks inside (DECISIONS D8).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Payload {
    /// The encoded bytes.
    pub bytes: Vec<u8>,
    /// Encoding tag chosen by the SDK.
    pub encoding: String,
}

impl Payload {
    /// Build a payload, validating the encoding tag.
    pub fn new(bytes: impl Into<Vec<u8>>, encoding: impl Into<String>) -> EngineResult<Self> {
        let encoding = encoding.into();
        validate("encoding", &encoding)?;
        Ok(Self {
            bytes: bytes.into(),
            encoding,
        })
    }
}

/// Stored state of a workflow run.
///
/// There is no "running" state: a pending run with an unexpired lease is
/// running (DECISIONS D29).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WorkflowStatus {
    /// Not finished. May be leased by a worker, sleeping, or waiting.
    Pending,
    /// Finished with an output.
    Completed,
    /// Finished with an error.
    Failed,
    /// Cancelled before finishing.
    Cancelled,
}

impl WorkflowStatus {
    pub(crate) fn as_db(self) -> &'static str {
        match self {
            WorkflowStatus::Pending => "pending",
            WorkflowStatus::Completed => "completed",
            WorkflowStatus::Failed => "failed",
            WorkflowStatus::Cancelled => "cancelled",
        }
    }

    pub(crate) fn from_db(s: &str) -> EngineResult<Self> {
        Ok(match s {
            "pending" => WorkflowStatus::Pending,
            "completed" => WorkflowStatus::Completed,
            "failed" => WorkflowStatus::Failed,
            "cancelled" => WorkflowStatus::Cancelled,
            other => {
                return Err(EngineError::Corrupt(format!(
                    "unknown workflow status {other:?}"
                )));
            }
        })
    }

    /// Whether this is a final state (G7: never changes once reached).
    pub fn is_terminal(self) -> bool {
        !matches!(self, WorkflowStatus::Pending)
    }
}

/// How a step or workflow ended.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Outcome {
    /// Succeeded with this result.
    Ok(Payload),
    /// Failed with this (encoded) error.
    Err(Payload),
}

impl Outcome {
    pub(crate) fn parts(&self) -> (&'static str, &Payload) {
        match self {
            Outcome::Ok(p) => ("ok", p),
            Outcome::Err(p) => ("err", p),
        }
    }
}

/// Permission for one worker to execute one run, until `expires_at_ms`.
///
/// `attempt` is a fencing token: it increases on every claim, and every
/// write made under a lease checks it, so a worker that lost its lease
/// (expired and re-claimed by another) can never write again (G6).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Lease {
    /// The run this lease is for.
    pub workflow_id: WorkflowId,
    /// The workflow's registered name (which function to run).
    pub name: String,
    /// The workflow's input.
    pub input: Option<Payload>,
    /// Worker holding the lease.
    pub owner: WorkerId,
    /// Fencing token: number of times this run has been claimed.
    pub attempt: u32,
    /// Wall-clock expiry, ms since the Unix epoch.
    pub expires_at_ms: u64,
}

/// What `start_workflow` did.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StartOutcome {
    /// A new run was created.
    Started,
    /// A run with this ID already existed; nothing was changed (G2).
    AlreadyExists {
        /// Name of the existing run (may differ from the requested one).
        name: String,
        /// Its current status.
        status: WorkflowStatus,
    },
}

/// A workflow run as stored.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorkflowInfo {
    /// Run ID.
    pub id: WorkflowId,
    /// Registered name.
    pub name: String,
    /// Current status.
    pub status: WorkflowStatus,
    /// Final outcome, once completed or failed.
    pub outcome: Option<Outcome>,
    /// Times claimed so far.
    pub attempt: u32,
    /// Current lease holder, if any (may be expired).
    pub lease_owner: Option<String>,
    /// Lease expiry, if leased.
    pub lease_expires_at_ms: Option<u64>,
    /// Creation time, ms since epoch.
    pub created_at_ms: u64,
    /// Last change, ms since epoch.
    pub updated_at_ms: u64,
}

/// Stable idempotency key for one step of one run (G4). Same value on every
/// retry of that step, different for every other step. Length-prefixed so no
/// choice of workflow ID can collide with another (ID, index) pair.
pub fn step_idempotency_key(workflow_id: &WorkflowId, step_index: u32) -> String {
    let id = workflow_id.as_str();
    format!("{}:{}:{}", id.len(), id, step_index)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ids_are_validated() {
        assert!(WorkflowId::new("").is_err());
        assert!(WorkflowId::new("a".repeat(256)).is_err());
        assert!(WorkflowId::new("bad\nid").is_err());
        assert!(WorkflowId::new("order-42/charge").is_ok());
        assert!(WorkflowId::new("é".repeat(127)).is_ok()); // 254 bytes
    }

    #[test]
    fn g4_idempotency_keys_are_stable_and_unambiguous() {
        let a = WorkflowId::new("a:1").unwrap_or_else(|e| panic!("{e}"));
        let b = WorkflowId::new("a").unwrap_or_else(|e| panic!("{e}"));
        assert_eq!(step_idempotency_key(&a, 2), step_idempotency_key(&a, 2));
        // Naive "id:index" would make ("a:1", 2) and ("a", "1:2") look alike.
        assert_ne!(step_idempotency_key(&a, 2), step_idempotency_key(&b, 12));
        assert_ne!(step_idempotency_key(&a, 2), "a:1:2");
    }

    #[test]
    fn status_round_trips() {
        for s in [
            WorkflowStatus::Pending,
            WorkflowStatus::Completed,
            WorkflowStatus::Failed,
            WorkflowStatus::Cancelled,
        ] {
            assert_eq!(WorkflowStatus::from_db(s.as_db()).ok(), Some(s));
        }
        assert!(WorkflowStatus::from_db("running").is_err());
    }
}
