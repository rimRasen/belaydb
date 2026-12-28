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

/// What a run is doing at a given moment, for people looking at it.
///
/// Derived from the stored status, lease and deadline together with the
/// current time. It is never stored, so it can't contradict them (DECISIONS
/// D29).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum RunState {
    /// Waiting for a worker: new, woken up, given back, or left behind by a
    /// worker whose lease expired.
    Ready,
    /// A worker holds a valid lease on it.
    Running,
    /// Suspended until a deadline: a durable sleep or a retry delay.
    Sleeping,
    /// Suspended until a message arrives or another run ends (or a deadline
    /// passes).
    Waiting,
    /// Finished with an output.
    Completed,
    /// Finished with an error.
    Failed,
    /// Cancelled before finishing.
    Cancelled,
}

impl RunState {
    /// Every state, in the order of a run's life.
    pub const ALL: [RunState; 7] = [
        RunState::Ready,
        RunState::Running,
        RunState::Sleeping,
        RunState::Waiting,
        RunState::Completed,
        RunState::Failed,
        RunState::Cancelled,
    ];

    /// Lower-case name, such as `"ready"`.
    pub fn as_str(self) -> &'static str {
        match self {
            RunState::Ready => "ready",
            RunState::Running => "running",
            RunState::Sleeping => "sleeping",
            RunState::Waiting => "waiting",
            RunState::Completed => "completed",
            RunState::Failed => "failed",
            RunState::Cancelled => "cancelled",
        }
    }
}

impl std::fmt::Display for RunState {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.pad(self.as_str())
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
    /// Which round of the run this is, from 1 (see
    /// [`crate::Engine::continue_as_new`]).
    pub round: u32,
    /// Wall-clock expiry, ms since the Unix epoch.
    pub expires_at_ms: u64,
}

/// The run whose history a caller asks for, and in which round.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RunRef<'a> {
    /// The run.
    pub id: &'a WorkflowId,
    /// The lease under which the caller executes it, if it does. Then only the
    /// round of that lease will do, but the lease may have expired.
    pub lease: Option<&'a Lease>,
}

impl<'a> From<&'a WorkflowId> for RunRef<'a> {
    fn from(id: &'a WorkflowId) -> Self {
        Self { id, lease: None }
    }
}

impl<'a> From<&'a Lease> for RunRef<'a> {
    fn from(lease: &'a Lease) -> Self {
        Self {
            id: &lease.workflow_id,
            lease: Some(lease),
        }
    }
}

/// What [`crate::Engine::claim_reporting`] did.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Claimed {
    /// The runs the worker may execute now.
    pub leases: Vec<Lease>,
    /// ID and name of the runs that this call failed because they kept losing
    /// their worker (see [`crate::EngineConfig::max_recoveries`]).
    pub given_up: Vec<(WorkflowId, String)>,
}

/// Longest fingerprint in a [`StepCall`], in bytes: enough for any common hash.
pub const MAX_FINGERPRINT_LEN: usize = 64;

/// A step as the workflow code calls it: its name and, optionally, a
/// fingerprint of its arguments.
///
/// The engine stores the fingerprint with the step's outcome and refuses to
/// return that outcome for another one. This finds two calls of the *same*
/// step that swapped places, which the name can't show (G10). The engine
/// compares bytes and never interprets them: how to hash arguments is up to
/// the SDK. Without a fingerprint on either side, only names are compared.
///
/// A plain `&str` converts to a call without a fingerprint.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct StepCall<'a> {
    pub(crate) name: &'a str,
    pub(crate) fingerprint: Option<&'a [u8]>,
}

impl<'a> StepCall<'a> {
    /// A call of the step `name` with this fingerprint, if any: 1 to
    /// [`MAX_FINGERPRINT_LEN`] bytes.
    pub fn new(name: &'a str, fingerprint: Option<&'a [u8]>) -> Self {
        Self { name, fingerprint }
    }
}

impl<'a> From<&'a str> for StepCall<'a> {
    fn from(name: &'a str) -> Self {
        Self::new(name, None)
    }
}

impl<'a> From<&'a String> for StepCall<'a> {
    fn from(name: &'a String) -> Self {
        Self::new(name, None)
    }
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
        /// Whether that run was started with the same input, byte for byte.
        same_input: bool,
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
    /// What it was doing when it was read.
    pub state: RunState,
    /// Final outcome, once completed or failed.
    pub outcome: Option<Outcome>,
    /// Times claimed so far.
    pub attempt: u32,
    /// Current lease holder, if any (may be expired).
    pub lease_owner: Option<String>,
    /// Lease expiry, if leased.
    pub lease_expires_at_ms: Option<u64>,
    /// Deadline of a suspended run (may have passed).
    pub wake_at_ms: Option<u64>,
    /// Times in a row it was taken over from a worker that vanished, without
    /// progress in between.
    pub recoveries: u32,
    /// Creation time, ms since epoch.
    pub created_at_ms: u64,
    /// Last change, ms since epoch.
    pub updated_at_ms: u64,
    /// Queue it was started in, if any.
    pub queue: Option<String>,
    /// The run that started it as a child, if any.
    pub parent_id: Option<WorkflowId>,
    /// Its round, from 1 (see [`crate::Engine::continue_as_new`]).
    pub round: u32,
}

/// Which runs [`crate::Engine::list_runs`] returns.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RunFilter {
    /// Only runs in this state.
    pub state: Option<RunState>,
    /// Only runs of the workflow with this registered name.
    pub name: Option<String>,
    /// At most this many.
    pub limit: usize,
}

/// One finished step of a run.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StepRecord {
    /// Where in the run it was called.
    pub pos: StepPos,
    /// Step name.
    pub name: String,
    /// Recorded outcome.
    pub outcome: Outcome,
    /// Executions that reported a result, including failed ones.
    pub attempts: u32,
    /// When it was recorded, ms since epoch.
    pub finished_at_ms: u64,
}

/// A step that failed and has retries left.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RetryingStep {
    /// Where in the run it was called.
    pub pos: StepPos,
    /// Step name.
    pub name: String,
    /// Failures so far.
    pub failures: u32,
    /// The most recent error.
    pub last_error: Payload,
    /// When it last failed, ms since epoch.
    pub failed_at_ms: u64,
}

/// A step that waits for a message, for another run, or for its next look.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WaitingStep {
    /// Where in the run it was called.
    pub pos: StepPos,
    /// Step name.
    pub name: String,
    /// When it gives up, when a sleep is over, or when a step that said "not
    /// yet" is due, ms since epoch. `None`: never.
    pub deadline_ms: Option<u64>,
    /// It sleeps: it waits for nothing but the deadline.
    pub is_sleep: bool,
    /// Set if it said "not yet" ([`crate::Engine::postpone_step`]).
    pub not_yet: Option<NotYetSoFar>,
}

/// How long a step has been saying "not yet".
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct NotYetSoFar {
    /// Executions so far, including any that failed.
    pub attempts: u32,
    /// When it said so for the first time, ms since epoch.
    pub since_ms: u64,
}

/// Everything stored about one run, read in one snapshot.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RunDetails {
    /// The run itself.
    pub info: WorkflowInfo,
    /// Its input.
    pub input: Option<Payload>,
    /// Finished steps, ordered by position.
    pub steps: Vec<StepRecord>,
    /// Steps waiting for a retry, ordered by position.
    pub retrying: Vec<RetryingStep>,
    /// Steps waiting for a message, another run or a time, ordered by position.
    pub waiting: Vec<WaitingStep>,
    /// Messages nobody has taken yet: topic and count, ordered by topic.
    pub unread: Vec<(String, u64)>,
    /// Changed pieces of code that the run took ([`crate::Engine::patched`]):
    /// the position of the step that came next, and the name of the change.
    pub patches: Vec<(StepPos, String)>,
}

/// Runs started by the calendar ([`crate::Engine::set_schedule`]).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Schedule {
    /// Name of the workflow to start.
    pub workflow: String,
    /// Five fields: minute, hour, day of month, month, day of week.
    pub cron: String,
    /// IANA name of the time zone whose clocks count, such as `Europe/Berlin`.
    pub timezone: String,
    /// Input of every run.
    pub input: Option<Payload>,
    /// Queue for the runs.
    pub queue: Option<String>,
    /// Leave a planned time out if it could not be started for this long.
    /// `None`: start it however late it is.
    pub max_delay: Option<std::time::Duration>,
}

/// A stored schedule.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ScheduleInfo {
    /// Its name. The IDs of its runs start with it.
    pub name: String,
    /// See [`Schedule`].
    pub workflow: String,
    /// See [`Schedule`].
    pub cron: String,
    /// See [`Schedule`].
    pub timezone: String,
    /// See [`Schedule`].
    pub queue: Option<String>,
    /// See [`Schedule`].
    pub max_delay: Option<std::time::Duration>,
    /// The next planned time. In the past if no worker has started it yet.
    pub next_at_ms: u64,
    /// The planned time of the last run it started.
    pub last_at_ms: Option<u64>,
}

/// How a failing step is retried (M4). Delays grow exponentially:
/// attempt n waits about `initial_backoff * 2^(n-1)`, capped at
/// `max_backoff`, with "equal jitter": half the delay is fixed and half is
/// random, so a retry is never immediate but many failing runs still spread
/// out instead of retrying in lockstep.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RetryPolicy {
    /// Total executions allowed, including the first. 1 = never retry.
    pub max_attempts: u32,
    /// Base delay before the first retry.
    pub initial_backoff: std::time::Duration,
    /// Upper bound on any single delay.
    pub max_backoff: std::time::Duration,
}

impl RetryPolicy {
    /// Never retry: the first failure is final.
    pub fn no_retry() -> Self {
        Self {
            max_attempts: 1,
            initial_backoff: std::time::Duration::ZERO,
            max_backoff: std::time::Duration::ZERO,
        }
    }

    pub(crate) fn validate(&self) -> EngineResult<()> {
        if self.max_attempts == 0 {
            return Err(EngineError::InvalidArgument(
                "retry policy max_attempts must be at least 1".into(),
            ));
        }
        if self.max_backoff < self.initial_backoff {
            return Err(EngineError::InvalidArgument(
                "retry policy max_backoff must be >= initial_backoff".into(),
            ));
        }
        Ok(())
    }

    /// Delay before the retry that follows failure number `failures`
    /// (1-based), with `jitter` drawn uniformly from `0..=1_000_000`.
    pub(crate) fn delay_ms(&self, failures: u32, jitter: u64) -> u64 {
        let initial = u64::try_from(self.initial_backoff.as_millis()).unwrap_or(u64::MAX);
        let cap = u64::try_from(self.max_backoff.as_millis()).unwrap_or(u64::MAX);
        let shift = failures.saturating_sub(1).min(63);
        let full = initial.saturating_mul(1u64 << shift).min(cap);
        let half = full / 2;
        let spread = full - half;
        // jitter/1e6 of the random half, computed without floating point.
        let random =
            u64::try_from(u128::from(spread) * u128::from(jitter) / 1_000_000).unwrap_or(spread);
        half + random
    }
}

/// Result of [`crate::Engine::sleep`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SleepOutcome {
    /// The sleep is over (or had zero length): continue the workflow.
    Elapsed,
    /// The run is now suspended until `wake_at_ms` and its lease was given
    /// back. The worker must stop executing it; any worker resumes it after
    /// the deadline (G8).
    Sleeping {
        /// Wall-clock deadline, ms since the Unix epoch.
        wake_at_ms: u64,
    },
}

/// Result of [`crate::Engine::send`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SendOutcome {
    /// The message was stored.
    Sent,
    /// A message with this idempotency key was already sent to the run;
    /// nothing was changed.
    Duplicate,
}

/// Result of a step that may have to wait, such as [`crate::Engine::recv`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WaitOutcome {
    /// The step is over, and this is its recorded outcome.
    Done(Outcome),
    /// Nothing yet. The caller still holds the lease.
    Waiting {
        /// When the wait ends without a result, ms since the Unix epoch.
        deadline_ms: Option<u64>,
    },
}

/// Result of [`crate::Engine::park`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ParkOutcome {
    /// The run is suspended and its lease was given back: the worker must stop
    /// executing it.
    Parked {
        /// Earliest deadline of the waiting steps, if any has one.
        wake_at_ms: Option<u64>,
    },
    /// One of the steps is over by now: ask them again. The lease is kept.
    Ready,
}

/// Result of [`crate::Engine::fail_step`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FailOutcome {
    /// The step will be retried. The run is suspended until `wake_at_ms`
    /// and its lease was given back: the worker must stop executing it.
    RetryScheduled {
        /// Failures of this step so far.
        failures: u32,
        /// Earliest time of the next attempt, ms since the Unix epoch.
        wake_at_ms: u64,
    },
    /// The retry budget is spent. The error is now the step's recorded
    /// outcome (`Outcome::Err`) and the workflow continues with it.
    GaveUp {
        /// Total executions of the step.
        attempts: u32,
    },
}

/// Result of [`crate::Engine::postpone_step`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PostponeOutcome {
    /// The step may be executed again from `until_ms` on. The caller still
    /// holds the lease; [`crate::Engine::park`] gives it back.
    Postponed {
        /// Wall-clock time, ms since the Unix epoch.
        until_ms: u64,
    },
    /// Its time is over. The error is now the step's recorded outcome
    /// ([`Outcome::Err`]) and the workflow continues with it.
    TimedOut {
        /// Total executions of the step.
        attempts: u32,
    },
}

/// Position of a step call within a run: the parallel branch it runs in, and
/// its place in that branch, counted from 0 in call order.
///
/// Branches exist because parallel parts of a workflow finish in any order.
/// With one counter for the whole run, which step gets which number would
/// depend on timing, and a replay could hand one branch another's results.
/// Numbering each branch on its own keeps every position the same on every
/// replay (G3, G10; DECISIONS D101).
///
/// The run's main line is the empty path. The n-th branch started from a
/// branch appends `n` to that branch's path. SDKs must number branches when
/// they are *started*, which workflow code does in a fixed order, never by
/// when they make progress.
///
/// A plain `u32` converts to that position on the main line.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct StepPos {
    branch: Vec<u32>,
    index: u32,
}

impl StepPos {
    /// Position `index` in the branch with this path text: `""` for the main
    /// line, else decimal numbers joined by dots, such as `"0"` or `"1.0"`.
    /// Only the canonical spelling is accepted (no signs or leading zeros),
    /// so one position can never be stored under two spellings.
    pub fn new(branch: &str, index: u32) -> EngineResult<Self> {
        let bad = || EngineError::InvalidArgument(format!("invalid branch path {branch:?}"));
        if branch.len() > MAX_ID_LEN {
            return Err(EngineError::InvalidArgument(format!(
                "branches are nested too deeply: the path is {} bytes; the limit is {MAX_ID_LEN}",
                branch.len()
            )));
        }
        let path = if branch.is_empty() {
            Vec::new()
        } else {
            branch
                .split('.')
                .map(|part| {
                    let n: u32 = part.parse().map_err(|_| bad())?;
                    if n.to_string() == part {
                        Ok(n)
                    } else {
                        Err(bad())
                    }
                })
                .collect::<EngineResult<_>>()?
        };
        Ok(Self {
            branch: path,
            index,
        })
    }

    /// The branch path as text; empty for the main line.
    pub fn branch(&self) -> String {
        let parts: Vec<String> = self.branch.iter().map(u32::to_string).collect();
        parts.join(".")
    }

    /// Place within the branch, from 0.
    pub fn index(&self) -> u32 {
        self.index
    }
}

impl From<u32> for StepPos {
    fn from(index: u32) -> Self {
        Self {
            branch: Vec::new(),
            index,
        }
    }
}

/// `2` on the main line, `1.0/2` in branch `1.0`.
impl std::fmt::Display for StepPos {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        if self.branch.is_empty() {
            write!(f, "{}", self.index)
        } else {
            write!(f, "{}/{}", self.branch(), self.index)
        }
    }
}

/// Stable idempotency key for one step of one run (G4). Same value on every
/// retry of that step, different for every other step. Length-prefixed so no
/// choice of workflow ID can collide with another (ID, position) pair.
///
/// Positions begin at 0 again in every round, so later rounds are in the key.
/// The first is not: its keys are those from before there were rounds.
pub fn step_idempotency_key(
    workflow_id: &WorkflowId,
    round: u32,
    step: impl Into<StepPos>,
) -> String {
    let (id, step) = (workflow_id.as_str(), step.into());
    match round {
        0 | 1 => format!("{}:{}:{}", id.len(), id, step),
        _ => format!("{}:{}:r{}:{}", id.len(), id, round, step),
    }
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
        assert_eq!(
            step_idempotency_key(&a, 1, 2),
            step_idempotency_key(&a, 1, 2)
        );
        // Naive "id:index" would make ("a:1", 2) and ("a", "1:2") look alike.
        assert_ne!(
            step_idempotency_key(&a, 1, 2),
            step_idempotency_key(&b, 1, 12)
        );
        assert_ne!(step_idempotency_key(&a, 1, 2), "a:1:2");
        // Main-line keys keep the format they had before branches existed.
        assert_eq!(step_idempotency_key(&b, 1, 2), "1:a:2");
        let keys: std::collections::BTreeSet<String> = ["", "0", "1", "0.0", "0.1"]
            .iter()
            .flat_map(|branch| (0..3).map(move |i| pos(branch, i)))
            .map(|p| step_idempotency_key(&b, 1, p))
            .collect();
        assert_eq!(keys.len(), 15);
    }

    fn pos(branch: &str, index: u32) -> StepPos {
        StepPos::new(branch, index).unwrap_or_else(|e| panic!("{e}"))
    }

    #[test]
    fn step_positions_have_one_spelling_and_a_numeric_order() {
        assert_eq!(pos("", 3), StepPos::from(3));
        assert_eq!(pos("1.0", 2).branch(), "1.0");
        assert_eq!(pos("1.0", 2).to_string(), "1.0/2");
        assert_eq!(pos("", 2).to_string(), "2");
        for bad in [
            ".",
            "0.",
            ".0",
            "01",
            "+1",
            "-1",
            " 1",
            "a",
            "1..2",
            "4294967296",
        ] {
            assert!(StepPos::new(bad, 0).is_err(), "{bad:?}");
        }
        assert!(StepPos::new(&["0"; 129].join("."), 0).is_err());
        // Main line first, then branches by number, not by text.
        let sorted = [pos("", 9), pos("2", 0), pos("2.0", 0), pos("10", 0)];
        assert!(sorted.is_sorted());
    }

    fn policy(max: u32, initial_ms: u64, cap_ms: u64) -> RetryPolicy {
        RetryPolicy {
            max_attempts: max,
            initial_backoff: std::time::Duration::from_millis(initial_ms),
            max_backoff: std::time::Duration::from_millis(cap_ms),
        }
    }

    #[test]
    fn backoff_doubles_caps_and_jitters_within_bounds() {
        let p = policy(10, 100, 1_000);
        // jitter 0 = lower bound (half), jitter max = full delay.
        assert_eq!(p.delay_ms(1, 0), 50);
        assert_eq!(p.delay_ms(1, 1_000_000), 100);
        assert_eq!(p.delay_ms(2, 1_000_000), 200);
        assert_eq!(p.delay_ms(3, 1_000_000), 400);
        assert_eq!(p.delay_ms(5, 1_000_000), 1_000); // capped
        assert_eq!(p.delay_ms(64, 0), 500); // no overflow on huge counts
        for j in [0, 1, 499_999, 1_000_000] {
            let d = p.delay_ms(4, j);
            assert!((400..=800).contains(&d), "{d}");
        }
    }

    #[test]
    fn retry_policy_is_validated() {
        assert!(policy(0, 1, 1).validate().is_err());
        assert!(policy(3, 10, 5).validate().is_err());
        assert!(policy(1, 0, 0).validate().is_ok());
        assert!(RetryPolicy::no_retry().validate().is_ok());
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
