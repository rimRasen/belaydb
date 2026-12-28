//! The workflow state machine over the storage layer.
//!
//! Every state change runs as one write transaction on the store's writer
//! thread, and reads "now" from the injected [`Clock`] *inside* that
//! transaction, so lease checks use the time the change actually commits,
//! not the time the request was queued.
//!
//! Recovery needs no special code path: a crashed worker stops renewing its
//! lease, the lease expires, and the next `claim` picks the run up with a
//! higher attempt number (fencing token). Everything the old worker might
//! still try to write is rejected by the fencing check (G6).
//!
//! Durable sleep and retries (M4) reuse that machinery: a suspended run has a
//! deadline (`wake_at_ms`), `claim` skips runs whose deadline is ahead, and
//! suspending gives the lease back. So "wake up" is just "become claimable
//! again", and no deadline can fire early, whatever happens to the worker
//! that set it (G8).
//!
//! Waiting (M8, `engine/waits.rs`) differs in one point: a waiting run may
//! be woken early, by whatever it waits for, in the transaction that stores
//! that. A step that says "not yet" (`engine/not_yet.rs`) waits like a sleep.

use std::sync::{Arc, Mutex};
use std::time::Duration;

use belaydb_storage::Store;
use belaydb_storage::rusqlite::{Connection, OptionalExtension, params};

use crate::clock::Clock;
use crate::error::{EngineError, EngineResult};
use crate::rng::{RandomSource, SplitMix64};
use crate::types::{
    Claimed, FailOutcome, Lease, MAX_FINGERPRINT_LEN, MAX_ID_LEN, NotYetSoFar, Outcome,
    ParkOutcome, Payload, PostponeOutcome, RetryPolicy, RetryingStep, RunDetails, RunFilter,
    RunRef, RunState, SendOutcome, SleepOutcome, StartOutcome, StepCall, StepPos, StepRecord,
    WaitOutcome, WaitingStep, WorkerId, WorkflowId, WorkflowInfo, WorkflowStatus,
};

mod children;
mod messages;
mod not_yet;
mod patches;
mod prune;
mod queues;
mod rounds;
mod schedules;
mod transactions;
mod waits;
pub use children::{
    CANCELLED_ENCODING, CHILD_CONFLICT_ENCODING, CHILD_ENCODING, ChildStart, NOT_FOUND_ENCODING,
};
pub use messages::{SEND_ENCODING, UNDELIVERABLE_ENCODING};
pub use prune::{PruneFilter, Pruned};
pub use queues::{QueueInfo, QueueLimits, RateLimit};
pub use transactions::StepTransaction;
pub use waits::TIMEOUT_ENCODING;

/// Encoding tag of the checkpoint a durable sleep records. Its bytes are the
/// wake-up deadline in ms since the epoch, as decimal text.
pub const SLEEP_ENCODING: &str = "belaydb.sleep";

/// Encoding tag of the error the engine itself records when it gives up on a
/// run that keeps losing its worker (see [`EngineConfig::max_recoveries`]).
/// Its bytes are the number of recoveries, as decimal text.
pub const RECOVERY_LIMIT_ENCODING: &str = "belaydb.recovery-limit";

/// Engine tuning.
#[derive(Debug, Clone)]
pub struct EngineConfig {
    /// How long a claim or renewal lasts. Workers should renew well before
    /// this (e.g. at a third of it). Also bounds how long a crashed worker's
    /// runs stay stuck before another worker takes them over.
    pub lease_duration: Duration,
    /// How many times in a row a run may be taken over from a worker whose
    /// lease expired, without finishing a step in between. After that the run
    /// is failed instead of handed out again.
    ///
    /// A step that kills its process (out of memory, a crashing C extension)
    /// never reports a failure, so its retry policy can't stop it: without
    /// this limit it takes down one worker after another, forever. Recording a
    /// step, a sleep or a step failure sets the count back to zero.
    pub max_recoveries: u32,
    /// Largest input, step result, error or output, in bytes. Large data
    /// belongs elsewhere, with a reference to it in the payload: every
    /// payload is written to the database twice (WAL, then the file) and
    /// read again on every replay.
    pub max_payload_bytes: usize,
    /// How long user code may keep a transaction open, not counting the time
    /// its statements take. Nothing else is written meanwhile, by any
    /// process, not even a lease renewal. Keep it below the store's busy
    /// timeout, which is how long other processes wait.
    pub max_transaction: Duration,
}

impl Default for EngineConfig {
    fn default() -> Self {
        Self {
            lease_duration: Duration::from_secs(30),
            max_recoveries: 20,
            max_payload_bytes: 2 * 1024 * 1024,
            max_transaction: Duration::from_secs(4),
        }
    }
}

/// Handle to the engine. Cheap to clone; share freely between threads.
#[derive(Clone)]
pub struct Engine {
    store: Arc<Store>,
    clock: Arc<dyn Clock>,
    /// Retry jitter. Behind a trait like the clock, so a simulator seed
    /// fixes every delay (DECISIONS D9).
    rng: Arc<Mutex<Box<dyn RandomSource>>>,
    lease_ms: i64,
    max_recoveries: u32,
    max_payload_bytes: usize,
    max_transaction: Duration,
}

impl std::fmt::Debug for Engine {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Engine")
            .field("store", &self.store)
            .field("lease_ms", &self.lease_ms)
            .finish_non_exhaustive()
    }
}

fn to_i64(ms: u64) -> i64 {
    i64::try_from(ms).unwrap_or(i64::MAX)
}

fn to_u64(ms: i64) -> u64 {
    u64::try_from(ms).unwrap_or(0)
}

fn to_u32(v: i64, what: &str) -> EngineResult<u32> {
    u32::try_from(v).map_err(|_| EngineError::Corrupt(format!("{what} out of range: {v}")))
}

fn validate_name(name: &str) -> EngineResult<()> {
    if name.is_empty() || name.len() > MAX_ID_LEN || name.chars().any(char::is_control) {
        return Err(EngineError::InvalidArgument(format!(
            "name must be 1-{MAX_ID_LEN} bytes without control characters, got {name:?}"
        )));
    }
    Ok(())
}

/// Lease row as stored, used by the fencing check.
struct LeaseRow {
    status: String,
    owner: Option<String>,
    attempt: i64,
    expires: Option<i64>,
}

/// The fencing check (G6): the run must be pending, leased to this worker
/// at this attempt, and the lease unexpired at `now`.
fn check_lease(c: &Connection, lease: &Lease, now: i64) -> EngineResult<()> {
    let row = c
        .query_row(
            "SELECT status, lease_owner, attempt, lease_expires_at_ms FROM workflows WHERE id = ?1",
            params![lease.workflow_id.as_str()],
            |r| {
                Ok(LeaseRow {
                    status: r.get(0)?,
                    owner: r.get(1)?,
                    attempt: r.get(2)?,
                    expires: r.get(3)?,
                })
            },
        )
        .optional()?;
    let Some(row) = row else {
        return Err(EngineError::NotFound(lease.workflow_id.clone()));
    };
    let held = row.status == "pending"
        && row.owner.as_deref() == Some(lease.owner.as_str())
        && row.attempt == i64::from(lease.attempt)
        && row.expires.is_some_and(|e| e > now);
    if held {
        Ok(())
    } else {
        Err(EngineError::LeaseLost {
            workflow_id: lease.workflow_id.clone(),
            attempt: lease.attempt,
        })
    }
}

/// Executions of an unfinished step that reported something.
#[derive(Debug, Clone, Copy, Default)]
struct Tries {
    /// Failures in a row: those since the last "not yet", if any. They count
    /// against the retry policy.
    failures: u32,
    /// All executions up to the last "not yet", failed ones included (D217).
    before: u32,
}

impl Tries {
    /// The number of the execution that is reporting now, from 1.
    fn this_one(self) -> u32 {
        self.before.saturating_add(self.failures).saturating_add(1)
    }
}

/// Check that nothing is recorded at `pos` yet, and return how many times
/// this step was already tried. A finished step or a failure recorded
/// under a different name is an error (G3, G10).
fn ensure_slot_free(
    c: &Connection,
    wf: &WorkflowId,
    pos: &StepPos,
    name: &str,
) -> EngineResult<Tries> {
    let existing: Option<String> = c
        .query_row(
            "SELECT name FROM steps WHERE workflow_id = ?1 AND branch = ?2 AND idx = ?3",
            params![wf.as_str(), pos.branch(), pos.index()],
            |r| r.get(0),
        )
        .optional()?;
    if let Some(recorded) = existing {
        return Err(if recorded == name {
            EngineError::StepAlreadyRecorded {
                workflow_id: wf.clone(),
                step: pos.clone(),
            }
        } else {
            EngineError::Divergence {
                workflow_id: wf.clone(),
                step: pos.clone(),
                recorded,
                called: name.to_owned(),
            }
        });
    }
    unfinished_tries(c, wf, pos, name)
}

/// How many times the unfinished step at `pos` was tried. If it failed or
/// waits, its name is already part of the history, so another name is a
/// divergence (G10).
fn unfinished_tries(
    c: &Connection,
    wf: &WorkflowId,
    pos: &StepPos,
    name: &str,
) -> EngineResult<Tries> {
    let before = check_waiting_name(c, wf, pos, name)?;
    let failed: Option<(String, i64)> = c
        .query_row(
            "SELECT name, failures FROM step_failures WHERE workflow_id = ?1 AND branch = ?2 AND idx = ?3",
            params![wf.as_str(), pos.branch(), pos.index()],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .optional()?;
    match failed {
        None => Ok(Tries {
            failures: 0,
            before,
        }),
        Some((recorded, _)) if recorded != name => Err(EngineError::Divergence {
            workflow_id: wf.clone(),
            step: pos.clone(),
            recorded,
            called: name.to_owned(),
        }),
        Some((_, failures)) => Ok(Tries {
            failures: to_u32(failures, "failures")?,
            before,
        }),
    }
}

/// A step that waits is part of the history too, so another name at its
/// position is a divergence (G10). Returns how many executions ended before
/// or with its last "not yet"; 0 for steps that wait for anything else.
fn check_waiting_name(
    c: &Connection,
    wf: &WorkflowId,
    pos: &StepPos,
    name: &str,
) -> EngineResult<u32> {
    let waiting: Option<(String, Option<i64>)> = c
        .query_row(
            "SELECT name, attempts FROM waits WHERE workflow_id = ?1 AND branch = ?2 AND idx = ?3",
            params![wf.as_str(), pos.branch(), pos.index()],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .optional()?;
    match waiting {
        Some((recorded, _)) if recorded != name => Err(EngineError::Divergence {
            workflow_id: wf.clone(),
            step: pos.clone(),
            recorded,
            called: name.to_owned(),
        }),
        Some((_, Some(attempts))) => to_u32(attempts, "attempts"),
        _ => Ok(0),
    }
}

/// A validated [`StepCall`] that can move to the writer thread.
#[derive(Debug)]
struct OwnedCall {
    name: String,
    fingerprint: Option<Vec<u8>>,
}

impl OwnedCall {
    fn new(call: StepCall<'_>) -> EngineResult<Self> {
        validate_name(call.name)?;
        if let Some(f) = call.fingerprint
            && !(1..=MAX_FINGERPRINT_LEN).contains(&f.len())
        {
            return Err(EngineError::InvalidArgument(format!(
                "a fingerprint has 1 to {MAX_FINGERPRINT_LEN} bytes, not {}",
                f.len()
            )));
        }
        Ok(Self {
            name: call.name.to_owned(),
            fingerprint: call.fingerprint.map(<[u8]>::to_vec),
        })
    }
}

/// Write the checkpoint for `pos` and clear its failure count and its wait, if
/// any. Finishing a step is progress, so the count of recoveries starts again.
fn insert_checkpoint(
    c: &Connection,
    wf: &WorkflowId,
    pos: &StepPos,
    call: &OwnedCall,
    outcome: &Outcome,
    attempts: u32,
    now: i64,
) -> EngineResult<()> {
    let (kind, payload) = outcome.parts();
    c.execute(
        "INSERT INTO steps
           (workflow_id, branch, idx, name, outcome, payload, encoding, attempts, finished_at_ms,
            fingerprint)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10)",
        params![
            wf.as_str(),
            pos.branch(),
            pos.index(),
            call.name,
            kind,
            payload.bytes,
            payload.encoding,
            attempts.max(1),
            now,
            call.fingerprint
        ],
    )?;
    c.execute(
        "DELETE FROM step_failures WHERE workflow_id = ?1 AND branch = ?2 AND idx = ?3",
        params![wf.as_str(), pos.branch(), pos.index()],
    )?;
    c.execute(
        "DELETE FROM waits WHERE workflow_id = ?1 AND branch = ?2 AND idx = ?3",
        params![wf.as_str(), pos.branch(), pos.index()],
    )?;
    c.execute(
        "UPDATE workflows SET recoveries = 0, updated_at_ms = ?1 WHERE id = ?2",
        params![now, wf.as_str()],
    )?;
    Ok(())
}

/// Suspend the run until `wake_at`: set its deadline and give the lease back.
/// Not claimable again before the deadline (G8).
fn suspend(c: &Connection, wf: &WorkflowId, wake_at: i64, now: i64) -> EngineResult<()> {
    c.execute(
        "UPDATE workflows
         SET wake_at_ms = ?1, recoveries = 0,
             lease_owner = NULL, lease_expires_at_ms = NULL, updated_at_ms = ?2
         WHERE id = ?3",
        params![wake_at, now, wf.as_str()],
    )?;
    Ok(())
}

/// The ways a run can be claimable, one query per partial index (schema v4).
/// Each takes (now, limit) and yields (created_at_ms, id). Runs in queues are
/// found by `queues::find_runnable`.
///
/// One query with `OR` would be simpler, but SQLite then scans every pending
/// run on every poll, which took about 50 ms with 100,000 sleeping runs.
const RUNNABLE: [&str; 3] = [
    // Free: read in claim order, so it stops after `limit` rows.
    "SELECT created_at_ms, id FROM workflows INDEXED BY workflows_free
     WHERE status = 'pending' AND lease_owner IS NULL AND wake_at_ms IS NULL
       AND waiting = 0 AND queue IS NULL AND ?1 IS NOT NULL
     ORDER BY created_at_ms, id LIMIT ?2",
    // Woken by a deadline: reads only the runs that are due, but all of those.
    "SELECT created_at_ms, id FROM workflows INDEXED BY workflows_waking
     WHERE status = 'pending' AND wake_at_ms IS NOT NULL AND wake_at_ms <= ?1
       AND queue IS NULL
     ORDER BY created_at_ms, id LIMIT ?2",
    // Left behind by a worker that stopped renewing. In a queue, such a run
    // still holds its slot, so taking it over needs no free one.
    "SELECT created_at_ms, id FROM workflows INDEXED BY workflows_leased
     WHERE status = 'pending' AND lease_owner IS NOT NULL AND lease_expires_at_ms <= ?1
     ORDER BY created_at_ms, id LIMIT ?2",
];

const NEXT_WAKE: &str = "SELECT min(wake_at_ms) FROM workflows INDEXED BY workflows_waking
     WHERE status = 'pending' AND wake_at_ms IS NOT NULL AND queue IS NULL";

/// Fail the runs whose lease expired once too often without progress. Returns
/// their IDs and names.
fn give_up_on_poison_runs(
    c: &Connection,
    max_recoveries: u32,
    now: i64,
) -> EngineResult<Vec<(WorkflowId, String)>> {
    let runs: Vec<(String, String)> = c
        .prepare_cached(
            "SELECT id, name FROM workflows INDEXED BY workflows_leased
             WHERE status = 'pending' AND lease_owner IS NOT NULL
               AND lease_expires_at_ms <= ?1 AND recoveries >= ?2",
        )?
        .query_map(params![now, max_recoveries], |r| Ok((r.get(0)?, r.get(1)?)))?
        .collect::<Result<_, _>>()?;
    let mut given_up = Vec::with_capacity(runs.len());
    for (id, name) in runs {
        let error = Outcome::Err(Payload {
            bytes: max_recoveries.to_string().into_bytes(),
            encoding: RECOVERY_LIMIT_ENCODING.to_owned(),
        });
        finish(c, &id, WorkflowStatus::Failed, Some(&error), now)?;
        given_up.push((WorkflowId::new(id)?, name));
    }
    Ok(given_up)
}

fn status_of(c: &Connection, id: &WorkflowId) -> EngineResult<WorkflowStatus> {
    let status: Option<String> = c
        .query_row(
            "SELECT status FROM workflows WHERE id = ?1",
            params![id.as_str()],
            |r| r.get(0),
        )
        .optional()?;
    match status {
        Some(s) => WorkflowStatus::from_db(&s),
        None => Err(EngineError::NotFound(id.clone())),
    }
}

/// A run to create.
struct NewRun<'a> {
    id: &'a WorkflowId,
    name: &'a str,
    input: Option<&'a Payload>,
    queue: Option<&'a str>,
    parent: Option<&'a WorkflowId>,
}

/// Create the run, or report the existing one with its ID (G2).
fn create_run(c: &Connection, run: &NewRun<'_>, now: i64) -> EngineResult<StartOutcome> {
    let (bytes, encoding) = match run.input {
        Some(p) => (Some(p.bytes.as_slice()), Some(p.encoding.as_str())),
        None => (None, None),
    };
    let existing: Option<(String, String, bool)> = c
        .query_row(
            "SELECT name, status,
                    CASE round WHEN 1 THEN input IS ?2 AND input_encoding IS ?3
                    ELSE first_input IS ?2 AND first_input_encoding IS ?3 END
             FROM workflows WHERE id = ?1",
            params![run.id.as_str(), bytes, encoding],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )
        .optional()?;
    if let Some((name, status, same_input)) = existing {
        return Ok(StartOutcome::AlreadyExists {
            name,
            status: WorkflowStatus::from_db(&status)?,
            same_input,
        });
    }
    if let Some(queue) = run.queue {
        queues::ensure_queue(c, queue)?;
    }
    c.execute(
        "INSERT INTO workflows (id, name, status, input, input_encoding, created_at_ms,
                                updated_at_ms, queue, parent_id)
         VALUES (?1, ?2, 'pending', ?3, ?4, ?5, ?5, ?6, ?7)",
        params![
            run.id.as_str(),
            run.name,
            bytes,
            encoding,
            now,
            run.queue,
            run.parent.map(WorkflowId::as_str)
        ],
    )?;
    Ok(StartOutcome::Started)
}

/// Move a run to a terminal state (G7), wake the runs that wait for it and drop what only a pending run needs.
fn finish(
    c: &Connection,
    id: &str,
    status: WorkflowStatus,
    outcome: Option<&Outcome>,
    now: i64,
) -> EngineResult<()> {
    let payload = outcome.map(|o| o.parts().1);
    c.execute(
        "UPDATE workflows
         SET status = ?1, output = ?2, output_encoding = ?3, wake_at_ms = NULL,
             waiting = 0, lease_owner = NULL, lease_expires_at_ms = NULL, updated_at_ms = ?4
         WHERE id = ?5",
        params![
            status.as_db(),
            payload.map(|p| p.bytes.as_slice()),
            payload.map(|p| p.encoding.as_str()),
            now,
            id
        ],
    )?;
    if status == WorkflowStatus::Failed {
        patches::remember_waiting_steps(c, id)?;
    }
    c.execute(
        "DELETE FROM step_failures WHERE workflow_id = ?1",
        params![id],
    )?;
    c.execute("DELETE FROM waits WHERE workflow_id = ?1", params![id])?;
    children::wake_waiters(c, id, now)
}

fn duration_ms(d: Duration) -> i64 {
    i64::try_from(d.as_millis()).unwrap_or(i64::MAX)
}

fn payload_from(bytes: Option<Vec<u8>>, encoding: Option<String>) -> EngineResult<Option<Payload>> {
    match (bytes, encoding) {
        (Some(bytes), Some(encoding)) => Ok(Some(Payload { bytes, encoding })),
        (None, None) => Ok(None),
        _ => Err(EngineError::Corrupt(
            "payload and encoding must be both set or both empty".into(),
        )),
    }
}

impl Engine {
    /// Build an engine over an open store.
    pub fn new(store: Arc<Store>, clock: Arc<dyn Clock>, config: EngineConfig) -> Self {
        let lease_ms = i64::try_from(config.lease_duration.as_millis())
            .unwrap_or(i64::MAX)
            .max(1);
        Self {
            store,
            clock,
            rng: Arc::new(Mutex::new(Box::new(SplitMix64::from_entropy()))),
            lease_ms,
            max_recoveries: config.max_recoveries,
            max_payload_bytes: config.max_payload_bytes,
            max_transaction: config.max_transaction,
        }
    }

    fn check_size(&self, payload: &Payload) -> EngineResult<()> {
        if payload.bytes.len() > self.max_payload_bytes {
            return Err(EngineError::PayloadTooLarge {
                size: payload.bytes.len(),
                limit: self.max_payload_bytes,
            });
        }
        Ok(())
    }

    /// Use `rng` for retry jitter (the simulator passes a seeded one).
    pub fn with_rng(mut self, rng: impl RandomSource + 'static) -> Self {
        self.rng = Arc::new(Mutex::new(Box::new(rng)));
        self
    }

    /// The underlying store.
    pub fn store(&self) -> &Arc<Store> {
        &self.store
    }

    /// Create a run, or report the existing one with this ID (G1, G2).
    /// Once this returns `Started`, the run survives any crash (G1).
    pub fn start_workflow(
        &self,
        id: &WorkflowId,
        name: &str,
        input: Option<Payload>,
    ) -> EngineResult<StartOutcome> {
        self.start(id, name, input, None)
    }

    fn start(
        &self,
        id: &WorkflowId,
        name: &str,
        input: Option<Payload>,
        queue: Option<String>,
    ) -> EngineResult<StartOutcome> {
        validate_name(name)?;
        if let Some(p) = &input {
            self.check_size(p)?;
        }
        let (id, name, clock) = (id.clone(), name.to_owned(), Arc::clone(&self.clock));
        self.store.write_with(move |c| {
            let run = NewRun {
                id: &id,
                name: &name,
                input: input.as_ref(),
                queue: queue.as_deref(),
                parent: None,
            };
            create_run(c, &run, to_i64(clock.now_unix_ms()))
        })
    }

    /// Lease up to `limit` runnable runs to `worker`, oldest first. Before
    /// that, start the runs of schedules that are due (G16).
    ///
    /// Runnable: pending, not leased (or lease expired), and not sleeping
    /// until a later time. Each claim increments the run's attempt number,
    /// which is the fencing token for every later write under this lease.
    ///
    /// A run whose lease expired again after
    /// [`max_recoveries`](EngineConfig::max_recoveries) takeovers in a row
    /// without progress is failed here instead. [`Engine::claim_reporting`]
    /// also says which.
    pub fn claim(&self, worker: &WorkerId, limit: usize) -> EngineResult<Vec<Lease>> {
        Ok(self.claim_reporting(worker, limit)?.leases)
    }

    /// Like [`Engine::claim`], and also returns the runs that this call gave
    /// up on, so that an SDK can tell somebody.
    pub fn claim_reporting(&self, worker: &WorkerId, limit: usize) -> EngineResult<Claimed> {
        if limit == 0 {
            return Ok(Claimed::default());
        }
        let (worker, clock, lease_ms) = (worker.clone(), Arc::clone(&self.clock), self.lease_ms);
        let max_recoveries = self.max_recoveries;
        self.store.write_with(move |c| {
            let now = to_i64(clock.now_unix_ms());
            let expires = now.saturating_add(lease_ms);
            let given_up = give_up_on_poison_runs(c, max_recoveries, now)?;
            schedules::start_due(c, now)?;

            // The oldest `limit` runs overall are among the oldest `limit` of
            // each kind.
            let sql_limit = i64::try_from(limit).unwrap_or(i64::MAX);
            let mut found: Vec<(i64, String)> = Vec::new();
            for sql in RUNNABLE {
                let mut select = c.prepare_cached(sql)?;
                let rows =
                    select.query_map(params![now, sql_limit], |r| Ok((r.get(0)?, r.get(1)?)))?;
                for row in rows {
                    found.push(row?);
                }
            }
            queues::find_runnable(c, now, sql_limit, &mut found)?;
            found.sort();
            found.truncate(limit);

            // The deadline, if any, has passed and done its job. On the right
            // of SET, columns still have their old values: an owner there
            // means we are taking the run over from a worker that vanished.
            let mut take = c.prepare_cached(
                "UPDATE workflows
                 SET lease_owner = ?1, lease_expires_at_ms = ?2, attempt = attempt + 1,
                     recoveries = recoveries + (lease_owner IS NOT NULL),
                     wake_at_ms = NULL, waiting = 0, updated_at_ms = ?3,
                     first_claimed_at_ms = coalesce(first_claimed_at_ms, ?3)
                 WHERE id = ?4
                 RETURNING name, input, input_encoding, attempt, round",
            )?;
            type Row = (String, Option<Vec<u8>>, Option<String>, i64, i64);
            let mut leases = Vec::with_capacity(found.len());
            for (_, id) in found {
                let (name, input, encoding, attempt, round): Row = take
                    .query_row(params![worker.as_str(), expires, now, id], |r| {
                        Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?))
                    })?;
                leases.push(Lease {
                    workflow_id: WorkflowId::new(id)?,
                    name,
                    input: payload_from(input, encoding)?,
                    owner: worker.clone(),
                    attempt: to_u32(attempt, "attempt")?,
                    round: to_u32(round, "round")?,
                    expires_at_ms: to_u64(expires),
                });
            }
            Ok(Claimed { leases, given_up })
        })
    }

    /// Extend a lease the caller still holds. Returns the renewed lease.
    pub fn renew(&self, lease: &Lease) -> EngineResult<Lease> {
        let (lease, clock, lease_ms) = (lease.clone(), Arc::clone(&self.clock), self.lease_ms);
        self.store.write_with(move |c| {
            let now = to_i64(clock.now_unix_ms());
            check_lease(c, &lease, now)?;
            let expires = now.saturating_add(lease_ms);
            c.execute(
                "UPDATE workflows SET lease_expires_at_ms = ?1, updated_at_ms = ?2 WHERE id = ?3",
                params![expires, now, lease.workflow_id.as_str()],
            )?;
            Ok(Lease {
                expires_at_ms: to_u64(expires),
                ..lease
            })
        })
    }

    /// Give a lease back early (e.g. graceful shutdown), so another worker
    /// can claim the run without waiting for expiry.
    pub fn release(&self, lease: &Lease) -> EngineResult<()> {
        let (lease, clock) = (lease.clone(), Arc::clone(&self.clock));
        self.store.write_with(move |c| {
            let now = to_i64(clock.now_unix_ms());
            check_lease(c, &lease, now)?;
            c.execute(
                "UPDATE workflows SET lease_owner = NULL, lease_expires_at_ms = NULL, updated_at_ms = ?1
                 WHERE id = ?2",
                params![now, lease.workflow_id.as_str()],
            )?;
            Ok(())
        })
    }

    /// Look up the checkpoint at `step`. `call` is the step the code is
    /// calling now; if history recorded a different step there, this fails
    /// with [`EngineError::Divergence`] instead of returning it, and if it
    /// recorded the same step with other arguments, with
    /// [`EngineError::ArgumentsChanged`] (G10). So does a different step that
    /// failed there and is waiting for its retry, so that the caller finds
    /// out before it runs the wrong step.
    /// `None` means the step has not finished yet and must be executed.
    ///
    /// Workers pass their lease as `run`: if the run is in another round by
    /// now, this fails with [`EngineError::LeaseLost`]. With only the ID, it
    /// looks at the round the run is in.
    pub fn lookup_step<'a>(
        &self,
        run: impl Into<RunRef<'a>>,
        step: impl Into<StepPos>,
        call: impl Into<StepCall<'a>>,
    ) -> EngineResult<Option<Outcome>> {
        let found = self.find_step(run, step, call)?;
        Ok(found.map(|s| s.outcome))
    }

    /// Like [`Engine::lookup_step`], with everything that is recorded about
    /// the step.
    pub fn find_step<'a>(
        &self,
        run: impl Into<RunRef<'a>>,
        step: impl Into<StepPos>,
        call: impl Into<StepCall<'a>>,
    ) -> EngineResult<Option<StepRecord>> {
        let (run, pos, call) = (run.into(), step.into(), call.into());
        let workflow_id = run.id;
        let row = self.store.read(|c| {
            if let Err(lost) = run.check_round(c)? {
                return Ok(Err(lost));
            }
            let row = c
                .prepare_cached(&format!("{STEP_SELECT} AND branch = ?2 AND idx = ?3"))?
                .query_row(
                    params![workflow_id.as_str(), pos.branch(), pos.index()],
                    step_from_row,
                )
                .optional()?;
            Ok(match row {
                Some(_) => Ok(row),
                // Arguments are not compared here: nothing is recorded that
                // could be returned for the wrong ones, and passing the right
                // ones is how a failing step gets repaired.
                None => unfinished_tries(c, workflow_id, &pos, call.name).map(|_| None),
            })
        })??;
        let Some(row) = row else {
            return Ok(None);
        };
        if row.name != call.name {
            return Err(EngineError::Divergence {
                workflow_id: workflow_id.clone(),
                step: pos,
                recorded: row.name,
                called: call.name.to_owned(),
            });
        }
        if let (Some(recorded), Some(called)) = (&row.fingerprint, call.fingerprint)
            && recorded != called
        {
            return Err(EngineError::ArgumentsChanged {
                workflow_id: workflow_id.clone(),
                step: pos,
                name: row.name,
            });
        }
        row.into_record().map(Some)
    }

    /// The first recorded step of `branch` at or after `index`, if any.
    ///
    /// SDKs ask this when workflow code returns, with the number of steps the
    /// branch called: a recorded step beyond that is one the code used to
    /// call and no longer does, which no lookup would ever notice (G10).
    pub fn recorded_from<'a>(
        &self,
        run: impl Into<RunRef<'a>>,
        from: impl Into<StepPos>,
    ) -> EngineResult<Option<(StepPos, String)>> {
        let (run, from) = (run.into(), from.into());
        let row: Option<(i64, String)> = self.store.read(|c| {
            if let Err(lost) = run.check_round(c)? {
                return Ok(Err(lost));
            }
            Ok(Ok(c
                .query_row(
                    "SELECT idx, name FROM steps
                 WHERE workflow_id = ?1 AND branch = ?2 AND idx >= ?3 ORDER BY idx LIMIT 1",
                    params![run.id.as_str(), from.branch(), from.index()],
                    |r| Ok((r.get(0)?, r.get(1)?)),
                )
                .optional()?))
        })??;
        row.map(|(idx, name)| {
            Ok((
                StepPos::new(&from.branch(), to_u32(idx, "step index")?)?,
                name,
            ))
        })
        .transpose()
    }

    /// Save the checkpoint for `step` (G3). Only the current lease
    /// holder can do this (G6). Once it returns, every later lookup returns
    /// this outcome.
    pub fn record_step<'a>(
        &self,
        lease: &Lease,
        step: impl Into<StepPos>,
        call: impl Into<StepCall<'a>>,
        outcome: Outcome,
    ) -> EngineResult<()> {
        let call = OwnedCall::new(call.into())?;
        self.check_size(outcome.parts().1)?;
        let pos = step.into();
        let (lease, clock) = (lease.clone(), Arc::clone(&self.clock));
        self.store.write_with(move |c| {
            let now = to_i64(clock.now_unix_ms());
            check_lease(c, &lease, now)?;
            let tries = ensure_slot_free(c, &lease.workflow_id, &pos, &call.name)?;
            insert_checkpoint(
                c,
                &lease.workflow_id,
                &pos,
                &call,
                &outcome,
                tries.this_one(),
                now,
            )
        })
    }

    /// Durable sleep at `step` (G8).
    ///
    /// The first call records the deadline (now + `duration`) as the step's
    /// checkpoint, suspends the run and gives the lease back: the worker must
    /// stop and the run becomes claimable again once the deadline has passed.
    /// When the workflow is replayed, the same call finds the checkpoint and
    /// returns [`SleepOutcome::Elapsed`]. A zero duration records the step and
    /// returns `Elapsed` without suspending.
    pub fn sleep(
        &self,
        lease: &Lease,
        step: impl Into<StepPos>,
        name: &str,
        duration: Duration,
    ) -> EngineResult<SleepOutcome> {
        let call = OwnedCall::new(name.into())?;
        let pos = step.into();
        let (lease, clock) = (lease.clone(), Arc::clone(&self.clock));
        self.store.write_with(move |c| {
            let now = to_i64(clock.now_unix_ms());
            check_lease(c, &lease, now)?;
            match ensure_slot_free(c, &lease.workflow_id, &pos, &call.name) {
                Ok(_) => {}
                // Replay after waking: the sleep is already in the history.
                Err(EngineError::StepAlreadyRecorded { .. }) => return Ok(SleepOutcome::Elapsed),
                Err(e) => return Err(e),
            }
            let wake_at = now.saturating_add(duration_ms(duration));
            let marker = Payload {
                bytes: wake_at.to_string().into_bytes(),
                encoding: SLEEP_ENCODING.to_owned(),
            };
            insert_checkpoint(
                c,
                &lease.workflow_id,
                &pos,
                &call,
                &Outcome::Ok(marker),
                1,
                now,
            )?;
            if wake_at <= now {
                return Ok(SleepOutcome::Elapsed);
            }
            suspend(c, &lease.workflow_id, wake_at, now)?;
            Ok(SleepOutcome::Sleeping {
                wake_at_ms: to_u64(wake_at),
            })
        })
    }

    /// Report that `step` failed with `error`.
    ///
    /// The failure count is durable, so a crash does not reset the retry
    /// budget. While attempts remain, the run is suspended until the backoff
    /// delay has passed and the lease is given back; the step then runs again
    /// on whichever worker claims the run. Once `policy.max_attempts`
    /// executions have failed in a row, with no [`Engine::postpone_step`] in
    /// between, the error becomes the step's recorded outcome
    /// ([`Outcome::Err`]) and the workflow continues with it.
    pub fn fail_step<'a>(
        &self,
        lease: &Lease,
        step: impl Into<StepPos>,
        call: impl Into<StepCall<'a>>,
        error: Payload,
        policy: &RetryPolicy,
    ) -> EngineResult<FailOutcome> {
        let call = OwnedCall::new(call.into())?;
        policy.validate()?;
        self.check_size(&error)?;
        let pos = step.into();
        let (lease, clock, rng, policy) = (
            lease.clone(),
            Arc::clone(&self.clock),
            Arc::clone(&self.rng),
            policy.clone(),
        );
        self.store.write_with(move |c| {
            let now = to_i64(clock.now_unix_ms());
            check_lease(c, &lease, now)?;
            let tries = ensure_slot_free(c, &lease.workflow_id, &pos, &call.name)?;
            let failures = tries.failures.saturating_add(1);
            if failures >= policy.max_attempts {
                insert_checkpoint(
                    c,
                    &lease.workflow_id,
                    &pos,
                    &call,
                    &Outcome::Err(error),
                    tries.this_one(),
                    now,
                )?;
                return Ok(FailOutcome::GaveUp {
                    attempts: tries.this_one(),
                });
            }
            c.execute(
                "INSERT INTO step_failures
                   (workflow_id, branch, idx, name, failures, last_error, last_error_encoding,
                    updated_at_ms)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)
                 ON CONFLICT (workflow_id, branch, idx) DO UPDATE SET
                   failures = excluded.failures, last_error = excluded.last_error,
                   last_error_encoding = excluded.last_error_encoding,
                   updated_at_ms = excluded.updated_at_ms",
                params![
                    lease.workflow_id.as_str(),
                    pos.branch(),
                    pos.index(),
                    call.name,
                    failures,
                    error.bytes,
                    error.encoding,
                    now
                ],
            )?;
            let jitter = rng
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .next_below(1_000_001);
            let delay = to_i64(policy.delay_ms(failures, jitter));
            let wake_at = now.saturating_add(delay);
            suspend(c, &lease.workflow_id, wake_at, now)?;
            Ok(FailOutcome::RetryScheduled {
                failures,
                wake_at_ms: to_u64(wake_at),
            })
        })
    }

    /// When a worker that found nothing to claim should look again: the
    /// earliest deadline of a suspended run, the next time of a schedule, or
    /// the end of a queue's rate limit. May be in the past (that run is claimable now).
    ///
    /// Runs in a queue without a free slot don't count: when a slot becomes
    /// free, or a message arrives, is known only by looking again.
    pub fn next_wake_at(&self) -> EngineResult<Option<u64>> {
        let now = to_i64(self.clock.now_unix_ms());
        let (timer, schedule, queue) = self.store.read(|c| {
            let timer: Option<i64> = c.prepare_cached(NEXT_WAKE)?.query_row([], |r| r.get(0))?;
            Ok((timer, schedules::next_due(c)?, queues::next_wake(c, now)))
        })?;
        let next = [timer, schedule, queue?].into_iter().flatten().min();
        Ok(next.map(to_u64))
    }

    /// Finish the run with its final outcome (G7). Only the lease holder can.
    pub fn complete(&self, lease: &Lease, outcome: Outcome) -> EngineResult<()> {
        self.check_size(outcome.parts().1)?;
        let (lease, clock) = (lease.clone(), Arc::clone(&self.clock));
        self.store.write_with(move |c| {
            let now = to_i64(clock.now_unix_ms());
            check_lease(c, &lease, now)?;
            let status = match outcome {
                Outcome::Ok(_) => WorkflowStatus::Completed,
                Outcome::Err(_) => WorkflowStatus::Failed,
            };
            finish(c, lease.workflow_id.as_str(), status, Some(&outcome), now)
        })
    }

    /// Put a failed run back to pending, for example after fixing the bug or
    /// the deployment that failed it. The only way out of a terminal state
    /// (G7), and only ever at someone's explicit request.
    ///
    /// Recorded steps are kept, so the run continues where it failed, with one
    /// exception: in each branch, if the *last* recorded step is a failure, it
    /// is removed so that the step runs again with a fresh retry budget.
    /// Otherwise the run would replay that failure and fail again. Earlier
    /// failures stay: the workflow handled them and went on.
    ///
    /// The run keeps its creation time, so it is claimed before newer runs.
    pub fn retry_failed(&self, id: &WorkflowId) -> EngineResult<()> {
        let (id, clock) = (id.clone(), Arc::clone(&self.clock));
        self.store.write_with(move |c| {
            let now = to_i64(clock.now_unix_ms());
            match status_of(c, &id)? {
                WorkflowStatus::Failed => {}
                status => {
                    return Err(EngineError::NotFailed {
                        workflow_id: id,
                        status,
                    });
                }
            }
            patches::remember_failed_steps(c, id.as_str())?;
            c.execute(
                "DELETE FROM steps AS s
                 WHERE workflow_id = ?1 AND outcome = 'err'
                   AND idx = (SELECT max(idx) FROM steps
                              WHERE workflow_id = ?1 AND branch = s.branch)",
                params![id.as_str()],
            )?;
            c.execute(
                "UPDATE workflows
                 SET status = 'pending', output = NULL, output_encoding = NULL,
                     recoveries = 0, updated_at_ms = ?1
                 WHERE id = ?2",
                params![now, id.as_str()],
            )?;
            Ok(())
        })
    }

    /// Cancel a run. Needs no lease: any worker still executing it gets
    /// `LeaseLost` on its next write. Cancelling an already-cancelled run
    /// succeeds; cancelling a completed or failed run fails (G7).
    ///
    /// Its unfinished children, and theirs, are cancelled in the same
    /// transaction (G13). Completing or failing a run leaves them alone.
    pub fn cancel(&self, id: &WorkflowId) -> EngineResult<()> {
        let (id, clock) = (id.clone(), Arc::clone(&self.clock));
        self.store.write_with(move |c| {
            let now = to_i64(clock.now_unix_ms());
            match status_of(c, &id)? {
                WorkflowStatus::Cancelled => Ok(()),
                WorkflowStatus::Pending => {
                    // Found first: the search goes through unfinished runs.
                    let below = children::unfinished_descendants(c, &id)?;
                    finish(c, id.as_str(), WorkflowStatus::Cancelled, None, now)?;
                    for child in below.iter().filter(|child| *child != id.as_str()) {
                        finish(c, child, WorkflowStatus::Cancelled, None, now)?;
                    }
                    Ok(())
                }
                finished => Err(EngineError::AlreadyFinished {
                    workflow_id: id,
                    status: finished,
                }),
            }
        })
    }

    /// Current state of one run.
    pub fn get(&self, id: &WorkflowId) -> EngineResult<Option<WorkflowInfo>> {
        let now = to_i64(self.clock.now_unix_ms());
        self.store
            .read(|c| Ok(select_info(c, id, now)?))?
            .transpose()
    }

    /// Runs, newest first, optionally filtered by status.
    pub fn list(
        &self,
        status: Option<WorkflowStatus>,
        limit: usize,
    ) -> EngineResult<Vec<WorkflowInfo>> {
        self.list_where(
            "?1 IS NULL OR status = ?1",
            status.map(WorkflowStatus::as_db),
            None,
            limit,
        )
    }

    /// Runs, newest first, optionally filtered by state and name. For people
    /// and tools, not for polling: it reads every run in the database.
    pub fn list_runs(&self, filter: &RunFilter) -> EngineResult<Vec<WorkflowInfo>> {
        self.list_where(
            &format!("?1 IS NULL OR {STATE_AT} = ?1"),
            filter.state.map(RunState::as_str),
            filter.name.as_deref(),
            filter.limit,
        )
    }

    /// IDs of the runs that [`Engine::list_runs`] returns, without reading
    /// their outputs: for acting on many runs at once.
    pub fn run_ids(&self, filter: &RunFilter) -> EngineResult<Vec<WorkflowId>> {
        let now = to_i64(self.clock.now_unix_ms());
        let limit = i64::try_from(filter.limit).unwrap_or(i64::MAX);
        let ids: Vec<String> = self.store.read(|c| {
            let mut st = c.prepare(&format!(
                "SELECT id FROM workflows
                 WHERE (?1 IS NULL OR {STATE_AT} = ?1) AND (?2 IS NULL OR name = ?2)
                 ORDER BY created_at_ms DESC, id DESC LIMIT ?3"
            ))?;
            let state = filter.state.map(RunState::as_str);
            let ids = st
                .query_map(params![state, filter.name, limit, now], |r| r.get(0))?
                .collect::<Result<Vec<_>, _>>()?;
            Ok(ids)
        })?;
        ids.into_iter().map(WorkflowId::new).collect()
    }

    /// `condition` may use `?1` (`value`) and `?4` (the current time).
    fn list_where(
        &self,
        condition: &str,
        value: Option<&str>,
        name: Option<&str>,
        limit: usize,
    ) -> EngineResult<Vec<WorkflowInfo>> {
        let now = to_i64(self.clock.now_unix_ms());
        let limit = i64::try_from(limit).unwrap_or(i64::MAX);
        let rows = self.store.read(|c| {
            // The inner query picks the rows without touching their outputs.
            // Sorting whole rows would read the output of every run there is.
            let mut st = c.prepare(&format!(
                "{INFO_SELECT} WHERE rowid IN (
                     SELECT rowid FROM workflows
                     WHERE ({condition}) AND (?2 IS NULL OR name = ?2) AND ?4 IS NOT NULL
                     ORDER BY created_at_ms DESC, id DESC LIMIT ?3)
                 ORDER BY created_at_ms DESC, id DESC"
            ))?;
            let rows = st
                .query_map(params![value, name, limit, now], |r| info_from_row(r, now))?
                .collect::<Result<Vec<_>, _>>()?;
            Ok(rows)
        })?;
        rows.into_iter().collect()
    }

    /// How many runs there are of each workflow in each state, by name.
    /// Reads every run, like [`Engine::list_runs`].
    pub fn count_runs(&self) -> EngineResult<Vec<(String, RunState, u64)>> {
        let now = to_i64(self.clock.now_unix_ms());
        let rows: Vec<(String, String, i64)> = self.store.read(|c| {
            let mut st = c.prepare(&format!(
                "SELECT name, {STATE_AT} AS state, count(*) FROM workflows
                 WHERE ?4 IS NOT NULL AND ?1 IS NULL AND ?2 IS NULL AND ?3 IS NULL
                 GROUP BY name, state"
            ))?;
            let none: Option<&str> = None;
            let rows = st
                .query_map(params![none, none, none, now], |r| {
                    Ok((r.get(0)?, r.get(1)?, r.get(2)?))
                })?
                .collect::<Result<Vec<_>, _>>()?;
            Ok(rows)
        })?;
        let mut counts = rows
            .into_iter()
            .map(|(name, state, n)| {
                let state = RunState::ALL
                    .into_iter()
                    .find(|s| s.as_str() == state)
                    .ok_or_else(|| EngineError::Corrupt(format!("unknown state {state:?}")))?;
                Ok((name, state, to_u64(n)))
            })
            .collect::<EngineResult<Vec<_>>>()?;
        counts.sort();
        Ok(counts)
    }

    /// The recorded step history of a run, ordered by position: the main
    /// line first, then each parallel branch.
    pub fn history(&self, id: &WorkflowId) -> EngineResult<Vec<(StepPos, String, Outcome)>> {
        let steps = self.store.read(|c| Ok(select_steps(c, id)?))?;
        Ok(steps_from_rows(steps)?
            .into_iter()
            .map(|s| (s.pos, s.name, s.outcome))
            .collect())
    }

    /// Everything stored about one run, or `None` if it doesn't exist.
    pub fn inspect(&self, id: &WorkflowId) -> EngineResult<Option<RunDetails>> {
        type Input = (Option<Vec<u8>>, Option<String>);
        type FailureRow = (
            String,
            i64,
            String,
            i64,
            Option<Vec<u8>>,
            Option<String>,
            i64,
        );
        type WaitRow = (
            String,
            i64,
            String,
            Option<i64>,
            bool,
            Option<i64>,
            Option<i64>,
        );
        let now = to_i64(self.clock.now_unix_ms());
        // One read, so that the parts belong together even while a worker is
        // executing the run.
        let found = self.store.read(|c| {
            let Some(info) = select_info(c, id, now)? else {
                return Ok(None);
            };
            let input: Input = c.query_row(
                "SELECT input, input_encoding FROM workflows WHERE id = ?1",
                params![id.as_str()],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )?;
            let mut st = c.prepare(
                "SELECT branch, idx, name, failures, last_error, last_error_encoding, updated_at_ms
                 FROM step_failures WHERE workflow_id = ?1",
            )?;
            let failures = st
                .query_map(params![id.as_str()], |r| {
                    Ok((
                        r.get(0)?,
                        r.get(1)?,
                        r.get(2)?,
                        r.get(3)?,
                        r.get(4)?,
                        r.get(5)?,
                        r.get(6)?,
                    ))
                })?
                .collect::<Result<Vec<FailureRow>, _>>()?;
            let waits = c
                .prepare(
                    // A step that failed after its last "not yet" waits for
                    // its retry, and is listed there.
                    "SELECT branch, idx, name, deadline_ms,
                            topic IS NULL AND target_id IS NULL AND attempts IS NULL,
                            attempts, since_ms
                     FROM waits WHERE workflow_id = ?1 AND NOT (attempts IS NOT NULL AND EXISTS (
                         SELECT 1 FROM step_failures AS f WHERE f.workflow_id = waits.workflow_id
                           AND f.branch = waits.branch AND f.idx = waits.idx))",
                )?
                .query_map(params![id.as_str()], |r| {
                    Ok((
                        r.get(0)?,
                        r.get(1)?,
                        r.get(2)?,
                        r.get(3)?,
                        r.get(4)?,
                        r.get(5)?,
                        r.get(6)?,
                    ))
                })?
                .collect::<Result<Vec<WaitRow>, _>>()?;
            let unread = c
                .prepare(
                    "SELECT topic, count(*) FROM messages
                     WHERE workflow_id = ?1 AND taken_at_ms IS NULL GROUP BY topic ORDER BY topic",
                )?
                .query_map(params![id.as_str()], |r| Ok((r.get(0)?, r.get(1)?)))?
                .collect::<Result<Vec<(String, i64)>, _>>()?;
            let patches = c
                .prepare("SELECT branch, idx, name FROM belaydb_patches WHERE workflow_id = ?1")?
                .query_map(params![id.as_str()], |r| {
                    Ok((r.get(0)?, r.get(1)?, r.get(2)?))
                })?
                .collect::<Result<Vec<(String, i64, String)>, _>>()?;
            Ok(Some((
                info,
                input,
                select_steps(c, id)?,
                failures,
                waits,
                unread,
                patches,
            )))
        })?;
        let Some((info, (input, encoding), steps, failures, waits, unread, patches)) = found else {
            return Ok(None);
        };
        let mut patches = patches
            .into_iter()
            .map(|(branch, idx, name)| Ok((stored_pos(&branch, idx)?, name)))
            .collect::<EngineResult<Vec<_>>>()?;
        patches.sort();
        let mut waiting = waits
            .into_iter()
            .map(|(branch, idx, name, deadline, is_sleep, attempts, since)| {
                Ok(WaitingStep {
                    pos: stored_pos(&branch, idx)?,
                    name,
                    deadline_ms: deadline.map(to_u64),
                    is_sleep,
                    not_yet: match (attempts, since) {
                        (Some(attempts), Some(since)) => Some(NotYetSoFar {
                            attempts: to_u32(attempts, "attempts")?,
                            since_ms: to_u64(since),
                        }),
                        _ => None,
                    },
                })
            })
            .collect::<EngineResult<Vec<_>>>()?;
        waiting.sort_by(|a, b| a.pos.cmp(&b.pos));
        let mut retrying = failures
            .into_iter()
            .map(|(branch, idx, name, failures, bytes, encoding, at)| {
                Ok(RetryingStep {
                    pos: stored_pos(&branch, idx)?,
                    name,
                    failures: to_u32(failures, "failure count")?,
                    last_error: payload_from(bytes, encoding)?
                        .ok_or_else(|| EngineError::Corrupt("failure without error".into()))?,
                    failed_at_ms: to_u64(at),
                })
            })
            .collect::<EngineResult<Vec<_>>>()?;
        retrying.sort_by(|a, b| a.pos.cmp(&b.pos));
        Ok(Some(RunDetails {
            info: info?,
            input: payload_from(input, encoding)?,
            steps: steps_from_rows(steps)?,
            retrying,
            waiting,
            unread: unread.into_iter().map(|(t, n)| (t, to_u64(n))).collect(),
            patches,
        }))
    }
}

type SqlResult<T> = belaydb_storage::rusqlite::Result<T>;

fn select_info(
    c: &Connection,
    id: &WorkflowId,
    now: i64,
) -> SqlResult<Option<EngineResult<WorkflowInfo>>> {
    c.query_row(
        &format!("{INFO_SELECT} WHERE id = ?1"),
        params![id.as_str()],
        |r| info_from_row(r, now),
    )
    .optional()
}

struct StoredStep {
    branch: String,
    idx: i64,
    name: String,
    kind: String,
    payload: Option<Vec<u8>>,
    encoding: Option<String>,
    attempts: i64,
    finished_at: i64,
    fingerprint: Option<Vec<u8>>,
}

const STEP_SELECT: &str = "SELECT branch, idx, name, outcome, payload, encoding, attempts,
        finished_at_ms, fingerprint FROM steps WHERE workflow_id = ?1";

fn step_from_row(r: &belaydb_storage::rusqlite::Row<'_>) -> SqlResult<StoredStep> {
    Ok(StoredStep {
        branch: r.get(0)?,
        idx: r.get(1)?,
        name: r.get(2)?,
        kind: r.get(3)?,
        payload: r.get(4)?,
        encoding: r.get(5)?,
        attempts: r.get(6)?,
        finished_at: r.get(7)?,
        fingerprint: r.get(8)?,
    })
}

fn select_steps(c: &Connection, id: &WorkflowId) -> SqlResult<Vec<StoredStep>> {
    let mut st = c.prepare(STEP_SELECT)?;
    st.query_map(params![id.as_str()], step_from_row)?.collect()
}

impl StoredStep {
    fn into_record(self) -> EngineResult<StepRecord> {
        let payload = payload_from(self.payload, self.encoding)?
            .ok_or_else(|| EngineError::Corrupt("step without payload".into()))?;
        let outcome = match self.kind.as_str() {
            "ok" => Outcome::Ok(payload),
            "err" => Outcome::Err(payload),
            other => {
                return Err(EngineError::Corrupt(format!("unknown outcome {other:?}")));
            }
        };
        Ok(StepRecord {
            pos: stored_pos(&self.branch, self.idx)?,
            name: self.name,
            outcome,
            attempts: to_u32(self.attempts, "attempts")?,
            finished_at_ms: to_u64(self.finished_at),
        })
    }
}

fn steps_from_rows(rows: Vec<StoredStep>) -> EngineResult<Vec<StepRecord>> {
    let mut steps = rows
        .into_iter()
        .map(StoredStep::into_record)
        .collect::<EngineResult<Vec<_>>>()?;
    // Sorted here, not in SQL: branch "10" comes after "2".
    steps.sort_by(|a, b| a.pos.cmp(&b.pos));
    Ok(steps)
}

fn stored_pos(branch: &str, idx: i64) -> EngineResult<StepPos> {
    StepPos::new(branch, to_u32(idx, "step index")?)
        .map_err(|e| EngineError::Corrupt(e.to_string()))
}

const INFO_SELECT: &str = "SELECT id, name, status, output, output_encoding, attempt, lease_owner,
        lease_expires_at_ms, created_at_ms, updated_at_ms, wake_at_ms, recoveries, waiting,
        queue, parent_id, round FROM workflows";

/// [`RunState`] in SQL, with the current time as `?4`. Must agree with
/// [`state_at`].
const STATE_AT: &str = "CASE
        WHEN status <> 'pending' THEN status
        WHEN lease_expires_at_ms > ?4 THEN 'running'
        WHEN waiting = 1 AND (wake_at_ms IS NULL OR wake_at_ms > ?4) THEN 'waiting'
        WHEN wake_at_ms > ?4 THEN 'sleeping'
        ELSE 'ready' END";

fn state_at(
    status: WorkflowStatus,
    lease_expires_at: Option<i64>,
    wake_at: Option<i64>,
    waiting: bool,
    now: i64,
) -> RunState {
    match status {
        WorkflowStatus::Completed => RunState::Completed,
        WorkflowStatus::Failed => RunState::Failed,
        WorkflowStatus::Cancelled => RunState::Cancelled,
        WorkflowStatus::Pending if lease_expires_at.is_some_and(|t| t > now) => RunState::Running,
        WorkflowStatus::Pending if waiting && wake_at.is_none_or(|t| t > now) => RunState::Waiting,
        WorkflowStatus::Pending if wake_at.is_some_and(|t| t > now) => RunState::Sleeping,
        WorkflowStatus::Pending => RunState::Ready,
    }
}

/// Row mapper that defers domain validation: SQLite errors surface through
/// rusqlite, domain errors through the inner `EngineResult`.
fn info_from_row(
    r: &belaydb_storage::rusqlite::Row<'_>,
    now: i64,
) -> SqlResult<EngineResult<WorkflowInfo>> {
    let id: String = r.get(0)?;
    let name: String = r.get(1)?;
    let status: String = r.get(2)?;
    let output: Option<Vec<u8>> = r.get(3)?;
    let output_encoding: Option<String> = r.get(4)?;
    let attempt: i64 = r.get(5)?;
    let lease_owner: Option<String> = r.get(6)?;
    let lease_expires: Option<i64> = r.get(7)?;
    let created: i64 = r.get(8)?;
    let updated: i64 = r.get(9)?;
    let wake_at: Option<i64> = r.get(10)?;
    let recoveries: i64 = r.get(11)?;
    let waiting: bool = r.get(12)?;
    let queue: Option<String> = r.get(13)?;
    let parent: Option<String> = r.get(14)?;
    let round: i64 = r.get(15)?;
    Ok((|| {
        let status = WorkflowStatus::from_db(&status)?;
        let payload = payload_from(output, output_encoding)?;
        let outcome = match (status, payload) {
            (WorkflowStatus::Completed, Some(p)) => Some(Outcome::Ok(p)),
            (WorkflowStatus::Failed, Some(p)) => Some(Outcome::Err(p)),
            _ => None,
        };
        Ok(WorkflowInfo {
            id: WorkflowId::new(id)?,
            name,
            status,
            state: state_at(status, lease_expires, wake_at, waiting, now),
            outcome,
            attempt: to_u32(attempt, "attempt")?,
            lease_owner,
            lease_expires_at_ms: lease_expires.map(to_u64),
            wake_at_ms: wake_at.map(to_u64),
            recoveries: to_u32(recoveries, "recoveries")?,
            created_at_ms: to_u64(created),
            updated_at_ms: to_u64(updated),
            queue,
            parent_id: parent.map(WorkflowId::new).transpose()?,
            round: to_u32(round, "round")?,
        })
    })())
}

#[cfg(test)]
mod tests {
    use super::*;
    use belaydb_storage::StoreConfig;

    /// The poll queries must stay index searches: a full scan or a scan of
    /// all pending runs made idle workers cost 50 ms per poll at 100,000 runs.
    #[test]
    fn polling_queries_never_scan_the_table() {
        let dir = tempfile::tempdir().unwrap_or_else(|e| panic!("{e}"));
        let store = Store::open(StoreConfig::new(dir.path().join("plan.db")))
            .unwrap_or_else(|e| panic!("{e}"));
        let plan = |sql: &str, params: &[i64]| -> String {
            store
                .read(|c| {
                    let mut st = c.prepare(&format!("EXPLAIN QUERY PLAN {sql}"))?;
                    let args = belaydb_storage::rusqlite::params_from_iter(params);
                    let lines = st
                        .query_map(args, |r| r.get::<_, String>(3))?
                        .collect::<Result<Vec<_>, _>>()?;
                    Ok(lines.join("; "))
                })
                .unwrap_or_else(|e| panic!("{sql}: {e}"))
        };
        let [free, waking, leased] = RUNNABLE.map(|sql| plan(sql, &[0, 1]));
        // Reading the free index in order needs no sort, so LIMIT ends it.
        assert!(free.contains("workflows_free"), "{free}");
        assert!(!free.contains("TEMP B-TREE"), "{free}");
        for (p, index) in [(waking, "workflows_waking"), (leased, "workflows_leased")] {
            assert!(p.contains("SEARCH workflows USING"), "{p}");
            assert!(p.contains(index), "{p}");
        }
        let next = plan(NEXT_WAKE, &[]);
        assert!(next.contains("workflows_waking"), "{next}");
        // Queues: each poll costs an index search per queue, and only the
        // woken runs need a sort.
        for (sql, index) in queues::POLL_QUERIES {
            let params = sql.matches('?').count();
            let p = plan(sql, &[0, 1, 2][..params]);
            assert!(p.contains("SEARCH workflows USING"), "{p}");
            assert!(p.contains(index), "{p}");
            let sorts = p.contains("TEMP B-TREE");
            assert_eq!(sorts, sql == queues::POLL_QUERIES[3].0, "{p}");
        }
    }
}
