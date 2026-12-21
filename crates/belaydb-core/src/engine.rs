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
//! row in `timers`, `claim` skips runs with a timer in the future, and
//! suspending gives the lease back. So "wake up" is just "become claimable
//! again", and no deadline can fire early, whatever happens to the worker
//! that set it (G8).

use std::sync::{Arc, Mutex};
use std::time::Duration;

use belaydb_storage::Store;
use belaydb_storage::rusqlite::{Connection, OptionalExtension, params};

use crate::clock::Clock;
use crate::error::{EngineError, EngineResult};
use crate::rng::{RandomSource, SplitMix64};
use crate::types::{
    FailOutcome, Lease, MAX_ID_LEN, Outcome, Payload, RetryPolicy, SleepOutcome, StartOutcome,
    StepPos, WorkerId, WorkflowId, WorkflowInfo, WorkflowStatus,
};

/// Encoding tag of the checkpoint a durable sleep records. Its bytes are the
/// wake-up deadline in ms since the epoch, as decimal text.
pub const SLEEP_ENCODING: &str = "belaydb.sleep";

/// Engine tuning.
#[derive(Debug, Clone)]
pub struct EngineConfig {
    /// How long a claim or renewal lasts. Workers should renew well before
    /// this (e.g. at a third of it). Also bounds how long a crashed worker's
    /// runs stay stuck before another worker takes them over.
    pub lease_duration: Duration,
}

impl Default for EngineConfig {
    fn default() -> Self {
        Self {
            lease_duration: Duration::from_secs(30),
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

/// Check that nothing is recorded at `pos` yet, and return how many times
/// this step has already failed. A finished step or a failure recorded
/// under a different name is an error (G3, G10).
fn ensure_slot_free(
    c: &Connection,
    wf: &WorkflowId,
    pos: &StepPos,
    name: &str,
) -> EngineResult<u32> {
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
    let failed: Option<(String, i64)> = c
        .query_row(
            "SELECT name, failures FROM step_failures WHERE workflow_id = ?1 AND branch = ?2 AND idx = ?3",
            params![wf.as_str(), pos.branch(), pos.index()],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .optional()?;
    match failed {
        None => Ok(0),
        Some((recorded, _)) if recorded != name => Err(EngineError::Divergence {
            workflow_id: wf.clone(),
            step: pos.clone(),
            recorded,
            called: name.to_owned(),
        }),
        Some((_, failures)) => to_u32(failures, "failures"),
    }
}

/// Write the checkpoint for `pos` and clear its failure count.
fn insert_checkpoint(
    c: &Connection,
    wf: &WorkflowId,
    pos: &StepPos,
    name: &str,
    outcome: &Outcome,
    attempts: u32,
    now: i64,
) -> EngineResult<()> {
    let (kind, payload) = outcome.parts();
    c.execute(
        "INSERT INTO steps
           (workflow_id, branch, idx, name, outcome, payload, encoding, attempts, finished_at_ms)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)",
        params![
            wf.as_str(),
            pos.branch(),
            pos.index(),
            name,
            kind,
            payload.bytes,
            payload.encoding,
            attempts.max(1),
            now
        ],
    )?;
    c.execute(
        "DELETE FROM step_failures WHERE workflow_id = ?1 AND branch = ?2 AND idx = ?3",
        params![wf.as_str(), pos.branch(), pos.index()],
    )?;
    c.execute(
        "UPDATE workflows SET updated_at_ms = ?1 WHERE id = ?2",
        params![now, wf.as_str()],
    )?;
    Ok(())
}

/// Suspend the run until `wake_at`: add a timer and give the lease back.
/// Not claimable again before the deadline (G8).
fn suspend(
    c: &Connection,
    wf: &WorkflowId,
    pos: &StepPos,
    wake_at: i64,
    now: i64,
) -> EngineResult<()> {
    c.execute(
        "INSERT OR REPLACE INTO timers (workflow_id, branch, idx, wake_at_ms) VALUES (?1, ?2, ?3, ?4)",
        params![wf.as_str(), pos.branch(), pos.index(), wake_at],
    )?;
    c.execute(
        "UPDATE workflows SET lease_owner = NULL, lease_expires_at_ms = NULL, updated_at_ms = ?1
         WHERE id = ?2",
        params![now, wf.as_str()],
    )?;
    Ok(())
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
        }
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
        validate_name(name)?;
        let (id, name, clock) = (id.clone(), name.to_owned(), Arc::clone(&self.clock));
        self.store.write_with(move |c| {
            let now = to_i64(clock.now_unix_ms());
            let existing: Option<(String, String)> = c
                .query_row(
                    "SELECT name, status FROM workflows WHERE id = ?1",
                    params![id.as_str()],
                    |r| Ok((r.get(0)?, r.get(1)?)),
                )
                .optional()?;
            if let Some((name, status)) = existing {
                return Ok(StartOutcome::AlreadyExists {
                    name,
                    status: WorkflowStatus::from_db(&status)?,
                });
            }
            let (bytes, encoding) = match &input {
                Some(p) => (Some(p.bytes.as_slice()), Some(p.encoding.as_str())),
                None => (None, None),
            };
            c.execute(
                "INSERT INTO workflows (id, name, status, input, input_encoding, created_at_ms, updated_at_ms)
                 VALUES (?1, ?2, 'pending', ?3, ?4, ?5, ?5)",
                params![id.as_str(), name, bytes, encoding, now],
            )?;
            Ok(StartOutcome::Started)
        })
    }

    /// Lease up to `limit` runnable runs to `worker`, oldest first.
    ///
    /// Runnable: pending, not leased (or lease expired), and not sleeping on
    /// a future timer. Each claim increments the run's attempt number, which
    /// is the fencing token for every later write under this lease.
    pub fn claim(&self, worker: &WorkerId, limit: usize) -> EngineResult<Vec<Lease>> {
        if limit == 0 {
            return Ok(Vec::new());
        }
        let (worker, clock, lease_ms) = (worker.clone(), Arc::clone(&self.clock), self.lease_ms);
        let limit = i64::try_from(limit).unwrap_or(i64::MAX);
        self.store.write_with(move |c| {
            let now = to_i64(clock.now_unix_ms());
            let expires = now.saturating_add(lease_ms);
            let mut select = c.prepare_cached(
                "SELECT id, name, input, input_encoding, attempt FROM workflows w
                 WHERE status = 'pending'
                   AND (lease_expires_at_ms IS NULL OR lease_expires_at_ms <= ?1)
                   AND NOT EXISTS (SELECT 1 FROM timers t
                                   WHERE t.workflow_id = w.id AND t.wake_at_ms > ?1)
                 ORDER BY created_at_ms, id
                 LIMIT ?2",
            )?;
            type Row = (String, String, Option<Vec<u8>>, Option<String>, i64);
            let rows: Vec<Row> = select
                .query_map(params![now, limit], |r| {
                    Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?))
                })?
                .collect::<Result<_, _>>()?;

            let mut update = c.prepare_cached(
                "UPDATE workflows
                 SET lease_owner = ?1, lease_expires_at_ms = ?2, attempt = attempt + 1, updated_at_ms = ?3
                 WHERE id = ?4",
            )?;
            let mut leases = Vec::with_capacity(rows.len());
            // Every timer of a claimable run is due (claim skips runs with a
            // future timer), so they have done their job.
            let mut clear_timers =
                c.prepare_cached("DELETE FROM timers WHERE workflow_id = ?1")?;
            for (id, name, input, encoding, attempt) in rows {
                update.execute(params![worker.as_str(), expires, now, id])?;
                clear_timers.execute(params![id])?;
                leases.push(Lease {
                    workflow_id: WorkflowId::new(id)?,
                    name,
                    input: payload_from(input, encoding)?,
                    owner: worker.clone(),
                    attempt: to_u32(attempt + 1, "attempt")?,
                    expires_at_ms: to_u64(expires),
                });
            }
            Ok(leases)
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

    /// Look up the checkpoint at `step`. `name` is the step the code is
    /// calling now; if history recorded a different step there, this fails
    /// with [`EngineError::Divergence`] instead of returning it (G10).
    /// `None` means the step has not finished yet and must be executed.
    pub fn lookup_step(
        &self,
        workflow_id: &WorkflowId,
        step: impl Into<StepPos>,
        name: &str,
    ) -> EngineResult<Option<Outcome>> {
        let pos = step.into();
        type StepRow = (String, String, Option<Vec<u8>>, Option<String>);
        let row: Option<StepRow> =
            self.store.read(|c| {
                Ok(c.query_row(
                    "SELECT name, outcome, payload, encoding FROM steps WHERE workflow_id = ?1 AND branch = ?2 AND idx = ?3",
                    params![workflow_id.as_str(), pos.branch(), pos.index()],
                    |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
                )
                .optional()?)
            })?;
        let Some((recorded, outcome, payload, encoding)) = row else {
            return Ok(None);
        };
        if recorded != name {
            return Err(EngineError::Divergence {
                workflow_id: workflow_id.clone(),
                step: pos.clone(),
                recorded,
                called: name.to_owned(),
            });
        }
        let payload = payload_from(payload, encoding)?
            .ok_or_else(|| EngineError::Corrupt("step checkpoint without payload".into()))?;
        match outcome.as_str() {
            "ok" => Ok(Some(Outcome::Ok(payload))),
            "err" => Ok(Some(Outcome::Err(payload))),
            other => Err(EngineError::Corrupt(format!(
                "unknown step outcome {other:?}"
            ))),
        }
    }

    /// Save the checkpoint for `step` (G3). Only the current lease
    /// holder can do this (G6). Once it returns, the step never runs again
    /// for this run.
    pub fn record_step(
        &self,
        lease: &Lease,
        step: impl Into<StepPos>,
        name: &str,
        outcome: Outcome,
    ) -> EngineResult<()> {
        validate_name(name)?;
        let pos = step.into();
        let (lease, name, clock) = (lease.clone(), name.to_owned(), Arc::clone(&self.clock));
        self.store.write_with(move |c| {
            let now = to_i64(clock.now_unix_ms());
            check_lease(c, &lease, now)?;
            let failures = ensure_slot_free(c, &lease.workflow_id, &pos, &name)?;
            insert_checkpoint(
                c,
                &lease.workflow_id,
                &pos,
                &name,
                &outcome,
                failures.saturating_add(1),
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
        validate_name(name)?;
        let pos = step.into();
        let (lease, name, clock) = (lease.clone(), name.to_owned(), Arc::clone(&self.clock));
        self.store.write_with(move |c| {
            let now = to_i64(clock.now_unix_ms());
            check_lease(c, &lease, now)?;
            match ensure_slot_free(c, &lease.workflow_id, &pos, &name) {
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
                &name,
                &Outcome::Ok(marker),
                1,
                now,
            )?;
            if wake_at <= now {
                return Ok(SleepOutcome::Elapsed);
            }
            suspend(c, &lease.workflow_id, &pos, wake_at, now)?;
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
    /// executions have failed, the error becomes the step's recorded outcome
    /// ([`Outcome::Err`]) and the workflow continues with it.
    pub fn fail_step(
        &self,
        lease: &Lease,
        step: impl Into<StepPos>,
        name: &str,
        error: Payload,
        policy: &RetryPolicy,
    ) -> EngineResult<FailOutcome> {
        validate_name(name)?;
        policy.validate()?;
        let pos = step.into();
        let (lease, name, clock, rng, policy) = (
            lease.clone(),
            name.to_owned(),
            Arc::clone(&self.clock),
            Arc::clone(&self.rng),
            policy.clone(),
        );
        self.store.write_with(move |c| {
            let now = to_i64(clock.now_unix_ms());
            check_lease(c, &lease, now)?;
            let failures = ensure_slot_free(c, &lease.workflow_id, &pos, &name)?.saturating_add(1);
            if failures >= policy.max_attempts {
                insert_checkpoint(
                    c,
                    &lease.workflow_id,
                    &pos,
                    &name,
                    &Outcome::Err(error),
                    failures,
                    now,
                )?;
                return Ok(FailOutcome::GaveUp { attempts: failures });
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
                    name,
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
            suspend(c, &lease.workflow_id, &pos, wake_at, now)?;
            Ok(FailOutcome::RetryScheduled {
                failures,
                wake_at_ms: to_u64(wake_at),
            })
        })
    }

    /// Earliest timer deadline among unfinished runs, if any: when a worker
    /// that found nothing to claim should look again. May be in the past
    /// (that run is claimable now).
    pub fn next_wake_at(&self) -> EngineResult<Option<u64>> {
        let min: Option<i64> = self.store.read(|c| {
            Ok(c.query_row(
                "SELECT min(t.wake_at_ms) FROM timers t
                 JOIN workflows w ON w.id = t.workflow_id
                 WHERE w.status = 'pending'",
                [],
                |r| r.get(0),
            )?)
        })?;
        Ok(min.map(to_u64))
    }

    /// Finish the run with its final outcome (G7). Only the lease holder can.
    pub fn complete(&self, lease: &Lease, outcome: Outcome) -> EngineResult<()> {
        let (lease, clock) = (lease.clone(), Arc::clone(&self.clock));
        self.store.write_with(move |c| {
            let now = to_i64(clock.now_unix_ms());
            check_lease(c, &lease, now)?;
            let (kind, payload) = outcome.parts();
            let status = if kind == "ok" {
                WorkflowStatus::Completed
            } else {
                WorkflowStatus::Failed
            };
            c.execute(
                "UPDATE workflows
                 SET status = ?1, output = ?2, output_encoding = ?3,
                     lease_owner = NULL, lease_expires_at_ms = NULL, updated_at_ms = ?4
                 WHERE id = ?5",
                params![
                    status.as_db(),
                    payload.bytes,
                    payload.encoding,
                    now,
                    lease.workflow_id.as_str()
                ],
            )?;
            c.execute(
                "DELETE FROM timers WHERE workflow_id = ?1",
                params![lease.workflow_id.as_str()],
            )?;
            c.execute(
                "DELETE FROM step_failures WHERE workflow_id = ?1",
                params![lease.workflow_id.as_str()],
            )?;
            Ok(())
        })
    }

    /// Cancel a run. Needs no lease: any worker still executing it gets
    /// `LeaseLost` on its next write. Cancelling an already-cancelled run
    /// succeeds; cancelling a completed or failed run fails (G7).
    pub fn cancel(&self, id: &WorkflowId) -> EngineResult<()> {
        let (id, clock) = (id.clone(), Arc::clone(&self.clock));
        self.store.write_with(move |c| {
            let now = to_i64(clock.now_unix_ms());
            let status: Option<String> = c
                .query_row(
                    "SELECT status FROM workflows WHERE id = ?1",
                    params![id.as_str()],
                    |r| r.get(0),
                )
                .optional()?;
            let Some(status) = status else {
                return Err(EngineError::NotFound(id));
            };
            match WorkflowStatus::from_db(&status)? {
                WorkflowStatus::Cancelled => Ok(()),
                WorkflowStatus::Pending => {
                    c.execute(
                        "UPDATE workflows
                         SET status = 'cancelled', lease_owner = NULL, lease_expires_at_ms = NULL,
                             updated_at_ms = ?1
                         WHERE id = ?2",
                        params![now, id.as_str()],
                    )?;
                    c.execute(
                        "DELETE FROM timers WHERE workflow_id = ?1",
                        params![id.as_str()],
                    )?;
                    c.execute(
                        "DELETE FROM step_failures WHERE workflow_id = ?1",
                        params![id.as_str()],
                    )?;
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
        self.store
            .read(|c| {
                Ok(c.query_row(
                    &format!("{INFO_SELECT} WHERE id = ?1"),
                    params![id.as_str()],
                    info_from_row,
                )
                .optional()?)
            })?
            .transpose()
    }

    /// Runs, newest first, optionally filtered by status.
    pub fn list(
        &self,
        status: Option<WorkflowStatus>,
        limit: usize,
    ) -> EngineResult<Vec<WorkflowInfo>> {
        let limit = i64::try_from(limit).unwrap_or(i64::MAX);
        let rows = self.store.read(|c| {
            let mut st = c.prepare(&format!(
                "{INFO_SELECT} WHERE (?1 IS NULL OR status = ?1)
                 ORDER BY created_at_ms DESC, id DESC LIMIT ?2"
            ))?;
            let rows = st
                .query_map(
                    params![status.map(WorkflowStatus::as_db), limit],
                    info_from_row,
                )?
                .collect::<Result<Vec<_>, _>>()?;
            Ok(rows)
        })?;
        rows.into_iter().collect()
    }

    /// The recorded step history of a run, ordered by position: the main
    /// line first, then each parallel branch.
    pub fn history(&self, id: &WorkflowId) -> EngineResult<Vec<(StepPos, String, Outcome)>> {
        type Row = (String, i64, String, String, Option<Vec<u8>>, Option<String>);
        let rows: Vec<Row> = self.store.read(|c| {
            let mut st = c.prepare(
                "SELECT branch, idx, name, outcome, payload, encoding FROM steps
                 WHERE workflow_id = ?1",
            )?;
            let rows = st
                .query_map(params![id.as_str()], |r| {
                    Ok((
                        r.get(0)?,
                        r.get(1)?,
                        r.get(2)?,
                        r.get(3)?,
                        r.get(4)?,
                        r.get(5)?,
                    ))
                })?
                .collect::<Result<Vec<_>, _>>()?;
            Ok(rows)
        })?;
        let mut steps = rows
            .into_iter()
            .map(|(branch, idx, name, kind, payload, encoding)| {
                let payload = payload_from(payload, encoding)?
                    .ok_or_else(|| EngineError::Corrupt("step without payload".into()))?;
                let outcome = match kind.as_str() {
                    "ok" => Outcome::Ok(payload),
                    "err" => Outcome::Err(payload),
                    other => {
                        return Err(EngineError::Corrupt(format!("unknown outcome {other:?}")));
                    }
                };
                let pos = StepPos::new(&branch, to_u32(idx, "step index")?)
                    .map_err(|e| EngineError::Corrupt(e.to_string()))?;
                Ok((pos, name, outcome))
            })
            .collect::<EngineResult<Vec<_>>>()?;
        // Sorted here, not in SQL: branch "10" comes after "2".
        steps.sort_by(|a, b| a.0.cmp(&b.0));
        Ok(steps)
    }
}

const INFO_SELECT: &str = "SELECT id, name, status, output, output_encoding, attempt, lease_owner,
        lease_expires_at_ms, created_at_ms, updated_at_ms FROM workflows";

/// Row mapper that defers domain validation: SQLite errors surface through
/// rusqlite, domain errors through the inner `EngineResult`.
fn info_from_row(
    r: &belaydb_storage::rusqlite::Row<'_>,
) -> belaydb_storage::rusqlite::Result<EngineResult<WorkflowInfo>> {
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
            outcome,
            attempt: to_u32(attempt, "attempt")?,
            lease_owner,
            lease_expires_at_ms: lease_expires.map(to_u64),
            created_at_ms: to_u64(created),
            updated_at_ms: to_u64(updated),
        })
    })())
}
