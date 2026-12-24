//! Runs started by other runs, and waiting for a run's result (G13, DECISIONS
//! D141 to D143).

use super::waits::{WaitFor, marker, wait_or_time_out};
use super::*;

/// Encoding tag of the outcome [`Engine::start_child`] records. Its bytes are
/// the ID of the child run.
pub const CHILD_ENCODING: &str = "belaydb.child";
/// Encoding tag of the error [`Engine::start_child`] records if a run with the
/// child's ID exists, but of another workflow or with another input. Its bytes
/// are the ID.
pub const CHILD_CONFLICT_ENCODING: &str = "belaydb.child-conflict";
/// Encoding tag of the error [`Engine::wait_run`] records if the run was
/// cancelled. Its bytes are the run's ID.
pub const CANCELLED_ENCODING: &str = "belaydb.cancelled";
/// Encoding tag of the error [`Engine::wait_run`] records if there is no such
/// run. Its bytes are the run's ID.
pub const NOT_FOUND_ENCODING: &str = "belaydb.not-found";

/// The run to start with [`Engine::start_child`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ChildStart {
    /// ID of the child. `None`: made from the parent's ID and the position of
    /// the step, so it is the same on every replay.
    pub id: Option<WorkflowId>,
    /// Registered name of the child's workflow.
    pub name: String,
    /// The child's input.
    pub input: Option<Payload>,
    /// Queue to start it in.
    pub queue: Option<String>,
}

/// `parent/2`, or `parent/1.0-2` in branch `1.0`; in round 3 `parent/r3-2` and
/// `parent/r3-1.0-2`. A `/` in place of the `-`
/// would give the child 2 of `p/1` the same ID as step 2 in branch 1 of `p`.
fn default_child_id(lease: &Lease, pos: &StepPos) -> EngineResult<WorkflowId> {
    let parent = &lease.workflow_id;
    let round = match lease.round {
        1 => String::new(),
        n => format!("r{n}-"),
    };
    let branch = pos.branch();
    let dash = if branch.is_empty() { "" } else { "-" };
    WorkflowId::new(format!("{parent}/{round}{branch}{dash}{}", pos.index())).map_err(|_| {
        EngineError::InvalidArgument(format!(
            "the ID of a child of {parent} would be longer than {MAX_ID_LEN} bytes; give it one"
        ))
    })
}

/// The unfinished runs below `id`: its children, their children and so on. A
/// finished run was free to leave children behind, so the search stops there.
pub(super) fn unfinished_descendants(c: &Connection, id: &WorkflowId) -> EngineResult<Vec<String>> {
    Ok(c.prepare_cached(
        "WITH RECURSIVE below (id) AS (
             SELECT id FROM workflows WHERE parent_id = ?1 AND status = 'pending'
             UNION
             SELECT w.id FROM workflows AS w JOIN below ON w.parent_id = below.id
             WHERE w.status = 'pending')
         SELECT id FROM below",
    )?
    .query_map(params![id.as_str()], |r| r.get(0))?
    .collect::<Result<_, _>>()?)
}

/// The run `id` has ended: make the runs that are suspended waiting for it
/// claimable. In the transaction that ends it, so no wake-up can be lost.
pub(super) fn wake_waiters(c: &Connection, id: &str, now: i64) -> EngineResult<()> {
    c.prepare_cached(
        "UPDATE workflows SET waiting = 0, wake_at_ms = NULL, updated_at_ms = ?2
         WHERE waiting = 1 AND id IN (SELECT workflow_id FROM waits WHERE target_id = ?1)",
    )?
    .execute(params![id, now])?;
    Ok(())
}

impl Engine {
    /// Start another run as a step of a workflow (G13). The child and the
    /// step's checkpoint are committed together, so this call never starts two
    /// children, whatever crashes.
    ///
    /// Returns the recorded outcome: [`CHILD_ENCODING`] with the child's ID. If
    /// a run with that ID exists already, the same workflow with the same input
    /// counts as this child (it doesn't become one: cancelling the parent
    /// leaves it alone); anything else is recorded as an error with
    /// [`CHILD_CONFLICT_ENCODING`].
    pub fn start_child<'a>(
        &self,
        lease: &Lease,
        step: impl Into<StepPos>,
        call: impl Into<StepCall<'a>>,
        child: ChildStart,
    ) -> EngineResult<Outcome> {
        validate_name(&child.name)?;
        child
            .input
            .as_ref()
            .map_or(Ok(()), |p| self.check_size(p))?;
        let (call, pos) = (OwnedCall::new(call.into())?, step.into());
        let id = match child.id {
            Some(id) => id,
            None => default_child_id(lease, &pos)?,
        };
        if id == lease.workflow_id {
            return Err(EngineError::InvalidArgument(
                "a run can't be its own child".into(),
            ));
        }
        let (lease, clock) = (lease.clone(), Arc::clone(&self.clock));
        self.store.write_with(move |c| {
            let now = to_i64(clock.now_unix_ms());
            check_lease(c, &lease, now)?;
            let parent = &lease.workflow_id;
            ensure_slot_free(c, parent, &pos, &call.name)?;
            let run = NewRun {
                id: &id,
                name: &child.name,
                input: child.input.as_ref(),
                queue: child.queue.as_deref(),
                parent: Some(parent),
            };
            let outcome = match create_run(c, &run, now)? {
                StartOutcome::AlreadyExists {
                    name, same_input, ..
                } if name != child.name || !same_input => {
                    Outcome::Err(marker(CHILD_CONFLICT_ENCODING, id.as_str()))
                }
                _ => Outcome::Ok(marker(CHILD_ENCODING, id.as_str())),
            };
            insert_checkpoint(c, parent, &pos, &call, &outcome, 1, now)?;
            Ok(outcome)
        })
    }

    /// Wait for the run `target` to end, as a step of a workflow (G13). Any run
    /// will do, not only a child.
    ///
    /// The recorded outcome is that of the run: its output, or its error as an
    /// error. A cancelled run gives an error with [`CANCELLED_ENCODING`], a
    /// missing one with [`NOT_FOUND_ENCODING`]. For the timeout, the lease and
    /// [`Engine::park`], see [`Engine::recv`].
    pub fn wait_run<'a>(
        &self,
        lease: &Lease,
        step: impl Into<StepPos>,
        call: impl Into<StepCall<'a>>,
        target: &WorkflowId,
        timeout: Option<Duration>,
    ) -> EngineResult<WaitOutcome> {
        if *target == lease.workflow_id {
            return Err(EngineError::InvalidArgument(
                "a run can't wait for its own end".into(),
            ));
        }
        let (call, pos, target) = (OwnedCall::new(call.into())?, step.into(), target.clone());
        let (lease, clock) = (lease.clone(), Arc::clone(&self.clock));
        self.store.write_with(move |c| {
            let now = to_i64(clock.now_unix_ms());
            check_lease(c, &lease, now)?;
            let wf = &lease.workflow_id;
            ensure_slot_free(c, wf, &pos, &call.name)?;
            type Row = (String, Option<Vec<u8>>, Option<String>);
            let row: Option<Row> = c
                .query_row(
                    "SELECT status, output, output_encoding FROM workflows WHERE id = ?1",
                    params![target.as_str()],
                    |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
                )
                .optional()?;
            let outcome = match row {
                None => Outcome::Err(marker(NOT_FOUND_ENCODING, target.as_str())),
                Some((status, output, encoding)) => {
                    let result = || {
                        payload_from(output, encoding)?.ok_or_else(|| {
                            EngineError::Corrupt(format!("{target} ended without a result"))
                        })
                    };
                    match WorkflowStatus::from_db(&status)? {
                        WorkflowStatus::Pending => {
                            let wait_for = WaitFor::Run(&target);
                            return wait_or_time_out(c, wf, &pos, &call, &wait_for, timeout, now);
                        }
                        WorkflowStatus::Completed => Outcome::Ok(result()?),
                        WorkflowStatus::Failed => Outcome::Err(result()?),
                        WorkflowStatus::Cancelled => {
                            Outcome::Err(marker(CANCELLED_ENCODING, target.as_str()))
                        }
                    }
                }
            };
            insert_checkpoint(c, wf, &pos, &call, &outcome, 1, now)?;
            Ok(WaitOutcome::Done(outcome))
        })
    }
}
