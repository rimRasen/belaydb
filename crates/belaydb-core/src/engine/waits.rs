//! Steps that wait for something: a message or the end of another run
//! (DECISIONS D138 to D140, D142).

use super::*;

/// Encoding tag of the error recorded when a wait's deadline passed. Its bytes
/// are the deadline as decimal text, ms since the Unix epoch.
pub const TIMEOUT_ENCODING: &str = "belaydb.timeout";

pub(super) fn marker(encoding: &str, text: impl Into<String>) -> Payload {
    Payload {
        bytes: text.into().into_bytes(),
        encoding: encoding.to_owned(),
    }
}

/// What a step waits for.
pub(super) enum WaitFor<'a> {
    /// A message of this topic.
    Topic(&'a str),
    /// The end of this run.
    Run(&'a WorkflowId),
}

/// Nothing has arrived for the step at `pos`: record the timeout if its
/// deadline has passed, else remember that it waits. The deadline is fixed by
/// the first call and doesn't move when the workflow is replayed.
pub(super) fn wait_or_time_out(
    c: &Connection,
    wf: &WorkflowId,
    pos: &StepPos,
    call: &OwnedCall,
    wait_for: &WaitFor<'_>,
    timeout: Option<Duration>,
    now: i64,
) -> EngineResult<WaitOutcome> {
    let (topic, target) = match wait_for {
        WaitFor::Topic(topic) => (Some(*topic), None),
        WaitFor::Run(id) => (None, Some(id.as_str())),
    };
    let known: Option<(bool, Option<i64>)> = c
        .query_row(
            "SELECT topic IS ?4 AND target_id IS ?5, deadline_ms FROM waits
             WHERE workflow_id = ?1 AND branch = ?2 AND idx = ?3",
            params![wf.as_str(), pos.branch(), pos.index(), topic, target],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .optional()?;
    let deadline = match known {
        Some((_, deadline)) => deadline,
        None => timeout.map(|t| now.saturating_add(duration_ms(t))),
    };
    if let Some(d) = deadline
        && d <= now
    {
        let error = Outcome::Err(marker(TIMEOUT_ENCODING, d.to_string()));
        insert_checkpoint(c, wf, pos, call, &error, 1, now)?;
        return Ok(WaitOutcome::Done(error));
    }
    if !matches!(known, Some((true, _))) {
        c.execute(
            "INSERT INTO waits (workflow_id, branch, idx, name, topic, target_id, deadline_ms)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)
             ON CONFLICT (workflow_id, branch, idx)
             DO UPDATE SET topic = excluded.topic, target_id = excluded.target_id",
            params![
                wf.as_str(),
                pos.branch(),
                pos.index(),
                call.name,
                topic,
                target,
                deadline
            ],
        )?;
    }
    Ok(WaitOutcome::Waiting {
        deadline_ms: deadline.map(to_u64),
    })
}

impl Engine {
    /// Suspend a run that can't go on until one of the waiting `steps` is over.
    ///
    /// Checks them once more in the same transaction. If one is over by now,
    /// this returns [`ParkOutcome::Ready`] and the lease is kept: ask those
    /// steps again. Otherwise the lease is given back, and the run becomes
    /// claimable when what one of them waits for arrives, or at the earliest
    /// deadline. Nothing can be missed in between.
    pub fn park(&self, lease: &Lease, steps: &[StepPos]) -> EngineResult<ParkOutcome> {
        if steps.is_empty() {
            return Err(EngineError::InvalidArgument(
                "a run can only be parked at a waiting step".into(),
            ));
        }
        let (lease, steps, clock) = (lease.clone(), steps.to_vec(), Arc::clone(&self.clock));
        self.store.write_with(move |c| {
            let now = to_i64(clock.now_unix_ms());
            check_lease(c, &lease, now)?;
            let wf = &lease.workflow_id;
            let mut select = c.prepare_cached(
                "SELECT deadline_ms,
                     EXISTS (SELECT 1 FROM messages AS m WHERE m.workflow_id = waits.workflow_id
                               AND m.topic = waits.topic AND m.taken_at_ms IS NULL)
                     OR (target_id IS NOT NULL AND NOT EXISTS (
                         SELECT 1 FROM workflows AS w
                         WHERE w.id = waits.target_id AND w.status = 'pending'))
                 FROM waits WHERE workflow_id = ?1 AND branch = ?2 AND idx = ?3",
            )?;
            let mut wake_at: Option<i64> = None;
            for pos in &steps {
                let row: Option<(Option<i64>, bool)> = select
                    .query_row(params![wf.as_str(), pos.branch(), pos.index()], |r| {
                        Ok((r.get(0)?, r.get(1)?))
                    })
                    .optional()?;
                let Some((deadline, arrived)) = row else {
                    return Err(EngineError::InvalidArgument(format!(
                        "step {pos} of workflow {wf} is not waiting"
                    )));
                };
                if arrived || deadline.is_some_and(|d| d <= now) {
                    return Ok(ParkOutcome::Ready);
                }
                wake_at = match (wake_at, deadline) {
                    (Some(a), Some(b)) => Some(a.min(b)),
                    (a, b) => a.or(b),
                };
            }
            c.execute(
                "UPDATE workflows
                 SET waiting = 1, wake_at_ms = ?1, recoveries = 0,
                     lease_owner = NULL, lease_expires_at_ms = NULL, updated_at_ms = ?2
                 WHERE id = ?3",
                params![wake_at, now, wf.as_str()],
            )?;
            Ok(ParkOutcome::Parked {
                wake_at_ms: wake_at.map(to_u64),
            })
        })
    }
}
