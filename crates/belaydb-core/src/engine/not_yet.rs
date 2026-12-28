//! Steps that say "not yet, call me again later" (G18, DECISIONS D214).
//!
//! That is no failure: it uses up no retries and records no error. The step
//! gets a row in `waits` whose deadline is the time of its next execution, so
//! for [`Engine::park`] it is like a sleep. The row stays the same one however
//! often the step says so, and goes when the step ends.

use super::*;

impl Engine {
    /// Report that the step at `step` was executed and says "not yet": it
    /// wants to be executed again after `delay`.
    ///
    /// The caller keeps the lease, because other branches may still have work.
    /// When none can go on, call [`Engine::park`] with this step among the
    /// others. Before the step is executed again, by whomever, ask
    /// [`Engine::postponed_until`].
    ///
    /// `limit` is how long the step may go on saying so, counted from the
    /// first time, and the error to record when that time is over. The last
    /// execution is due at the end of it, even if `delay` is longer; if it
    /// says "not yet" as well, the error becomes the step's outcome.
    ///
    /// The step gave an answer, so its count of failures starts again, and so
    /// does the run's count of recoveries.
    pub fn postpone_step<'a>(
        &self,
        lease: &Lease,
        step: impl Into<StepPos>,
        call: impl Into<StepCall<'a>>,
        delay: Duration,
        limit: Option<(Duration, Payload)>,
    ) -> EngineResult<PostponeOutcome> {
        let call = OwnedCall::new(call.into())?;
        if let Some((_, error)) = &limit {
            self.check_size(error)?;
        }
        let pos = step.into();
        let (lease, clock) = (lease.clone(), Arc::clone(&self.clock));
        self.store.write_with(move |c| {
            let now = to_i64(clock.now_unix_ms());
            check_lease(c, &lease, now)?;
            let wf = &lease.workflow_id;
            let attempts = ensure_slot_free(c, wf, &pos, &call.name)?.this_one();
            let since: Option<Option<i64>> = c
                .query_row(
                    "SELECT since_ms FROM waits WHERE workflow_id = ?1 AND branch = ?2 AND idx = ?3",
                    params![wf.as_str(), pos.branch(), pos.index()],
                    |r| r.get(0),
                )
                .optional()?;
            let since = since.flatten().unwrap_or(now);
            let mut until = now.saturating_add(duration_ms(delay));
            if let Some((time, error)) = limit {
                let end = since.saturating_add(duration_ms(time));
                if end <= now {
                    insert_checkpoint(c, wf, &pos, &call, &Outcome::Err(error), attempts, now)?;
                    return Ok(PostponeOutcome::TimedOut { attempts });
                }
                until = until.min(end);
            }
            // The other columns are set, too: the row may be that of a sleep
            // or a `recv` of the same name, if the code was changed.
            c.prepare_cached(
                "INSERT INTO waits (workflow_id, branch, idx, name, deadline_ms, attempts, since_ms)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)
                 ON CONFLICT (workflow_id, branch, idx)
                 DO UPDATE SET topic = NULL, target_id = NULL, deadline_ms = excluded.deadline_ms,
                     attempts = excluded.attempts, since_ms = excluded.since_ms",
            )?
            .execute(params![
                wf.as_str(),
                pos.branch(),
                pos.index(),
                call.name,
                until,
                attempts,
                since
            ])?;
            c.prepare_cached(
                "DELETE FROM step_failures WHERE workflow_id = ?1 AND branch = ?2 AND idx = ?3",
            )?
            .execute(params![wf.as_str(), pos.branch(), pos.index()])?;
            c.prepare_cached(
                "UPDATE workflows SET recoveries = 0, updated_at_ms = ?1 WHERE id = ?2",
            )?
            .execute(params![now, wf.as_str()])?;
            Ok(PostponeOutcome::Postponed {
                until_ms: to_u64(until),
            })
        })
    }

    /// Until when the step at `step` must not be executed, because it said
    /// "not yet" (G18). `None`: it may be executed now, as far as this goes.
    ///
    /// SDKs ask this before every execution of a step that has no outcome. A
    /// run can be replayed before the time has come: a message woke it, or its
    /// worker died while another branch was busy.
    pub fn postponed_until(
        &self,
        lease: &Lease,
        step: impl Into<StepPos>,
    ) -> EngineResult<Option<u64>> {
        let pos = step.into();
        let now = to_i64(self.clock.now_unix_ms());
        let until: Option<i64> = self.store.read(|c| {
            if let Err(lost) = RunRef::from(lease).check_round(c)? {
                return Ok(Err(lost));
            }
            Ok(Ok(c
                .prepare_cached(
                    "SELECT deadline_ms FROM waits
                     WHERE workflow_id = ?1 AND branch = ?2 AND idx = ?3
                       AND attempts IS NOT NULL AND deadline_ms > ?4",
                )?
                .query_row(
                    params![lease.workflow_id.as_str(), pos.branch(), pos.index(), now],
                    |r| r.get(0),
                )
                .optional()?))
        })??;
        Ok(until.map(to_u64))
    }
}
