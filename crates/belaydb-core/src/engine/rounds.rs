//! Going on in a fresh round, so that a history doesn't grow for ever (G17,
//! DECISIONS D211).

use super::*;

impl RunRef<'_> {
    /// Positions begin at 0 again in every round. A worker that lost its lease
    /// and goes on replaying must not get the result of a later round (G10).
    /// Call it in the same read transaction as the lookup.
    pub(super) fn check_round(
        &self,
        c: &Connection,
    ) -> belaydb_storage::StoreResult<EngineResult<()>> {
        let Some(lease) = self.lease else {
            return Ok(Ok(()));
        };
        let now: Option<i64> = c
            .prepare_cached("SELECT round FROM workflows WHERE id = ?1")?
            .query_row(params![self.id.as_str()], |r| r.get(0))
            .optional()?;
        // A run that was deleted has no history to mix up.
        Ok(match now {
            Some(now) if now != i64::from(lease.round) => Err(EngineError::LeaseLost {
                workflow_id: self.id.clone(),
                attempt: lease.attempt,
            }),
            _ => Ok(()),
        })
    }
}

impl Engine {
    /// End this round of the run and begin the next one with `input` and an
    /// empty history (G17). It is the same run: its ID, its queue, its unread
    /// messages, its children and everybody who waits for it stay.
    ///
    /// One transaction, so after a crash the run is in the old round with its
    /// whole history, or in the new one. The lease is over afterwards and the
    /// run can be claimed at once.
    pub fn continue_as_new(&self, lease: &Lease, input: Option<Payload>) -> EngineResult<()> {
        input.as_ref().map_or(Ok(()), |p| self.check_size(p))?;
        let (lease, clock) = (lease.clone(), Arc::clone(&self.clock));
        self.store.write_with(move |c| {
            let now = to_i64(clock.now_unix_ms());
            check_lease(c, &lease, now)?;
            let id = lease.workflow_id.as_str();
            for table in [
                "steps",
                "step_failures",
                "waits",
                "belaydb_patches",
                "belaydb_reached",
            ] {
                c.prepare_cached(&format!("DELETE FROM {table} WHERE workflow_id = ?1"))?
                    .execute(params![id])?;
            }
            // On the right of SET, columns still have their old values. The
            // first input is kept, because starting the ID again compares with
            // it (G2). `attempt` goes on, so old leases stay invalid (G6).
            c.prepare_cached(
                "UPDATE workflows
                 SET first_input = CASE round WHEN 1 THEN input ELSE first_input END,
                     first_input_encoding =
                         CASE round WHEN 1 THEN input_encoding ELSE first_input_encoding END,
                     input = ?2, input_encoding = ?3, round = round + 1, recoveries = 0,
                     wake_at_ms = NULL, waiting = 0, lease_owner = NULL,
                     lease_expires_at_ms = NULL, updated_at_ms = ?4
                 WHERE id = ?1",
            )?
            .execute(params![
                id,
                input.as_ref().map(|p| p.bytes.as_slice()),
                input.as_ref().map(|p| p.encoding.as_str()),
                now
            ])?;
            Ok(())
        })
    }
}
