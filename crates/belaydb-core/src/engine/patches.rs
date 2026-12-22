//! `patched`: may this run take the changed code? (DECISIONS D197)

use super::*;

impl Engine {
    /// Whether the run may take the changed code called `name` from here on.
    ///
    /// `next_step` is the position that the branch's next step will get, and
    /// `next_child` the number of the next branch started from it. The answer
    /// is "no" if anything is stored at or after that point: then the run has
    /// been here with the old code. A "yes" is stored, so that it stays "yes"
    /// when the history grows. A "no" needn't be: history only shrinks when a
    /// run fails or is retried, and then `belaydb_reached` keeps the point.
    ///
    /// A step that was running when the process died, with nothing stored yet,
    /// is unknown to the engine and doesn't count.
    ///
    /// No step position is used up. A marker in the history would move all
    /// later steps, and with them their idempotency keys (G4).
    pub fn patched(
        &self,
        lease: &Lease,
        next_step: impl Into<StepPos>,
        next_child: u32,
        name: &str,
    ) -> EngineResult<bool> {
        validate_name(name)?;
        let (pos, name) = (next_step.into(), name.to_owned());
        let (lease, clock) = (lease.clone(), Arc::clone(&self.clock));
        self.store.write_with(move |c| {
            let now = to_i64(clock.now_unix_ms());
            check_lease(c, &lease, now)?;
            let wf = lease.workflow_id.as_str();
            let known = c
                .prepare_cached(
                    "SELECT 1 FROM belaydb_patches
                     WHERE workflow_id = ?1 AND branch = ?2 AND idx = ?3 AND name = ?4",
                )?
                .exists(params![wf, pos.branch(), pos.index(), name])?;
            if known {
                return Ok(true);
            }
            if been_here(c, wf, &pos, next_child)? {
                return Ok(false);
            }
            c.prepare_cached(
                "INSERT INTO belaydb_patches (workflow_id, branch, idx, name)
                 VALUES (?1, ?2, ?3, ?4)",
            )?
            .execute(params![wf, pos.branch(), pos.index(), name])?;
            Ok(true)
        })
    }
}

/// Is anything stored for the branch at `pos` or later, or for a branch that
/// was started from it there or later?
fn been_here(c: &Connection, wf: &str, pos: &StepPos, next_child: u32) -> EngineResult<bool> {
    let mut furthest = c.prepare_cached(
        "SELECT branch, max(idx) FROM (
             SELECT branch, idx FROM steps WHERE workflow_id = ?1
             UNION ALL SELECT branch, idx FROM step_failures WHERE workflow_id = ?1
             UNION ALL SELECT branch, idx FROM waits WHERE workflow_id = ?1
             UNION ALL SELECT branch, idx FROM belaydb_reached WHERE workflow_id = ?1)
         GROUP BY branch",
    )?;
    let here = pos.branch();
    let mut rows = furthest.query([wf])?;
    while let Some(row) = rows.next()? {
        let (branch, idx): (String, i64) = (row.get(0)?, row.get(1)?);
        if branch == here {
            if idx >= i64::from(pos.index()) {
                return Ok(true);
            }
            continue;
        }
        // "1.4.0" was started by the fifth child of "1".
        let below = if here.is_empty() {
            Some(branch.as_str())
        } else {
            branch
                .strip_prefix(here.as_str())
                .and_then(|rest| rest.strip_prefix('.'))
        };
        let child = below.and_then(|path| path.split('.').next()?.parse::<u32>().ok());
        if child.is_some_and(|n| n >= next_child) {
            return Ok(true);
        }
    }
    Ok(false)
}

/// A run is failing, which drops its attempts that wait for a retry and its
/// waits. If it is retried later, `patched` must still know about them: such
/// an attempt may have had an effect, so the run has to call that step again.
pub(super) fn remember_waiting_steps(c: &Connection, wf: &str) -> EngineResult<()> {
    c.execute(
        "INSERT INTO belaydb_reached (workflow_id, branch, idx)
         SELECT ?1, branch, max(idx) FROM (
             SELECT branch, idx FROM step_failures WHERE workflow_id = ?1
             UNION ALL SELECT branch, idx FROM waits WHERE workflow_id = ?1)
         GROUP BY branch
         ON CONFLICT DO UPDATE SET idx = max(idx, excluded.idx)",
        params![wf],
    )?;
    Ok(())
}

/// The same for the failed steps that retrying a run removes.
pub(super) fn remember_failed_steps(c: &Connection, wf: &str) -> EngineResult<()> {
    c.execute(
        "INSERT INTO belaydb_reached (workflow_id, branch, idx)
         SELECT ?1, branch, max(idx) FROM steps WHERE workflow_id = ?1 AND outcome = 'err'
         GROUP BY branch
         ON CONFLICT DO UPDATE SET idx = max(idx, excluded.idx)",
        params![wf],
    )?;
    Ok(())
}
