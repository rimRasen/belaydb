//! Deleting finished runs (G14, DECISIONS D187 to D190).

use super::*;

/// Which finished runs [`Engine::prune`] may delete.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PruneFilter {
    /// Only runs that ended at least this long ago, by the wall clock.
    pub older_than: Duration,
    /// Also failed runs. They can't be retried or looked at afterwards.
    pub failed: bool,
}

/// What one call of [`Engine::prune`] did.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Pruned {
    /// Runs deleted, children included.
    pub runs: u64,
    /// There may be more to delete: call it again.
    pub more: bool,
}

/// Families looked for in one call.
const BATCH: usize = 100;
/// A call stops after about this many deleted rows, so that other writers,
/// which wait meanwhile, don't wait long. One family is never split.
const BATCH_ROWS: u64 = 2_000;

/// `?1` is the root, `?2` the latest end, `?3` whether failed runs may go,
/// `?4` the time now.
///
/// Only an unfinished or failed run can still ask for the result of a child
/// that it has recorded; the others never execute again (G7).
const KEPT: &str = "WITH RECURSIVE family (id) AS (
        VALUES (?1)
        UNION
        SELECT w.id FROM workflows AS w JOIN family ON w.parent_id = family.id)
    SELECT EXISTS (
        SELECT 1 FROM family CROSS JOIN workflows AS w ON w.id = family.id
        LEFT JOIN queues AS q ON q.name = w.queue
        WHERE w.status = 'pending' OR (w.status = 'failed' AND NOT ?3) OR w.updated_at_ms > ?2
           OR w.first_claimed_at_ms > ?4 - q.rate_period_ms
           OR EXISTS (SELECT 1 FROM waits WHERE target_id = w.id)
           OR EXISTS (
               SELECT 1 FROM steps AS s INDEXED BY belaydb_steps_child
               JOIN workflows AS r ON r.id = s.workflow_id
               WHERE s.encoding = 'belaydb.child' AND s.payload = CAST(w.id AS BLOB)
                 AND r.status IN ('pending', 'failed')
                 AND r.id NOT IN (SELECT id FROM family)))";

const FAMILY: &str = "WITH RECURSIVE family (id) AS (
        VALUES (?1)
        UNION
        SELECT w.id FROM workflows AS w JOIN family ON w.parent_id = family.id)
    SELECT id, (SELECT count(*) FROM steps WHERE workflow_id = family.id) FROM family";

/// Finished runs that are nobody's child, the longest finished first.
const ROOTS: &str = "SELECT id FROM workflows INDEXED BY belaydb_workflows_finished
    WHERE parent_id IS NULL AND status <> 'pending' AND updated_at_ms <= ?1
      AND (?2 OR status <> 'failed')
    ORDER BY updated_at_ms";

impl Engine {
    /// How many runs [`Engine::prune`] would delete now. Deletes nothing.
    ///
    /// Deleting some can free others that were kept only because of them, so
    /// repeated pruning may delete more than this.
    pub fn prunable(&self, filter: &PruneFilter) -> EngineResult<u64> {
        let failed = filter.failed;
        let now = to_i64(self.clock.now_unix_ms());
        let ended = now.saturating_sub(duration_ms(filter.older_than));
        let runs = self.store.read(|c| {
            let mut kept = c.prepare_cached(KEPT)?;
            let mut family = c.prepare_cached(FAMILY)?;
            let mut st = c.prepare_cached(ROOTS)?;
            let mut rows = st.query(params![ended, failed])?;
            let mut runs = 0;
            while let Some(row) = rows.next()? {
                let id: String = row.get(0)?;
                if !kept.query_row(params![id, ended, failed, now], |r| r.get(0))? {
                    let mut members = family.query(params![id])?;
                    while members.next()?.is_some() {
                        runs += 1;
                    }
                }
            }
            Ok(runs)
        })?;
        Ok(runs)
    }

    /// [`Engine::prune`] until nothing is left to delete. Returns the number of
    /// deleted runs. Other writers get their turn between the batches.
    pub fn prune_all(&self, filter: &PruneFilter) -> EngineResult<u64> {
        let mut runs = 0;
        loop {
            let pruned = self.prune(filter)?;
            runs += pruned.runs;
            if !pruned.more {
                return Ok(runs);
            }
        }
    }

    /// Delete runs that ended long enough ago, with everything that belongs to
    /// them (G14). One call deletes a limited number; repeat it while
    /// [`Pruned::more`] is true.
    ///
    /// A run is deleted together with its children, theirs and so on, and only
    /// if all of them may be deleted. It is kept while a run that may still
    /// execute could ask for its result, and while its start counts for the
    /// rate limit of its queue.
    ///
    /// The IDs are free afterwards: starting one starts a new run (G2 covers
    /// only runs that exist).
    pub fn prune(&self, filter: &PruneFilter) -> EngineResult<Pruned> {
        let failed = filter.failed;
        let now = to_i64(self.clock.now_unix_ms());
        let ended = now.saturating_sub(duration_ms(filter.older_than));
        // Searched without the write lock: runs that must be kept are looked at
        // every time, and there can be many of them.
        let roots: Vec<String> = self.store.read(|c| {
            let mut kept = c.prepare_cached(KEPT)?;
            let mut st = c.prepare_cached(ROOTS)?;
            let mut rows = st.query(params![ended, failed])?;
            let mut roots = Vec::new();
            while roots.len() < BATCH {
                let Some(row) = rows.next()? else { break };
                let id: String = row.get(0)?;
                if !kept.query_row(params![id, ended, failed, now], |r| r.get(0))? {
                    roots.push(id);
                }
            }
            Ok(roots)
        })?;
        if roots.is_empty() {
            return Ok(Pruned {
                runs: 0,
                more: false,
            });
        }
        self.store.write_with(move |c| {
            let (mut runs, mut rows) = (0, 0);
            let mut more = roots.len() == BATCH;
            for root in &roots {
                if rows >= BATCH_ROWS {
                    more = true;
                    break;
                }
                // Again, because it may have been retried since, or deleted and
                // started anew.
                let keep: bool = c
                    .prepare_cached(KEPT)?
                    .query_row(params![root, ended, failed, now], |r| r.get(0))?;
                if keep {
                    continue;
                }
                let family: Vec<(String, i64)> = c
                    .prepare_cached(FAMILY)?
                    .query_map(params![root], |r| Ok((r.get(0)?, r.get(1)?)))?
                    .collect::<Result<_, _>>()?;
                for (id, steps) in family {
                    // Its steps, messages and the rest go with it (ON DELETE
                    // CASCADE).
                    let deleted = c
                        .prepare_cached("DELETE FROM workflows WHERE id = ?1")?
                        .execute(params![id])?;
                    runs += to_u64(i64::try_from(deleted).unwrap_or(i64::MAX));
                    rows += 1 + to_u64(steps);
                }
            }
            Ok(Pruned { runs, more })
        })
    }
}
