//! Queues: limits on how many runs execute at once and how many start per
//! period (G12, DECISIONS D144 to D146).
//!
//! The limits are enforced inside the claim transaction, on what the database
//! says, so they hold across all workers and processes.

use super::*;

/// How often runs of a queue may start: at most `limit` within any `period`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RateLimit {
    /// Runs per period.
    pub limit: u32,
    /// Length of the sliding window.
    pub period: Duration,
}

/// Limits of a queue. `None` means no such limit.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct QueueLimits {
    /// Runs that may execute at the same time. A run that sleeps or waits
    /// doesn't count; one whose worker vanished does, until it is taken over.
    pub max_running: Option<u32>,
    /// How often runs may start. Resuming a run is not a start.
    pub rate: Option<RateLimit>,
}

/// A queue as stored, with what is in it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QueueInfo {
    /// Its name.
    pub name: String,
    /// Its limits.
    pub limits: QueueLimits,
    /// Runs that hold a lease, expired ones included.
    pub running: u64,
    /// Runs that never started.
    pub not_started: u64,
}

// Each query uses its own partial index (schema v8), so a full queue costs
// one count, however many runs are in it.
const RUNNING: &str = "SELECT count(*) FROM workflows INDEXED BY workflows_queue_running
     WHERE queue = ?1 AND status = 'pending' AND lease_owner IS NOT NULL";
const NOT_STARTED: &str = "SELECT created_at_ms, id FROM workflows INDEXED BY workflows_queue_new
     WHERE queue = ?1 AND status = 'pending' AND lease_owner IS NULL AND wake_at_ms IS NULL
       AND waiting = 0 AND first_claimed_at_ms IS NULL
     ORDER BY created_at_ms, id LIMIT ?2";
const RESUMED: &str = "SELECT created_at_ms, id FROM workflows INDEXED BY workflows_queue_resumed
     WHERE queue = ?1 AND status = 'pending' AND lease_owner IS NULL AND wake_at_ms IS NULL
       AND waiting = 0 AND first_claimed_at_ms IS NOT NULL
     ORDER BY created_at_ms, id LIMIT ?2";
const WOKEN: &str = "SELECT created_at_ms, id FROM workflows INDEXED BY workflows_queue_waking
     WHERE queue = ?1 AND status = 'pending' AND wake_at_ms IS NOT NULL AND wake_at_ms <= ?3
     ORDER BY created_at_ms, id LIMIT ?2";
const NEXT_WAKE: &str = "SELECT min(wake_at_ms) FROM workflows INDEXED BY workflows_queue_waking
     WHERE queue = ?1 AND status = 'pending' AND wake_at_ms IS NOT NULL";
/// First claims in the window that ends now, newest first.
const STARTS: &str = "SELECT first_claimed_at_ms FROM workflows INDEXED BY workflows_queue_starts
     WHERE queue = ?1 AND first_claimed_at_ms > ?2
     ORDER BY first_claimed_at_ms DESC LIMIT ?3";

struct Queue {
    name: String,
    limits: QueueLimits,
}

fn all_queues(c: &Connection) -> EngineResult<Vec<Queue>> {
    type Row = (String, Option<i64>, Option<i64>, Option<i64>);
    let rows: Vec<Row> = c
        .prepare_cached(
            "SELECT name, max_running, rate_limit, rate_period_ms FROM queues ORDER BY name",
        )?
        .query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)))?
        .collect::<Result<_, _>>()?;
    rows.into_iter()
        .map(|(name, max_running, limit, period)| {
            Ok(Queue {
                name,
                limits: QueueLimits {
                    max_running: max_running.map(|n| to_u32(n, "max_running")).transpose()?,
                    rate: match (limit, period) {
                        (Some(limit), Some(period)) => Some(RateLimit {
                            limit: to_u32(limit, "rate limit")?,
                            period: Duration::from_millis(to_u64(period)),
                        }),
                        _ => None,
                    },
                },
            })
        })
        .collect()
}

impl Queue {
    fn count_running(&self, c: &Connection) -> EngineResult<i64> {
        Ok(c.prepare_cached(RUNNING)?
            .query_row(params![self.name], |r| r.get(0))?)
    }

    /// How many more runs may execute now, at most `wanted`.
    fn free_slots(&self, c: &Connection, wanted: i64) -> EngineResult<i64> {
        match self.limits.max_running {
            None => Ok(wanted),
            Some(max) => Ok((i64::from(max) - self.count_running(c)?).clamp(0, wanted)),
        }
    }

    /// How many new runs the rate limit lets start now, at most `wanted`, and
    /// if none, when the next one may.
    fn free_starts(
        &self,
        c: &Connection,
        wanted: i64,
        now: i64,
    ) -> EngineResult<(i64, Option<i64>)> {
        let Some(rate) = self.limits.rate else {
            return Ok((wanted, None));
        };
        let (limit, period) = (i64::from(rate.limit), duration_ms(rate.period));
        let starts: Vec<i64> = c
            .prepare_cached(STARTS)?
            .query_map(params![self.name, now.saturating_sub(period), limit], |r| {
                r.get(0)
            })?
            .collect::<Result<_, _>>()?;
        let used = i64::try_from(starts.len()).unwrap_or(i64::MAX);
        if used >= limit {
            // `limit` starts are in the window. One may follow when the
            // oldest of them has left it.
            return Ok((0, starts.last().map(|t| t.saturating_add(period))));
        }
        Ok(((limit - used).min(wanted), None))
    }

    fn find(&self, c: &Connection, sql: &str, limit: i64) -> EngineResult<Vec<(i64, String)>> {
        Ok(c.prepare_cached(sql)?
            .query_map(params![self.name, limit], |r| Ok((r.get(0)?, r.get(1)?)))?
            .collect::<Result<_, _>>()?)
    }
}

/// Add the runs that the queues let through, as (created_at_ms, id): at most
/// `limit` per queue. Runs taken over from a vanished worker are not among
/// them; those hold a slot already.
pub(super) fn find_runnable(
    c: &Connection,
    now: i64,
    limit: i64,
    found: &mut Vec<(i64, String)>,
) -> EngineResult<()> {
    for queue in all_queues(c)? {
        let slots = queue.free_slots(c, limit)?;
        if slots == 0 {
            continue;
        }
        let mut runs = queue.find(c, RESUMED, slots)?;
        let woken = c
            .prepare_cached(WOKEN)?
            .query_map(params![queue.name, slots, now], |r| {
                Ok((r.get(0)?, r.get(1)?))
            })?
            .collect::<Result<Vec<_>, _>>()?;
        runs.extend(woken);
        let (starts, _) = queue.free_starts(c, slots, now)?;
        if starts > 0 {
            runs.extend(queue.find(c, NOT_STARTED, starts)?);
        }
        runs.sort();
        runs.truncate(usize::try_from(slots).unwrap_or(usize::MAX));
        found.append(&mut runs);
    }
    Ok(())
}

/// When the queues may have something to claim that they don't have now: the
/// earliest deadline of a suspended run, or the end of a rate limit. A queue
/// without a free slot has none: nobody knows when one of its runs will stop.
pub(super) fn next_wake(c: &Connection, now: i64) -> EngineResult<Option<i64>> {
    let mut next: Option<i64> = None;
    for queue in all_queues(c)? {
        if queue.free_slots(c, 1)? == 0 {
            continue;
        }
        let deadline: Option<i64> = c
            .prepare_cached(NEXT_WAKE)?
            .query_row(params![queue.name], |r| r.get(0))?;
        let mut start = queue.free_starts(c, 1, now)?.1;
        if start.is_some() && queue.find(c, NOT_STARTED, 1)?.is_empty() {
            start = None;
        }
        next = [next, deadline, start].into_iter().flatten().min();
    }
    Ok(next)
}

pub(super) fn ensure_queue(c: &Connection, name: &str) -> EngineResult<()> {
    let exists: bool = c.query_row(
        "SELECT EXISTS (SELECT 1 FROM queues WHERE name = ?1)",
        params![name],
        |r| r.get(0),
    )?;
    if exists {
        Ok(())
    } else {
        Err(EngineError::QueueNotFound(name.to_owned()))
    }
}

impl Engine {
    /// Create the queue `name`, or replace the limits of the existing one.
    /// They are stored in the database and hold for every worker (G12).
    pub fn set_queue(&self, name: &str, limits: QueueLimits) -> EngineResult<()> {
        validate_name(name)?;
        let bad = |what: &str| Err(EngineError::InvalidArgument(what.into()));
        if limits.max_running == Some(0) {
            return bad("max_running must be at least 1");
        }
        if let Some(rate) = limits.rate
            && (rate.limit == 0 || duration_ms(rate.period) == 0)
        {
            return bad("a rate limit needs at least 1 run and 1 ms");
        }
        let name = name.to_owned();
        self.store.write_with(move |c| {
            c.execute(
                "INSERT INTO queues (name, max_running, rate_limit, rate_period_ms)
                 VALUES (?1, ?2, ?3, ?4)
                 ON CONFLICT (name) DO UPDATE SET max_running = excluded.max_running,
                   rate_limit = excluded.rate_limit, rate_period_ms = excluded.rate_period_ms",
                params![
                    name,
                    limits.max_running,
                    limits.rate.map(|r| r.limit),
                    limits.rate.map(|r| duration_ms(r.period))
                ],
            )?;
            Ok(())
        })
    }

    /// Every queue, by name.
    pub fn queues(&self) -> EngineResult<Vec<QueueInfo>> {
        self.store.read(|c| {
            Ok((|| {
                all_queues(c)?
                    .into_iter()
                    .map(|queue| {
                        let not_started: i64 = c.query_row(
                            "SELECT count(*) FROM workflows INDEXED BY workflows_queue_new
                             WHERE queue = ?1 AND status = 'pending' AND lease_owner IS NULL
                               AND wake_at_ms IS NULL AND waiting = 0
                               AND first_claimed_at_ms IS NULL",
                            params![queue.name],
                            |r| r.get(0),
                        )?;
                        Ok(QueueInfo {
                            running: to_u64(queue.count_running(c)?),
                            not_started: to_u64(not_started),
                            limits: queue.limits,
                            name: queue.name,
                        })
                    })
                    .collect()
            })())
        })?
    }

    /// Like [`Engine::start_workflow`], in the queue `queue`. It must exist
    /// ([`Engine::set_queue`]). If the run exists already, nothing changes, not
    /// even its queue.
    pub fn start_in_queue(
        &self,
        id: &WorkflowId,
        name: &str,
        input: Option<Payload>,
        queue: &str,
    ) -> EngineResult<StartOutcome> {
        self.start(id, name, input, Some(queue.to_owned()))
    }
}

#[cfg(test)]
pub(super) const POLL_QUERIES: [(&str, &str); 6] = [
    (RUNNING, "workflows_queue_running"),
    (NOT_STARTED, "workflows_queue_new"),
    (RESUMED, "workflows_queue_resumed"),
    (WOKEN, "workflows_queue_waking"),
    (NEXT_WAKE, "workflows_queue_waking"),
    (STARTS, "workflows_queue_starts"),
];
