//! Schedules: runs started by the calendar (DECISIONS D200 to D202, G16).

use super::*;
use crate::calendar::Calendar;
use crate::types::{Schedule, ScheduleInfo};

impl Engine {
    /// Create the schedule `name` or replace it.
    ///
    /// With the same cron expression and time zone, a planned time that is due
    /// but not started yet stays due. Otherwise the first time is the next one
    /// from now. The queue must exist.
    pub fn set_schedule(&self, name: &str, schedule: Schedule) -> EngineResult<()> {
        validate_name(name)?;
        validate_name(&schedule.workflow)?;
        // The runs' IDs hold the name, so it may not take all the room.
        run_id(name, 0)?;
        let calendar = Calendar::new(&schedule.cron, &schedule.timezone)?;
        if let Some(p) = &schedule.input {
            self.check_size(p)?;
        }
        let (name, clock) = (name.to_owned(), Arc::clone(&self.clock));
        self.store.write_with(move |c| {
            let now = to_i64(clock.now_unix_ms());
            if let Some(queue) = &schedule.queue {
                queues::ensure_queue(c, queue)?;
            }
            let due: Option<i64> = c
                .query_row(
                    "SELECT next_at_ms FROM belaydb_schedules
                     WHERE name = ?1 AND cron = ?2 AND timezone = ?3 AND next_at_ms <= ?4",
                    params![name, schedule.cron, schedule.timezone, now],
                    |r| r.get(0),
                )
                .optional()?;
            // Computed again if it isn't due: a newer version may know new
            // rules for the time zone.
            let next = due.map_or_else(|| next_after(&calendar, now), Ok)?;
            c.execute(
                "INSERT INTO belaydb_schedules (name, workflow, cron, timezone, input,
                     input_encoding, queue, max_delay_ms, next_at_ms, computed_at_ms)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10)
                 ON CONFLICT (name) DO UPDATE SET workflow = excluded.workflow,
                     cron = excluded.cron, timezone = excluded.timezone,
                     input = excluded.input, input_encoding = excluded.input_encoding,
                     queue = excluded.queue, max_delay_ms = excluded.max_delay_ms,
                     next_at_ms = excluded.next_at_ms, computed_at_ms = excluded.computed_at_ms",
                params![
                    name,
                    schedule.workflow,
                    schedule.cron,
                    schedule.timezone,
                    schedule.input.as_ref().map(|p| p.bytes.as_slice()),
                    schedule.input.as_ref().map(|p| p.encoding.as_str()),
                    schedule.queue,
                    schedule.max_delay.map(duration_ms),
                    next,
                    now
                ],
            )?;
            Ok(())
        })
    }

    /// Delete a schedule. Runs that it started stay. False if there was none.
    pub fn remove_schedule(&self, name: &str) -> EngineResult<bool> {
        let name = name.to_owned();
        self.store.write_with(move |c| {
            let gone = c.execute(
                "DELETE FROM belaydb_schedules WHERE name = ?1",
                params![name],
            )?;
            Ok(gone > 0)
        })
    }

    /// All schedules, by name.
    pub fn schedules(&self) -> EngineResult<Vec<ScheduleInfo>> {
        Ok(self.store.read(|c| {
            let mut select = c.prepare(
                "SELECT name, workflow, cron, timezone, queue, max_delay_ms, next_at_ms, last_at_ms
                 FROM belaydb_schedules ORDER BY name",
            )?;
            let rows = select.query_map([], |r| {
                Ok(ScheduleInfo {
                    name: r.get(0)?,
                    workflow: r.get(1)?,
                    cron: r.get(2)?,
                    timezone: r.get(3)?,
                    queue: r.get(4)?,
                    max_delay: r
                        .get::<_, Option<i64>>(5)?
                        .map(|ms| Duration::from_millis(to_u64(ms))),
                    next_at_ms: to_u64(r.get(6)?),
                    last_at_ms: r.get::<_, Option<i64>>(7)?.map(to_u64),
                })
            })?;
            Ok(rows.collect::<Result<Vec<_>, _>>()?)
        })?)
    }
}

/// `report@2026-12-28T07:00:00Z`: says for which time the run is, and stops a
/// second run for the same time (G2).
fn run_id(schedule: &str, planned: i64) -> EngineResult<WorkflowId> {
    let time = jiff::Timestamp::from_millisecond(planned)
        .map_err(|e| EngineError::Corrupt(format!("planned time {planned}: {e}")))?;
    WorkflowId::new(format!("{schedule}@{time}"))
}

fn next_after(calendar: &Calendar, ms: i64) -> EngineResult<i64> {
    calendar
        .next_after(ms)
        .ok_or_else(|| EngineError::InvalidArgument("the schedule has no next time".into()))
}

/// Start what is due: of each schedule one run, for its latest planned time.
/// Part of the transaction of `claim`, so that a planned time and its run
/// can't come apart.
pub(super) fn start_due(c: &Connection, now: i64) -> EngineResult<()> {
    type Row = (
        String,
        String,
        String,
        String,
        Option<Vec<u8>>,
        Option<String>,
        Option<String>,
        Option<i64>,
        i64,
    );
    let due = c
        // The second condition: the clock was set back. Without it, a clock
        // that once showed 2030 would silence the schedule until then.
        .prepare_cached(
            "SELECT name, workflow, cron, timezone, input, input_encoding, queue, max_delay_ms,
                    next_at_ms
             FROM belaydb_schedules WHERE next_at_ms <= ?1 OR computed_at_ms > ?1 ORDER BY name",
        )?
        .query_map(params![now], |r| {
            Ok((
                r.get(0)?,
                r.get(1)?,
                r.get(2)?,
                r.get(3)?,
                r.get(4)?,
                r.get(5)?,
                r.get(6)?,
                r.get(7)?,
                r.get(8)?,
            ))
        })?
        .collect::<Result<Vec<Row>, _>>()?;
    for (name, workflow, cron, zone, input, encoding, queue, max_delay, next_at) in due {
        let calendar = Calendar::new(&cron, &zone)?;
        let mut started = None;
        if next_at <= now {
            // Not before `next_at`: times until then were dealt with.
            let planned = calendar
                .latest_until(now)
                .map_or(next_at, |t| t.max(next_at));
            if max_delay.is_none_or(|most| now - planned <= most) {
                let (id, input) = (run_id(&name, planned)?, payload_from(input, encoding)?);
                let run = NewRun {
                    id: &id,
                    name: &workflow,
                    input: input.as_ref(),
                    queue: queue.as_deref(),
                    parent: None,
                };
                create_run(c, &run, now)?;
                started = Some(planned);
            }
        }
        c.prepare_cached(
            "UPDATE belaydb_schedules
             SET next_at_ms = ?2, computed_at_ms = ?3, last_at_ms = coalesce(?4, last_at_ms)
             WHERE name = ?1",
        )?
        .execute(params![name, next_after(&calendar, now)?, now, started])?;
    }
    Ok(())
}

/// When the next schedule is due.
pub(super) fn next_due(c: &Connection) -> SqlResult<Option<i64>> {
    c.prepare_cached("SELECT min(next_at_ms) FROM belaydb_schedules")?
        .query_row([], |r| r.get(0))
}
