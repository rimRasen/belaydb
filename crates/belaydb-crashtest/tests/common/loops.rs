//! Reads the loops back (see `Ack::Loop`) and checks what must hold for them
//! after any crash (G17): a run is in one round, with the input and only the
//! steps of that round, and no round was skipped or run twice.

use std::collections::BTreeMap;

use belaydb_crashtest::{
    ENCODING, LOOP_NAME, LOOP_ROUNDS, LOOP_STEPS, Slot, expected_bytes, loop_number,
};
use belaydb_storage::{StoreResult, rusqlite::Connection};

/// How far each loop has come, counted like `Ack::Loop`. The outer error is
/// SQLite's, the inner one says what is wrong with the content.
pub fn read_all(c: &Connection) -> StoreResult<Result<BTreeMap<u64, u32>, String>> {
    let payload = |bytes: Option<Vec<u8>>, encoding: Option<String>, n: u64, slot: Slot| {
        encoding.as_deref() == Some(ENCODING) && bytes == Some(expected_bytes(n, slot))
    };
    // Run number to round, number of steps, and whether it is completed.
    let mut loops: BTreeMap<u64, (u32, u32, bool)> = BTreeMap::new();
    let mut st = c.prepare(
        "SELECT id, name, round, input, input_encoding, first_input, first_input_encoding,
                status, output, output_encoding
         FROM workflows WHERE id LIKE 'l%'",
    )?;
    let mut rows = st.query([])?;
    while let Some(r) = rows.next()? {
        let (id, round): (String, u32) = (r.get(0)?, r.get(2)?);
        let Some(n) = loop_number(&id) else {
            return Ok(Err(format!("run {id:?} was never started")));
        };
        let first: Option<Vec<u8>> = r.get(5)?;
        let completed = r.get::<_, String>(7)? == "completed";
        let intact = r.get::<_, String>(1)? == LOOP_NAME
            && round <= LOOP_ROUNDS
            && payload(r.get(3)?, r.get(4)?, n, Slot::LoopInput(round))
            && match round {
                1 => first.is_none(),
                _ => payload(first, r.get(6)?, n, Slot::LoopInput(1)),
            }
            && (!completed || payload(r.get(8)?, r.get(9)?, n, Slot::LoopOutput));
        if !intact {
            return Ok(Err(format!("run {id} has wrong content in round {round}")));
        }
        loops.insert(n, (round, 0, completed));
    }

    let mut st = c.prepare(
        "SELECT workflow_id, idx, payload, encoding FROM steps
         WHERE workflow_id LIKE 'l%' ORDER BY workflow_id, idx",
    )?;
    let mut rows = st.query([])?;
    while let Some(r) = rows.next()? {
        let (id, idx): (String, u32) = (r.get(0)?, r.get(1)?);
        let Some((n, (round, steps, _))) =
            loop_number(&id).and_then(|n| Some((n, loops.get_mut(&n)?)))
        else {
            return Ok(Err(format!("step {idx} belongs to no run: {id:?}")));
        };
        if idx != *steps || !payload(r.get(2)?, r.get(3)?, n, Slot::LoopStep(*round, idx)) {
            return Ok(Err(format!("step {idx} of {id} is not from round {round}")));
        }
        *steps += 1;
    }

    // Step 0 of every round adds the round to the user's table (G5).
    let laps_exist: bool = c.query_row(
        "SELECT EXISTS (SELECT 1 FROM sqlite_schema WHERE name = 'laps')",
        [],
        |r| r.get(0),
    )?;
    let mut laps: BTreeMap<u64, Vec<u32>> = BTreeMap::new();
    if laps_exist {
        let mut st = c.prepare("SELECT run, round FROM laps ORDER BY run, round")?;
        let mut rows = st.query([])?;
        while let Some(r) = rows.next()? {
            laps.entry(r.get::<_, i64>(0)? as u64)
                .or_default()
                .push(r.get(1)?);
        }
    }
    let mut progress = BTreeMap::new();
    for (n, (round, steps, completed)) in loops {
        let begun = if steps > 0 { round } else { round - 1 };
        let ran = laps.remove(&n).unwrap_or_default();
        if ran != (1..=begun).collect::<Vec<_>>() {
            return Ok(Err(format!(
                "l{n} is in round {round} with {steps} steps, but these rounds ran: {ran:?}"
            )));
        }
        let done = (round - 1) * (LOOP_STEPS + 1) + steps + u32::from(completed);
        progress.insert(n, done);
    }
    if !laps.is_empty() {
        return Ok(Err(format!("rounds of runs that don't exist: {laps:?}")));
    }
    Ok(Ok(progress))
}
