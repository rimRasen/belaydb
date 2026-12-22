//! Reads the families back (see `Event`) and checks what must hold for them
//! after any crash, whatever was acknowledged:
//!
//! - a step that starts a child and the child exist together or not at all,
//!   and so do a step that sends a message and the message (G9, G13);
//! - a message is either unread or the result of one step, never both, and
//!   never there twice (G9);
//! - no run waits for a message or a result that is already there.

use std::collections::{BTreeMap, BTreeSet};

use belaydb_core::{CHILD_ENCODING, SEND_ENCODING};
use belaydb_crashtest::{
    CHILD_NAME, ENCODING, Event, OUTSIDE, PARENT_NAME, REPLY, Slot, expected_bytes, family_member,
};
use belaydb_storage::{StoreResult, rusqlite::Connection};

#[derive(Debug, Default)]
struct Member {
    completed: bool,
    steps: BTreeSet<u32>,
    unread: BTreeSet<String>,
}

/// Everything that has happened, according to the database. The outer error
/// is SQLite's, the inner one says what is wrong with the content.
pub fn read_all(c: &Connection) -> StoreResult<Result<BTreeSet<(u64, Event)>, String>> {
    let mut members: BTreeMap<(u64, bool), Member> = BTreeMap::new();
    let payload = |bytes: Option<Vec<u8>>, encoding: Option<String>, n: u64, slot: Slot| {
        encoding.as_deref() == Some(ENCODING) && bytes == Some(expected_bytes(n, slot))
    };

    let mut st = c.prepare(
        "SELECT id, name, input, input_encoding, status, output, output_encoding, parent_id
         FROM workflows WHERE id LIKE 'p%'",
    )?;
    let mut rows = st.query([])?;
    while let Some(r) = rows.next()? {
        let id: String = r.get(0)?;
        let Some((n, is_child)) = family_member(&id) else {
            return Ok(Err(format!("run {id:?} was never started")));
        };
        let (name, input, output, parent) = if is_child {
            let parent = Some(format!("p{n}"));
            (CHILD_NAME, Slot::ChildInput, Slot::ChildOutput, parent)
        } else {
            (PARENT_NAME, Slot::ParentInput, Slot::ParentOutput, None)
        };
        let completed = r.get::<_, String>(4)? == "completed";
        let intact = r.get::<_, String>(1)? == name
            && payload(r.get(2)?, r.get(3)?, n, input)
            && (!completed || payload(r.get(5)?, r.get(6)?, n, output))
            && r.get::<_, Option<String>>(7)? == parent;
        if !intact {
            return Ok(Err(format!("run {id} has wrong content")));
        }
        let member = Member {
            completed,
            ..Member::default()
        };
        members.insert((n, is_child), member);
    }

    let mut st = c.prepare(
        "SELECT workflow_id, idx, outcome, payload, encoding FROM steps
         WHERE workflow_id LIKE 'p%'",
    )?;
    let mut rows = st.query([])?;
    while let Some(r) = rows.next()? {
        let (id, idx): (String, u32) = (r.get(0)?, r.get(1)?);
        let Some(key @ (n, is_child)) = family_member(&id) else {
            return Ok(Err(format!("step {idx} belongs to no run: {id:?}")));
        };
        let slot = match (is_child, idx) {
            (false, 1) => Some(Slot::Message),
            (false, 2) => Some(Slot::Reply),
            (false, 3) => Some(Slot::ChildOutput),
            _ => None,
        };
        let (bytes, encoding): (Vec<u8>, String) = (r.get(3)?, r.get(4)?);
        let right = match (is_child, idx, slot) {
            (false, 0, _) => encoding == CHILD_ENCODING && bytes == format!("p{n}/0").as_bytes(),
            (true, 0, _) => encoding == SEND_ENCODING && bytes == b"sent",
            (_, _, Some(slot)) => payload(Some(bytes), Some(encoding), n, slot),
            _ => false,
        };
        let Some(member) = members.get_mut(&key) else {
            return Ok(Err(format!("step {idx} belongs to no run: {id:?}")));
        };
        if !right || r.get::<_, String>(2)? != "ok" {
            return Ok(Err(format!("step {idx} of {id} has a wrong result")));
        }
        member.steps.insert(idx);
    }

    let mut st = c.prepare(
        "SELECT workflow_id, topic, payload, encoding FROM messages WHERE taken_at_ms IS NULL",
    )?;
    let mut rows = st.query([])?;
    while let Some(r) = rows.next()? {
        let (id, topic): (String, String) = (r.get(0)?, r.get(1)?);
        let slot = match topic.as_str() {
            OUTSIDE => Slot::Message,
            REPLY => Slot::Reply,
            _ => return Ok(Err(format!("message of unknown topic {topic:?}"))),
        };
        let member = family_member(&id).and_then(|key| Some((key.0, members.get_mut(&key)?)));
        let Some((n, member)) = member else {
            return Ok(Err(format!("message for no run: {id:?}")));
        };
        if !payload(r.get(2)?, r.get(3)?, n, slot) {
            return Ok(Err(format!("message {topic} of {id} has wrong content")));
        }
        if !member.unread.insert(topic) {
            return Ok(Err(format!("a message is there twice for {id}")));
        }
    }

    // Only steps without a result still wait.
    let asleep: Option<String> = c.query_row(
        "SELECT max(w.id) FROM workflows AS w JOIN waits AS s ON s.workflow_id = w.id
         WHERE w.waiting = 1
           AND NOT EXISTS (SELECT 1 FROM steps AS d WHERE d.workflow_id = s.workflow_id
                             AND d.branch = s.branch AND d.idx = s.idx)
           AND (EXISTS (SELECT 1 FROM messages AS m WHERE m.workflow_id = w.id
                          AND m.topic = s.topic AND m.taken_at_ms IS NULL)
                OR EXISTS (SELECT 1 FROM workflows AS t WHERE t.id = s.target_id
                             AND t.status <> 'pending'))",
        [],
        |r| r.get(0),
    )?;
    if let Some(id) = asleep {
        return Ok(Err(format!("{id} waits for something that is there")));
    }
    Ok(judge(&members))
}

fn judge(members: &BTreeMap<(u64, bool), Member>) -> Result<BTreeSet<(u64, Event)>, String> {
    let nobody = Member::default();
    let mut events = BTreeSet::new();
    let numbers: BTreeSet<u64> = members.keys().map(|&(n, _)| n).collect();
    for n in numbers {
        let Some(parent) = members.get(&(n, false)) else {
            return Err(format!("p{n}/0 exists without its parent"));
        };
        let child = members.get(&(n, true));
        if child.is_some() != parent.steps.contains(&0) {
            return Err(format!(
                "the child of p{n} and the step that starts it are not there together"
            ));
        }
        let child = child.unwrap_or(&nobody);
        for (topic, idx) in [(OUTSIDE, 1), (REPLY, 2)] {
            if parent.unread.contains(topic) && parent.steps.contains(&idx) {
                return Err(format!("message {topic} of p{n} is taken and unread"));
            }
        }
        let replied = parent.unread.contains(REPLY) || parent.steps.contains(&2);
        if replied != child.steps.contains(&0) {
            return Err(format!(
                "the reply for p{n} and the step that sends it are not there together"
            ));
        }
        let sent = parent.unread.contains(OUTSIDE) || parent.steps.contains(&1);
        for (event, happened) in [
            (Event::ParentStarted, true),
            (Event::Sent, sent),
            (Event::ChildStarted, parent.steps.contains(&0)),
            (Event::Taken, parent.steps.contains(&1)),
            (Event::Replied, replied),
            (Event::ChildDone, child.completed),
            (Event::ReplyTaken, parent.steps.contains(&2)),
            (Event::Joined, parent.steps.contains(&3)),
            (Event::ParentDone, parent.completed),
        ] {
            if happened {
                events.insert((n, event));
            }
        }
    }
    Ok(events)
}
