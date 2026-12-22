//! Messages between runs (G9, DECISIONS D136 to D140).

use super::waits::{WaitFor, marker, wait_or_time_out};
use super::*;

/// Encoding tag of the outcome [`Engine::send_step`] records when the message
/// was stored. Its bytes are `sent` or `duplicate`.
pub const SEND_ENCODING: &str = "belaydb.send";
/// Encoding tag of the error [`Engine::send_step`] records when the message
/// has no destination. Its bytes are `not_found`, or the final status of the
/// destination run.
pub const UNDELIVERABLE_ENCODING: &str = "belaydb.undeliverable";

enum Delivery {
    Stored(SendOutcome),
    NotFound,
    Finished(WorkflowStatus),
}

/// Store a message and wake its destination, if that is waiting for this
/// topic. Both in the caller's transaction, so no wake-up can be lost.
fn deliver(
    c: &Connection,
    to: &WorkflowId,
    topic: &str,
    payload: &Payload,
    key: Option<&str>,
    now: i64,
) -> EngineResult<Delivery> {
    // Before anything else: repeating a `send` that worked must report that,
    // even if the run has finished since.
    if let Some(key) = key {
        let known: bool = c.query_row(
            "SELECT EXISTS (SELECT 1 FROM messages WHERE workflow_id = ?1 AND idempotency_key = ?2)",
            params![to.as_str(), key],
            |r| r.get(0),
        )?;
        if known {
            return Ok(Delivery::Stored(SendOutcome::Duplicate));
        }
    }
    match status_of(c, to) {
        Ok(WorkflowStatus::Pending) => {}
        Ok(finished) => return Ok(Delivery::Finished(finished)),
        Err(EngineError::NotFound(_)) => return Ok(Delivery::NotFound),
        Err(e) => return Err(e),
    }
    c.execute(
        "INSERT INTO messages (workflow_id, topic, payload, encoding, idempotency_key, sent_at_ms)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
        params![
            to.as_str(),
            topic,
            payload.bytes,
            payload.encoding,
            key,
            now
        ],
    )?;
    // Only a run suspended by its waits: one that sleeps finds the message
    // when it wakes (G8, D139).
    c.execute(
        "UPDATE workflows SET waiting = 0, wake_at_ms = NULL, updated_at_ms = ?3
         WHERE id = ?1 AND waiting = 1
           AND EXISTS (SELECT 1 FROM waits WHERE workflow_id = ?1 AND topic = ?2)",
        params![to.as_str(), topic, now],
    )?;
    Ok(Delivery::Stored(SendOutcome::Sent))
}

/// Take the oldest unread message of `topic`. The caller records it as a
/// step's outcome in the same transaction.
fn take_message(
    c: &Connection,
    wf: &WorkflowId,
    topic: &str,
    now: i64,
) -> EngineResult<Option<Payload>> {
    type Row = (i64, Vec<u8>, String, bool);
    let row: Option<Row> = c
        .prepare_cached(
            "SELECT seq, payload, encoding, idempotency_key IS NOT NULL FROM messages
             WHERE workflow_id = ?1 AND topic = ?2 AND taken_at_ms IS NULL
             ORDER BY seq LIMIT 1",
        )?
        .query_row(params![wf.as_str(), topic], |r| {
            Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?))
        })
        .optional()?;
    let Some((seq, bytes, encoding, keyed)) = row else {
        return Ok(None);
    };
    if keyed {
        // The key must stay, or a repeated `send` would deliver twice.
        c.execute(
            "UPDATE messages SET payload = NULL, encoding = NULL, taken_at_ms = ?2 WHERE seq = ?1",
            params![seq, now],
        )?;
    } else {
        c.execute("DELETE FROM messages WHERE seq = ?1", params![seq])?;
    }
    Ok(Some(Payload { bytes, encoding }))
}

impl Engine {
    /// Send a message to the run `to` (G9). Once this returns, the message is
    /// stored and survives any crash.
    ///
    /// With an idempotency `key`, repeating the call stores nothing and
    /// returns [`SendOutcome::Duplicate`]. Keys count per destination run.
    ///
    /// Fails with [`EngineError::NotFound`] or [`EngineError::AlreadyFinished`]
    /// if no run could ever read the message. Inside a workflow, use
    /// [`Engine::send_step`].
    pub fn send(
        &self,
        to: &WorkflowId,
        topic: &str,
        payload: Payload,
        key: Option<&str>,
    ) -> EngineResult<SendOutcome> {
        self.check_message(topic, &payload, key)?;
        let (to, topic, key) = (to.clone(), topic.to_owned(), key.map(str::to_owned));
        let clock = Arc::clone(&self.clock);
        self.store.write_with(move |c| {
            let now = to_i64(clock.now_unix_ms());
            match deliver(c, &to, &topic, &payload, key.as_deref(), now)? {
                Delivery::Stored(outcome) => Ok(outcome),
                Delivery::NotFound => Err(EngineError::NotFound(to)),
                Delivery::Finished(status) => Err(EngineError::AlreadyFinished {
                    workflow_id: to,
                    status,
                }),
            }
        })
    }

    /// Send a message as a step of a workflow. The message and the step's
    /// checkpoint are committed together, so whatever crashes, the message is
    /// stored exactly once. Returns the recorded outcome: [`SEND_ENCODING`],
    /// or [`UNDELIVERABLE_ENCODING`] as an error.
    #[allow(clippy::too_many_arguments)]
    pub fn send_step<'a>(
        &self,
        lease: &Lease,
        step: impl Into<StepPos>,
        call: impl Into<StepCall<'a>>,
        to: &WorkflowId,
        topic: &str,
        payload: Payload,
        key: Option<&str>,
    ) -> EngineResult<Outcome> {
        self.check_message(topic, &payload, key)?;
        let (call, pos) = (OwnedCall::new(call.into())?, step.into());
        let (to, topic, key) = (to.clone(), topic.to_owned(), key.map(str::to_owned));
        let (lease, clock) = (lease.clone(), Arc::clone(&self.clock));
        self.store.write_with(move |c| {
            let now = to_i64(clock.now_unix_ms());
            check_lease(c, &lease, now)?;
            ensure_slot_free(c, &lease.workflow_id, &pos, &call.name)?;
            let outcome = match deliver(c, &to, &topic, &payload, key.as_deref(), now)? {
                Delivery::Stored(SendOutcome::Sent) => Outcome::Ok(marker(SEND_ENCODING, "sent")),
                Delivery::Stored(SendOutcome::Duplicate) => {
                    Outcome::Ok(marker(SEND_ENCODING, "duplicate"))
                }
                Delivery::NotFound => Outcome::Err(marker(UNDELIVERABLE_ENCODING, "not_found")),
                Delivery::Finished(status) => {
                    Outcome::Err(marker(UNDELIVERABLE_ENCODING, status.as_db()))
                }
            };
            insert_checkpoint(c, &lease.workflow_id, &pos, &call, &outcome, 1, now)?;
            Ok(outcome)
        })
    }

    fn check_message(&self, topic: &str, payload: &Payload, key: Option<&str>) -> EngineResult<()> {
        validate_name(topic)?;
        key.map_or(Ok(()), validate_name)?;
        self.check_size(payload)
    }

    /// Take the oldest message of `topic` as the outcome of `step` (G9).
    ///
    /// Taking it and recording the step are one transaction. If there is none,
    /// the step waits: until `timeout` after the *first* call, however often
    /// the workflow is replayed, or without end. A passed deadline is recorded
    /// as an error with [`TIMEOUT_ENCODING`]; a message that is there wins
    /// over it.
    ///
    /// The lease is kept while waiting, because other branches of the run may
    /// have work to do. When none has, give the run up with [`Engine::park`].
    /// As with [`Engine::record_step`], look the step up first.
    pub fn recv<'a>(
        &self,
        lease: &Lease,
        step: impl Into<StepPos>,
        call: impl Into<StepCall<'a>>,
        topic: &str,
        timeout: Option<Duration>,
    ) -> EngineResult<WaitOutcome> {
        validate_name(topic)?;
        let (call, pos, topic) = (OwnedCall::new(call.into())?, step.into(), topic.to_owned());
        let (lease, clock) = (lease.clone(), Arc::clone(&self.clock));
        self.store.write_with(move |c| {
            let now = to_i64(clock.now_unix_ms());
            check_lease(c, &lease, now)?;
            let wf = &lease.workflow_id;
            ensure_slot_free(c, wf, &pos, &call.name)?;
            if let Some(message) = take_message(c, wf, &topic, now)? {
                let outcome = Outcome::Ok(message);
                insert_checkpoint(c, wf, &pos, &call, &outcome, 1, now)?;
                return Ok(WaitOutcome::Done(outcome));
            }
            wait_or_time_out(c, wf, &pos, &call, &WaitFor::Topic(&topic), timeout, now)
        })
    }
}
