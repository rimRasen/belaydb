//! G9: messages between runs, and waiting for them.
#![allow(clippy::unwrap_used)]

mod common;

use std::time::Duration;

use belaydb_core::{
    EngineError, Lease, Outcome, ParkOutcome, RunState, SEND_ENCODING, SLEEP_ENCODING, SendOutcome,
    SleepOutcome, TIMEOUT_ENCODING, UNDELIVERABLE_ENCODING, WaitOutcome, WorkflowStatus,
};
use common::{Fixture, T0, at, fixture, json, marker, wid};

fn send(f: &Fixture, to: &str, topic: &str, body: &str) {
    let sent = f.engine.send(&wid(to), topic, json(body), None).unwrap();
    assert_eq!(sent, SendOutcome::Sent);
}

fn recv(f: &Fixture, lease: &Lease, step: u32, topic: &str, timeout: Option<u64>) -> WaitOutcome {
    f.engine
        .recv(lease, step, "recv", topic, timeout.map(Duration::from_secs))
        .unwrap()
}

fn got(body: &str) -> WaitOutcome {
    WaitOutcome::Done(Outcome::Ok(json(body)))
}

const FOREVER: WaitOutcome = WaitOutcome::Waiting { deadline_ms: None };

/// Step 0 waits for topic "t" and the run is suspended.
fn parked(f: &Fixture, id: &str, timeout: Option<u64>) {
    let lease = f.running(id);
    assert!(matches!(
        recv(f, &lease, 0, "t", timeout),
        WaitOutcome::Waiting { .. }
    ));
    let parked = f.engine.park(&lease, &[at(0)]).unwrap();
    assert_eq!(
        parked,
        ParkOutcome::Parked {
            wake_at_ms: timeout.map(|s| T0 + s * 1000)
        }
    );
}

/// G9: messages survive a restart, are taken in order and per topic, each by
/// one step only, and the step holds the content from then on.
#[test]
fn g9_messages_are_durable_ordered_and_taken_once() {
    let f = fixture();
    let lease = f.running("a");
    for (topic, body) in [("t", "1"), ("other", "9"), ("t", "2")] {
        send(&f, "a", topic, body);
    }
    let f = f.reopen();
    assert_eq!(recv(&f, &lease, 0, "t", None), got("1"));
    assert_eq!(recv(&f, &lease, 1, "t", None), got("2"));
    assert_eq!(recv(&f, &lease, 2, "t", None), FOREVER);
    assert_eq!(recv(&f, &lease, 3, "other", None), got("9"));

    let f = f.reopen();
    let first = f.engine.lookup_step(&wid("a"), 0, "recv").unwrap();
    assert_eq!(first, Some(Outcome::Ok(json("1"))));
    let again = f.engine.recv(&lease, 0, "recv", "t", None);
    assert!(matches!(
        again,
        Err(EngineError::StepAlreadyRecorded { .. })
    ));
}

/// G9: a repeated send with the same key stores nothing, before and after the
/// message was taken and even after the run has finished. Keys belong to one
/// destination.
#[test]
fn g9_idempotency_key_delivers_once() {
    let f = fixture();
    f.start("b");
    let engine = f.engine.clone();
    let keyed = |to: &str| engine.send(&wid(to), "t", json("1"), Some("k"));
    assert_eq!(keyed("b").unwrap(), SendOutcome::Sent);
    let lease = f.claim_only("b");
    assert_eq!(keyed("b").unwrap(), SendOutcome::Duplicate);
    assert_eq!(recv(&f, &lease, 0, "t", None), got("1"));
    assert_eq!(keyed("b").unwrap(), SendOutcome::Duplicate);
    assert_eq!(recv(&f, &lease, 1, "t", None), FOREVER);

    f.start("c");
    assert_eq!(keyed("c").unwrap(), SendOutcome::Sent);
    f.finish(&lease, "null");
    assert_eq!(keyed("b").unwrap(), SendOutcome::Duplicate);
}

/// A message nobody could ever read is refused, not silently stored.
#[test]
fn send_needs_an_unfinished_destination() {
    let f = fixture();
    let missing = f.engine.send(&wid("nobody"), "t", json("1"), None);
    assert!(matches!(missing, Err(EngineError::NotFound(_))));
    let lease = f.running("a");
    f.finish(&lease, "null");
    let finished = f.engine.send(&wid("a"), "t", json("1"), None);
    assert!(matches!(
        finished,
        Err(EngineError::AlreadyFinished {
            status: WorkflowStatus::Completed,
            ..
        })
    ));
    for topic in ["", "a\nb"] {
        let bad = f.engine.send(&wid("a"), topic, json("1"), None);
        assert!(matches!(bad, Err(EngineError::InvalidArgument(_))));
    }
}

/// G9: a send made by a workflow is stored together with its checkpoint, so a
/// replay can't store it again. A destination that can't read it is part of
/// the history as well.
#[test]
fn g9_send_step_is_exactly_once() {
    let f = fixture();
    let to = f.running("to");
    let from = f.running("from");
    let send_step = |step: u32, dest: &str, key: Option<&str>| {
        f.engine
            .send_step(&from, step, "send", &wid(dest), "t", json("1"), key)
    };
    let ok = |text| Outcome::Ok(marker(SEND_ENCODING, text));
    let undeliverable = |text| Outcome::Err(marker(UNDELIVERABLE_ENCODING, text));
    assert_eq!(send_step(0, "to", None).unwrap(), ok("sent"));
    assert!(matches!(
        send_step(0, "to", None),
        Err(EngineError::StepAlreadyRecorded { .. })
    ));
    assert_eq!(recv(&f, &to, 0, "t", None), got("1"));
    assert_eq!(recv(&f, &to, 1, "t", None), FOREVER);
    assert_eq!(send_step(1, "to", Some("k")).unwrap(), ok("sent"));
    assert_eq!(send_step(2, "to", Some("k")).unwrap(), ok("duplicate"));
    assert_eq!(
        send_step(3, "nobody", None).unwrap(),
        undeliverable("not_found")
    );
    f.finish(&to, "null");
    assert_eq!(
        send_step(4, "to", None).unwrap(),
        undeliverable("completed")
    );
    let recorded = f.engine.lookup_step(&wid("from"), 4, "send").unwrap();
    assert_eq!(recorded, Some(undeliverable("completed")));
}

/// G9: a suspended run is handed out by the first claim after its message was
/// stored, and by none before, also across a restart.
#[test]
fn g9_message_wakes_a_waiting_run() {
    let f = fixture();
    parked(&f, "a", None);
    let state = |f: &Fixture| f.engine.get(&wid("a")).unwrap().unwrap().state;
    f.advance(1_000_000);
    assert_eq!(f.claim(), []);
    assert_eq!(f.engine.next_wake_at().unwrap(), None);
    assert_eq!(state(&f), RunState::Waiting);
    send(&f, "a", "unrelated", "0");
    assert_eq!(f.claim(), []);

    let f = f.reopen();
    send(&f, "a", "t", "1");
    assert_eq!(state(&f), RunState::Ready);
    let f = f.reopen();
    let lease = f.claim_only("a");
    assert_eq!(recv(&f, &lease, 0, "t", None), got("1"));
}

/// G9: a message that arrives between `recv` and `park` is not missed.
#[test]
fn g9_park_sees_what_arrived_in_between() {
    let f = fixture();
    let lease = f.running("a");
    assert_eq!(recv(&f, &lease, 0, "t", None), FOREVER);
    send(&f, "a", "t", "1");
    let parked = f.engine.park(&lease, &[at(0)]).unwrap();
    assert_eq!(parked, ParkOutcome::Ready);
    // The lease is still valid.
    assert_eq!(recv(&f, &lease, 0, "t", None), got("1"));
    // Nothing waits any more: parking now would suspend the run for ever.
    for steps in [&[][..], &[at(0)], &[at(7)]] {
        let bad = f.engine.park(&lease, steps);
        assert!(matches!(bad, Err(EngineError::InvalidArgument(_))));
    }
}

/// The deadline is fixed by the first call: a replay doesn't extend it. When
/// it has passed, the timeout is recorded and later messages don't change it.
#[test]
fn g9_timeout_is_durable_and_recorded() {
    let f = fixture();
    parked(&f, "a", Some(10));
    f.advance(9);
    assert_eq!(f.claim(), []);
    let f = f.reopen();
    assert_eq!(f.engine.next_wake_at().unwrap(), Some(T0 + 10_000));
    f.advance(1);
    let lease = f.claim_only("a");
    let timeout = Outcome::Err(marker(TIMEOUT_ENCODING, &(T0 + 10_000).to_string()));
    assert_eq!(
        recv(&f, &lease, 0, "t", Some(10)),
        WaitOutcome::Done(timeout.clone())
    );
    send(&f, "a", "t", "late");
    let recorded = f.engine.lookup_step(&wid("a"), 0, "recv").unwrap();
    assert_eq!(recorded, Some(timeout));
    assert_eq!(recv(&f, &lease, 1, "t", Some(0)), got("late"));
    // A zero timeout only looks.
    assert!(matches!(
        recv(&f, &lease, 2, "t", Some(0)),
        WaitOutcome::Done(Outcome::Err(_))
    ));
}

/// D140: no worker ran while the message arrived and the deadline passed. The
/// message was in time, so it wins.
#[test]
fn g9_message_wins_over_a_passed_deadline() {
    let f = fixture();
    parked(&f, "a", Some(10));
    send(&f, "a", "t", "1");
    f.advance(100);
    let lease = f.claim_only("a");
    assert_eq!(recv(&f, &lease, 0, "t", Some(10)), got("1"));
}

/// G8 with waits (D139): a message doesn't cut a sleep of another branch short.
#[test]
fn g8_message_does_not_wake_a_sleeping_run() {
    let f = fixture();
    let lease = f.running("a");
    assert_eq!(recv(&f, &lease, 0, "t", None), FOREVER);
    let nap = f.engine.sleep(&lease, 1, "nap", Duration::from_secs(60));
    assert!(matches!(nap, Ok(SleepOutcome::Sleeping { .. })));
    send(&f, "a", "t", "1");
    assert_eq!(f.claim(), []);
    f.advance(60);
    let lease = f.claim_only("a");
    assert_eq!(recv(&f, &lease, 0, "t", None), got("1"));
}

fn nap(f: &Fixture, lease: &Lease, step: u32, seconds: u64) -> WaitOutcome {
    f.engine
        .begin_sleep(lease, step, "nap", Duration::from_secs(seconds))
        .unwrap()
}

fn until(seconds: u64) -> WaitOutcome {
    WaitOutcome::Waiting {
        deadline_ms: Some(T0 + seconds * 1000),
    }
}

fn slept(seconds: u64) -> WaitOutcome {
    let end = (T0 + seconds * 1000).to_string();
    WaitOutcome::Done(Outcome::Ok(marker(SLEEP_ENCODING, &end)))
}

/// G8 (D156): parallel sleeps overlap. Each ends at its own deadline, counted
/// from its first call, also after a restart.
#[test]
fn g8_parallel_sleeps_overlap() {
    let f = fixture();
    let lease = f.running("a");
    assert_eq!(nap(&f, &lease, 0, 10), until(10));
    assert_eq!(nap(&f, &lease, 1, 30), until(30));
    let parked = f.engine.park(&lease, &[at(0), at(1)]).unwrap();
    let wake_at_ms = Some(T0 + 10_000);
    assert_eq!(parked, ParkOutcome::Parked { wake_at_ms });
    let info = f.engine.get(&wid("a")).unwrap().unwrap();
    assert_eq!(info.state, RunState::Sleeping);

    let f = f.reopen();
    f.advance(9);
    send(&f, "a", "t", "1"); // nothing waits for it
    assert_eq!(f.claim(), []);
    f.advance(1);
    let lease = f.claim_only("a");
    assert_eq!(nap(&f, &lease, 0, 10), slept(10));
    assert_eq!(nap(&f, &lease, 1, 30), until(30));
    f.engine.park(&lease, &[at(1)]).unwrap();
    f.advance(19);
    assert_eq!(f.claim(), []);
    f.advance(1);
    let lease = f.claim_only("a");
    assert_eq!(nap(&f, &lease, 1, 30), slept(30));
    assert_eq!(nap(&f, &lease, 2, 0), slept(30)); // zero: over at once
}

/// G8, G9: a message wakes a run that also waits for it, and the sleep beside
/// the wait goes on until its first deadline.
#[test]
fn g8_message_does_not_move_a_sleep_beside_it() {
    let f = fixture();
    let lease = f.running("a");
    assert_eq!(nap(&f, &lease, 0, 60), until(60));
    assert_eq!(recv(&f, &lease, 1, "t", None), FOREVER);
    f.engine.park(&lease, &[at(0), at(1)]).unwrap();
    f.clock.advance(Duration::from_millis(59_999));
    send(&f, "a", "t", "1");
    let lease = f.claim_only("a");
    assert_eq!(recv(&f, &lease, 1, "t", None), got("1"));
    assert_eq!(nap(&f, &lease, 0, 60), until(60)); // one millisecond is left
    f.clock.advance(Duration::from_millis(1));
    assert_eq!(nap(&f, &lease, 0, 60), slept(60));
}

/// G10: a sleep in place of a waiting step with another name is a divergence.
/// G8: with the same name it is a new wait with the sleep's own deadline, not
/// the "never" of the `recv` before it.
#[test]
fn g8_g10_sleep_in_place_of_a_wait() {
    let f = fixture();
    let lease = f.running("a");
    assert_eq!(recv(&f, &lease, 0, "t", None), FOREVER);
    let ten = Duration::from_secs(10);
    let other = f.engine.begin_sleep(&lease, 0, "nap", ten);
    assert!(matches!(other, Err(EngineError::Divergence { .. })));
    let same = f.engine.begin_sleep(&lease, 0, "recv", ten).unwrap();
    assert_eq!(same, until(10));
    let details = f.engine.inspect(&wid("a")).unwrap().unwrap();
    assert!(details.waiting[0].is_sleep);
}

/// G6: a worker that lost its lease can't take a message or send one.
#[test]
fn g6_stale_worker_cannot_touch_messages() {
    let f = fixture();
    let stale = f.running("a");
    send(&f, "a", "t", "1");
    f.advance(31);
    let lease = f.claim_only("a");
    let lost = |e: EngineError| matches!(e, EngineError::LeaseLost { .. });
    assert!(lost(
        f.engine.recv(&stale, 0, "recv", "t", None).unwrap_err()
    ));
    let nap = f.engine.begin_sleep(&stale, 0, "nap", Duration::ZERO);
    assert!(lost(nap.unwrap_err()));
    let to = wid("a");
    let sent = f
        .engine
        .send_step(&stale, 0, "send", &to, "t", json("2"), None);
    assert!(lost(sent.unwrap_err()));
    assert!(lost(f.engine.park(&stale, &[at(0)]).unwrap_err()));
    assert_eq!(recv(&f, &lease, 0, "t", None), got("1"));
    assert_eq!(recv(&f, &lease, 1, "t", None), FOREVER);
}

/// G10: another step where a `recv` waits is a divergence, found before the
/// step runs.
#[test]
fn g10_waiting_step_is_part_of_the_history() {
    let f = fixture();
    let lease = f.running("a");
    assert_eq!(recv(&f, &lease, 0, "t", None), FOREVER);
    let diverged = |e: EngineError| matches!(e, EngineError::Divergence { .. });
    assert!(diverged(
        f.engine.lookup_step(&wid("a"), 0, "charge").unwrap_err()
    ));
    let other = f
        .engine
        .record_step(&lease, 0, "charge", Outcome::Ok(json("1")));
    assert!(diverged(other.unwrap_err()));
}

/// A retried run waits again instead of failing again on the old timeout, and
/// messages sent before it failed are still there.
#[test]
fn retry_failed_repeats_a_timed_out_wait() {
    let f = fixture();
    let lease = f.running("a");
    send(&f, "a", "early", "e");
    assert!(matches!(
        recv(&f, &lease, 0, "t", Some(0)),
        WaitOutcome::Done(Outcome::Err(_))
    ));
    f.engine
        .complete(&lease, Outcome::Err(json("\"timeout\"")))
        .unwrap();
    f.engine.retry_failed(&wid("a")).unwrap();
    let lease = f.claim_only("a");
    assert_eq!(recv(&f, &lease, 0, "t", None), FOREVER);
    assert_eq!(recv(&f, &lease, 1, "early", None), got("e"));
}

/// Cancelling a waiting run ends the wait for good.
#[test]
fn cancel_ends_a_wait() {
    let f = fixture();
    parked(&f, "a", Some(10));
    f.engine.cancel(&wid("a")).unwrap();
    assert_eq!(f.engine.next_wake_at().unwrap(), None);
    f.advance(100);
    assert_eq!(f.claim(), []);
}

/// What an operator sees: what the run waits for and what it hasn't read.
#[test]
fn inspect_shows_waits_and_unread_messages() {
    let f = fixture();
    parked(&f, "a", Some(10));
    send(&f, "a", "x", "1");
    send(&f, "a", "x", "2");
    let run = f.engine.inspect(&wid("a")).unwrap().unwrap();
    assert_eq!(run.info.state, RunState::Waiting);
    let [wait] = &run.waiting[..] else {
        panic!("{:?}", run.waiting)
    };
    assert_eq!((wait.name.as_str(), &wait.pos), ("recv", &at(0)));
    assert_eq!(wait.deadline_ms, Some(T0 + 10_000));
    assert_eq!(run.unread, [("x".to_owned(), 2)]);
    let counts = f.engine.count_runs().unwrap();
    assert_eq!(counts, [("flow".to_owned(), RunState::Waiting, 1)]);
}
