//! G12: limits of queues.
#![allow(clippy::unwrap_used)]

mod common;

use std::time::Duration;

use belaydb_core::{EngineError, Outcome, QueueLimits, RateLimit, StartOutcome, WaitOutcome};
use common::{Fixture, T0, at, fixture, ids, json, wid, worker};

fn limits(max_running: Option<u32>, rate: Option<(u32, u64)>) -> QueueLimits {
    QueueLimits {
        max_running,
        rate: rate.map(|(limit, seconds)| RateLimit {
            limit,
            period: Duration::from_secs(seconds),
        }),
    }
}

/// Queue "q" with runs named by `names`, created in that order.
fn queue(limits: QueueLimits, names: &[&str]) -> Fixture {
    let f = fixture();
    f.engine.set_queue("q", limits).unwrap();
    for name in names {
        start(&f, name);
        f.clock.advance(Duration::from_millis(1));
    }
    f
}

fn start(f: &Fixture, id: &str) {
    let input = Some(json("{}"));
    let started = f.engine.start_in_queue(&wid(id), "flow", input, "q");
    assert_eq!(started.unwrap(), StartOutcome::Started);
}

/// G12: the limit holds over several workers and a restart, oldest first, and
/// a finished run makes room for one more. Other runs are not held up.
#[test]
fn g12_max_running_holds_across_workers() {
    let f = queue(limits(Some(2), None), &["a", "b", "c", "d"]);
    let first = f.engine.claim(&worker("w1"), 1).unwrap();
    let f = f.reopen();
    let second = f.engine.claim(&worker("w2"), 9).unwrap();
    assert_eq!((ids(&first), ids(&second)), (vec!["a"], vec!["b"]));
    assert_eq!(f.claim(), []);
    f.start("free");
    f.claim_only("free");
    f.finish(&first[0], "1");
    f.claim_only("c");
    let info = &f.engine.queues().unwrap()[0];
    assert_eq!((info.running, info.not_started), (2, 1));
}

/// G12, D145: an expired lease keeps its slot until the run is taken over,
/// which needs no free one.
#[test]
fn g12_expired_lease_keeps_its_slot() {
    let f = queue(limits(Some(1), None), &["a", "b"]);
    f.claim_only("a");
    f.advance(31);
    let a = f.claim_only("a");
    assert_eq!(a.attempt, 2);
    assert_eq!(f.claim(), []);
}

/// D145: a run that sleeps or waits gives its slot back, so a parent can wait
/// for a child in its own queue. Woken up, it needs a slot again.
#[test]
fn suspended_runs_hold_no_slot() {
    let f = queue(limits(Some(1), None), &["a", "b"]);
    let a = f.claim_only("a");
    let nap = Duration::from_secs(10);
    f.engine.sleep(&a, 0, "nap", nap).unwrap();
    let b = f.claim_only("b");
    f.engine.recv(&b, 0, "recv", "t", None).unwrap();
    f.advance(10);
    assert_eq!(f.claim(), []);
    // Due, but without a slot: a worker must not poll in a tight loop for it.
    assert_eq!(f.engine.next_wake_at().unwrap(), None);
    f.engine.park(&b, &[at(0)]).unwrap();
    assert!(f.engine.next_wake_at().unwrap().is_some());
    let a = f.claim_only("a");
    f.engine.send(&wid("b"), "t", json("1"), None).unwrap();
    assert_eq!(f.claim(), []);
    f.finish(&a, "1");
    let b = f.claim_only("b");
    let got = f.engine.recv(&b, 0, "recv", "t", None).unwrap();
    assert_eq!(got, WaitOutcome::Done(Outcome::Ok(json("1"))));
}

/// G12: at most `limit` starts within any window of the period. The window
/// slides, and `next_wake_at` tells when the next start is possible.
#[test]
fn g12_rate_limit_is_a_sliding_window() {
    let f = queue(limits(None, Some((2, 60))), &["a", "b", "c", "d"]);
    let t = |s: u64| T0 + 4 + s * 1000;
    assert_eq!(ids(&f.engine.claim(&worker("w"), 1).unwrap()), ["a"]);
    f.advance(40);
    // "a" lost its worker. Taking it over is no start.
    assert_eq!(ids(&f.claim()), ["a", "b"]);
    assert_eq!(f.engine.next_wake_at().unwrap(), Some(t(60)));
    f.clock.advance(Duration::from_millis(19_999));
    assert_eq!(f.claim(), []);
    f.clock.advance(Duration::from_millis(1));
    f.claim_only("c");
    assert_eq!(f.engine.next_wake_at().unwrap(), Some(t(100)));
    // Back in time: starts in the "future" still count (D146).
    f.clock.set_wall_ms(t(30));
    assert!(!ids(&f.claim()).contains(&"d"));
}

/// G12: resuming a run is allowed while the rate limit stops new ones.
#[test]
fn rate_limit_does_not_hold_up_resumed_runs() {
    let f = queue(limits(None, Some((1, 3600))), &["a", "b"]);
    let a = f.claim_only("a");
    f.engine.release(&a).unwrap();
    let a = f.claim_only("a");
    f.engine
        .sleep(&a, 0, "nap", Duration::from_secs(1))
        .unwrap();
    f.advance(1);
    f.claim_only("a");
}

/// G12: new limits hold for later claims in every process; a lower one takes
/// no lease away.
#[test]
fn limits_can_be_changed() {
    let f = queue(limits(Some(3), None), &["a", "b", "c", "d", "e"]);
    let running = f.claim();
    assert_eq!(ids(&running), ["a", "b", "c"]);
    f.engine.set_queue("q", limits(Some(1), None)).unwrap();
    f.engine.renew(&running[2]).unwrap();
    f.finish(&running[0], "1");
    f.finish(&running[1], "1");
    assert_eq!(f.claim(), []);
    f.engine.set_queue("q", limits(None, None)).unwrap();
    assert_eq!(ids(&f.claim()), ["d", "e"]);
}

#[test]
fn queues_are_validated() {
    let f = fixture();
    let missing = f.engine.start_in_queue(&wid("a"), "flow", None, "q");
    assert!(matches!(missing, Err(EngineError::QueueNotFound(_))));
    assert_eq!(f.engine.get(&wid("a")).unwrap(), None);
    for bad in [
        limits(Some(0), None),
        limits(None, Some((0, 1))),
        limits(None, Some((1, 0))),
    ] {
        let refused = f.engine.set_queue("q", bad);
        assert!(matches!(refused, Err(EngineError::InvalidArgument(_))));
    }
    assert_eq!(f.engine.queues().unwrap(), []);
}

/// One queue that is full doesn't use up the claim's limit for another one.
#[test]
fn a_full_queue_does_not_starve_others() {
    let f = queue(limits(Some(1), None), &["a", "b", "c", "d"]);
    f.claim_only("a");
    f.start("late");
    let one = f.engine.claim(&worker("w"), 1).unwrap();
    assert_eq!(ids(&one), ["late"]);
}
