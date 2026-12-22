//! G16: runs started by the calendar (D200 to D202). The calendar itself is
//! tested in `src/calendar.rs`.
#![allow(clippy::unwrap_used)]

mod common;

use std::time::Duration;

use belaydb_core::{
    Clock, Engine, EngineError, PruneFilter, QueueLimits, RunFilter, Schedule, SplitMix64,
};
use common::{Fixture, fixture, json, wid, worker};

/// 2026-01-01T00:00:00Z, where the clock of the fixture is set first.
const START: u64 = 1_767_225_600_000;
const MINUTE: u64 = 60_000;

fn plan(cron: &str) -> Schedule {
    Schedule {
        workflow: "flow".into(),
        cron: cron.into(),
        timezone: "UTC".into(),
        input: Some(json("{}")),
        queue: None,
        max_delay: None,
    }
}

/// The clock stands at `START` and there is the schedule "s".
fn scheduled(cron: &str) -> Fixture {
    let f = fixture();
    f.clock.set_wall_ms(START);
    f.engine.set_schedule("s", plan(cron)).unwrap();
    f
}

/// Let a worker look for work; the IDs of all runs there are now.
fn poll(f: &Fixture) -> Vec<String> {
    f.claim();
    runs(&f.engine)
}

fn runs(engine: &Engine) -> Vec<String> {
    let all = RunFilter {
        state: None,
        name: None,
        limit: usize::MAX,
    };
    let mut ids: Vec<String> = engine
        .run_ids(&all)
        .unwrap()
        .iter()
        .map(|id| id.as_str().to_owned())
        .collect();
    ids.sort();
    ids
}

#[test]
fn g16_a_run_starts_at_its_time_and_can_be_claimed_at_once() {
    let f = scheduled("30 0 * * *");
    f.engine.set_queue("q", QueueLimits::default()).unwrap();
    let schedule = Schedule {
        queue: Some("q".into()),
        input: Some(json("[7]")),
        ..plan("30 0 * * *")
    };
    f.engine.set_schedule("s", schedule).unwrap();
    assert_eq!(f.engine.next_wake_at().unwrap(), Some(START + 30 * MINUTE));
    f.clock.set_wall_ms(START + 30 * MINUTE - 1);
    assert!(f.claim().is_empty());
    f.advance(1);
    let lease = f.claim_only("s@2026-01-01T00:30:00Z");
    assert_eq!(
        (lease.name.as_str(), lease.input.unwrap()),
        ("flow", json("[7]"))
    );
    assert_eq!(f.engine.queues().unwrap()[0].running, 1);
    let info = f.engine.schedules().unwrap().remove(0);
    assert_eq!(info.last_at_ms, Some(START + 30 * MINUTE));
    assert_eq!(info.next_at_ms, START + (24 * 60 + 30) * MINUTE);
    assert!(f.claim().is_empty());
}

#[test]
fn g16_missed_times_give_one_run_for_the_latest() {
    let f = scheduled("*/10 * * * *");
    f.clock.set_wall_ms(START + 65 * MINUTE);
    assert_eq!(poll(&f), ["s@2026-01-01T01:00:00Z"]);
    assert_eq!(poll(&f).len(), 1);
}

#[test]
fn g16_a_time_that_is_too_late_is_left_out() {
    let f = scheduled("0 * * * *");
    let schedule = Schedule {
        max_delay: Some(Duration::from_secs(60)),
        ..plan("0 * * * *")
    };
    f.engine.set_schedule("s", schedule).unwrap();
    f.clock.set_wall_ms(START + 61 * MINUTE + 1);
    assert_eq!(poll(&f), [""; 0]);
    assert_eq!(f.engine.schedules().unwrap()[0].last_at_ms, None);
    f.clock.set_wall_ms(START + 121 * MINUTE);
    assert_eq!(poll(&f), ["s@2026-01-01T02:00:00Z"]);
}

#[test]
fn defining_it_again_keeps_a_due_time_unless_the_plan_changed() {
    let f = scheduled("0 * * * *");
    f.clock.set_wall_ms(START + 70 * MINUTE);
    // The application starts late and defines its schedules first.
    f.engine.set_schedule("s", plan("0 * * * *")).unwrap();
    assert_eq!(poll(&f), ["s@2026-01-01T01:00:00Z"]);
    f.clock.set_wall_ms(START + 130 * MINUTE);
    f.engine.set_schedule("s", plan("15 * * * *")).unwrap();
    assert_eq!(poll(&f).len(), 1);
    assert_eq!(
        f.engine.next_wake_at().unwrap().unwrap(),
        START + 135 * MINUTE
    );
    let berlin = Schedule {
        timezone: "Europe/Berlin".into(),
        ..plan("0 12 * * *")
    };
    f.engine.set_schedule("s", berlin).unwrap();
    let next = f.engine.schedules().unwrap()[0].next_at_ms;
    assert_eq!(next, START + 11 * 60 * MINUTE);
}

#[test]
fn g16_a_clock_that_was_wrong_does_not_silence_a_schedule() {
    let f = scheduled("0 * * * *");
    f.clock.set_wall_ms(START + 4 * 365 * 24 * 60 * MINUTE);
    assert_eq!(poll(&f).len(), 1);
    // Corrected. No second run for a time that had one.
    f.clock.set_wall_ms(START + 90 * MINUTE);
    assert_eq!(poll(&f).len(), 1);
    f.clock.set_wall_ms(START + 120 * MINUTE);
    assert_eq!(poll(&f).len(), 2);
    f.clock.set_wall_ms(START + 119 * MINUTE);
    assert_eq!(poll(&f).len(), 2);
    f.clock.set_wall_ms(START + 121 * MINUTE);
    assert_eq!(poll(&f).len(), 2);
}

#[test]
fn removing_a_schedule_keeps_its_runs() {
    let f = scheduled("0 * * * *");
    f.clock.set_wall_ms(START + 60 * MINUTE);
    assert_eq!(poll(&f).len(), 1);
    assert!(f.engine.remove_schedule("s").unwrap());
    assert!(!f.engine.remove_schedule("s").unwrap());
    f.clock.set_wall_ms(START + 180 * MINUTE);
    assert_eq!(poll(&f).len(), 1);
    assert!(f.engine.schedules().unwrap().is_empty());
}

#[test]
fn what_is_refused() {
    let f = fixture();
    let refused = |name: &str, s: Schedule| f.engine.set_schedule(name, s).unwrap_err();
    let bad_queue = Schedule {
        queue: Some("nowhere".into()),
        ..plan("* * * * *")
    };
    assert!(matches!(
        refused("s", bad_queue),
        EngineError::QueueNotFound(_)
    ));
    for (name, s) in [
        ("", plan("* * * * *")),
        (&*"n".repeat(250), plan("* * * * *")),
        ("s", plan("* * * *")),
        (
            "s",
            Schedule {
                timezone: "Mars/Base".into(),
                ..plan("* * * * *")
            },
        ),
    ] {
        assert!(matches!(refused(name, s), EngineError::InvalidArgument(_)));
    }
    assert!(f.engine.schedules().unwrap().is_empty());
}

/// Two workers of one process (test_api_schedules.py has several), random jumps of the clock,
/// restarts, new definitions, and pruning, against simple arithmetic: every
/// planned time that was the latest when somebody looked has one run, and no
/// other time has any.
#[test]
fn g16_random_schedules_match_simple_arithmetic() {
    let first = std::env::var("BELAYDB_SCHEDULE_SEED").map_or(0, |s| s.parse().unwrap());
    let count = std::env::var("BELAYDB_SCHEDULE_RUNS").map_or(12, |s| s.parse().unwrap());
    let mut total = 0;
    for seed in first..first + count {
        println!("BELAYDB_SCHEDULE_SEED={seed} BELAYDB_SCHEDULE_RUNS=1");
        let mut r = SplitMix64::from_seed(seed);
        let mut below = |n: u64| belaydb_core::RandomSource::next_u64(&mut r) % n;
        // Steps that divide an hour, so that the times are plain multiples.
        let steps: Vec<u64> = (0..1 + below(3))
            .map(|_| [1, 5, 12, 20, 30][usize::try_from(below(5)).unwrap()])
            .collect();
        let mut f = fixture();
        f.clock.set_wall_ms(START);
        let define = |f: &Fixture, i: usize| {
            let cron = format!("*/{} * * * *", steps[i]);
            f.engine
                .set_schedule(&format!("s{i}"), plan(&cron))
                .unwrap();
        };
        (0..steps.len()).for_each(|i| define(&f, i));
        let mut looked = START;
        let mut expected = std::collections::BTreeSet::new();
        for _ in 0..60 {
            f.clock.advance(Duration::from_millis(below(25 * MINUTE)));
            match below(6) {
                0 => f = f.reopen(),
                1 => define(&f, usize::try_from(below(steps.len() as u64)).unwrap()),
                _ => {}
            }
            let now = f.clock.now_unix_ms();
            for (i, step) in steps.iter().enumerate() {
                let latest = now - now % (step * MINUTE);
                if latest > looked {
                    let minutes = (latest - START) / MINUTE;
                    let (day, hour, minute) = (1 + minutes / 1440, minutes / 60 % 24, minutes % 60);
                    expected.insert(format!("s{i}@2026-01-{day:02}T{hour:02}:{minute:02}:00Z"));
                }
            }
            looked = now;
            // Two workers at the same moment.
            std::thread::scope(|scope| {
                for name in ["a", "b"] {
                    let engine = &f.engine;
                    scope.spawn(move || engine.claim(&worker(name), 100).unwrap());
                }
            });
            assert_eq!(
                runs(&f.engine),
                expected.iter().cloned().collect::<Vec<_>>()
            );
        }
        total += expected.len();
    }
    assert!(count < 12 || total > 600, "{total}");
}

#[test]
fn a_deleted_run_is_not_started_again() {
    let f = scheduled("0 * * * *");
    f.clock.set_wall_ms(START + 60 * MINUTE);
    let lease = f.claim_only("s@2026-01-01T01:00:00Z");
    f.finish(&lease, "1");
    let now = PruneFilter {
        older_than: Duration::ZERO,
        failed: false,
    };
    f.advance(1);
    assert_eq!(f.engine.prune(&now).unwrap().runs, 1);
    f.engine.set_schedule("s", plan("0 * * * *")).unwrap();
    assert_eq!(poll(&f), [""; 0]);
    assert!(
        f.engine
            .get(&wid("s@2026-01-01T01:00:00Z"))
            .unwrap()
            .is_none()
    );
}
