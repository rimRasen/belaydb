//! Many seeded simulations. Replay one with `SIM_SEED=<seed>`; run more with
//! `SIM_SEEDS=<count>` (default 40) and `SIM_FIRST_SEED=<n>`.

#![allow(clippy::unwrap_used, missing_docs)]

use belaydb_sim::flows;
use belaydb_sim::workload::{self, WorkloadConfig};

fn env_u64(name: &str) -> Option<u64> {
    std::env::var(name).ok().and_then(|v| v.parse().ok())
}

fn seeds() -> Vec<u64> {
    match env_u64("SIM_SEED") {
        Some(s) => vec![s],
        None => {
            let first = env_u64("SIM_FIRST_SEED").unwrap_or(1);
            let count = env_u64("SIM_SEEDS").unwrap_or(40);
            (first..first + count).collect()
        }
    }
}

/// G3, G6, G7, G8, G10, retry budgets and liveness under random worker
/// crashes, forward and backward clock jumps, lease expiry, cancellation,
/// durable sleeps and flaky steps with retries.
#[test]
fn g3_g6_g7_g8_g10_hold_across_seeds() {
    let mut totals = workload::Report::default();
    for seed in seeds() {
        match workload::run(seed, WorkloadConfig::default()) {
            Ok(r) => totals.add(&r),
            Err(v) => panic!("{v}"),
        }
    }
    println!("simulation totals: {totals:?}");
    // The faults must actually have been exercised, or the test proves nothing.
    assert!(totals.crashes > 0, "{totals:?}");
    assert!(totals.duplicate_effects > 0, "{totals:?}");
    assert!(totals.fenced_writes > 0, "{totals:?}");
    assert!(totals.completed > 0, "{totals:?}");
    // M4: sleeps, retries and give-ups must all have happened, and some run
    // must have been claimed after a deadline (where G8 is checked).
    assert!(totals.sleeps_suspended > 0, "{totals:?}");
    assert!(totals.zero_sleeps > 0, "{totals:?}");
    assert!(totals.retries_scheduled > 0, "{totals:?}");
    assert!(totals.gave_up > 0, "{totals:?}");
    assert!(totals.claimed_after_deadline > 0, "{totals:?}");
    assert!(totals.backward_jumps > 0, "{totals:?}");
    assert!(totals.zombie_writes > 0, "{totals:?}");
}

/// The same seed must produce the same run, event for event.
#[test]
fn same_seed_same_trace() {
    let a = workload::run(7, WorkloadConfig::default()).unwrap();
    let b = workload::run(7, WorkloadConfig::default()).unwrap();
    assert_eq!(a, b);
    let c = workload::run(8, WorkloadConfig::default()).unwrap();
    assert_ne!(a.trace_hash, c.trace_hash);
}

/// Messages, children and queues: every engine call gives exactly the result
/// that the in-memory reference predicts, no run gets stuck, and no message
/// is lost or taken twice.
#[test]
fn g6_g8_g9_g12_g13_g14_g17_g18_match_the_reference() {
    let mut totals = std::collections::BTreeMap::new();
    let mut reports: Vec<_> = seeds().into_iter().map(flows::run).collect();
    if env_u64("SIM_SEED").is_none() {
        // Found by the nightly run of 2026-12-24: a worker still in an earlier
        // round looks up a step. The usual seeds never get there.
        reports.extend([24_000_026, 25_000_040].map(flows::run_without_looks));
    }
    for report in reports {
        let report = report.unwrap_or_else(|v| panic!("{v}"));
        for (name, n) in report.counters() {
            *totals.entry(name).or_insert(0) += n;
        }
    }
    println!("flow totals: {totals:?}");
    if env_u64("SIM_SEED").is_none() {
        assert!(totals.values().all(|n| *n > 0), "{totals:?}");
    }
    assert_eq!(flows::run(7).unwrap(), flows::run(7).unwrap());
}
