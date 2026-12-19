//! Many seeded simulations. Replay one with `SIM_SEED=<seed>`; run more with
//! `SIM_SEEDS=<count>` (default 40) and `SIM_FIRST_SEED=<n>`.

#![allow(clippy::unwrap_used, missing_docs)]

use belaydb_sim::workload::{self, WorkloadConfig};

fn env_u64(name: &str) -> Option<u64> {
    std::env::var(name).ok().and_then(|v| v.parse().ok())
}

/// G3, G6, G7, G10 and liveness under random worker crashes, clock jumps,
/// lease expiry and cancellation.
#[test]
fn g3_g6_g7_g10_hold_across_seeds() {
    let seeds: Vec<u64> = match env_u64("SIM_SEED") {
        Some(s) => vec![s],
        None => {
            let first = env_u64("SIM_FIRST_SEED").unwrap_or(1);
            let count = env_u64("SIM_SEEDS").unwrap_or(40);
            (first..first + count).collect()
        }
    };
    let mut totals = workload::Report::default();
    for seed in seeds {
        match workload::run(seed, WorkloadConfig::default()) {
            Ok(r) => {
                totals.calls += r.calls;
                totals.crashes += r.crashes;
                totals.duplicate_effects += r.duplicate_effects;
                totals.fenced_writes += r.fenced_writes;
                totals.completed += r.completed;
                totals.cancelled += r.cancelled;
            }
            Err(v) => panic!("{v}"),
        }
    }
    println!("simulation totals: {totals:?}");
    // The faults must actually have been exercised, or the test proves nothing.
    assert!(totals.crashes > 0, "{totals:?}");
    assert!(totals.duplicate_effects > 0, "{totals:?}");
    assert!(totals.fenced_writes > 0, "{totals:?}");
    assert!(totals.completed > 0, "{totals:?}");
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
