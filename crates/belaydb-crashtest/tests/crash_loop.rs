//! Real-process crash loop for the storage layer.
//!
//! Checks the durability half of G1 (durable start) and G3 (checkpoint
//! durability) at the storage level: once `Store::write` has acknowledged a
//! write, that write survives the writing process being killed at an
//! arbitrary moment, including in the middle of a group commit, during open
//! or during the first migration.
//!
//! Scope: this covers **process crashes only** (SIGKILL on Unix,
//! `TerminateProcess` on Windows). The OS page cache survives such a kill, so
//! this does not show that data reaches the disk. Power loss and torn or
//! reordered writes need a fault-injecting file system (LazyFS, PLAN.md §9)
//! and are tested in `power_loss.rs`.
//!
//! Environment:
//! - `CRASHTEST_SEED`: seed to replay a run (printed on failure).
//! - `CRASHTEST_ITERATIONS`: number of kill/restart cycles (default 15).

#![allow(missing_docs)]

mod common;

use std::collections::BTreeSet;

use belaydb_core::{RandomSource, SplitMix64};
use common::{IDS_PER_RUN, Sync, env_u64, run_once, seed, verify};

const DEFAULT_ITERATIONS: u64 = 15;
const MIN_RUN_MS: u64 = 20;
const MAX_RUN_MS: u64 = 300;

/// G1, G3: every write acknowledged before a process kill is present after
/// reopening, and the database passes `PRAGMA integrity_check`.
#[test]
fn g1_g3_acknowledged_writes_survive_process_kill() {
    let seed = seed("CRASHTEST_SEED");
    let iterations = env_u64("CRASHTEST_ITERATIONS").unwrap_or(DEFAULT_ITERATIONS);
    // Printed up front too, so a hang (e.g. a stuck child) can be replayed.
    eprintln!("crash loop: seed={seed} iterations={iterations}");
    if let Err(msg) = run(seed, iterations) {
        panic!("{msg}\nreplay with CRASHTEST_SEED={seed} CRASHTEST_ITERATIONS={iterations}");
    }
}

fn run(seed: u64, iterations: u64) -> Result<(), String> {
    let dir = tempfile::tempdir().map_err(|e| format!("tempdir: {e}"))?;
    let db = dir.path().join("crash.db");
    let mut rng = SplitMix64::from_seed(seed);

    let mut acked = BTreeSet::new();
    let mut kills = 0u64;
    // Runs killed before acknowledging anything (still starting up or
    // opening). Useful coverage of crash-during-open, but if every run is
    // like that the test proves nothing, so it is reported and checked.
    let mut silent_runs = 0u64;
    for i in 0..iterations {
        let run_ms = MIN_RUN_MS + rng.next_below(MAX_RUN_MS - MIN_RUN_MS + 1);
        let start_id = (i + 1) * IDS_PER_RUN;
        let ids = run_once(&db, start_id, run_ms, Sync::Full)
            .map_err(|e| format!("iteration {i}: {e}"))?;
        if ids.is_empty() {
            silent_runs += 1;
        }
        for id in ids {
            if !acked.insert(id.clone()) {
                return Err(format!("iteration {i}: id {id} acknowledged twice"));
            }
        }
        kills += 1;
    }

    if acked.is_empty() {
        return Err(format!(
            "no write was acknowledged in {kills} runs; the harness tested nothing"
        ));
    }

    let missing = verify(&db, &acked)?;
    if !missing.is_empty() {
        let sample: Vec<_> = missing.iter().take(10).collect();
        return Err(format!(
            "{} of {} acknowledged ids missing after {kills} kills (first: {sample:?})",
            missing.len(),
            acked.len()
        ));
    }
    eprintln!(
        "crash loop: ok, {} acknowledged ids all present after {kills} kills \
         ({silent_runs} runs killed before their first ack) (seed={seed})",
        acked.len()
    );
    Ok(())
}
