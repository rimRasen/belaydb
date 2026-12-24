//! Real-process crash loop for the engine.
//!
//! Checks the durability half of G1 (durable start), G3 (checkpoint
//! durability) and G7 (a completed run stays completed) at the level the
//! guarantees are stated: `crash-writer` runs workflows through `Engine` and
//! is killed at an arbitrary moment, including in the middle of a group
//! commit, during open or during the first migration. After that, for every
//! call that had returned:
//!
//! - `start_workflow`: the run exists, with its name and input;
//! - `record_step`: the history holds exactly the recorded bytes there;
//! - `complete`: the run is completed with exactly that output;
//! - `send`, `recv`, `start_child`, `wait_run`: their effects are all there,
//!   once, and no run waits for something that has arrived (G9, G13);
//! - `continue_as_new`: the run is in exactly one round, with the input and
//!   the steps of that round, and no round was skipped or run twice (G17);
//!
//! and `PRAGMA integrity_check` passes. Runs left behind by a killed process
//! are taken over by a later one once their lease expires, so replay from
//! recorded steps is exercised too, and no step or completion may ever be
//! accepted twice.
//!
//! Not covered here:
//! - **Power loss.** The OS page cache survives a killed process (SIGKILL on
//!   Unix, `TerminateProcess` on Windows), so this does not show that data
//!   reaches the disk. That needs a fault-injecting file system and is tested
//!   in `power_loss.rs`.
//! - `sleep`, `fail_step`, `cancel`, `retry_failed`, parallel branches,
//!   queues, timeouts of waits and several processes at once. The simulator covers most of this, but with simulated crashes (`belaydb-sim`).
//!
//! Environment:
//! - `CRASHTEST_SEED`: seed to replay a run (printed at the start and on
//!   failure). It fixes how long each process runs, not the exact instruction
//!   the kill lands on.
//! - `CRASHTEST_ITERATIONS`: number of kill/restart cycles (default 15).

#![allow(missing_docs)]

mod common;

use belaydb_core::{RandomSource, SplitMix64};
use belaydb_crashtest::{Ack, Event};
use belaydb_storage::{Store, StoreConfig};
use common::{
    Acked, Counts, Sync, env_u64, first_run, is_resumed, run_once, seed, summarize, verify,
};

const DEFAULT_ITERATIONS: u64 = 15;
/// Short enough that some processes die while opening the database.
const MIN_RUN_MS: u64 = 1;
const MAX_RUN_MS: u64 = 300;
/// Then start over with an empty database. This keeps a long run linear, and
/// lets kills land in the creation of the database again and again.
const KILLS_PER_DATABASE: u64 = 50;

/// G1, G3, G5, G7, G9, G13, G17: every call acknowledged before a process kill is
/// intact after reopening.
#[test]
fn g1_g3_g5_g7_g9_g13_g17_acknowledged_calls_survive_process_kill() {
    let seed = seed("CRASHTEST_SEED");
    let iterations = env_u64("CRASHTEST_ITERATIONS").unwrap_or(DEFAULT_ITERATIONS);
    // Printed up front too, so a hang (e.g. a stuck child) can be replayed.
    eprintln!("crash loop: seed={seed} iterations={iterations}");
    if let Err(msg) = run(seed, iterations) {
        panic!("{msg}\nreplay with CRASHTEST_SEED={seed} CRASHTEST_ITERATIONS={iterations}");
    }
}

/// The checks themselves must notice a lost or altered call, or the test above
/// proves nothing: a process kill alone never loses a commit, so nothing else
/// would show that. (`power_loss.rs` has its own negative control.)
#[test]
fn checker_notices_lost_and_altered_calls() {
    let dir = tempfile::tempdir().unwrap_or_else(|e| panic!("{e}"));
    let db = dir.path().join("checker.db");
    let mut acked = Acked::default();
    // Many tries, so that a slow machine still gets there. One is the rule.
    for i in 0..200 {
        let acks = run_once(&db, first_run(i), 300, Sync::Full).unwrap_or_else(|e| panic!("{e}"));
        for ack in acks {
            assert!(acked.insert(ack), "{ack} acknowledged twice");
        }
        let both = [false, true].map(|t| acked.newest_completed(t));
        if !both.contains(&None) && acked.newest_family().is_some() && acked.newest_loop().is_some()
        {
            break;
        }
    }
    let run = acked
        .newest_completed(false)
        .unwrap_or_else(|| panic!("no run was completed"));
    let id = format!("w{run}");
    let sql = |statement: &str| {
        let store = Store::open(StoreConfig::new(&db)).unwrap_or_else(|e| panic!("{e}"));
        let (statement, id) = (statement.to_owned(), id.clone());
        let changed = store.write(move |c| Ok(c.execute(&statement, [id])?));
        assert_eq!(changed.unwrap_or_else(|e| panic!("{e}")), 1);
    };

    assert_eq!(verify(&db, &acked), Ok(vec![]));

    sql(
        "UPDATE workflows SET status = 'pending', output = NULL, output_encoding = NULL
         WHERE id = ?1",
    );
    assert_eq!(verify(&db, &acked), Ok(vec![Ack::Completed(run)]));
    sql("DELETE FROM steps WHERE workflow_id = ?1 AND idx = 0");
    assert_eq!(
        verify(&db, &acked),
        Ok(vec![Ack::Step(run, 0), Ack::Completed(run)])
    );
    // A reported loss is not reported again.
    acked.forget(Ack::Step(run, 0));
    acked.forget(Ack::Completed(run));
    assert_eq!(verify(&db, &acked), Ok(vec![]));

    // G5: a transactional step without its effect, an effect without its step,
    // and an effect that happened twice.
    let paid = acked
        .newest_completed(true)
        .unwrap_or_else(|| panic!("no run with a transactional step was completed"));
    let apart = |statement: &str| {
        let copy = dir.path().join("copy.db");
        std::fs::copy(&db, &copy).unwrap_or_else(|e| panic!("{e}"));
        let store = Store::open(StoreConfig::new(&copy)).unwrap_or_else(|e| panic!("{e}"));
        let statement = statement.replace("RUN", &paid.to_string());
        let changed = store.write(move |c| Ok(c.execute(&statement, [])?));
        assert_eq!(changed.unwrap_or_else(|e| panic!("{e}")), 1);
        drop(store);
        let said = verify(&copy, &acked);
        assert!(
            matches!(&said, Err(e) if e.contains("transactional")),
            "{said:?}"
        );
    };
    apart("DELETE FROM effects WHERE run = RUN AND idx = 0");
    apart("DELETE FROM steps WHERE workflow_id = 'wRUN' AND idx = 0");
    apart("INSERT INTO effects VALUES (RUN, 0)");
    apart("UPDATE total SET n = n + 1");

    // The families. Each statement stands for one kind of damage.
    let n = acked
        .newest_family()
        .unwrap_or_else(|| panic!("no family was completed"));
    let family = |statement: &str| {
        let store = Store::open(StoreConfig::new(&db)).unwrap_or_else(|e| panic!("{e}"));
        let (statement, id) = (statement.to_owned(), format!("p{n}"));
        let changed = store.write(move |c| Ok(c.execute(&statement, [id])?));
        assert_eq!(changed.unwrap_or_else(|e| panic!("{e}")), 1, "{n}");
    };
    // The message is gone without a trace.
    family("DELETE FROM steps WHERE workflow_id = ?1 AND idx = 1");
    let gone = [Event::Sent, Event::Taken].map(|e| Ack::Family(n, e));
    assert_eq!(verify(&db, &acked), Ok(gone.to_vec()));
    gone.into_iter().for_each(|ack| acked.forget(ack));
    // It is there, and the run waits for it all the same.
    family(
        "INSERT INTO messages (workflow_id, topic, payload, encoding, sent_at_ms)
         SELECT ?1, 'outside', payload, encoding, 0 FROM (SELECT x'00' AS payload, 'raw' AS encoding)",
    );
    assert!(verify(&db, &acked).is_err_and(|e| e.contains("wrong content")));
    family("DELETE FROM messages WHERE workflow_id = ?1 AND taken_at_ms IS NULL");
    // The parent forgot that it started its child, or took the reply.
    family("UPDATE steps SET idx = 9 WHERE workflow_id = ?1 AND idx = 2");
    assert!(verify(&db, &acked).is_err());
    family("DELETE FROM steps WHERE workflow_id = ?1 AND idx = 9");
    assert!(verify(&db, &acked).is_err_and(|e| e.contains("reply")));
    family("DELETE FROM steps WHERE workflow_id = ?1 || '/0' AND idx = 0");
    family("DELETE FROM steps WHERE workflow_id = ?1 AND idx = 0");
    assert!(verify(&db, &acked).is_err_and(|e| e.contains("child of")));
    family("DELETE FROM workflows WHERE id = ?1 || '/0'");
    let lost = verify(&db, &acked).unwrap_or_else(|e| panic!("{e}"));
    assert!(
        lost.contains(&Ack::Family(n, Event::ChildStarted)),
        "{lost:?}"
    );

    // The loops: a round run twice, one left out, a switch that did half of
    // its work, and a loop that is gone.
    let n = acked
        .newest_loop()
        .unwrap_or_else(|| panic!("no loop was completed"));
    let looped = |statement: &str| {
        let copy = dir.path().join("loop.db");
        std::fs::copy(&db, &copy).unwrap_or_else(|e| panic!("{e}"));
        let store = Store::open(StoreConfig::new(&copy)).unwrap_or_else(|e| panic!("{e}"));
        let statement = statement.replace("RUN", &n.to_string());
        let changed = store.write(move |c| Ok(c.execute_batch(&statement)?));
        changed.unwrap_or_else(|e| panic!("{e}"));
        drop(store);
        verify(&copy, &acked)
    };
    for (damage, said) in [
        ("INSERT INTO laps VALUES (RUN, 2)", "these rounds ran"),
        (
            "DELETE FROM laps WHERE run = RUN AND round = 2",
            "these rounds ran",
        ),
        (
            "UPDATE workflows SET round = 3 WHERE id = 'lRUN'",
            "wrong content",
        ),
        (
            "UPDATE steps SET payload = x'00' WHERE workflow_id = 'lRUN'",
            "not from round",
        ),
        ("DELETE FROM workflows WHERE id = 'lRUN'", "don't exist"),
    ] {
        let got = looped(damage);
        assert!(
            matches!(&got, Err(e) if e.contains(said)),
            "{damage}: {got:?}"
        );
    }
    let lost = looped("DELETE FROM workflows WHERE id = 'lRUN'; DELETE FROM laps WHERE run = RUN");
    let lost = lost.unwrap_or_else(|e| panic!("{e}"));
    assert!(lost.contains(&Ack::Loop(n, 0)), "{lost:?}");

    sql("UPDATE workflows SET input = x'00' WHERE id = ?1");
    assert!(verify(&db, &acked).is_err_and(|e| e.contains(&id)));
    sql("DELETE FROM workflows WHERE id = ?1");
    let missing = verify(&db, &acked).unwrap_or_else(|e| panic!("{e}"));
    assert!(missing.contains(&Ack::Started(run)), "{missing:?}");
}

#[derive(Debug, Default)]
struct Totals {
    acked: Counts,
    /// Steps and completions of runs that an earlier, killed process started.
    resumed: u64,
    /// Processes killed before acknowledging anything (still starting up or
    /// opening). Useful coverage of crash-during-open, but if every process
    /// is like that the test proves nothing, so it is reported and checked.
    silent: u64,
}

fn run(seed: u64, iterations: u64) -> Result<(), String> {
    let mut rng = SplitMix64::from_seed(seed);
    let mut totals = Totals::default();
    let mut done = 0;
    // On a slow machine `iterations` short lives may not get around to every
    // kind of call. Then go on until they have, within reason.
    let most = iterations.saturating_mul(10);
    while done < iterations || (done < most && !totals.acked.all_kinds()) {
        let left = if done < iterations { iterations } else { most } - done;
        let kills = KILLS_PER_DATABASE.min(left);
        crash_one_database(&mut rng, kills, &mut totals)
            .map_err(|e| format!("database created at iteration {done}: {e}"))?;
        done += kills;
    }

    if !totals.acked.all_kinds() {
        return Err(format!(
            "not every kind of call was acknowledged in {done} runs ({}); \
             the harness did not test them",
            totals.acked
        ));
    }
    eprintln!(
        "crash loop: ok, all acknowledged calls intact after {done} kills: {} \
         ({} of them on runs left by a killed process; {} processes killed before their \
         first ack) (seed={seed})",
        totals.acked, totals.resumed, totals.silent
    );
    Ok(())
}

fn crash_one_database(rng: &mut SplitMix64, kills: u64, totals: &mut Totals) -> Result<(), String> {
    let dir = tempfile::tempdir().map_err(|e| format!("tempdir: {e}"))?;
    let db = dir.path().join("crash.db");
    let mut acked = Acked::default();
    for i in 0..kills {
        let run_ms = MIN_RUN_MS + rng.next_below(MAX_RUN_MS - MIN_RUN_MS + 1);
        let first = first_run(i);
        let acks =
            run_once(&db, first, run_ms, Sync::Full).map_err(|e| format!("kill {i}: {e}"))?;
        totals.silent += u64::from(acks.is_empty());
        for ack in acks {
            if !acked.insert(ack) {
                return Err(format!("kill {i}: \"{ack}\" acknowledged twice"));
            }
            totals.acked.add(ack);
            totals.resumed += u64::from(is_resumed(ack, first));
        }
    }

    // Once per database is enough: a lost call is either still missing at the
    // end, or a later process did the work again and it was acknowledged twice.
    let missing = verify(&db, &acked)?;
    if !missing.is_empty() {
        return Err(format!(
            "acknowledged calls lost within {kills} kills: {}",
            summarize(&missing)
        ));
    }
    Ok(())
}
