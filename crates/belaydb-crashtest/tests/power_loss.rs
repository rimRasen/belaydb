//! Simulated power loss on LazyFS.
//!
//! LazyFS is a FUSE file system that keeps every write in its own cache until
//! the program calls fsync, like a real OS page cache. Writing
//! `lazyfs::clear-cache` to its control FIFO throws away everything that was
//! not fsynced: what a disk would hold after the power was cut.
//!
//! Each iteration: start `crash-writer` on a database inside the LazyFS
//! mount, let it run for a seeded random time, kill it, drop LazyFS's
//! unsynced data, reopen the database and check that every write the writer
//! acknowledged is still there and that `PRAGMA integrity_check` passes.
//!
//! - `g1_g3_acknowledged_writes_survive_power_loss`: default
//!   `synchronous=FULL`. Checks G1 (durable start) and G3 (checkpoint
//!   durability) under power loss: any missing acknowledged write fails it.
//! - `negative_control_synchronous_normal_loses_writes`: the same loop with
//!   `synchronous=NORMAL`, which does not fsync each commit. It must find lost
//!   writes. If it finds none, the harness cannot detect power loss and the
//!   first test's pass means nothing, so this test fails.
//!
//! Limits (stated in spec/guarantees.md, assumption A1): LazyFS models a disk
//! that honours fsync. Disks and VMs that lie about fsync are out of scope.
//!
//! Both tests are `#[ignore]`: they need a mounted LazyFS (Linux only). The
//! `power-loss` CI workflow mounts it and runs them with `--ignored`.
//!
//! Environment:
//! - `LAZYFS_MOUNT`: the LazyFS mount directory (required).
//! - `LAZYFS_FIFO`: the faults FIFO (`[faults] fifo_path`, required).
//! - `LAZYFS_FIFO_COMPLETED`: the completion FIFO
//!   (`[faults] fifo_path_completed`, required).
//! - `POWERLOSS_SEED`, `POWERLOSS_ITERATIONS` (default 30).

#![allow(missing_docs)]

mod common;

use std::collections::BTreeSet;
use std::io::{BufRead, BufReader, Write};
use std::path::{Path, PathBuf};
use std::sync::mpsc;
use std::time::Duration;

use belaydb_core::{RandomSource, SplitMix64};
use common::{IDS_PER_RUN, Sync, env_u64, run_once, seed, verify};

const DEFAULT_ITERATIONS: u64 = 30;
const MIN_RUN_MS: u64 = 50;
const MAX_RUN_MS: u64 = 400;
/// How long LazyFS may take to report that it cleared its cache.
const CLEAR_CACHE_TIMEOUT: Duration = Duration::from_secs(30);

/// G1, G3 under power loss: with `synchronous=FULL`, every acknowledged write
/// survives LazyFS dropping all unsynced data.
#[test]
#[ignore = "needs a LazyFS mount; run by the power-loss CI workflow"]
fn g1_g3_acknowledged_writes_survive_power_loss() {
    let env = LazyFs::from_env();
    let seed = seed("POWERLOSS_SEED");
    let iterations = env_u64("POWERLOSS_ITERATIONS").unwrap_or(DEFAULT_ITERATIONS);
    eprintln!("power loss (FULL): seed={seed} iterations={iterations}");
    let report = match run(&env, Sync::Full, seed, iterations) {
        Ok(r) => r,
        Err(msg) => {
            panic!("{msg}\nreplay with POWERLOSS_SEED={seed} POWERLOSS_ITERATIONS={iterations}")
        }
    };
    if let Some(loss) = report.losses.first() {
        panic!(
            "G1/G3 violated under power loss: {loss}\n{} of {} iterations lost acknowledged writes\n\
             replay with POWERLOSS_SEED={seed} POWERLOSS_ITERATIONS={iterations}",
            report.losses.len(),
            iterations
        );
    }
    eprintln!(
        "power loss (FULL): ok, {} acknowledged ids survived {iterations} simulated power cuts \
         ({} runs cut before their first ack) (seed={seed})",
        report.acked, report.silent_runs
    );
}

/// The harness must be able to see lost writes: with `synchronous=NORMAL`
/// (no fsync per commit), simulated power loss has to lose some.
#[test]
#[ignore = "needs a LazyFS mount; run by the power-loss CI workflow"]
fn negative_control_synchronous_normal_loses_writes() {
    let env = LazyFs::from_env();
    let seed = seed("POWERLOSS_SEED");
    let iterations = env_u64("POWERLOSS_ITERATIONS").unwrap_or(DEFAULT_ITERATIONS);
    eprintln!("power loss (NORMAL, negative control): seed={seed} iterations={iterations}");
    let report = match run(&env, Sync::Normal, seed, iterations) {
        Ok(r) => r,
        Err(msg) => {
            panic!("{msg}\nreplay with POWERLOSS_SEED={seed} POWERLOSS_ITERATIONS={iterations}")
        }
    };
    assert!(
        !report.losses.is_empty(),
        "negative control found no lost writes in {iterations} simulated power cuts with \
         synchronous=NORMAL ({} acknowledged ids). The harness cannot detect power loss, so the \
         FULL test proves nothing. (seed={seed})",
        report.acked
    );
    eprintln!(
        "power loss (NORMAL, negative control): ok, lost writes detected in {} of {iterations} \
         iterations, e.g. {} (seed={seed})",
        report.losses.len(),
        report.losses[0]
    );
}

#[derive(Debug, Default)]
struct Report {
    /// Acknowledged ids, across all iterations.
    acked: usize,
    /// One description per iteration that lost acknowledged writes.
    losses: Vec<String>,
    /// Iterations killed before the writer acknowledged anything.
    silent_runs: u64,
}

/// Run the kill + power-cut loop. Infrastructure failures (cannot spawn,
/// LazyFS does not answer, database will not open) are `Err`; lost writes
/// are recorded in the report so each test can judge them.
fn run(env: &LazyFs, sync: Sync, seed: u64, iterations: u64) -> Result<Report, String> {
    let dir = tempfile::tempdir_in(&env.mount)
        .map_err(|e| format!("tempdir in {}: {e}", env.mount.display()))?;
    let db = dir.path().join("powerloss.db");
    let mut rng = SplitMix64::from_seed(seed);
    let mut report = Report::default();
    // Acknowledged ids still expected in the database. Ids found lost are
    // removed after being reported, so each loss is counted once.
    let mut expected = BTreeSet::new();

    for i in 0..iterations {
        let run_ms = MIN_RUN_MS + rng.next_below(MAX_RUN_MS - MIN_RUN_MS + 1);
        let start_id = (i + 1) * IDS_PER_RUN;
        let ids =
            run_once(&db, start_id, run_ms, sync).map_err(|e| format!("iteration {i}: {e}"))?;
        if ids.is_empty() {
            report.silent_runs += 1;
        }
        report.acked += ids.len();
        expected.extend(ids);

        // The writer is dead; now the power goes.
        env.clear_cache()
            .map_err(|e| format!("iteration {i}: {e}"))?;

        // A database that does not open or fails integrity_check after a
        // power cut is a durability failure too, not an infrastructure one.
        match verify(&db, &expected) {
            Ok(missing) if missing.is_empty() => {}
            Ok(missing) => {
                let sample: Vec<_> = missing.iter().take(5).collect();
                report.losses.push(format!(
                    "iteration {i}: {} of {} acknowledged ids missing (first: {sample:?})",
                    missing.len(),
                    expected.len()
                ));
                for id in &missing {
                    expected.remove(id);
                }
            }
            Err(e) => {
                report.losses.push(format!(
                    "iteration {i}: database unusable after power cut: {e}"
                ));
                break;
            }
        }
    }
    if report.acked == 0 {
        return Err(format!(
            "no write was acknowledged in {iterations} runs; the harness tested nothing"
        ));
    }
    Ok(report)
}

/// The LazyFS mount and its control FIFOs.
struct LazyFs {
    mount: PathBuf,
    fifo: PathBuf,
    fifo_completed: PathBuf,
}

impl LazyFs {
    fn from_env() -> Self {
        let var = |name: &str| -> PathBuf {
            match std::env::var_os(name) {
                Some(v) if !v.is_empty() => PathBuf::from(v),
                _ => {
                    panic!("{name} is not set: this test needs a mounted LazyFS (see module docs)")
                }
            }
        };
        let env = Self {
            mount: var("LAZYFS_MOUNT"),
            fifo: var("LAZYFS_FIFO"),
            fifo_completed: var("LAZYFS_FIFO_COMPLETED"),
        };
        for p in [&env.mount, &env.fifo, &env.fifo_completed] {
            assert!(p.exists(), "{} does not exist", p.display());
        }
        env
    }

    /// Drop every write LazyFS holds that was not fsynced, and wait until
    /// LazyFS reports it is done (`finished::clear-cache` on the completion
    /// FIFO), so verification never races the clear.
    fn clear_cache(&self) -> Result<(), String> {
        // Open the completion FIFO for reading before sending the command:
        // opening a FIFO blocks until the other side opens it, so it is done
        // on a separate thread that then waits for the reply line.
        let (tx, rx) = mpsc::channel();
        let completed = self.fifo_completed.clone();
        std::thread::spawn(move || {
            let result = read_line(&completed);
            let _ = tx.send(result);
        });

        let mut fifo = std::fs::OpenOptions::new()
            .write(true)
            .open(&self.fifo)
            .map_err(|e| format!("open {}: {e}", self.fifo.display()))?;
        fifo.write_all(b"lazyfs::clear-cache\n")
            .and_then(|()| fifo.flush())
            .map_err(|e| format!("write clear-cache command: {e}"))?;
        drop(fifo);

        match rx.recv_timeout(CLEAR_CACHE_TIMEOUT) {
            Ok(Ok(line)) if line.trim() == "finished::clear-cache" => Ok(()),
            Ok(Ok(line)) => Err(format!("unexpected LazyFS reply {line:?}")),
            Ok(Err(e)) => Err(e),
            Err(_) => Err(format!(
                "LazyFS did not confirm clear-cache within {CLEAR_CACHE_TIMEOUT:?}"
            )),
        }
    }
}

fn read_line(path: &Path) -> Result<String, String> {
    let f = std::fs::File::open(path).map_err(|e| format!("open {}: {e}", path.display()))?;
    let mut line = String::new();
    BufReader::new(f)
        .read_line(&mut line)
        .map_err(|e| format!("read {}: {e}", path.display()))?;
    Ok(line)
}
