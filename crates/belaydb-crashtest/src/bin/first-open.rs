//! `first-open <db-path>`: the victim process of the tests that cut the power
//! while a database is opened (`tests/power_loss_open.rs`,
//! `tests/power_loss_torn.rs`).
//!
//! Opens the database, which creates it or upgrades an older one, starts
//! [`FIRST_RUNS`] runs one after the other, and closes it. One thread and no
//! timers, so the same file sees the same sequence of writes and fsyncs every
//! time, and a test can cut the power at each of them in turn.
//!
//! Protocol: a line on stdout after each call that returned `Ok`, as in
//! `crash-writer`: an [`Ack`] for a started run. Any error ends the process
//! with status 2, which is expected when the file system was cut off.
//!
//! `CRASH_WRITER_SYNC=normal` as in `crash-writer`: only for the negative
//! control.

use std::io::Write;
use std::sync::Arc;

use belaydb_core::{Engine, EngineConfig, StartOutcome, SystemClock};
use belaydb_crashtest::{Ack, FIRST_RUNS, Slot, WORKFLOW_NAME, expected_payload, run_id};
use belaydb_storage::{Store, StoreConfig, Synchronous};

fn main() {
    if let Err(e) = run() {
        eprintln!("first-open: {e}");
        std::process::exit(2);
    }
}

fn run() -> Result<(), Box<dyn std::error::Error>> {
    let path = std::env::args().nth(1).ok_or("usage: first-open <db>")?;
    let mut config = StoreConfig::new(path);
    if std::env::var("CRASH_WRITER_SYNC").as_deref() == Ok("normal") {
        config.synchronous = Synchronous::Normal;
    }
    let store = Arc::new(Store::open(config)?);
    let engine = Engine::new(store, Arc::new(SystemClock::new()), EngineConfig::default());
    for run in 1..=FIRST_RUNS {
        let input = expected_payload(run, Slot::Input)?;
        match engine.start_workflow(&run_id(run)?, WORKFLOW_NAME, Some(input))? {
            StartOutcome::Started => {}
            StartOutcome::AlreadyExists { .. } => return Err("the run already exists".into()),
        }
        let mut out = std::io::stdout().lock();
        out.write_all(format!("{}\n", Ack::Started(run)).as_bytes())?;
        out.flush()?;
    }
    // Closing the last connection moves the log into the database.
    drop(engine);
    Ok(())
}
