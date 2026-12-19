//! `crash-writer <db-path> <start-id>`: the victim process of the crash-loop
//! test (`tests/crash_loop.rs`).
//!
//! Opens the store and writes `workflows` rows with ids `w{start-id}`,
//! `w{start-id + 1}`, ... from several threads at once, forever, until it is
//! killed. Several threads are used so that writes queue up behind each other
//! and the writer thread groups them into shared transactions: the crash then
//! lands in the middle of real group commits, not just single-row ones.
//!
//! Protocol: after `Store::write` returns `Ok` for an id, and only then, the
//! id is printed to stdout as one line and stdout is flushed. Every line the
//! parent reads is therefore an *acknowledged* write that the durability
//! guarantees say must survive the crash. Ids written but not yet printed when
//! the kill lands may or may not be in the database; the test does not care.
//!
//! Any error is fatal: it is reported on stderr and the process exits with
//! status 2, so the parent can tell "died on its own" from "was killed".
//!
//! `CRASH_WRITER_SYNC=normal` opens the store with `synchronous=NORMAL`
//! instead of the default `FULL`. Only the power-loss negative control uses
//! it, to show the power-loss test can detect lost writes.

use std::io::Write;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use belaydb_storage::rusqlite::params;
use belaydb_storage::{Store, StoreConfig, Synchronous};

/// Concurrent writing threads. Enough to make batches of more than one write
/// common, few enough to start quickly.
const WRITER_THREADS: usize = 4;

fn main() {
    let mut args = std::env::args().skip(1);
    let (Some(path), Some(start), None) = (args.next(), args.next(), args.next()) else {
        fail("usage: crash-writer <db-path> <start-id>");
    };
    let start: u64 = match start.parse() {
        Ok(n) => n,
        Err(e) => fail(&format!("bad start-id {start:?}: {e}")),
    };

    // Default config on purpose: synchronous=FULL is what the guarantees are
    // stated for. (Under a process crash NORMAL would also be enough, but
    // the harness should test the configuration users get.)
    let mut config = StoreConfig::new(path);
    match std::env::var("CRASH_WRITER_SYNC").as_deref() {
        Err(_) | Ok("full") => {}
        Ok("normal") => config.synchronous = Synchronous::Normal,
        Ok(other) => fail(&format!(
            "CRASH_WRITER_SYNC={other:?}: expected full or normal"
        )),
    }
    let store = match Store::open(config) {
        Ok(s) => Arc::new(s),
        Err(e) => fail(&format!("open failed: {e}")),
    };

    let next_id = Arc::new(AtomicU64::new(start));
    let threads: Vec<_> = (0..WRITER_THREADS)
        .map(|_| {
            let store = Arc::clone(&store);
            let next_id = Arc::clone(&next_id);
            std::thread::spawn(move || write_forever(&store, &next_id))
        })
        .collect();
    for t in threads {
        // write_forever never returns normally; a panic in it is a bug.
        if t.join().is_err() {
            fail("writer thread panicked");
        }
    }
}

fn write_forever(store: &Store, next_id: &AtomicU64) -> ! {
    loop {
        let n = next_id.fetch_add(1, Ordering::Relaxed);
        let id = format!("w{n}");
        let row_id = id.clone();
        let written = store.write(move |c| {
            c.execute(
                "INSERT INTO workflows (id, name, status, created_at_ms, updated_at_ms)
                 VALUES (?1, 'crash', 'pending', 0, 0)",
                params![row_id],
            )?;
            Ok(())
        });
        if let Err(e) = written {
            fail(&format!("write of {id} failed: {e}"));
        }
        // Print only after the commit was acknowledged. One write of the
        // whole line under the stdout lock, then flush, so the parent never
        // sees an id before it is durable and lines from different threads
        // never interleave.
        let mut out = std::io::stdout().lock();
        if let Err(e) = out
            .write_all(format!("{id}\n").as_bytes())
            .and_then(|()| out.flush())
        {
            fail(&format!("stdout: {e}"));
        }
    }
}

fn fail(msg: &str) -> ! {
    eprintln!("crash-writer: {msg}");
    std::process::exit(2);
}
