//! Several processes may create the same new database at the same moment, as
//! when a program starts its workers all at once. Each must wait for the
//! others instead of failing.
//!
//! Real processes, because the locks between them are the point. The test
//! starts its own binary again; [`CHILD`] tells such a copy what to do.

#![allow(clippy::unwrap_used, clippy::disallowed_methods, missing_docs)]

use std::path::PathBuf;
use std::process::{Command, Stdio};
use std::time::Duration;

use belaydb_storage::{Store, StoreConfig};

const CHILD: &str = "BELAYDB_TEST_OPEN_TOGETHER";
const PROCESSES: usize = 4;
const ROUNDS: usize = 25;

#[test]
fn processes_creating_one_database_wait_for_each_other() {
    if let Some(dir) = std::env::var_os(CHILD) {
        return child(&PathBuf::from(dir));
    }
    let dir = tempfile::tempdir().unwrap();
    let children: Vec<_> = (0..PROCESSES)
        .map(|_| {
            Command::new(std::env::current_exe().unwrap())
                .args([
                    "--exact",
                    "processes_creating_one_database_wait_for_each_other",
                    "--nocapture",
                ])
                .env(CHILD, dir.path())
                .stdout(Stdio::piped())
                .stderr(Stdio::piped())
                .spawn()
                .unwrap()
        })
        .collect();
    let mut failed = String::new();
    for child in children {
        let out = child.wait_with_output().unwrap();
        if !out.status.success() {
            failed += &String::from_utf8_lossy(&out.stderr);
        }
    }
    assert!(failed.is_empty(), "{failed}");
}

/// In every round, wait until all are ready, then open the same new file.
fn child(dir: &std::path::Path) {
    let me = std::process::id();
    let mut errors = Vec::new();
    for round in 0..ROUNDS {
        let ready = dir.join(format!("ready{round}"));
        std::fs::create_dir_all(&ready).unwrap();
        std::fs::write(ready.join(me.to_string()), b"").unwrap();
        for _ in 0..100_000 {
            if std::fs::read_dir(&ready).unwrap().count() == PROCESSES {
                break;
            }
            std::thread::sleep(Duration::from_micros(100));
        }
        match Store::open(StoreConfig::new(dir.join(format!("{round}.db")))) {
            // Used at once, so that the others meet a database at work.
            Ok(store) => store.write(|_| Ok(())).unwrap(),
            Err(e) => errors.push(format!("round {round}: {e}")),
        }
    }
    assert!(errors.is_empty(), "{errors:#?}");
}
