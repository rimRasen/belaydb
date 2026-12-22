//! G1: the locks that keep another copy of SQLite in the same process from
//! emptying the index or deleting the log (assumption A7, D161). Linux only.
//!
//! These look at the locks themselves, the way SQLite does: with `F_GETLK`,
//! which never reports the POSIX locks of its own process. What a real second
//! copy does is tested in `sdk/python/tests/test_second_sqlite.py`.

#![cfg(target_os = "linux")]
#![allow(clippy::unwrap_used, clippy::disallowed_methods, missing_docs)]

use std::fs::File;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use belaydb_storage::{Store, StoreConfig};
use nix::fcntl::{FcntlArg, fcntl};
use nix::libc;

const SHARED: (i64, i64) = (0x4000_0000 + 2, 510);
const WRITER: (i64, i64) = (0x4000_0000 + 512, 1);
const SHM_IN_USE: (i64, i64) = (128, 1);

fn flock(kind: libc::c_int, (start, len): (i64, i64)) -> libc::flock {
    libc::flock {
        l_type: kind as libc::c_short,
        l_whence: libc::SEEK_SET as libc::c_short,
        l_start: start,
        l_len: len,
        l_pid: 0,
    }
}

/// Would another copy of SQLite in this process find the bytes in use?
fn in_use(file: &File, bytes: (i64, i64)) -> bool {
    let mut lock = flock(libc::F_WRLCK, bytes);
    fcntl(file, FcntlArg::F_GETLK(&mut lock)).unwrap();
    lock.l_type != libc::F_UNLCK as libc::c_short
}

fn sidecar(db: &Path, suffix: &str) -> PathBuf {
    let mut name = db.as_os_str().to_owned();
    name.push(suffix);
    PathBuf::from(name)
}

fn open_rw(path: &Path) -> File {
    File::options().read(true).write(true).open(path).unwrap()
}

#[test]
fn g1_an_open_store_is_visible_inside_its_own_process() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("engine.db");
    let a = Store::open(StoreConfig::new(&db)).unwrap();
    let b = Store::open(StoreConfig::new(&db)).unwrap();
    // Kept open to the end: closing them drops SQLite's locks, which is the
    // very problem.
    let (file, shm) = (open_rw(&db), open_rw(&sidecar(&db, "-shm")));
    assert!(in_use(&file, SHARED) && in_use(&shm, SHM_IN_USE));
    // Also while one of two stores is left, and after another handle of this
    // process was closed.
    drop(a);
    drop(open_rw(&db));
    assert!(in_use(&file, SHARED) && in_use(&shm, SHM_IN_USE));
    b.write(|_| Ok(())).unwrap();
    drop(b);
    assert!(!in_use(&file, SHARED) && !in_use(&shm, SHM_IN_USE));
}

/// Our own lock must not keep SQLite from tidying up.
#[test]
fn closing_the_last_store_still_deletes_the_log() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("engine.db");
    for _ in 0..2 {
        let a = Store::open(StoreConfig::new(&db)).unwrap();
        let b = Store::open(StoreConfig::new(&db)).unwrap();
        a.read(|_| Ok(())).unwrap();
        drop(a);
        assert!(sidecar(&db, "-wal").exists());
        drop(b);
        assert!(!sidecar(&db, "-wal").exists());
        assert!(!sidecar(&db, "-shm").exists());
    }
}

#[test]
fn g1_a_write_excludes_other_processes() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("engine.db");
    let store = Store::open(StoreConfig::new(&db)).unwrap();
    let file = open_rw(&db);
    let inside = file.try_clone().unwrap();
    assert!(store.write(move |_| Ok(in_use(&inside, WRITER))).unwrap());
    // Free again once the batch is over, which the next one proves.
    let deadline = Instant::now() + Duration::from_secs(5);
    while in_use(&file, WRITER) {
        assert!(Instant::now() < deadline, "the lock was never released");
        std::thread::sleep(Duration::from_millis(1));
    }
}

/// A forked child keeps the lock of a parent that died while writing. Nobody
/// is writing then, so the others must be able to go on, and not wait anew
/// each time.
#[test]
fn a_lock_nobody_will_release_does_not_stop_the_others() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("engine.db");
    let mut config = StoreConfig::new(&db);
    config.busy_timeout = Duration::from_millis(500);
    let store = Store::open(config).unwrap();
    let orphan = open_rw(&db);
    fcntl(
        &orphan,
        FcntlArg::F_OFD_SETLK(&flock(libc::F_WRLCK, WRITER)),
    )
    .unwrap();

    let start = Instant::now();
    store.write(|_| Ok(())).unwrap();
    assert!(start.elapsed() >= Duration::from_millis(500), "didn't wait");
    let start = Instant::now();
    for _ in 0..5 {
        store.write(|_| Ok(())).unwrap();
    }
    assert!(
        start.elapsed() < Duration::from_millis(1000),
        "waited again"
    );
}
