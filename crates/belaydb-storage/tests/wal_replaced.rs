//! G1, G3, G11: a store whose `-wal` file was deleted under it (assumption
//! A7, D161) must not acknowledge anything any more.
//!
//! In real life a second copy of SQLite in the process does this when it
//! closes the file. A Rust test can't link two copies, so these delete the
//! file themselves; `sdk/python/tests/test_second_sqlite.py` uses a real one.
//! Windows refuses to delete an open file, so there is nothing to test there.

#![cfg(unix)]
#![allow(clippy::unwrap_used, clippy::disallowed_methods, missing_docs)]

use std::path::{Path, PathBuf};
use std::sync::mpsc;

use belaydb_storage::rusqlite::{Connection, params};
use belaydb_storage::{Store, StoreConfig, StoreError, StoreResult};

fn insert(c: &Connection, id: &str) -> StoreResult<()> {
    c.execute(
        "INSERT INTO workflows (id, name, status, created_at_ms, updated_at_ms)
         VALUES (?1, 'wf', 'pending', 0, 0)",
        params![id],
    )?;
    Ok(())
}

fn count(store: &Store) -> StoreResult<i64> {
    store.read(|c| Ok(c.query_row("SELECT count(*) FROM workflows", [], |r| r.get(0))?))
}

fn add(store: &Store, id: &'static str) -> StoreResult<()> {
    store.write(move |c| insert(c, id))
}

fn sidecar(db: &Path, suffix: &str) -> PathBuf {
    let mut name = db.as_os_str().to_owned();
    name.push(suffix);
    PathBuf::from(name)
}

fn open() -> (tempfile::TempDir, PathBuf, Store) {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("engine.db");
    let store = Store::open(StoreConfig::new(&db)).unwrap();
    (dir, db, store)
}

/// What the other copy does last, once it has copied the log into the
/// database.
fn delete_wal(db: &Path) {
    std::fs::remove_file(sidecar(db, "-wal")).unwrap();
    std::fs::remove_file(sidecar(db, "-shm")).unwrap();
}

#[track_caller]
fn assert_replaced<T: std::fmt::Debug>(result: StoreResult<T>) {
    match result {
        Err(e @ StoreError::WalReplaced { .. }) => assert!(!e.is_retryable()),
        other => panic!("expected WalReplaced, got {other:?}"),
    }
}

#[test]
fn g1_g11_no_write_is_acknowledged_after_the_wal_was_deleted() {
    let (_dir, db, store) = open();
    add(&store, "before").unwrap();
    delete_wal(&db);
    assert_replaced(add(&store, "after"));
    // It stays that way, and nothing even runs: SQLite may copy the log into
    // the database during any commit.
    let (ran_tx, ran_rx) = mpsc::channel();
    assert_replaced(store.write(move |_| {
        ran_tx.send(()).unwrap();
        Ok(())
    }));
    assert!(ran_rx.recv().is_err(), "the operation was executed");
}

/// The file goes away while the transaction is open: the commit itself still
/// succeeds, into a file nobody can find again.
#[test]
fn g1_a_commit_into_a_deleted_wal_is_not_acknowledged() {
    let (_dir, db, store) = open();
    add(&store, "before").unwrap();
    let ran = store.write(move |c| {
        insert(c, "lost")?;
        std::fs::remove_file(sidecar(&db, "-wal")).unwrap();
        Ok(())
    });
    assert_replaced(ran);
}

/// Everyone in the batch gets the same answer, also an operation that failed
/// for a reason of its own: it may have decided on outdated data.
#[test]
fn g1_every_operation_of_the_batch_hears_about_it() {
    let (_dir, db, store) = open();
    let (started_tx, started_rx) = mpsc::channel::<()>();
    let (go_tx, go_rx) = mpsc::channel::<()>();
    let store = &store;
    let pause = || std::thread::sleep(std::time::Duration::from_millis(50));
    std::thread::scope(|s| {
        // Keeps the writer busy, so that the next two wait and become one
        // batch.
        let blocker = s.spawn(move || {
            store.write(move |_| {
                started_tx.send(()).unwrap();
                go_rx.recv().unwrap();
                Ok(())
            })
        });
        started_rx.recv().unwrap();
        let deletes = s.spawn(move || {
            store.write(move |c| {
                insert(c, "a")?;
                std::fs::remove_file(sidecar(&db, "-wal")).unwrap();
                Ok(())
            })
        });
        pause();
        let fails = s.spawn(move || store.write(|_| Err::<(), _>(StoreError::Busy)));
        pause();
        go_tx.send(()).unwrap();
        blocker.join().unwrap().unwrap();
        assert_replaced(deletes.join().unwrap());
        assert_replaced(fails.join().unwrap());
    });
}

/// A process that only reads would otherwise see the old state for ever.
#[test]
fn g11_reads_fail_too() {
    let (_dir, db, store) = open();
    add(&store, "before").unwrap();
    assert_eq!(count(&store).unwrap(), 1);
    delete_wal(&db);
    assert_replaced(count(&store));
}

#[test]
fn g11_a_new_file_of_the_same_name_is_noticed() {
    let (_dir, db, store) = open();
    add(&store, "before").unwrap();
    delete_wal(&db);
    std::fs::write(sidecar(&db, "-wal"), b"").unwrap();
    assert_replaced(add(&store, "after"));
    assert_replaced(count(&store));
}

/// SQLite keeps one shared index per file and process. A second store would
/// use the one that belongs to the deleted log.
#[test]
fn g11_the_file_opens_again_only_after_the_old_store_is_closed() {
    let (_dir, db, store) = open();
    add(&store, "before").unwrap();
    // As the other copy does: first everything goes into the database file.
    checkpoint(&store);
    delete_wal(&db);
    // Not noticed by the old store yet, but by the new one.
    assert_replaced(Store::open(StoreConfig::new(&db)).map(|_| ()));
    assert_replaced(add(&store, "after"));
    assert_replaced(Store::open(StoreConfig::new(&db)).map(|_| ()));
    drop(store);

    let store = Store::open(StoreConfig::new(&db)).unwrap();
    assert_eq!(count(&store).unwrap(), 1);
    add(&store, "again").unwrap();
    assert_eq!(count(&store).unwrap(), 2);
}

/// Moves the whole log into the database file.
fn checkpoint(store: &Store) {
    let conn = Connection::open(store.path()).unwrap();
    for _ in 0..500 {
        let busy: i64 = conn
            .query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |r| r.get(0))
            .unwrap();
        if busy == 0 {
            return;
        }
        // The store may be doing the same; SQLite doesn't wait for that.
        std::thread::sleep(std::time::Duration::from_millis(10));
    }
    panic!("no checkpoint in 5 seconds");
}

/// The file's content, read by another process: closing a handle on it here
/// would drop the store's own locks.
fn content(db: &Path) -> Vec<u8> {
    let out = std::process::Command::new("cat").arg(db).output().unwrap();
    assert!(out.status.success());
    out.stdout
}

/// The orphaned log must not be copied into the database, neither by the size
/// limit nor on closing: another process may have written there since.
#[test]
fn g1_an_orphaned_log_never_reaches_the_database() {
    // With the limit, the log is copied after every batch; without it, only
    // on closing.
    for max_wal_bytes in [1, u64::MAX] {
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("engine.db");
        let mut config = StoreConfig::new(&db);
        config.max_wal_bytes = max_wal_bytes;
        let store = Store::open(config).unwrap();
        add(&store, "before").unwrap();
        if max_wal_bytes == 1 {
            store.write(|_| Ok(())).unwrap(); // the truncation is over
            assert_eq!(store.wal_bytes(), 0);
        } else {
            checkpoint(&store);
        }
        assert_eq!(count(&store).unwrap(), 1); // leaves a reader in the pool
        let before = content(&db);
        let wal = sidecar(&db, "-wal");
        let ran = store.write(move |c| {
            insert(c, "orphan")?;
            std::fs::remove_file(&wal).unwrap();
            // Another process has started a new log, over the limit.
            std::fs::write(&wal, [0; 32]).unwrap();
            Ok(())
        });
        assert_replaced(ran);
        drop(store);
        assert!(before == content(&db), "the database changed");
    }
}

/// The normal life of the file is no false alarm: truncation, other
/// connections coming and going, several stores, closing and opening again.
#[test]
fn g11_no_false_alarm() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("engine.db");
    let mut config = StoreConfig::new(&db);
    config.max_wal_bytes = 1; // truncate after every batch
    for round in 0..3 {
        let a = Store::open(config.clone()).unwrap();
        // Truncated after the first write, which is over once the second one
        // is answered.
        a.write(|_| Ok(())).unwrap();
        a.write(move |c| insert(c, &format!("first{round}")))
            .unwrap();
        a.write(|_| Ok(())).unwrap();
        assert!(a.stats().wal_truncations > 0);
        let b = Store::open(config.clone()).unwrap();
        for i in 0..20 {
            let (id_a, id_b) = (format!("a{round}-{i}"), format!("b{round}-{i}"));
            a.write(move |c| insert(c, &id_a)).unwrap();
            b.write(move |c| insert(c, &id_b)).unwrap();
            assert_eq!(count(&a).unwrap(), count(&b).unwrap());
            checkpoint(&a); // opens and closes a connection
        }
        drop(a);
        assert_eq!(count(&b).unwrap(), (round + 1) * 41);
        b.write(|_| Ok(())).unwrap();
    }
    // An up-to-date database that must exist: opening it writes nothing.
    config.must_exist = true;
    let store = Store::open(config).unwrap();
    assert_eq!(count(&store).unwrap(), 123);
    add(&store, "last").unwrap();
}

/// Closing the last store deletes the log, as it should. A store that another
/// thread opens at that moment must not take this for damage.
#[test]
fn g11_no_false_alarm_while_another_store_closes() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("engine.db");
    let open = || Store::open(StoreConfig::new(&db)).map(drop);
    std::thread::scope(|s| {
        let threads: Vec<_> = (0..4)
            .map(|_| s.spawn(|| (0..100).try_for_each(|_| open())))
            .collect();
        for t in threads {
            t.join().unwrap().unwrap();
        }
    });
}
