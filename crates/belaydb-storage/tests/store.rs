//! Integration tests for the storage layer.

#![allow(clippy::unwrap_used, missing_docs)]

use std::collections::BTreeSet;
use std::sync::{Arc, Barrier, mpsc};

use belaydb_storage::rusqlite::{Connection, params};
use belaydb_storage::{
    APPLICATION_ID, OpenWarning, SCHEMA_VERSION, Store, StoreConfig, StoreError, Synchronous,
};

fn temp_store() -> (tempfile::TempDir, Store) {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::open(StoreConfig::new(dir.path().join("engine.db"))).unwrap();
    (dir, store)
}

fn insert_workflow(c: &Connection, id: &str) -> belaydb_storage::StoreResult<()> {
    c.execute(
        "INSERT INTO workflows (id, name, status, created_at_ms, updated_at_ms)
         VALUES (?1, 'wf', 'pending', 0, 0)",
        params![id],
    )?;
    Ok(())
}

fn workflow_ids(store: &Store) -> BTreeSet<String> {
    store
        .read(|c| {
            let mut st = c.prepare("SELECT id FROM workflows")?;
            let ids = st
                .query_map([], |r| r.get::<_, String>(0))?
                .collect::<Result<BTreeSet<_>, _>>()?;
            Ok(ids)
        })
        .unwrap()
}

#[test]
fn pragmas_are_applied_on_writer_and_readers() {
    let (_dir, store) = temp_store();
    let (sync, fk): (i64, i64) = store
        .write(|c| {
            Ok((
                c.query_row("PRAGMA synchronous", [], |r| r.get(0))?,
                c.query_row("PRAGMA foreign_keys", [], |r| r.get(0))?,
            ))
        })
        .unwrap();
    assert_eq!(sync, 2, "writer must use synchronous=FULL by default");
    assert_eq!(fk, 1);

    let (mode, rsync, query_only): (String, i64, i64) = store
        .read(|c| {
            Ok((
                c.query_row("PRAGMA journal_mode", [], |r| r.get(0))?,
                c.query_row("PRAGMA synchronous", [], |r| r.get(0))?,
                c.query_row("PRAGMA query_only", [], |r| r.get(0))?,
            ))
        })
        .unwrap();
    assert_eq!(mode, "wal");
    assert_eq!(rsync, 2);
    assert_eq!(query_only, 1);
    assert!(store.warnings().is_empty());
}

#[test]
fn schema_is_marked_and_versioned() {
    let (_dir, store) = temp_store();
    let (app, ver): (i64, i64) = store
        .read(|c| {
            Ok((
                c.query_row("PRAGMA application_id", [], |r| r.get(0))?,
                c.query_row("PRAGMA user_version", [], |r| r.get(0))?,
            ))
        })
        .unwrap();
    assert_eq!(app, APPLICATION_ID);
    assert_eq!(ver, SCHEMA_VERSION);
    const { assert!(SCHEMA_VERSION >= 1) };
}

#[test]
fn reopen_is_idempotent_and_keeps_data() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("engine.db");
    {
        let store = Store::open(StoreConfig::new(&path)).unwrap();
        store.write(|c| insert_workflow(c, "a")).unwrap();
    }
    let store = Store::open(StoreConfig::new(&path)).unwrap();
    assert_eq!(workflow_ids(&store), BTreeSet::from(["a".to_string()]));
}

#[test]
fn foreign_database_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("other.db");
    {
        let c = Connection::open(&path).unwrap();
        c.execute_batch("CREATE TABLE customers (id INTEGER PRIMARY KEY)")
            .unwrap();
    }
    let err = Store::open(StoreConfig::new(&path)).unwrap_err();
    assert!(
        matches!(err, StoreError::ForeignDatabase { found: 0, .. }),
        "{err}"
    );

    let path2 = dir.path().join("other2.db");
    {
        let c = Connection::open(&path2).unwrap();
        c.execute_batch("PRAGMA application_id = 1234").unwrap();
    }
    let err = Store::open(StoreConfig::new(&path2)).unwrap_err();
    assert!(
        matches!(err, StoreError::ForeignDatabase { found: 1234, .. }),
        "{err}"
    );
}

#[test]
fn newer_schema_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("engine.db");
    drop(Store::open(StoreConfig::new(&path)).unwrap());
    {
        let c = Connection::open(&path).unwrap();
        c.execute_batch(&format!("PRAGMA user_version = {}", SCHEMA_VERSION + 1))
            .unwrap();
    }
    let err = Store::open(StoreConfig::new(&path)).unwrap_err();
    assert!(matches!(err, StoreError::SchemaTooNew { .. }), "{err}");
}

#[test]
fn g11_synchronous_normal_warns() {
    let dir = tempfile::tempdir().unwrap();
    let mut cfg = StoreConfig::new(dir.path().join("engine.db"));
    cfg.synchronous = Synchronous::Normal;
    let store = Store::open(cfg).unwrap();
    assert_eq!(store.warnings(), &[OpenWarning::SynchronousNormal]);
}

#[cfg(unix)]
#[test]
fn database_file_is_owner_only() {
    use std::os::unix::fs::PermissionsExt;
    let (_dir, store) = temp_store();
    let mode = std::fs::metadata(store.path())
        .unwrap()
        .permissions()
        .mode();
    assert_eq!(mode & 0o777, 0o600);
}

#[test]
fn foreign_keys_are_enforced() {
    let (_dir, store) = temp_store();
    let err = store
        .write(|c| {
            c.execute(
                "INSERT INTO steps (workflow_id, branch, idx, name, outcome, finished_at_ms)
                 VALUES ('missing', '', 0, 's', 'ok', 0)",
                [],
            )?;
            Ok(())
        })
        .unwrap_err();
    assert!(matches!(err, StoreError::Sqlite(_)), "{err}");
    // Not just any constraint: a missing column would fail this insert too.
    assert!(err.to_string().contains("FOREIGN KEY"), "{err}");
}

#[test]
fn failed_operation_rolls_back_only_itself() {
    let (_dir, store) = temp_store();
    let err = store
        .write(|c| {
            insert_workflow(c, "half")?;
            insert_workflow(c, "half") // duplicate key: fails after a write
        })
        .unwrap_err();
    assert!(matches!(err, StoreError::Sqlite(_)), "{err}");
    store.write(|c| insert_workflow(c, "ok")).unwrap();
    assert_eq!(workflow_ids(&store), BTreeSet::from(["ok".to_string()]));
}

#[test]
fn panicking_operation_is_isolated_and_writer_survives() {
    let (_dir, store) = temp_store();
    let err = store
        .write(|c| -> belaydb_storage::StoreResult<()> {
            insert_workflow(c, "doomed")?;
            panic!("boom");
        })
        .unwrap_err();
    assert!(
        matches!(err, StoreError::OperationPanicked(ref m) if m == "boom"),
        "{err}"
    );
    store.write(|c| insert_workflow(c, "after")).unwrap();
    assert_eq!(workflow_ids(&store), BTreeSet::from(["after".to_string()]));
}

#[test]
fn operation_that_ends_the_transaction_is_rejected() {
    let (_dir, store) = temp_store();
    let err = store
        .write(|c| {
            insert_workflow(c, "sneaky")?;
            c.execute_batch("COMMIT")?;
            Ok(())
        })
        .unwrap_err();
    assert!(matches!(err, StoreError::TransactionFailed(_)), "{err}");
    // Writer still works afterwards.
    store.write(|c| insert_workflow(c, "after")).unwrap();
    assert!(workflow_ids(&store).contains("after"));
}

/// Hold the writer busy, queue many writes, release: they must commit
/// together in fewer transactions than operations (group commit), and every
/// acknowledged write must be present.
#[test]
fn concurrent_writes_are_group_committed() {
    let (_dir, store) = temp_store();
    let store = Arc::new(store);

    let (release_tx, release_rx) = mpsc::channel::<()>();
    let blocker = {
        let store = Arc::clone(&store);
        std::thread::spawn(move || {
            store
                .write(move |_c| {
                    release_rx.recv().unwrap();
                    Ok(())
                })
                .unwrap();
        })
    };

    const THREADS: usize = 16;
    const PER_THREAD: usize = 25;
    let barrier = Arc::new(Barrier::new(THREADS + 1));
    let workers: Vec<_> = (0..THREADS)
        .map(|t| {
            let store = Arc::clone(&store);
            let barrier = Arc::clone(&barrier);
            std::thread::spawn(move || {
                barrier.wait();
                for i in 0..PER_THREAD {
                    store
                        .write(move |c| insert_workflow(c, &format!("{t}-{i}")))
                        .unwrap();
                }
            })
        })
        .collect();
    barrier.wait();
    // Give the workers a moment to queue their first writes behind the
    // blocker. Timing only affects batch sizes, never correctness.
    #[allow(clippy::disallowed_methods)]
    std::thread::sleep(std::time::Duration::from_millis(100));
    release_tx.send(()).unwrap();

    blocker.join().unwrap();
    for w in workers {
        w.join().unwrap();
    }

    assert_eq!(workflow_ids(&store).len(), THREADS * PER_THREAD);
    let stats = store.stats();
    assert_eq!(stats.operations as usize, THREADS * PER_THREAD + 1);
    assert!(stats.largest_batch > 1, "expected batching, got {stats:?}");
    assert!(stats.batches < stats.operations, "{stats:?}");
    assert_eq!(stats.failed_batches, 0);
}

#[test]
fn acknowledged_writes_survive_drop_and_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("engine.db");
    let expected: BTreeSet<String> = (0..200).map(|i| format!("w{i}")).collect();
    {
        let store = Arc::new(Store::open(StoreConfig::new(&path)).unwrap());
        let handles: Vec<_> = expected
            .clone()
            .into_iter()
            .map(|id| {
                let store = Arc::clone(&store);
                std::thread::spawn(move || store.write(move |c| insert_workflow(c, &id)).unwrap())
            })
            .collect();
        for h in handles {
            h.join().unwrap();
        }
    }
    let store = Store::open(StoreConfig::new(&path)).unwrap();
    assert_eq!(workflow_ids(&store), expected);
}

mod properties {
    use super::*;
    use proptest::prelude::*;

    #[derive(Debug, Clone)]
    enum Op {
        Insert(u8),
        InsertThenFail(u8),
        Panic(u8),
    }

    fn op() -> impl Strategy<Value = Op> {
        prop_oneof![
            4 => any::<u8>().prop_map(Op::Insert),
            1 => any::<u8>().prop_map(Op::InsertThenFail),
            1 => any::<u8>().prop_map(Op::Panic),
        ]
    }

    proptest! {
        #![proptest_config(ProptestConfig { cases: 32, ..ProptestConfig::default() })]

        /// Whatever mix of succeeding, failing and panicking writes runs
        /// concurrently, the database holds exactly the keys whose write
        /// was acknowledged as successful.
        #[test]
        fn database_matches_acknowledged_writes(ops in prop::collection::vec(op(), 1..60)) {
            let (_dir, store) = temp_store();
            let store = Arc::new(store);
            let handles: Vec<_> = ops.into_iter().enumerate().map(|(n, op)| {
                let store = Arc::clone(&store);
                std::thread::spawn(move || {
                    let key = match &op {
                        Op::Insert(k) | Op::InsertThenFail(k) | Op::Panic(k) => format!("{k}-{n}"),
                    };
                    let k2 = key.clone();
                    let res = store.write(move |c| {
                        insert_workflow(c, &k2)?;
                        match op {
                            Op::Insert(_) => Ok(()),
                            Op::InsertThenFail(_) => Err(StoreError::TransactionFailed("forced".into())),
                            Op::Panic(_) => panic!("forced"),
                        }
                    });
                    (key, res.is_ok())
                })
            }).collect();

            let mut expected = BTreeSet::new();
            for h in handles {
                let (key, ok) = h.join().unwrap();
                if ok { expected.insert(key); }
            }
            prop_assert_eq!(workflow_ids(&store), expected);
            prop_assert_eq!(store.stats().failed_batches, 0);
        }
    }
}

/// Refusing a file must not change it. Switching another application's
/// database to WAL would persist in its header and could break that
/// application, for example on a network share or a read-only mount.
#[test]
fn refused_databases_are_left_byte_for_byte_unchanged() {
    let dir = tempfile::tempdir().unwrap();
    let newer = format!(
        "PRAGMA application_id = {APPLICATION_ID}; PRAGMA user_version = {};
         CREATE TABLE t (x);",
        SCHEMA_VERSION + 1
    );
    for (name, sql) in [
        (
            "unmarked.db",
            "CREATE TABLE customers (id INTEGER PRIMARY KEY)",
        ),
        (
            "marked.db",
            "PRAGMA application_id = 1234; CREATE TABLE t (x);",
        ),
        ("newer.db", newer.as_str()),
    ] {
        let path = dir.path().join(name);
        Connection::open(&path).unwrap().execute_batch(sql).unwrap();
        let before = std::fs::read(&path).unwrap();
        assert!(Store::open(StoreConfig::new(&path)).is_err(), "{name}");
        assert!(
            before == std::fs::read(&path).unwrap(),
            "{name} was modified by a refused open"
        );
    }
}

/// Same for a database another application already keeps in WAL mode: its
/// `-wal` file must not be checkpointed away by our refused open.
#[test]
fn refused_wal_database_keeps_its_wal_file() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("other.db");
    let wal = dir.path().join("other.db-wal");
    let other = Connection::open(&path).unwrap();
    other
        .execute_batch("PRAGMA journal_mode = WAL; CREATE TABLE t (x); INSERT INTO t VALUES (1);")
        .unwrap();
    // A crashed application leaves its WAL behind; copy that state.
    let crashed = dir.path().join("crashed.db");
    let crashed_wal = dir.path().join("crashed.db-wal");
    std::fs::copy(&path, &crashed).unwrap();
    std::fs::copy(&wal, &crashed_wal).unwrap();
    let before = std::fs::read(&crashed_wal).unwrap();
    assert!(!before.is_empty());
    assert!(matches!(
        Store::open(StoreConfig::new(&crashed)),
        Err(StoreError::ForeignDatabase { .. })
    ));
    assert!(before == std::fs::read(&crashed_wal).unwrap_or_default());
}

/// The WAL is cut back once it passes its limit, also after a long-running
/// reader had kept it from being reused.
#[test]
fn wal_file_is_cut_back_after_a_slow_reader() {
    const LIMIT: u64 = 256 * 1024;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("engine.db");
    let mut config = StoreConfig::new(&path);
    config.max_wal_bytes = LIMIT;
    config.synchronous = Synchronous::Normal; // speed; the WAL logic is the same
    let store = Store::open(config).unwrap();
    let write = |i: usize| {
        store
            .write(move |c| {
                c.execute(
                    "INSERT INTO workflows (id, name, status, input, input_encoding, created_at_ms, updated_at_ms)
                     VALUES (?1, 'wf', 'pending', zeroblob(16384), 'raw', 0, 0)",
                    params![format!("w{i}")],
                )?;
                Ok(())
            })
            .unwrap();
    };
    write(0);

    // Another program with an open read transaction.
    let reader = Connection::open(&path).unwrap();
    reader.execute_batch("BEGIN").unwrap();
    let seen: i64 = reader
        .query_row("SELECT count(*) FROM workflows", [], |r| r.get(0))
        .unwrap();
    assert_eq!(seen, 1);
    (1..100).for_each(write);
    assert!(store.wal_bytes() > 4 * LIMIT, "{}", store.wal_bytes());
    assert_eq!(store.stats().wal_truncations, 0);

    reader.execute_batch("COMMIT").unwrap();
    (100..200).for_each(write);
    // The writer truncates after answering, so give it one more round trip.
    store.write(|_| Ok(())).unwrap();
    assert!(store.stats().wal_truncations > 0);
    assert!(store.wal_bytes() < 2 * LIMIT, "{}", store.wal_bytes());
    assert_eq!(workflow_ids(&store).len(), 200);
}

/// A tool that looks at someone's database must not create one for a mistyped
/// path, nor upgrade one that an older version may still be working on.
#[test]
fn must_exist_never_creates_or_upgrades() {
    let dir = tempfile::tempdir().unwrap();
    let open = |name: &str| {
        let mut config = StoreConfig::new(dir.path().join(name));
        config.must_exist = true;
        Store::open(config)
    };
    assert!(matches!(
        open("typo.db"),
        Err(StoreError::NoDatabase { .. })
    ));
    assert!(!dir.path().join("typo.db").exists());

    std::fs::write(dir.path().join("empty.db"), b"").unwrap();
    assert!(matches!(
        open("empty.db"),
        Err(StoreError::ForeignDatabase { .. })
    ));
    assert_eq!(std::fs::read(dir.path().join("empty.db")).unwrap(), b"");

    let path = dir.path().join("real.db");
    drop(Store::open(StoreConfig::new(&path)).unwrap());
    assert!(open("real.db").is_ok());

    let set_version = |v: i64| {
        let c = Connection::open(&path).unwrap();
        c.execute_batch(&format!("PRAGMA user_version = {v}"))
            .unwrap();
    };
    set_version(3);
    let before = std::fs::read(&path).unwrap();
    assert!(matches!(
        open("real.db"),
        Err(StoreError::SchemaTooOld { found: 3, .. })
    ));
    assert_eq!(std::fs::read(&path).unwrap(), before);
}
