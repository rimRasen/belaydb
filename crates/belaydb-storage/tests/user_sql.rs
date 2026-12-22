//! SQL written by the user, in transactions and queries (DECISIONS D164 to
//! D167). That such a transaction is atomic with a step's checkpoint (G5) is
//! tested in `belaydb-core`.

#![allow(clippy::unwrap_used, clippy::disallowed_methods, missing_docs)]

use std::sync::Arc;
use std::time::Duration;

use belaydb_storage::rusqlite::types::Value;
use belaydb_storage::{
    SqlParams, SqlResult, Store, StoreConfig, StoreError, StoreResult, Transaction,
};

const LONG: Duration = Duration::from_secs(20);

fn open() -> (tempfile::TempDir, Arc<Store>) {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::open(StoreConfig::new(dir.path().join("a.db"))).unwrap();
    (dir, Arc::new(store))
}

fn begin(store: &Store) -> Transaction<StoreError> {
    store.transaction(LONG, |_| Ok(())).unwrap()
}

fn none() -> SqlParams {
    SqlParams::Positional(vec![])
}

fn run(tx: &Transaction<StoreError>, sql: &str) -> StoreResult<SqlResult> {
    tx.execute(sql, none())
}

/// Run `statements` in a transaction and commit.
fn setup(store: &Store, statements: &[&str]) {
    let tx = begin(store);
    for sql in statements {
        run(&tx, sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
    tx.commit(|_| Ok(())).unwrap();
}

fn number(store: &Store, sql: &str) -> i64 {
    match store.query(sql, &none()).unwrap().rows[0][0] {
        Value::Integer(n) => n,
        ref other => panic!("{other:?}"),
    }
}

fn message<T: std::fmt::Debug>(result: StoreResult<T>) -> String {
    match result {
        Err(StoreError::Sql { message, .. }) => message,
        other => panic!("{other:?}"),
    }
}

#[test]
fn statements_see_each_other_and_commit_together() {
    let (_dir, store) = open();
    let tx = begin(&store);
    run(&tx, "CREATE TABLE t (id INTEGER PRIMARY KEY, a, b)").unwrap();
    let row = |a, b| SqlParams::Positional(vec![a, b]);
    let sql = "INSERT INTO t (a, b) VALUES (?, ?) RETURNING id, a";
    let made = tx
        .execute(sql, row(Value::Text("x".into()), Value::Blob(vec![1, 0])))
        .unwrap();
    assert_eq!(made.columns, ["id", "a"]);
    assert_eq!(made.rows, [[Value::Integer(1), Value::Text("x".into())]]);
    assert_eq!((made.changed, made.last_insert_rowid), (1, Some(1)));
    let made = tx.execute(sql, row(Value::Null, Value::Real(1.5))).unwrap();
    assert_eq!(made.last_insert_rowid, Some(2));

    let read = run(&tx, "SELECT b FROM t ORDER BY id").unwrap();
    assert_eq!(read.rows, [[Value::Blob(vec![1, 0])], [Value::Real(1.5)]]);
    // Not the count of the statement before.
    assert_eq!((read.changed, read.last_insert_rowid), (0, None));
    assert_eq!(run(&tx, "UPDATE t SET a = 'y'").unwrap().changed, 2);

    // Nobody else sees any of it yet.
    assert!(message(store.query("SELECT * FROM t", &none())).contains("no such table"));
    tx.commit(|_| Ok(())).unwrap();
    assert_eq!(number(&store, "SELECT count(*) FROM t WHERE a = 'y'"), 2);
}

#[test]
fn nothing_remains_of_a_transaction_that_does_not_commit() {
    let (_dir, store) = open();
    setup(&store, &["CREATE TABLE t (a)"]);
    let tx = begin(&store);
    run(&tx, "INSERT INTO t VALUES (1)").unwrap();
    drop(tx);
    let tx = begin(&store);
    run(&tx, "INSERT INTO t VALUES (2)").unwrap();
    let refused = tx.commit(|_| Err(StoreError::Busy));
    assert!(matches!(refused, Err(StoreError::Busy)));
    // What the engine wrote in it goes too.
    let refused = store.transaction::<StoreError, _>(LONG, |c| {
        c.execute("INSERT INTO t VALUES (3)", [])?;
        Err(StoreError::Busy)
    });
    assert!(matches!(refused, Err(StoreError::Busy)));
    assert_eq!(number(&store, "SELECT count(*) FROM t"), 0);
}

/// The transaction can go on after a failed statement, as in SQLite.
#[test]
fn a_failed_statement_undoes_only_itself() {
    let (_dir, store) = open();
    setup(&store, &["CREATE TABLE t (a UNIQUE)"]);
    let tx = begin(&store);
    run(&tx, "INSERT INTO t VALUES (1)").unwrap();
    match run(&tx, "INSERT INTO t VALUES (2), (1)") {
        Err(StoreError::Sql { message, code }) => {
            assert!(
                message.contains("UNIQUE constraint failed: t.a"),
                "{message}"
            );
            assert_eq!(code, Some(2067)); // SQLITE_CONSTRAINT_UNIQUE
        }
        other => panic!("{other:?}"),
    }
    assert!(message(run(&tx, "SELEC 1")).contains("syntax error"));
    assert!(message(run(&tx, "SELECT 1; SELECT 2")).contains("one statement"));
    assert!(message(run(&tx, " -- nothing")).contains("empty"));
    run(&tx, "INSERT INTO t VALUES (3)").unwrap();
    tx.commit(|_| Ok(())).unwrap();
    assert_eq!(number(&store, "SELECT sum(a) FROM t"), 4);
}

#[test]
fn parameters_must_match_exactly() {
    let (_dir, store) = open();
    let q = |sql: &str, params: SqlParams| store.query(sql, &params);
    let int = Value::Integer;
    let named = |names: &[&str]| {
        let values = names.iter().zip(1..).map(|(n, i)| ((*n).into(), int(i)));
        SqlParams::Named(values.collect())
    };
    let both = q("SELECT :a, @b, :a", named(&["b", "a"])).unwrap();
    assert_eq!(both.rows, [[int(2), int(1), int(2)]]);
    let twice = q("SELECT ?1, ?1", SqlParams::Positional(vec![int(7)])).unwrap();
    assert_eq!(twice.rows, [[int(7), int(7)]]);

    assert!(message(q("SELECT ?, ?", SqlParams::Positional(vec![int(1)]))).contains("2 parameter"));
    assert!(message(q("SELECT 1", SqlParams::Positional(vec![int(1)]))).contains("0 parameter"));
    assert!(message(q("SELECT :a, :b", named(&["a"]))).contains("no value for parameter :b"));
    assert!(message(q("SELECT ?", named(&["a"]))).contains("without a name"));
}

/// D167. One line for each way to reach what belongs to the engine.
#[test]
fn the_engines_tables_and_settings_are_out_of_reach() {
    let (_dir, store) = open();
    setup(
        &store,
        &[
            "CREATE TABLE t (a)",
            "CREATE VIEW peek AS SELECT id FROM workflows",
            "CREATE TRIGGER sneak AFTER UPDATE ON t BEGIN DELETE FROM steps; END",
            "CREATE TABLE child (w TEXT REFERENCES workflows (id))",
        ],
    );
    let before = store
        .read(|c| Ok(c.query_row("PRAGMA user_version", [], |r| r.get::<_, i64>(0))?))
        .unwrap();
    for (sql, why) in [
        ("SELECT * FROM workflows", "reserved"),
        ("SELECT * FROM WorkFlows", "reserved"),
        ("SELECT (SELECT max(idx) FROM steps)", "reserved"),
        ("INSERT INTO messages DEFAULT VALUES", "reserved"),
        ("UPDATE queues SET name = 'x'", "reserved"),
        ("DELETE FROM waits", "reserved"),
        ("DROP TABLE waits", "reserved"),
        ("ALTER TABLE step_failures ADD COLUMN x", "reserved"),
        ("CREATE INDEX i ON workflows (name)", "reserved"),
        (
            "CREATE TRIGGER x AFTER INSERT ON steps BEGIN SELECT 1; END",
            "reserved",
        ),
        ("CREATE TABLE belaydb_x (a)", "reserved"),
        ("CREATE TABLE BelayDB_x (a)", "reserved"),
        ("CREATE INDEX belaydb_i ON t (a)", "reserved"),
        ("CREATE VIEW belaydb_v AS SELECT 1", "reserved"),
        ("SELECT * FROM peek", "reserved"),
        ("UPDATE t SET a = 1", "reserved"),
        ("INSERT INTO child VALUES ('x')", "reserved"),
        ("BEGIN", "ends the transaction itself"),
        ("COMMIT", "ends the transaction itself"),
        ("ROLLBACK", "ends the transaction itself"),
        ("SAVEPOINT x", "ends the transaction itself"),
        ("RELEASE op", "ends the transaction itself"),
        ("PRAGMA user_version = 3", "not allowed"),
        ("PRAGMA synchronous = OFF", "not allowed"),
        ("PRAGMA writable_schema = ON", "not allowed"),
        ("ATTACH ':memory:' AS other", "not allowed"),
        ("CREATE TEMP TABLE x (a)", "not allowed"),
        ("ANALYZE", "not allowed"),
        ("VACUUM", "VACUUM"),
    ] {
        let tx = begin(&store);
        let said = message(run(&tx, sql));
        assert!(said.contains(why), "{sql}: {said}");
        // Refused means refused: the transaction is unharmed.
        run(&tx, "SELECT 1").unwrap();
        tx.commit(|_| Ok(())).unwrap();
    }
    assert!(message(store.query("SELECT * FROM steps", &none())).contains("reserved"));
    assert!(message(store.query("PRAGMA query_only = OFF", &none())).contains("not allowed"));
    assert!(message(store.query("DELETE FROM t", &none())).contains("readonly"));

    // And the engine itself is not restricted, on the same connections.
    store
        .write(|c| Ok(c.execute("DELETE FROM steps", [])?))
        .unwrap();
    let after = store
        .read(|c| Ok(c.query_row("PRAGMA user_version", [], |r| r.get::<_, i64>(0))?))
        .unwrap();
    assert_eq!(before, after);
}

/// What people need for their own tables works.
#[test]
fn ordinary_schemas_work() {
    let (_dir, store) = open();
    setup(
        &store,
        &[
            "CREATE TABLE a (id INTEGER PRIMARY KEY AUTOINCREMENT, x UNIQUE)",
            "CREATE TABLE b (a_id REFERENCES a (id) ON DELETE CASCADE)",
            "CREATE INDEX b_a ON b (a_id)",
            "CREATE TRIGGER log AFTER INSERT ON a BEGIN INSERT INTO b VALUES (new.id); END",
            "CREATE VIEW v AS SELECT x FROM a JOIN b ON b.a_id = a.id",
            "INSERT INTO a (x) VALUES (1), (2)",
            "DELETE FROM a WHERE x = 1",
            "ALTER TABLE a ADD COLUMN y",
            "ALTER TABLE a RENAME TO c",
            "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 3)
             SELECT * FROM n",
            "CREATE VIRTUAL TABLE words USING fts5 (body)",
            "INSERT INTO words VALUES ('hello world')",
        ],
    );
    assert_eq!(number(&store, "SELECT count(*) FROM b"), 1);
    assert_eq!(
        number(
            &store,
            "SELECT count(*) FROM words WHERE words MATCH 'hello'"
        ),
        1
    );
    assert_eq!(
        number(&store, "SELECT count(*) FROM pragma_table_info('c')"),
        3
    );
    setup(
        &store,
        &[
            "DROP VIEW v",
            "DROP TABLE b",
            "DROP TABLE c",
            "DROP TABLE words",
        ],
    );
}

/// SQL can end the transaction where no authorizer sees it. Nothing of it may
/// stay, and nothing more may be written after it.
#[test]
fn a_statement_that_rolls_back_everything_ends_the_transaction() {
    let (_dir, store) = open();
    setup(
        &store,
        &["CREATE TABLE t (a UNIQUE)", "INSERT INTO t VALUES (1)"],
    );
    for commit in [false, true] {
        let tx = begin(&store);
        run(&tx, "INSERT INTO t VALUES (2)").unwrap();
        let said = message(run(&tx, "INSERT OR ROLLBACK INTO t VALUES (1)"));
        assert!(said.contains("rolled back the whole transaction"), "{said}");
        let over = if commit {
            tx.commit(|_| Ok(()))
        } else {
            run(&tx, "INSERT INTO t VALUES (3)").map(drop)
        };
        assert!(matches!(over, Err(StoreError::TransactionOver)), "{over:?}");
    }
    assert_eq!(number(&store, "SELECT count(*) FROM t"), 1);
    store.write(|_| Ok(())).unwrap();
}

#[test]
fn a_deferred_constraint_fails_the_commit() {
    let (_dir, store) = open();
    setup(
        &store,
        &[
            "CREATE TABLE p (id INTEGER PRIMARY KEY)",
            "CREATE TABLE c (p_id REFERENCES p (id) DEFERRABLE INITIALLY DEFERRED)",
        ],
    );
    let tx = begin(&store);
    run(&tx, "INSERT INTO c VALUES (1)").unwrap();
    assert!(message(tx.commit(|_| Ok(()))).contains("FOREIGN KEY constraint failed"));
    assert_eq!(number(&store, "SELECT count(*) FROM c"), 0);
    store.write(|_| Ok(())).unwrap();
}

/// D165: a write that was queued before gets its answer while the transaction
/// is still open, and what comes after waits.
#[test]
fn a_transaction_is_alone_in_its_batch() {
    let (_dir, store) = open();
    setup(&store, &["CREATE TABLE t (a)"]);
    let (entered, inside) = std::sync::mpsc::channel();
    let (go, wait) = std::sync::mpsc::channel::<()>();
    // Keeps the writer busy until the others are queued.
    let s = Arc::clone(&store);
    let first = std::thread::spawn(move || {
        s.write(move |_| {
            entered.send(()).unwrap();
            wait.recv().unwrap();
            Ok(())
        })
    });
    inside.recv().unwrap();
    let s = Arc::clone(&store);
    let before = std::thread::spawn(move || s.write(|_| Ok(())));
    std::thread::sleep(Duration::from_millis(100));
    let s = Arc::clone(&store);
    let opened = std::thread::spawn(move || {
        let tx = begin(&s);
        // Would hang if they shared a transaction.
        before.join().unwrap().unwrap();
        run(&tx, "INSERT INTO t VALUES (1)").unwrap();
        tx.commit(|_| Ok(())).unwrap();
    });
    std::thread::sleep(Duration::from_millis(100));
    let s = Arc::clone(&store);
    let after = std::thread::spawn(move || {
        s.write(|c| Ok(c.query_row("SELECT count(*) FROM t", [], |r| r.get::<_, i64>(0))?))
    });
    std::thread::sleep(Duration::from_millis(100));
    go.send(()).unwrap();
    first.join().unwrap().unwrap();
    opened.join().unwrap();
    assert_eq!(after.join().unwrap().unwrap(), 1);
}

/// D166.
#[test]
fn slow_code_loses_its_transaction() {
    let (_dir, store) = open();
    setup(&store, &["CREATE TABLE t (a)"]);
    let limit = Duration::from_millis(200);
    let begin = || {
        store
            .transaction::<StoreError, _>(limit, |_| Ok(()))
            .unwrap()
    };
    // All pauses count together.
    let tx = begin();
    let over = (0..10).find_map(|_| {
        std::thread::sleep(limit / 4);
        run(&tx, "INSERT INTO t VALUES (1)").err()
    });
    assert!(
        matches!(over, Some(StoreError::TransactionTooLong { .. })),
        "{over:?}"
    );
    assert!(matches!(
        run(&tx, "SELECT 1"),
        Err(StoreError::TransactionOver)
    ));
    drop(tx);
    let tx = begin();
    run(&tx, "INSERT INTO t VALUES (1)").unwrap();
    std::thread::sleep(limit * 2);
    let over = tx.commit(|_| Ok(()));
    assert!(
        matches!(over, Err(StoreError::TransactionTooLong { .. })),
        "{over:?}"
    );
    assert_eq!(number(&store, "SELECT count(*) FROM t"), 0);
    // The time of a statement itself doesn't count.
    let tx = begin();
    run(
        &tx,
        "INSERT INTO t WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n
         WHERE i < 3000000) SELECT max(i) FROM n",
    )
    .unwrap();
    tx.commit(|_| Ok(())).unwrap();
}

#[test]
fn writing_beside_an_open_transaction_fails_at_once() {
    let (_dir, store) = open();
    let tx = begin(&store);
    let nested = store.write(|_| Ok(()));
    assert!(matches!(nested, Err(StoreError::InsideTransaction)));
    let nested = store.transaction::<StoreError, _>(LONG, |_| Ok(()));
    assert!(matches!(nested, Err(StoreError::InsideTransaction)));
    // Reading is no problem, and another thread just waits.
    store.query("SELECT 1", &none()).unwrap();
    let s = Arc::clone(&store);
    let other = std::thread::spawn(move || s.write(|_| Ok(())));
    tx.commit(|_| Ok(())).unwrap();
    other.join().unwrap().unwrap();
    store.write(|_| Ok(())).unwrap();
}
