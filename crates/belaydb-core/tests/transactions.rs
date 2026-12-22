//! G5: the SQL of a transactional step and its checkpoint are one. Under
//! process crash and power loss: `belaydb-crashtest`.

#![allow(clippy::unwrap_used, missing_docs)]

mod common;

use belaydb_core::{EngineError, Lease, Outcome, Payload, StepTransaction};
use belaydb_storage::rusqlite::types::Value;
use belaydb_storage::{SqlParams, StoreError};
use common::{Fixture, LEASE, fixture, json, wid};

fn with_table() -> (Fixture, Lease) {
    let f = fixture();
    let tx = f.engine.begin_transaction().unwrap();
    let sql = "CREATE TABLE t (a UNIQUE)";
    tx.execute(sql, SqlParams::Positional(vec![])).unwrap();
    tx.commit(|_| Ok(())).unwrap();
    let lease = f.running("r");
    (f, lease)
}

fn insert(tx: &StepTransaction, a: i64) -> Result<(), EngineError> {
    let row = SqlParams::Positional(vec![Value::Integer(a)]);
    tx.execute("INSERT INTO t VALUES (?)", row).map(drop)
}

fn values(f: &Fixture) -> Vec<Vec<Value>> {
    let all = SqlParams::Positional(vec![]);
    f.engine
        .query("SELECT a FROM t ORDER BY a", &all)
        .unwrap()
        .rows
}

fn recorded(f: &Fixture) -> Option<Outcome> {
    f.engine.lookup_step(&wid("r"), 0, "pay").unwrap()
}

#[test]
fn g5_sql_and_checkpoint_commit_together() {
    let (f, lease) = with_table();
    let tx = f.engine.begin_step(&lease, 0, "pay").unwrap();
    insert(&tx, 1).unwrap();
    assert_eq!((values(&f), recorded(&f)), (vec![], None));
    tx.commit(json("\"paid\"")).unwrap();
    assert_eq!(values(&f), [[Value::Integer(1)]]);
    assert_eq!(recorded(&f), Some(Outcome::Ok(json("\"paid\""))));
    // A second execution is refused before its SQL can run.
    let again = f.engine.begin_step(&lease, 0, "pay");
    assert!(matches!(
        again,
        Err(EngineError::StepAlreadyRecorded { .. })
    ));
    let f = f.reopen();
    assert_eq!(values(&f).len(), 1);
    assert!(recorded(&f).is_some());
}

#[test]
fn g5_a_failed_step_leaves_neither() {
    let (f, lease) = with_table();
    // The step gives up.
    let tx = f.engine.begin_step(&lease, 0, "pay").unwrap();
    insert(&tx, 1).unwrap();
    drop(tx);
    assert_eq!((values(&f), recorded(&f)), (vec![], None));
    // Its result is too large.
    let tx = f.engine.begin_step(&lease, 0, "pay").unwrap();
    insert(&tx, 1).unwrap();
    let huge = Payload::new(vec![b'x'; 3 << 20], "json").unwrap();
    assert!(matches!(
        tx.commit(huge),
        Err(EngineError::PayloadTooLarge { .. })
    ));
    assert_eq!((values(&f), recorded(&f)), (vec![], None));
    // Its transaction breaks, and it carries on regardless.
    let tx = f.engine.begin_step(&lease, 0, "pay").unwrap();
    insert(&tx, 1).unwrap();
    let sql = "INSERT OR ROLLBACK INTO t VALUES (1)";
    tx.execute(sql, SqlParams::Positional(vec![])).unwrap_err();
    let over = tx.commit(json("1"));
    assert!(matches!(
        over,
        Err(EngineError::Store(StoreError::TransactionOver))
    ));
    assert_eq!((values(&f), recorded(&f)), (vec![], None));
}

/// G6 holds for the user's SQL as well.
#[test]
fn g5_g6_without_a_lease_nothing_is_written() {
    let (f, lease) = with_table();
    let tx = f.engine.begin_step(&lease, 0, "pay").unwrap();
    insert(&tx, 1).unwrap();
    f.clock.advance(LEASE);
    assert!(matches!(
        tx.commit(json("1")),
        Err(EngineError::LeaseLost { .. })
    ));
    let late = f.engine.begin_step(&lease, 0, "pay");
    assert!(matches!(late, Err(EngineError::LeaseLost { .. })));
    assert_eq!((values(&f), recorded(&f)), (vec![], None));
}

/// G10: also when another step failed there and waits for its retry.
#[test]
fn g5_g10_another_step_is_refused() {
    let (f, lease) = with_table();
    f.engine
        .record_step(&lease, 0, "other", Outcome::Ok(json("1")))
        .unwrap();
    let wrong = f.engine.begin_step(&lease, 0, "pay");
    assert!(matches!(
        wrong,
        Err(EngineError::Divergence { .. } | EngineError::StepAlreadyRecorded { .. })
    ));
    assert_eq!(values(&f).len(), 0);
}
