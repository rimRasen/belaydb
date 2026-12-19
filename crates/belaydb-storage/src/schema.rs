//! Schema and forward-only migrations.
//!
//! - `PRAGMA application_id` marks the file as ours, so we never migrate
//!   somebody else's database by accident.
//! - `PRAGMA user_version` holds the schema version. Migrations only ever go
//!   forward; a file from a newer engine is refused, not "downgraded".
//! - Migration N runs in the same transaction that sets `user_version = N`,
//!   so a crash mid-migration leaves the previous version intact.

use rusqlite::Connection;

use crate::error::{StoreError, StoreResult};

/// Value of `PRAGMA application_id` in every database this engine creates.
/// ASCII "DEX1"; changes only if the file format changes incompatibly.
pub const APPLICATION_ID: i64 = 0x4445_5831;

/// Newest schema version this build understands.
pub const SCHEMA_VERSION: i64 = MIGRATIONS.len() as i64;

/// Migration `i` takes the schema from version `i` to `i + 1`.
/// Never edit a released migration; append a new one.
const MIGRATIONS: &[&str] = &[
    // v1: workflows, step checkpoints, durable timers.
    //
    // Status deliberately has no "running" or "sleeping": a pending workflow
    // with an unexpired lease is running; one with a timer row is sleeping.
    // Fewer stored states means fewer contradictory combinations.
    r#"
    CREATE TABLE workflows (
        id                  TEXT    PRIMARY KEY,
        name                TEXT    NOT NULL,
        status              TEXT    NOT NULL
                            CHECK (status IN ('pending', 'completed', 'failed', 'cancelled')),
        input               BLOB,
        input_encoding      TEXT,
        output              BLOB,
        output_encoding     TEXT,
        attempt             INTEGER NOT NULL DEFAULT 0 CHECK (attempt >= 0),
        lease_owner         TEXT,
        lease_expires_at_ms INTEGER,
        created_at_ms       INTEGER NOT NULL,
        updated_at_ms       INTEGER NOT NULL,
        CHECK ((lease_owner IS NULL) = (lease_expires_at_ms IS NULL))
    ) STRICT;

    CREATE INDEX workflows_by_status_lease ON workflows (status, lease_expires_at_ms);

    -- A row exists only for a finished step: the row IS the checkpoint (G3).
    CREATE TABLE steps (
        workflow_id    TEXT    NOT NULL REFERENCES workflows (id) ON DELETE CASCADE,
        idx            INTEGER NOT NULL CHECK (idx >= 0),
        name           TEXT    NOT NULL,
        outcome        TEXT    NOT NULL CHECK (outcome IN ('ok', 'err')),
        payload        BLOB,
        encoding       TEXT,
        attempts       INTEGER NOT NULL DEFAULT 1 CHECK (attempts >= 1),
        finished_at_ms INTEGER NOT NULL,
        PRIMARY KEY (workflow_id, idx)
    ) STRICT, WITHOUT ROWID;

    CREATE TABLE timers (
        workflow_id TEXT    NOT NULL REFERENCES workflows (id) ON DELETE CASCADE,
        idx         INTEGER NOT NULL CHECK (idx >= 0),
        wake_at_ms  INTEGER NOT NULL,
        PRIMARY KEY (workflow_id, idx)
    ) STRICT, WITHOUT ROWID;

    CREATE INDEX timers_by_wake ON timers (wake_at_ms);
    "#,
    // v2: durable failure counts for retried steps (M4).
    //
    // A row exists only while a step has failed and is waiting to be
    // retried; it is deleted when the step finally records an outcome. It
    // has to be durable: a retry budget that reset on every crash would let
    // a crash loop retry a step forever.
    r#"
    CREATE TABLE step_failures (
        workflow_id         TEXT    NOT NULL REFERENCES workflows (id) ON DELETE CASCADE,
        idx                 INTEGER NOT NULL CHECK (idx >= 0),
        name                TEXT    NOT NULL,
        failures            INTEGER NOT NULL CHECK (failures >= 1),
        last_error          BLOB,
        last_error_encoding TEXT,
        updated_at_ms       INTEGER NOT NULL,
        PRIMARY KEY (workflow_id, idx)
    ) STRICT, WITHOUT ROWID;
    "#,
];

/// Check ownership and bring the schema up to [`SCHEMA_VERSION`].
/// Must be called on a connection with no open transaction.
pub(crate) fn migrate(conn: &Connection, path: &std::path::Path) -> StoreResult<()> {
    // IMMEDIATE takes the write lock up front, so two processes opening the
    // same new file cannot both run migration 1. The loser waits (busy
    // timeout), then sees the new version and does nothing.
    conn.execute_batch("BEGIN IMMEDIATE")
        .map_err(StoreError::from_sqlite)?;
    let result = migrate_in_tx(conn, path);
    let end = if result.is_ok() { "COMMIT" } else { "ROLLBACK" };
    let end_result = conn.execute_batch(end).map_err(StoreError::from_sqlite);
    result.and(end_result)
}

fn migrate_in_tx(conn: &Connection, path: &std::path::Path) -> StoreResult<()> {
    let app_id: i64 = conn.query_row("PRAGMA application_id", [], |r| r.get(0))?;
    let version: i64 = conn.query_row("PRAGMA user_version", [], |r| r.get(0))?;

    if app_id == 0 {
        // Unmarked file: fine only if it is completely empty.
        let objects: i64 = conn.query_row(
            "SELECT count(*) FROM sqlite_schema WHERE name NOT LIKE 'sqlite_%'",
            [],
            |r| r.get(0),
        )?;
        if objects > 0 || version != 0 {
            return Err(StoreError::ForeignDatabase {
                path: path.to_owned(),
                found: app_id,
            });
        }
        conn.execute_batch(&format!("PRAGMA application_id = {APPLICATION_ID}"))?;
    } else if app_id != APPLICATION_ID {
        return Err(StoreError::ForeignDatabase {
            path: path.to_owned(),
            found: app_id,
        });
    }

    if version > SCHEMA_VERSION {
        return Err(StoreError::SchemaTooNew {
            found: version,
            supported: SCHEMA_VERSION,
        });
    }

    for (i, sql) in MIGRATIONS.iter().enumerate().skip(version.max(0) as usize) {
        conn.execute_batch(sql)?;
        conn.execute_batch(&format!("PRAGMA user_version = {}", i + 1))?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn tables(conn: &Connection) -> Vec<String> {
        let mut st = conn
            .prepare("SELECT name FROM sqlite_schema WHERE type = 'table' ORDER BY name")
            .unwrap_or_else(|e| panic!("{e}"));
        st.query_map([], |r| r.get(0))
            .unwrap_or_else(|e| panic!("{e}"))
            .collect::<Result<_, _>>()
            .unwrap_or_else(|e| panic!("{e}"))
    }

    /// A database written by an older engine (here: schema v1) is upgraded
    /// in place, keeping its data.
    #[test]
    fn upgrades_v1_database_keeping_data() {
        let dir = tempfile::tempdir().unwrap_or_else(|e| panic!("{e}"));
        let path = dir.path().join("v1.db");
        let conn = Connection::open(&path).unwrap_or_else(|e| panic!("{e}"));
        conn.execute_batch(&format!(
            "PRAGMA application_id = {APPLICATION_ID}; {} PRAGMA user_version = 1;
             INSERT INTO workflows (id, name, status, created_at_ms, updated_at_ms)
             VALUES ('old', 'flow', 'pending', 0, 0);",
            MIGRATIONS[0]
        ))
        .unwrap_or_else(|e| panic!("{e}"));
        assert!(!tables(&conn).contains(&"step_failures".to_string()));

        migrate(&conn, &path).unwrap_or_else(|e| panic!("{e}"));

        let version: i64 = conn
            .query_row("PRAGMA user_version", [], |r| r.get(0))
            .unwrap_or_else(|e| panic!("{e}"));
        assert_eq!(version, SCHEMA_VERSION);
        assert!(tables(&conn).contains(&"step_failures".to_string()));
        let kept: i64 = conn
            .query_row("SELECT count(*) FROM workflows WHERE id = 'old'", [], |r| {
                r.get(0)
            })
            .unwrap_or_else(|e| panic!("{e}"));
        assert_eq!(kept, 1);
    }
}
