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
    // with an unexpired lease is running; one with a timer is sleeping.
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
    // v3: a step's position is (branch, idx), not idx alone (DECISIONS D101).
    //
    // Parallel branches of one run finish in any order, so one shared counter
    // cannot give their steps the same positions on every replay. `branch` is
    // '' for the run's main line and a path such as '0' or '1.0' for parallel
    // branches. SQLite cannot change a primary key in place, so the tables
    // are rebuilt; everything recorded before v3 belongs to the main line.
    r#"
    CREATE TABLE steps_v3 (
        workflow_id    TEXT    NOT NULL REFERENCES workflows (id) ON DELETE CASCADE,
        branch         TEXT    NOT NULL,
        idx            INTEGER NOT NULL CHECK (idx >= 0),
        name           TEXT    NOT NULL,
        outcome        TEXT    NOT NULL CHECK (outcome IN ('ok', 'err')),
        payload        BLOB,
        encoding       TEXT,
        attempts       INTEGER NOT NULL DEFAULT 1 CHECK (attempts >= 1),
        finished_at_ms INTEGER NOT NULL,
        PRIMARY KEY (workflow_id, branch, idx)
    ) STRICT, WITHOUT ROWID;
    INSERT INTO steps_v3
        SELECT workflow_id, '', idx, name, outcome, payload, encoding, attempts, finished_at_ms
        FROM steps;
    DROP TABLE steps;
    ALTER TABLE steps_v3 RENAME TO steps;

    CREATE TABLE timers_v3 (
        workflow_id TEXT    NOT NULL REFERENCES workflows (id) ON DELETE CASCADE,
        branch      TEXT    NOT NULL,
        idx         INTEGER NOT NULL CHECK (idx >= 0),
        wake_at_ms  INTEGER NOT NULL,
        PRIMARY KEY (workflow_id, branch, idx)
    ) STRICT, WITHOUT ROWID;
    INSERT INTO timers_v3 SELECT workflow_id, '', idx, wake_at_ms FROM timers;
    DROP TABLE timers;
    ALTER TABLE timers_v3 RENAME TO timers;
    CREATE INDEX timers_by_wake ON timers (wake_at_ms);

    CREATE TABLE step_failures_v3 (
        workflow_id         TEXT    NOT NULL REFERENCES workflows (id) ON DELETE CASCADE,
        branch              TEXT    NOT NULL,
        idx                 INTEGER NOT NULL CHECK (idx >= 0),
        name                TEXT    NOT NULL,
        failures            INTEGER NOT NULL CHECK (failures >= 1),
        last_error          BLOB,
        last_error_encoding TEXT,
        updated_at_ms       INTEGER NOT NULL,
        PRIMARY KEY (workflow_id, branch, idx)
    ) STRICT, WITHOUT ROWID;
    INSERT INTO step_failures_v3
        SELECT workflow_id, '', idx, name, failures, last_error, last_error_encoding, updated_at_ms
        FROM step_failures;
    DROP TABLE step_failures;
    ALTER TABLE step_failures_v3 RENAME TO step_failures;
    "#,
    // v4: find work without scanning every pending run, and count crashes
    // (DECISIONS D105, D106).
    //
    // - `wake_at_ms` replaces the `timers` table. A run has at most one
    //   deadline (setting one gives the lease back, and only a claim, which
    //   clears it, can lead to another), so it belongs on the run's own row,
    //   where an index can use it.
    // - Three partial indexes hold the three ways a run can be claimable:
    //   free, woken, or left behind by a worker whose lease ran out. Each is
    //   read from its start and stops early. Finished runs are in none.
    // - `recoveries` counts takeovers of an expired lease since the run last
    //   made progress, so a run that kills every worker can be given up.
    r#"
    ALTER TABLE workflows ADD COLUMN wake_at_ms INTEGER;
    ALTER TABLE workflows ADD COLUMN recoveries INTEGER NOT NULL DEFAULT 0
        CHECK (recoveries >= 0);
    UPDATE workflows SET wake_at_ms =
        (SELECT max(wake_at_ms) FROM timers WHERE workflow_id = workflows.id)
        WHERE status = 'pending' AND lease_owner IS NULL;
    DROP TABLE timers;

    DROP INDEX workflows_by_status_lease;
    CREATE INDEX workflows_free ON workflows (created_at_ms, id)
        WHERE status = 'pending' AND lease_owner IS NULL AND wake_at_ms IS NULL;
    CREATE INDEX workflows_waking ON workflows (wake_at_ms)
        WHERE status = 'pending' AND wake_at_ms IS NOT NULL;
    CREATE INDEX workflows_leased ON workflows (lease_expires_at_ms)
        WHERE status = 'pending' AND lease_owner IS NOT NULL;
    "#,
    // v5: a fingerprint of the arguments a step was called with, so that its
    // outcome is never returned for other ones (DECISIONS D121). NULL when
    // the SDK gives none, and for steps recorded before v5: not checked.
    r#"
    ALTER TABLE steps ADD COLUMN fingerprint BLOB;
    "#,
    // v6: messages between runs, and waiting for them (G9, DECISIONS D136 to
    // D140).
    //
    // - `messages`: `seq` is the order of arrival. A message with a key stays
    //   as an empty row after it was taken, so that a repeated `send` is still
    //   recognized; one without a key is deleted.
    // - `waits`: a step that has to wait, with its deadline (NULL: none). It
    //   has to be durable, or every restart would start the timeout again.
    //   `topic` can be NULL because later versions wait for other things.
    // - `waiting` is 1 while a run is suspended only by such steps: those may
    //   be woken early. A run suspended by a sleep must not be (G8).
    r#"
    CREATE TABLE messages (
        seq             INTEGER PRIMARY KEY,
        workflow_id     TEXT    NOT NULL REFERENCES workflows (id) ON DELETE CASCADE,
        topic           TEXT    NOT NULL,
        payload         BLOB,
        encoding        TEXT,
        idempotency_key TEXT,
        sent_at_ms      INTEGER NOT NULL,
        taken_at_ms     INTEGER,
        CHECK ((taken_at_ms IS NULL) = (payload IS NOT NULL)),
        CHECK ((payload IS NULL) = (encoding IS NULL))
    ) STRICT;
    CREATE UNIQUE INDEX messages_by_key ON messages (workflow_id, idempotency_key)
        WHERE idempotency_key IS NOT NULL;
    CREATE INDEX messages_unread ON messages (workflow_id, topic, seq)
        WHERE taken_at_ms IS NULL;

    CREATE TABLE waits (
        workflow_id TEXT    NOT NULL REFERENCES workflows (id) ON DELETE CASCADE,
        branch      TEXT    NOT NULL,
        idx         INTEGER NOT NULL CHECK (idx >= 0),
        name        TEXT    NOT NULL,
        topic       TEXT,
        deadline_ms INTEGER,
        PRIMARY KEY (workflow_id, branch, idx)
    ) STRICT, WITHOUT ROWID;

    ALTER TABLE workflows ADD COLUMN waiting INTEGER NOT NULL DEFAULT 0
        CHECK (waiting IN (0, 1));
    DROP INDEX workflows_free;
    CREATE INDEX workflows_free ON workflows (created_at_ms, id)
        WHERE status = 'pending' AND lease_owner IS NULL AND wake_at_ms IS NULL
          AND waiting = 0;
    "#,
    // v7: runs started by other runs, and waiting for a run to end (G13,
    // DECISIONS D141 to D143). A wait has either a topic or a target.
    r#"
    ALTER TABLE workflows ADD COLUMN parent_id TEXT
        REFERENCES workflows (id) ON DELETE SET NULL;
    CREATE INDEX workflows_by_parent ON workflows (parent_id)
        WHERE parent_id IS NOT NULL;
    ALTER TABLE waits ADD COLUMN target_id TEXT;
    CREATE INDEX waits_by_target ON waits (target_id)
        WHERE target_id IS NOT NULL;
    "#,
    // v8: queues with limits (G12, DECISIONS D144 to D146).
    //
    // Runs in a queue get indexes of their own, and leave the ones for free
    // and woken runs: otherwise a full queue with many runs in it would have
    // to be read past on every poll. `workflows_leased` keeps all runs, since
    // taking over an abandoned run needs no free slot.
    r#"
    CREATE TABLE queues (
        name           TEXT PRIMARY KEY,
        max_running    INTEGER CHECK (max_running >= 1),
        rate_limit     INTEGER CHECK (rate_limit >= 1),
        rate_period_ms INTEGER CHECK (rate_period_ms >= 1),
        CHECK ((rate_limit IS NULL) = (rate_period_ms IS NULL))
    ) STRICT, WITHOUT ROWID;

    ALTER TABLE workflows ADD COLUMN queue TEXT REFERENCES queues (name);
    ALTER TABLE workflows ADD COLUMN first_claimed_at_ms INTEGER;

    DROP INDEX workflows_free;
    CREATE INDEX workflows_free ON workflows (created_at_ms, id)
        WHERE status = 'pending' AND lease_owner IS NULL AND wake_at_ms IS NULL
          AND waiting = 0 AND queue IS NULL;
    DROP INDEX workflows_waking;
    CREATE INDEX workflows_waking ON workflows (wake_at_ms)
        WHERE status = 'pending' AND wake_at_ms IS NOT NULL AND queue IS NULL;

    CREATE INDEX workflows_queue_new ON workflows (queue, created_at_ms, id)
        WHERE status = 'pending' AND lease_owner IS NULL AND wake_at_ms IS NULL
          AND waiting = 0 AND first_claimed_at_ms IS NULL AND queue IS NOT NULL;
    CREATE INDEX workflows_queue_resumed ON workflows (queue, created_at_ms, id)
        WHERE status = 'pending' AND lease_owner IS NULL AND wake_at_ms IS NULL
          AND waiting = 0 AND first_claimed_at_ms IS NOT NULL AND queue IS NOT NULL;
    CREATE INDEX workflows_queue_waking ON workflows (queue, wake_at_ms)
        WHERE status = 'pending' AND wake_at_ms IS NOT NULL AND queue IS NOT NULL;
    CREATE INDEX workflows_queue_running ON workflows (queue)
        WHERE status = 'pending' AND lease_owner IS NOT NULL AND queue IS NOT NULL;
    CREATE INDEX workflows_queue_starts ON workflows (queue, first_claimed_at_ms)
        WHERE first_claimed_at_ms IS NOT NULL AND queue IS NOT NULL;
    "#,
    // v9: deleting finished runs (G14, DECISIONS D187 to D190). The first index
    // finds them by age, the second the runs that have one as a child. Without
    // the third, deleting a run would read all messages of all runs.
    r#"
    CREATE INDEX belaydb_workflows_finished ON workflows (updated_at_ms)
        WHERE parent_id IS NULL AND status <> 'pending';
    CREATE INDEX belaydb_steps_child ON steps (payload) WHERE encoding = 'belaydb.child';
    CREATE INDEX belaydb_messages_by_run ON messages (workflow_id);
    "#,
    // v10: runs that took a changed piece of workflow code (DECISIONS D197).
    // `idx` is the position of the next step, not one of its own.
    r#"
    CREATE TABLE belaydb_patches (
        workflow_id TEXT    NOT NULL REFERENCES workflows (id) ON DELETE CASCADE,
        branch      TEXT    NOT NULL,
        idx         INTEGER NOT NULL CHECK (idx >= 0),
        name        TEXT    NOT NULL,
        PRIMARY KEY (workflow_id, branch, idx, name)
    ) STRICT, WITHOUT ROWID;

    -- How far each branch had come when a failed run lost part of its history:
    -- retrying it removes the failed step, and failing it the waiting ones.
    CREATE TABLE belaydb_reached (
        workflow_id TEXT    NOT NULL REFERENCES workflows (id) ON DELETE CASCADE,
        branch      TEXT    NOT NULL,
        idx         INTEGER NOT NULL CHECK (idx >= 0),
        PRIMARY KEY (workflow_id, branch)
    ) STRICT, WITHOUT ROWID;
    "#,
    // v11: runs started by the calendar (G16, DECISIONS D200). There are few
    // rows, so no index.
    r#"
    CREATE TABLE belaydb_schedules (
        name           TEXT    PRIMARY KEY,
        workflow       TEXT    NOT NULL,
        cron           TEXT    NOT NULL,
        timezone       TEXT    NOT NULL,
        input          BLOB,
        input_encoding TEXT,
        queue          TEXT,
        max_delay_ms   INTEGER CHECK (max_delay_ms >= 0),
        next_at_ms     INTEGER NOT NULL,
        computed_at_ms INTEGER NOT NULL,
        last_at_ms     INTEGER
    ) STRICT;
    "#,
    // v12: rounds of a run (G17, DECISIONS D211). The first input is stored
    // from the second round on, when `input` holds another one.
    r#"
    ALTER TABLE workflows ADD COLUMN round INTEGER NOT NULL DEFAULT 1 CHECK (round >= 1);
    ALTER TABLE workflows ADD COLUMN first_input BLOB;
    ALTER TABLE workflows ADD COLUMN first_input_encoding TEXT;
    "#,
    // v13: steps that said "not yet" (G18, DECISIONS D214). Such a step waits
    // for a time, like a sleep. `attempts` counts its executions so far and
    // `since_ms` is its first "not yet"; both are NULL for all other waits.
    r#"
    ALTER TABLE waits ADD COLUMN attempts INTEGER CHECK (attempts >= 1);
    ALTER TABLE waits ADD COLUMN since_ms INTEGER
        CHECK ((attempts IS NULL) = (since_ms IS NULL));
    "#,
];

/// Check ownership and bring the schema up to [`SCHEMA_VERSION`].
/// Must be called on a connection with no open transaction.
pub(crate) fn migrate(conn: &Connection, path: &std::path::Path) -> StoreResult<()> {
    // Up to date, as at almost every start: then only read. Waiting for the
    // write lock could take longer than the busy timeout while other processes
    // write to a slow disk, and a worker that restarts would fail to start.
    // The answer can't go stale, because the version only ever goes up.
    if check_ownership(conn, path)? == (APPLICATION_ID, SCHEMA_VERSION) {
        return Ok(());
    }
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

/// Refuse a database that is not ours or is too new. Only reads. Returns the
/// file's `application_id` (0 for a new, empty file) and schema version.
pub(crate) fn check_ownership(
    conn: &Connection,
    path: &std::path::Path,
) -> StoreResult<(i64, i64)> {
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
    Ok((app_id, version))
}

fn migrate_in_tx(conn: &Connection, path: &std::path::Path) -> StoreResult<()> {
    // Checked again although `open_writer` just did: another process may have
    // created or upgraded the file in between. Now we hold the write lock.
    let (app_id, version) = check_ownership(conn, path)?;
    if app_id == 0 {
        conn.execute_batch(&format!("PRAGMA application_id = {APPLICATION_ID}"))?;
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

    /// A worker that restarts must get in while others write without a pause.
    #[test]
    fn a_current_database_opens_while_another_connection_writes() {
        let dir = tempfile::tempdir().unwrap_or_else(|e| panic!("{e}"));
        let path = dir.path().join("t.db");
        let mut config = crate::StoreConfig::new(&path);
        config.busy_timeout = std::time::Duration::from_millis(50);
        drop(crate::Store::open(config.clone()).unwrap_or_else(|e| panic!("{e}")));
        let other = Connection::open(&path).unwrap_or_else(|e| panic!("{e}"));
        other
            .execute_batch("BEGIN IMMEDIATE")
            .unwrap_or_else(|e| panic!("{e}"));
        let opened = crate::Store::open(config);
        assert!(opened.is_ok(), "{:?}", opened.err());
        drop(opened);
        other
            .execute_batch("ROLLBACK")
            .unwrap_or_else(|e| panic!("{e}"));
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

    /// v2 -> v3 rebuilds tables: every row must arrive unchanged, on the main
    /// line (`branch = ''`), with foreign keys still enforced. v3 -> v4 moves
    /// the timer to its run.
    #[test]
    fn upgrades_v2_steps_timers_and_failures_to_the_main_branch() {
        let dir = tempfile::tempdir().unwrap_or_else(|e| panic!("{e}"));
        let path = dir.path().join("v2.db");
        let conn = Connection::open(&path).unwrap_or_else(|e| panic!("{e}"));
        conn.execute_batch(&format!(
            "PRAGMA foreign_keys = ON; PRAGMA application_id = {APPLICATION_ID};
             {} {} PRAGMA user_version = 2;
             INSERT INTO workflows (id, name, status, created_at_ms, updated_at_ms)
             VALUES ('w', 'flow', 'pending', 0, 0);
             INSERT INTO steps VALUES ('w', 0, 'a', 'ok', x'31', 'json', 2, 7);
             INSERT INTO steps VALUES ('w', 1, 'b', 'err', x'32', 'json', 1, 8);
             INSERT INTO timers VALUES ('w', 2, 99);
             INSERT INTO step_failures VALUES ('w', 2, 'c', 3, x'33', 'json', 9);",
            MIGRATIONS[0], MIGRATIONS[1]
        ))
        .unwrap_or_else(|e| panic!("{e}"));

        migrate(&conn, &path).unwrap_or_else(|e| panic!("{e}"));

        let row = |sql: &str| -> String {
            conn.query_row(sql, [], |r| r.get(0))
                .unwrap_or_else(|e| panic!("{sql}: {e}"))
        };
        assert_eq!(
            row(
                "SELECT group_concat(concat_ws('|', workflow_id, branch, idx, name, outcome,
                        hex(payload), encoding, attempts, finished_at_ms), ' ' ORDER BY idx)
                 FROM steps"
            ),
            "w||0|a|ok|31|json|2|7 w||1|b|err|32|json|1|8"
        );
        assert_eq!(
            row("SELECT concat_ws('|', id, wake_at_ms, recoveries) FROM workflows"),
            "w|99|0"
        );
        assert_eq!(
            row(
                "SELECT concat_ws('|', workflow_id, branch, idx, name, failures,
                        hex(last_error), last_error_encoding, updated_at_ms) FROM step_failures"
            ),
            "w||2|c|3|33|json|9"
        );
        // v5: steps from before have no fingerprint, so they are not checked.
        assert_eq!(
            row("SELECT CAST(count(*) AS TEXT) FROM steps WHERE fingerprint IS NULL"),
            "2"
        );
        // v6: nobody was waiting for a message yet.
        assert_eq!(row("SELECT CAST(sum(waiting) AS TEXT) FROM workflows"), "0");
        assert_eq!(
            tables(&conn),
            [
                "belaydb_patches",
                "belaydb_reached",
                "belaydb_schedules",
                "messages",
                "queues",
                "step_failures",
                "steps",
                "waits",
                "workflows"
            ]
        );
        conn.execute("DELETE FROM workflows", [])
            .unwrap_or_else(|e| panic!("{e}"));
        assert_eq!(row("SELECT CAST(count(*) AS TEXT) FROM steps"), "0");
    }

    /// v12 -> v13: what waited goes on waiting, and none of it is a step that
    /// said "not yet" (D214).
    #[test]
    #[allow(clippy::unwrap_used)]
    fn upgrades_v12_with_waits_that_are_no_not_yet() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("v12.db");
        let conn = Connection::open(&path).unwrap();
        conn.execute_batch(&format!(
            "PRAGMA foreign_keys = ON; PRAGMA application_id = {APPLICATION_ID};
             {} PRAGMA user_version = 12;
             INSERT INTO workflows (id, name, status, created_at_ms, updated_at_ms)
             VALUES ('w', 'flow', 'pending', 0, 7);
             INSERT INTO waits (workflow_id, branch, idx, name, topic, deadline_ms)
             VALUES ('w', '', 0, 'recv:a', 'a', 5), ('w', '0', 0, 'belaydb.sleep', NULL, 9);",
            MIGRATIONS[..12].concat()
        ))
        .unwrap();

        migrate(&conn, &path).unwrap();

        let sql = "SELECT count(*) = 2 AND sum(deadline_ms) = 14 AND count(topic) = 1
                       AND count(attempts) = 0 AND count(since_ms) = 0 FROM waits";
        assert!(conn.query_row(sql, [], |r| r.get::<_, bool>(0)).unwrap());
        let version: i64 = conn
            .query_row("PRAGMA user_version", [], |r| r.get(0))
            .unwrap();
        assert_eq!(version, SCHEMA_VERSION);
        // Half of the pair is refused.
        let half = "UPDATE waits SET attempts = 1";
        assert!(conn.execute(half, []).is_err());
    }

    /// v11 -> v12: every run is in its first round, and nothing else changes (D211).
    #[test]
    #[allow(clippy::unwrap_used)]
    fn upgrades_v11_with_every_run_in_its_first_round() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("v11.db");
        let conn = Connection::open(&path).unwrap();
        conn.execute_batch(&format!(
            "PRAGMA foreign_keys = ON; PRAGMA application_id = {APPLICATION_ID};
             {} PRAGMA user_version = 11;
             INSERT INTO workflows (id, name, status, input, input_encoding, created_at_ms, updated_at_ms)
             VALUES ('w', 'flow', 'pending', x'31', 'json', 0, 7);",
            MIGRATIONS[..11].concat()
        ))
        .unwrap();

        migrate(&conn, &path).unwrap();

        let sql = "SELECT round = 1 AND input = x'31' AND first_input IS NULL AND updated_at_ms = 7
                   FROM workflows";
        assert!(conn.query_row(sql, [], |r| r.get::<_, bool>(0)).unwrap());
        let version: i64 = conn
            .query_row("PRAGMA user_version", [], |r| r.get(0))
            .unwrap();
        assert_eq!(version, SCHEMA_VERSION);
    }

    /// v10 -> v11 adds the empty table for schedules (D200). Every row stays.
    #[test]
    #[allow(clippy::unwrap_used)]
    fn upgrades_v10_with_the_table_for_schedules() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("v10.db");
        let conn = Connection::open(&path).unwrap();
        conn.execute_batch(&format!(
            "PRAGMA foreign_keys = ON; PRAGMA application_id = {APPLICATION_ID};
             {} PRAGMA user_version = 10;
             INSERT INTO workflows (id, name, status, created_at_ms, updated_at_ms)
             VALUES ('w', 'flow', 'pending', 0, 7);
             INSERT INTO belaydb_patches VALUES ('w', '', 1, 'p');",
            MIGRATIONS[..10].concat()
        ))
        .unwrap();

        migrate(&conn, &path).unwrap();

        let count = |sql: &str| -> i64 { conn.query_row(sql, [], |r| r.get(0)).unwrap() };
        assert_eq!(count("PRAGMA user_version"), SCHEMA_VERSION);
        assert_eq!(
            count("SELECT updated_at_ms FROM workflows JOIN belaydb_patches ON workflow_id = id"),
            7
        );
        assert_eq!(count("SELECT count(*) FROM belaydb_schedules"), 0);
    }

    /// v9 -> v10 adds two empty tables for `patched` (D197). Every row stays,
    /// and their rows go with their run.
    #[test]
    #[allow(clippy::unwrap_used)]
    fn upgrades_v9_with_the_tables_for_patches() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("v9.db");
        let conn = Connection::open(&path).unwrap();
        conn.execute_batch(&format!(
            "PRAGMA foreign_keys = ON; PRAGMA application_id = {APPLICATION_ID};
             {} PRAGMA user_version = 9;
             INSERT INTO workflows (id, name, status, created_at_ms, updated_at_ms)
             VALUES ('w', 'flow', 'pending', 0, 7);
             INSERT INTO steps (workflow_id, branch, idx, name, outcome, payload, encoding,
                                attempts, finished_at_ms)
             VALUES ('w', '', 0, 's', 'ok', x'31', 'json', 1, 1);",
            MIGRATIONS[..9].concat()
        ))
        .unwrap();

        migrate(&conn, &path).unwrap();

        let count = |sql: &str| -> i64 { conn.query_row(sql, [], |r| r.get(0)).unwrap() };
        assert_eq!(count("PRAGMA user_version"), SCHEMA_VERSION);
        assert_eq!(
            count("SELECT updated_at_ms FROM workflows WHERE id = 'w' AND status = 'pending'"),
            7
        );
        assert_eq!(count("SELECT count(*) FROM steps WHERE payload = x'31'"), 1);
        let new = "SELECT (SELECT count(*) FROM belaydb_patches)
                        + (SELECT count(*) FROM belaydb_reached)";
        assert_eq!(count(new), 0);
        conn.execute_batch(
            "INSERT INTO belaydb_patches VALUES ('w', '', 1, 'p');
             INSERT INTO belaydb_reached VALUES ('w', '', 1);
             DELETE FROM workflows;",
        )
        .unwrap();
        assert_eq!(count(new), 0);
    }

    /// v8 -> v9 adds only indexes, for deleting finished runs (G14): every row
    /// stays, and each query that needs one of them uses it.
    #[test]
    #[allow(clippy::unwrap_used)]
    fn upgrades_v8_with_the_indexes_for_pruning() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("v8.db");
        let conn = Connection::open(&path).unwrap();
        conn.execute_batch(&format!(
            "PRAGMA foreign_keys = ON; PRAGMA application_id = {APPLICATION_ID};
             {} PRAGMA user_version = 8;
             INSERT INTO workflows (id, name, status, created_at_ms, updated_at_ms)
             VALUES ('p', 'flow', 'completed', 0, 5), ('w', 'flow', 'pending', 0, 0);
             INSERT INTO steps (workflow_id, branch, idx, name, outcome, payload, encoding,
                                attempts, finished_at_ms)
             VALUES ('w', '', 0, 'c', 'ok', CAST('p' AS BLOB), 'belaydb.child', 1, 1);",
            MIGRATIONS[..8].concat()
        ))
        .unwrap();
        let dump = |c: &Connection| -> Vec<String> {
            let sql = "SELECT concat_ws('|', id, status, updated_at_ms) FROM workflows
                 UNION ALL SELECT concat_ws('|', workflow_id, idx, hex(payload)) FROM steps";
            let mut st = c.prepare(sql).unwrap();
            let rows = st.query_map([], |r| r.get(0)).unwrap();
            rows.map(Result::unwrap).collect()
        };
        let before = dump(&conn);

        migrate(&conn, &path).unwrap();

        assert_eq!(dump(&conn), before);
        for (sql, index) in [
            (
                "SELECT id FROM workflows WHERE parent_id IS NULL AND status <> 'pending'
                   AND updated_at_ms <= 9 ORDER BY updated_at_ms",
                "belaydb_workflows_finished",
            ),
            (
                "SELECT workflow_id FROM steps
                 WHERE encoding = 'belaydb.child' AND payload = x'70'",
                "belaydb_steps_child",
            ),
            (
                "SELECT count(*) FROM messages WHERE workflow_id = 'p'",
                "belaydb_messages_by_run",
            ),
        ] {
            let mut st = conn.prepare(&format!("EXPLAIN QUERY PLAN {sql}")).unwrap();
            let plan: Vec<String> = st
                .query_map([], |r| r.get(3))
                .unwrap()
                .map(Result::unwrap)
                .collect();
            assert!(plan.iter().any(|l| l.contains(index)), "{sql}: {plan:?}");
        }
        conn.execute("DELETE FROM workflows", []).unwrap();
        assert_eq!(dump(&conn), [""; 0]);
    }

    /// D167: users have tables in this file too. A new engine table or index
    /// whose name isn't reserved could be one of theirs already, and the
    /// migration would fail on their machine.
    #[test]
    #[allow(clippy::unwrap_used)]
    fn every_engine_name_is_reserved() {
        use crate::sql::{ENGINE_TABLES, RESERVED_PREFIX};
        /// Migrations from before names were reserved.
        const OLD: usize = 8;
        let conn = Connection::open_in_memory().unwrap();
        let names = |kind: &str| -> std::collections::BTreeSet<String> {
            let sql = "SELECT name FROM sqlite_schema WHERE type = ?1 AND name NOT LIKE 'sqlite_%'";
            let mut st = conn.prepare(sql).unwrap();
            let names = st.query_map([kind], |r| r.get(0)).unwrap();
            names.map(Result::unwrap).collect()
        };
        for sql in &MIGRATIONS[..OLD] {
            conn.execute_batch(sql).unwrap();
        }
        assert_eq!(names("table"), ENGINE_TABLES.map(str::to_owned).into());
        let old = ["table", "index", "trigger", "view"].map(names);
        for sql in &MIGRATIONS[OLD..] {
            conn.execute_batch(sql).unwrap();
        }
        for (kind, old) in ["table", "index", "trigger", "view"].into_iter().zip(old) {
            for name in names(kind).difference(&old) {
                assert!(name.starts_with(RESERVED_PREFIX), "{kind} {name}");
            }
        }
    }
}
