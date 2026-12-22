//! Opening connections: file creation, location checks, pragmas.

use std::path::{Path, PathBuf};

use rusqlite::config::DbConfig;
use rusqlite::{Connection, OpenFlags};

use crate::config::{StoreConfig, Synchronous};
use crate::error::{StoreError, StoreResult};
use crate::location;
use crate::schema;

/// Something about the configuration that weakens a guarantee. Not fatal;
/// the SDK must show it to the user (G11: never silent).
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum OpenWarning {
    /// `synchronous=NORMAL`: the last commits can be lost on power loss.
    SynchronousNormal,
}

impl std::fmt::Display for OpenWarning {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            OpenWarning::SynchronousNormal => f.write_str(
                "synchronous=NORMAL: recently committed workflows and steps may be lost on power loss (G1/G3 hold only for process crashes)",
            ),
        }
    }
}

/// Validate the location and create the file (owner-only on Unix) if needed.
/// Returns the absolute path that every connection then uses.
pub(crate) fn prepare_file(config: &StoreConfig) -> StoreResult<PathBuf> {
    let io_err = |source| StoreError::Io {
        path: config.path.clone(),
        source,
    };
    let path = std::path::absolute(&config.path).map_err(io_err)?;

    if let Some(reason) = location::refuse_reason(&path) {
        return Err(StoreError::UnsupportedLocation { path, reason });
    }

    // Create the file ourselves so its permissions are owner-only from the
    // first byte: checkpoints may hold secrets (PLAN.md §5.7). SQLite gives
    // the -wal and -shm files the same permissions as the main file.
    let mut opts = std::fs::OpenOptions::new();
    opts.read(true)
        .write(true)
        .create(!config.must_exist)
        .truncate(false);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        opts.mode(0o600);
    }
    match opts.open(&path) {
        Ok(_) => Ok(path),
        Err(e) if config.must_exist && e.kind() == std::io::ErrorKind::NotFound => {
            Err(StoreError::NoDatabase { path })
        }
        Err(e) => Err(io_err(e)),
    }
}

/// Open the writer connection: refuses files that are not ours, then enables
/// WAL and applies write pragmas.
pub(crate) fn open_writer(path: &Path, config: &StoreConfig) -> StoreResult<Connection> {
    let conn = Connection::open_with_flags(
        path,
        OpenFlags::SQLITE_OPEN_READ_WRITE | OpenFlags::SQLITE_OPEN_NO_MUTEX,
    )
    .map_err(StoreError::from_sqlite)?;
    apply_common(&conn, config)?;

    // Before anything that writes: is this file ours? Switching to WAL is
    // stored in the file, so doing it first would modify another
    // application's database and only then refuse it. If the file is refused,
    // closing this connection must not checkpoint that application's WAL
    // either, hence NO_CKPT_ON_CLOSE until the check has passed.
    let no_checkpoint = DbConfig::SQLITE_DBCONFIG_NO_CKPT_ON_CLOSE;
    conn.set_db_config(no_checkpoint, true)
        .map_err(StoreError::from_sqlite)?;
    // In one transaction: another process may be creating the database right
    // now, and half before, half after would look like someone else's file.
    conn.execute_batch("BEGIN")
        .map_err(StoreError::from_sqlite)?;
    let owner = schema::check_ownership(&conn, path);
    conn.execute_batch("ROLLBACK")
        .map_err(StoreError::from_sqlite)?;
    let (app_id, version) = owner?;
    if config.must_exist {
        if app_id == 0 {
            // An empty file: fine to create a database in, but not one yet.
            return Err(StoreError::ForeignDatabase {
                path: path.to_owned(),
                found: app_id,
            });
        }
        if version < schema::SCHEMA_VERSION {
            return Err(StoreError::SchemaTooOld {
                found: version,
                needed: schema::SCHEMA_VERSION,
            });
        }
    }
    conn.set_db_config(no_checkpoint, false)
        .map_err(StoreError::from_sqlite)?;

    let mode: String = conn
        .query_row("PRAGMA journal_mode = WAL", [], |r| r.get(0))
        .map_err(StoreError::from_sqlite)?;
    if !mode.eq_ignore_ascii_case("wal") {
        return Err(StoreError::WalUnavailable(mode));
    }
    Ok(conn)
}

/// Open a read-only connection. `query_only` makes any accidental write fail.
pub(crate) fn open_reader(path: &Path, config: &StoreConfig) -> StoreResult<Connection> {
    let conn = Connection::open_with_flags(
        path,
        OpenFlags::SQLITE_OPEN_READ_WRITE | OpenFlags::SQLITE_OPEN_NO_MUTEX,
    )
    .map_err(StoreError::from_sqlite)?;
    apply_common(&conn, config)?;
    conn.execute_batch("PRAGMA query_only = ON")
        .map_err(StoreError::from_sqlite)?;
    Ok(conn)
}

fn apply_common(conn: &Connection, config: &StoreConfig) -> StoreResult<()> {
    conn.busy_timeout(config.busy_timeout)
        .map_err(StoreError::from_sqlite)?;
    // fullfsync: on macOS a plain fsync only reaches the drive's cache;
    // F_FULLFSYNC is needed for real durability. No effect elsewhere.
    let sql = format!(
        "PRAGMA synchronous = {};
         PRAGMA foreign_keys = ON;
         PRAGMA fullfsync = ON;
         PRAGMA checkpoint_fullfsync = ON;",
        config.synchronous.pragma_value()
    );
    conn.execute_batch(&sql).map_err(StoreError::from_sqlite)?;
    Ok(())
}

pub(crate) fn warnings_for(config: &StoreConfig) -> Vec<OpenWarning> {
    let mut w = Vec::new();
    if config.synchronous == Synchronous::Normal {
        w.push(OpenWarning::SynchronousNormal);
    }
    w
}
