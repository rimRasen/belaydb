//! Storage errors.

use std::path::PathBuf;

/// Result alias for storage operations.
pub type StoreResult<T> = Result<T, StoreError>;

/// Everything that can go wrong in the storage layer.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum StoreError {
    /// An error reported by SQLite.
    #[error("sqlite: {0}")]
    Sqlite(#[from] rusqlite::Error),

    /// A statement of the user failed, or was refused. Not a failure of the
    /// database.
    #[error("{message}")]
    Sql {
        /// What SQLite, or belaydb, says about it.
        message: String,
        /// SQLite's extended error code, if it comes from SQLite.
        code: Option<i32>,
    },

    /// User code held a [`crate::Transaction`] open for too long.
    #[error(
        "the transaction was rolled back: the code between its statements took more than {limit:?} \
         in total, and nothing else can be written to the database meanwhile"
    )]
    TransactionTooLong {
        /// The limit.
        limit: std::time::Duration,
    },

    /// The [`crate::Transaction`] has already ended.
    #[error("the transaction has already ended")]
    TransactionOver,

    /// A write by a thread that has a [`crate::Transaction`] open. It would
    /// wait for itself.
    #[error("not possible while this thread has a transaction open: it would wait for itself")]
    InsideTransaction,

    /// Another process held the database lock for longer than the busy
    /// timeout. Safe to retry.
    #[error("database is busy (locked by another connection beyond the busy timeout)")]
    Busy,

    /// A file-system error outside SQLite (creating the file, permissions).
    #[error("i/o error on {path}: {source}")]
    Io {
        /// The path involved.
        path: PathBuf,
        /// The underlying error.
        source: std::io::Error,
    },

    /// The file is on a file system where SQLite locking or fsync cannot be
    /// trusted (G11, assumption A3).
    #[error("refusing to open {path}: {reason}")]
    UnsupportedLocation {
        /// The path that was refused.
        path: PathBuf,
        /// Why it was refused.
        reason: String,
    },

    /// [`crate::backup`] would not write there. Nothing was changed.
    #[error("not writing the backup to {path}: {reason}")]
    BackupTarget {
        /// Where the backup should have gone.
        path: PathBuf,
        /// Why not.
        reason: &'static str,
    },

    /// The copy that [`crate::backup`] made failed SQLite's check, so the
    /// database itself is most likely damaged. The copy was thrown away.
    #[error("the copy is damaged, so the database probably is, too: {found}")]
    DamagedBackup {
        /// What SQLite found.
        found: String,
    },

    /// The file is a SQLite database that belongs to some other application.
    #[error(
        "{path} is a SQLite database that was not created by this engine (application_id {found:#x})"
    )]
    ForeignDatabase {
        /// The path that was refused.
        path: PathBuf,
        /// The application_id found in the file (0 when unset).
        found: i64,
    },

    /// The database was written by a newer engine version.
    #[error(
        "database schema version {found} is newer than this engine supports ({supported}); upgrade the engine"
    )]
    SchemaTooNew {
        /// Version found in the file.
        found: i64,
        /// Newest version this build understands.
        supported: i64,
    },

    /// There is no file at the path, and [`crate::StoreConfig::must_exist`]
    /// is set.
    #[error("no database at {path}")]
    NoDatabase {
        /// The path that was tried.
        path: PathBuf,
    },

    /// The database needs an upgrade, and
    /// [`crate::StoreConfig::must_exist`] forbids it.
    #[error(
        "database schema version {found} is older than this build needs ({needed}); an application using a newer version upgrades it when it opens it"
    )]
    SchemaTooOld {
        /// Version found in the file.
        found: i64,
        /// The version this build works with.
        needed: i64,
    },

    /// SQLite refused to switch to WAL mode.
    #[error("could not enable WAL journal mode (got {0:?})")]
    WalUnavailable(String),

    /// The batch transaction this write belonged to failed to begin or
    /// commit, so the write did not happen.
    #[error("write transaction failed: {0}")]
    TransactionFailed(String),

    /// The writer thread has stopped (store closed, or a fatal error).
    #[error("the writer thread has stopped")]
    WriterStopped,

    /// A write operation panicked. Its changes were rolled back; other
    /// operations in the same batch were unaffected.
    #[error("write operation panicked: {0}")]
    OperationPanicked(String),

    /// This process is a fork of the one that opened the store.
    #[error(
        "the store was opened before this process was forked; open it again in the child process"
    )]
    Forked,

    /// The write-ahead log was deleted or replaced while the store had it
    /// open. Whatever was being written may be lost. Every call on this store
    /// fails from then on.
    #[error(
        "the write-ahead log of {path} was deleted or replaced while belaydb had it open; the last \
         change may be lost. Usual cause: another copy of SQLite in this process, such as Python's \
         sqlite3 module, opened the file. Close every belaydb handle on it, or restart the process, \
         then open it again"
    )]
    WalReplaced {
        /// The database whose log it is.
        path: PathBuf,
    },
}

impl StoreError {
    /// Map a rusqlite error, turning lock contention into [`StoreError::Busy`].
    pub(crate) fn from_sqlite(e: rusqlite::Error) -> Self {
        match e.sqlite_error_code() {
            Some(rusqlite::ErrorCode::DatabaseBusy | rusqlite::ErrorCode::DatabaseLocked) => {
                StoreError::Busy
            }
            _ => StoreError::Sqlite(e),
        }
    }

    /// Whether retrying the same operation later may succeed.
    pub fn is_retryable(&self) -> bool {
        matches!(self, StoreError::Busy)
    }
}
