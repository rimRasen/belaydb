//! The single writer thread and group commit.
//!
//! SQLite allows one writer at a time. Instead of many threads fighting over
//! the lock, one thread owns the write connection and callers send it
//! operations. The thread takes every operation already queued (up to
//! `max_batch`), runs them in ONE transaction, commits once, and only then
//! answers each caller. One fsync is shared by the whole batch: that is the
//! throughput win, and nobody is told "done" before their data is durable.
//!
//! Isolation inside a batch: each operation runs inside its own SAVEPOINT.
//! If it fails or panics, only its own changes are rolled back and the rest
//! of the batch still commits.
//!
//! Batching uses no timers: the thread never waits to collect more work, it
//! only takes what is already queued. So an idle system adds no latency, and
//! the writer needs no clock (CLAUDE.md determinism rule).

use std::panic::{AssertUnwindSafe, catch_unwind};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::mpsc::{Receiver, SyncSender, TryRecvError};
use std::time::Duration;

use rusqlite::Connection;
use rusqlite::config::DbConfig;

use crate::config::StoreConfig;
use crate::error::StoreError;
use crate::presence::Attached;
use crate::wal_guard::WalGuard;

/// Counters for observing group commit. Snapshot via [`crate::Store::stats`].
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct WriterStats {
    /// Transactions attempted.
    pub batches: u64,
    /// Operations executed (successful or not).
    pub operations: u64,
    /// Largest number of operations in one transaction.
    pub largest_batch: u64,
    /// Transactions that failed to begin or commit.
    pub failed_batches: u64,
    /// Times the WAL passed its limit and was cut back to zero.
    pub wal_truncations: u64,
}

#[derive(Debug, Default)]
pub(crate) struct AtomicStats {
    batches: AtomicU64,
    operations: AtomicU64,
    largest_batch: AtomicU64,
    failed_batches: AtomicU64,
    wal_truncations: AtomicU64,
}

impl AtomicStats {
    pub(crate) fn snapshot(&self) -> WriterStats {
        WriterStats {
            batches: self.batches.load(Ordering::Relaxed),
            operations: self.operations.load(Ordering::Relaxed),
            largest_batch: self.largest_batch.load(Ordering::Relaxed),
            failed_batches: self.failed_batches.load(Ordering::Relaxed),
            wal_truncations: self.wal_truncations.load(Ordering::Relaxed),
        }
    }
}

/// Outcome of running one operation inside the batch transaction.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum RunStatus {
    /// Operation finished (successfully or with its own error, rolled back
    /// to its savepoint). The transaction is still usable.
    Done,
    /// The transaction is in an unknown state; the whole batch must abort.
    Poisoned,
}

/// A type-erased write operation.
pub(crate) trait Job: Send {
    fn run(&mut self, conn: &Connection) -> RunStatus;
    /// Whether it needs a transaction of its own (DECISIONS D165).
    fn alone(&self) -> bool;
    /// Deliver the final answer. `batch` is the commit outcome for the whole
    /// transaction; operations that did not succeed report their own error.
    fn finish(self: Box<Self>, batch: Result<(), &BatchFailure>);
}

/// Why a whole batch failed. Recreated per caller because SQLite errors are
/// not `Clone`.
#[derive(Debug)]
pub(crate) enum BatchFailure {
    Busy,
    Failed(String),
    /// The log is not ours any more; holds the database's path.
    WalReplaced(PathBuf),
    /// SQLite refused to commit because of the data: a deferred foreign key.
    /// Only user SQL has those, and it is alone in its batch.
    Rejected(String, i32),
}

impl BatchFailure {
    fn from_sqlite(e: &rusqlite::Error) -> Self {
        let busy = matches!(
            e.sqlite_error_code(),
            Some(rusqlite::ErrorCode::DatabaseBusy | rusqlite::ErrorCode::DatabaseLocked)
        );
        if busy {
            Self::Busy
        } else if let (Some(rusqlite::ErrorCode::ConstraintViolation), Some(sqlite)) =
            (e.sqlite_error_code(), e.sqlite_error())
        {
            Self::Rejected(e.to_string(), sqlite.extended_code.get())
        } else {
            Self::Failed(e.to_string())
        }
    }

    fn poisoned() -> Self {
        Self::Failed("transaction state became unknown during the batch; batch rolled back".into())
    }

    fn to_error(&self) -> StoreError {
        match self {
            Self::Busy => StoreError::Busy,
            Self::Failed(message) => StoreError::TransactionFailed(message.clone()),
            Self::Rejected(message, code) => StoreError::Sql {
                message: message.clone(),
                code: Some(*code),
            },
            Self::WalReplaced(path) => StoreError::WalReplaced { path: path.clone() },
        }
    }
}

pub(crate) struct TypedJob<R, E, F> {
    f: Option<F>,
    result: Option<Result<R, E>>,
    reply: SyncSender<Result<R, E>>,
    alone: bool,
}

impl<R, E, F> TypedJob<R, E, F> {
    pub(crate) fn new(f: F, reply: SyncSender<Result<R, E>>) -> Self {
        Self {
            f: Some(f),
            result: None,
            reply,
            alone: false,
        }
    }

    pub(crate) fn alone(mut self) -> Self {
        self.alone = true;
        self
    }
}

impl<R, E, F> Job for TypedJob<R, E, F>
where
    R: Send + 'static,
    E: From<StoreError> + Send + 'static,
    F: FnOnce(&Connection) -> Result<R, E> + Send + 'static,
{
    fn alone(&self) -> bool {
        self.alone
    }

    fn run(&mut self, conn: &Connection) -> RunStatus {
        let Some(f) = self.f.take() else {
            return RunStatus::Done;
        };
        if let Err(e) = conn.execute_batch("SAVEPOINT op") {
            self.result = Some(Err(E::from(StoreError::from_sqlite(e))));
            return RunStatus::Poisoned;
        }

        let outcome = catch_unwind(AssertUnwindSafe(|| f(conn)));

        // An operation must not end the surrounding transaction itself.
        if conn.is_autocommit() {
            self.result = Some(Err(match outcome {
                Ok(Err(e)) => e,
                _ => E::from(StoreError::TransactionFailed(
                    "a write operation ended the batch transaction itself".into(),
                )),
            }));
            return RunStatus::Poisoned;
        }

        let (keep, result) = match outcome {
            Ok(Ok(v)) => (true, Ok(v)),
            Ok(Err(e)) => (false, Err(e)),
            Err(panic) => (
                false,
                Err(E::from(StoreError::OperationPanicked(panic_message(
                    &panic,
                )))),
            ),
        };
        let end = if keep {
            "RELEASE op"
        } else {
            "ROLLBACK TO op; RELEASE op"
        };
        self.result = Some(result);
        match conn.execute_batch(end) {
            Ok(()) => RunStatus::Done,
            Err(_) => RunStatus::Poisoned,
        }
    }

    fn finish(self: Box<Self>, batch: Result<(), &BatchFailure>) {
        let answer = match (self.result, batch) {
            // Whatever the operation found out, it may have read old data.
            (_, Err(failure @ BatchFailure::WalReplaced(_))) => Err(E::from(failure.to_error())),
            // Our own error wins: our changes were rolled back regardless.
            (Some(Err(e)), _) => Err(e),
            (Some(Ok(v)), Ok(())) => Ok(v),
            (Some(Ok(_)) | None, Err(failure)) => Err(E::from(failure.to_error())),
            (None, Ok(())) => Err(E::from(StoreError::TransactionFailed(
                "operation was not executed".into(),
            ))),
        };
        // The caller may have given up waiting; nothing to do then.
        let _ = self.reply.send(answer);
    }
}

fn panic_message(panic: &Box<dyn std::any::Any + Send>) -> String {
    if let Some(s) = panic.downcast_ref::<&str>() {
        (*s).to_owned()
    } else if let Some(s) = panic.downcast_ref::<String>() {
        s.clone()
    } else {
        "non-string panic payload".to_owned()
    }
}

/// SQLite's extra files next to the database: `-wal` and `-shm`.
pub(crate) fn sidecar(db: &Path, suffix: &str) -> PathBuf {
    let mut name = db.as_os_str().to_owned();
    name.push(suffix);
    PathBuf::from(name)
}

pub(crate) fn wal_path(db: &Path) -> PathBuf {
    sidecar(db, "-wal")
}

pub(crate) fn file_size(path: &Path) -> u64 {
    std::fs::metadata(path).map(|m| m.len()).unwrap_or(0)
}

/// Keeps the WAL file from growing without limit.
pub(crate) struct WalLimit {
    path: PathBuf,
    max: u64,
    /// Size at which to act next.
    threshold: u64,
    busy_timeout: Duration,
}

impl WalLimit {
    /// How long a truncation may wait for readers. Writers queue up behind
    /// it, so it must be short; our own reads take milliseconds.
    const WAIT_FOR_READERS: Duration = Duration::from_millis(50);

    pub(crate) fn new(db: &Path, config: &StoreConfig) -> Self {
        let max = config.max_wal_bytes.max(1);
        Self {
            path: wal_path(db),
            max,
            threshold: max,
            busy_timeout: config.busy_timeout,
        }
    }

    /// Called after each batch, once its callers have their answers.
    fn enforce(&mut self, conn: &Connection, stats: &AtomicStats) {
        if file_size(&self.path) < self.threshold {
            return;
        }
        // Failure is harmless (the WAL stays, nothing is lost) and expected
        // while someone holds an old snapshot open.
        let _ = conn.busy_timeout(Self::WAIT_FOR_READERS);
        let blocked = conn.query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |r| {
            r.get::<_, i64>(0)
        });
        let _ = conn.busy_timeout(self.busy_timeout);
        if matches!(blocked, Ok(0)) {
            stats.wal_truncations.fetch_add(1, Ordering::Relaxed);
        }
        // If it could not be cut back, wait until it has grown by the limit
        // again, so a stuck reader does not slow down every batch.
        self.threshold = file_size(&self.path).saturating_add(self.max);
    }
}

/// Body of the writer thread. Returns when every sender is dropped.
pub(crate) fn run_writer(
    attached: Attached,
    rx: Receiver<Box<dyn Job>>,
    max_batch: usize,
    stats: Arc<AtomicStats>,
    mut wal: WalLimit,
    guard: Arc<WalGuard>,
) {
    let Some(conn) = attached.conn() else {
        return;
    };
    let max_batch = max_batch.max(1);
    // An operation that must be alone and came while a batch was collected.
    let mut held_back = None;
    while let Some(first) = held_back.take().or_else(|| rx.recv().ok()) {
        let alone = first.alone();
        let mut batch = vec![first];
        while !alone && batch.len() < max_batch {
            match rx.try_recv() {
                Ok(job) if job.alone() => {
                    held_back = Some(job);
                    break;
                }
                Ok(job) => batch.push(job),
                Err(TryRecvError::Empty | TryRecvError::Disconnected) => break,
            }
        }
        // Until after the truncation, which is no less in need of it.
        let _writing = attached.writing();
        run_batch(conn, batch, &stats, &guard);
        // An orphaned log must not be copied into the database: another
        // process may have written there since.
        if guard.check().is_ok() {
            wal.enforce(conn, &stats);
        }
    }
    if guard.check().is_err() {
        let _ = conn.set_db_config(DbConfig::SQLITE_DBCONFIG_NO_CKPT_ON_CLOSE, true);
    }
    // Dropping `attached` closes the connection; SQLite checkpoints the WAL on
    // the last close.
}

fn check_wal(guard: &WalGuard) -> Result<(), BatchFailure> {
    guard.check().map_err(|e| match e {
        StoreError::WalReplaced { path } => BatchFailure::WalReplaced(path),
        other => BatchFailure::Failed(other.to_string()),
    })
}

fn run_batch(
    conn: &Connection,
    mut batch: Vec<Box<dyn Job>>,
    stats: &AtomicStats,
    guard: &WalGuard,
) {
    let n = batch.len() as u64;
    stats.batches.fetch_add(1, Ordering::Relaxed);
    stats.largest_batch.fetch_max(n, Ordering::Relaxed);

    // Look at the log before writing: a commit may also move it into the
    // database, which must not happen to an orphaned one.
    //
    // IMMEDIATE: take the write lock now, so a busy database fails here,
    // before any operation runs, rather than at COMMIT.
    let begun = check_wal(guard).and_then(|()| {
        conn.execute_batch("BEGIN IMMEDIATE")
            .map_err(|e| BatchFailure::from_sqlite(&e))
    });
    if let Err(failure) = begun {
        stats.failed_batches.fetch_add(1, Ordering::Relaxed);
        for job in batch {
            job.finish(Err(&failure));
        }
        return;
    }

    let mut poisoned = false;
    for job in batch.iter_mut() {
        stats.operations.fetch_add(1, Ordering::Relaxed);
        if job.run(conn) == RunStatus::Poisoned {
            poisoned = true;
            break;
        }
    }

    let outcome = if poisoned {
        // Best effort: if the transaction already ended, ROLLBACK errors and
        // there is nothing left to undo.
        let _ = conn.execute_batch("ROLLBACK");
        Err(BatchFailure::poisoned())
    } else {
        match conn.execute_batch("COMMIT") {
            Ok(()) => Ok(()),
            Err(e) => {
                let failure = BatchFailure::from_sqlite(&e);
                // A failed COMMIT can leave the transaction open.
                if !conn.is_autocommit() {
                    let _ = conn.execute_batch("ROLLBACK");
                }
                Err(failure)
            }
        }
    };
    // And once more now, before anyone is told that it is saved. This also
    // replaces the confusing I/O error SQLite reports in that case.
    let outcome = check_wal(guard).and(outcome);
    if outcome.is_err() {
        stats.failed_batches.fetch_add(1, Ordering::Relaxed);
    }
    for job in batch {
        job.finish(outcome.as_ref().map(|_| ()));
    }
}
