//! The public [`Store`] handle.

use std::panic::{AssertUnwindSafe, catch_unwind, resume_unwind};
use std::path::{Path, PathBuf};
use std::sync::mpsc::{SyncSender, sync_channel};
use std::sync::{Arc, Mutex};
use std::thread::JoinHandle;

use rusqlite::Connection;

use crate::config::StoreConfig;
use crate::error::{StoreError, StoreResult};
use crate::open::{self, OpenWarning};
use crate::schema;
use crate::writer::{AtomicStats, Job, TypedJob, WriterStats, run_writer};

/// Queue depth between callers and the writer thread. Bounded so a flood of
/// writers applies back-pressure instead of growing memory without limit.
const WRITE_QUEUE_DEPTH: usize = 4096;

/// An open engine database. Cheap to share behind an `Arc`; all methods take
/// `&self` and are safe to call from many threads.
pub struct Store {
    path: PathBuf,
    config: StoreConfig,
    warnings: Vec<OpenWarning>,
    sender: Option<SyncSender<Box<dyn Job>>>,
    writer: Option<JoinHandle<()>>,
    readers: Mutex<Vec<Connection>>,
    stats: Arc<AtomicStats>,
}

impl std::fmt::Debug for Store {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Store")
            .field("path", &self.path)
            .field("warnings", &self.warnings)
            .finish_non_exhaustive()
    }
}

impl Store {
    /// Open (creating if needed) the database described by `config`.
    ///
    /// Refuses network file systems and foreign or too-new databases.
    /// Non-fatal weakenings of the guarantees are returned by
    /// [`Store::warnings`] and must be shown to the user.
    pub fn open(config: StoreConfig) -> StoreResult<Self> {
        let path = open::prepare_file(&config)?;
        let conn = open::open_writer(&path, &config)?;
        schema::migrate(&conn, &path)?;

        let stats = Arc::new(AtomicStats::default());
        let (sender, receiver) = sync_channel::<Box<dyn Job>>(WRITE_QUEUE_DEPTH);
        let max_batch = config.max_batch;
        let thread_stats = Arc::clone(&stats);
        let writer = std::thread::Builder::new()
            .name("belaydb-writer".into())
            .spawn(move || run_writer(conn, receiver, max_batch, thread_stats))
            .map_err(|source| StoreError::Io {
                path: path.clone(),
                source,
            })?;

        Ok(Self {
            warnings: open::warnings_for(&config),
            path,
            config,
            sender: Some(sender),
            writer: Some(writer),
            readers: Mutex::new(Vec::new()),
            stats,
        })
    }

    /// Run `f` on the writer thread inside a transaction.
    ///
    /// Returns only after the transaction holding `f`'s changes has
    /// committed (and, with `synchronous=FULL`, been fsynced). If `f`
    /// returns an error or panics, its changes are rolled back and other
    /// writes grouped with it are unaffected.
    ///
    /// `f` must not run `BEGIN`, `COMMIT` or `ROLLBACK` itself. Savepoints
    /// are fine.
    pub fn write<R, F>(&self, f: F) -> StoreResult<R>
    where
        R: Send + 'static,
        F: FnOnce(&Connection) -> StoreResult<R> + Send + 'static,
    {
        self.write_with(f)
    }

    /// Like [`Store::write`], but `f` may fail with the caller's own error
    /// type. Any `Err` (including one converted from a storage failure)
    /// rolls back `f`'s changes, exactly as with [`Store::write`].
    pub fn write_with<R, E, F>(&self, f: F) -> Result<R, E>
    where
        R: Send + 'static,
        E: From<StoreError> + Send + 'static,
        F: FnOnce(&Connection) -> Result<R, E> + Send + 'static,
    {
        let sender = self
            .sender
            .as_ref()
            .ok_or_else(|| E::from(StoreError::WriterStopped))?;
        let (reply_tx, reply_rx) = sync_channel(1);
        sender
            .send(Box::new(TypedJob::<R, E, F>::new(f, reply_tx)))
            .map_err(|_| E::from(StoreError::WriterStopped))?;
        reply_rx
            .recv()
            .map_err(|_| E::from(StoreError::WriterStopped))?
    }

    /// Run `f` on a read-only connection inside a read transaction, so all
    /// its queries see one consistent snapshot. Runs on the calling thread
    /// and does not wait for the writer.
    pub fn read<R, F>(&self, f: F) -> StoreResult<R>
    where
        F: FnOnce(&Connection) -> StoreResult<R>,
    {
        let conn = match self.lock_readers().pop() {
            Some(c) => c,
            None => open::open_reader(&self.path, &self.config)?,
        };
        conn.execute_batch("BEGIN")
            .map_err(StoreError::from_sqlite)?;
        let outcome = catch_unwind(AssertUnwindSafe(|| f(&conn)));
        // Read-only: ending with ROLLBACK is always correct and releases the
        // snapshot so WAL checkpoints are not held back.
        let ended = conn.execute_batch("ROLLBACK");
        match outcome {
            Ok(result) => {
                if ended.is_ok() {
                    let mut pool = self.lock_readers();
                    if pool.len() < self.config.max_readers {
                        pool.push(conn);
                    }
                }
                result
            }
            // Connection is dropped, never reused after a panic.
            Err(panic) => resume_unwind(panic),
        }
    }

    /// Warnings about weakened guarantees from the configuration.
    pub fn warnings(&self) -> &[OpenWarning] {
        &self.warnings
    }

    /// Absolute path of the database file.
    pub fn path(&self) -> &Path {
        &self.path
    }

    /// Group-commit counters.
    pub fn stats(&self) -> WriterStats {
        self.stats.snapshot()
    }

    /// Version of the bundled SQLite library.
    pub fn sqlite_version() -> &'static str {
        rusqlite::version()
    }

    fn lock_readers(&self) -> std::sync::MutexGuard<'_, Vec<Connection>> {
        // The pool holds only idle connections; a panic elsewhere cannot
        // leave it inconsistent.
        self.readers.lock().unwrap_or_else(|e| e.into_inner())
    }
}

impl Drop for Store {
    /// Stops accepting writes, lets the writer finish what is queued, and
    /// waits for it, so every acknowledged write is committed before the
    /// store is gone.
    fn drop(&mut self) {
        drop(self.sender.take());
        if let Some(handle) = self.writer.take() {
            let _ = handle.join();
        }
    }
}
