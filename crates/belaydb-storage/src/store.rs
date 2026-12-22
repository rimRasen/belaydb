//! The public [`Store`] handle.

use std::panic::{AssertUnwindSafe, catch_unwind, resume_unwind};
use std::path::{Path, PathBuf};
use std::sync::mpsc::{Receiver, SyncSender, sync_channel};
use std::sync::{Arc, Mutex};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use rusqlite::Connection;

use crate::config::StoreConfig;
use crate::error::{StoreError, StoreResult};
use crate::open::{self, OpenWarning};
use crate::presence::{self, Attached};
use crate::schema;
use crate::sql::{SqlParams, SqlResult, UserSql};
use crate::transaction::{Holders, Transaction};
use crate::wal_guard::WalGuard;
use crate::writer::{self, AtomicStats, Job, TypedJob, WalLimit, WriterStats, run_writer};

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
    readers: Mutex<Vec<Reader>>,
    stats: Arc<AtomicStats>,
    guard: Arc<WalGuard>,
    /// Switches the writer connection to user SQL.
    user_sql: UserSql,
    holders: Holders,
    /// Process that opened the store. See [`Store::check_process`].
    pid: u32,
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
        let (attached, guard, user_sql) = wait_while_busy(&config, || connect(&path, &config))?;

        let stats = Arc::new(AtomicStats::default());
        let (sender, receiver) = sync_channel::<Box<dyn Job>>(WRITE_QUEUE_DEPTH);
        let max_batch = config.max_batch;
        let thread_stats = Arc::clone(&stats);
        let wal = WalLimit::new(&path, &config);
        let writer_guard = Arc::clone(&guard);
        let writer = std::thread::Builder::new()
            .name("belaydb-writer".into())
            .spawn(move || {
                run_writer(
                    attached,
                    receiver,
                    max_batch,
                    thread_stats,
                    wal,
                    writer_guard,
                )
            })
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
            guard,
            user_sql,
            holders: Holders::default(),
            pid: std::process::id(),
        })
    }

    /// Fail in a forked child process.
    ///
    /// `fork` copies the memory but only the calling thread, so in the child
    /// there is no writer thread: a write would wait forever. The copied
    /// SQLite connections are not usable either: SQLite's file locks belong
    /// to the parent, and using them from both can corrupt the database.
    fn check_process(&self) -> StoreResult<()> {
        if std::process::id() == self.pid {
            Ok(())
        } else {
            Err(StoreError::Forked)
        }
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
        self.holders.check().map_err(E::from)?;
        self.submit(f, false)
            .map_err(E::from)?
            .recv()
            .map_err(|_| E::from(StoreError::WriterStopped))?
    }

    fn submit<R, E, F>(&self, f: F, alone: bool) -> StoreResult<Receiver<Result<R, E>>>
    where
        R: Send + 'static,
        E: From<StoreError> + Send + 'static,
        F: FnOnce(&Connection) -> Result<R, E> + Send + 'static,
    {
        self.check_process()?;
        let sender = self.sender.as_ref().ok_or(StoreError::WriterStopped)?;
        let (reply_tx, reply_rx) = sync_channel(1);
        let job = TypedJob::<R, E, F>::new(f, reply_tx);
        sender
            .send(Box::new(if alone { job.alone() } else { job }))
            .map_err(|_| StoreError::WriterStopped)?;
        Ok(reply_rx)
    }

    /// Open a write transaction for SQL that the user writes, after running
    /// `first` in it.
    ///
    /// Nothing else is written to the database until it ends, so the time
    /// that the caller spends between its statements is limited to `limit` in
    /// total. After that it is rolled back.
    pub fn transaction<E, F>(&self, limit: Duration, first: F) -> Result<Transaction<E>, E>
    where
        E: From<StoreError> + Send + 'static,
        F: FnOnce(&Connection) -> Result<(), E> + Send + 'static,
    {
        Transaction::begin(&self.holders, self.user_sql.clone(), limit, first, |f| {
            self.submit(f, true)
        })
    }

    /// Run one statement of the user that only reads.
    pub fn query(&self, sql: &str, params: &SqlParams) -> StoreResult<SqlResult> {
        self.read_with(|reader| reader.user_sql.run(&reader.conn, sql, params))
    }

    /// Run `f` on a read-only connection inside a read transaction, so all
    /// its queries see one consistent snapshot. Runs on the calling thread
    /// and does not wait for the writer.
    pub fn read<R, F>(&self, f: F) -> StoreResult<R>
    where
        F: FnOnce(&Connection) -> StoreResult<R>,
    {
        self.read_with(|reader| f(&reader.conn))
    }

    fn read_with<R, F>(&self, f: F) -> StoreResult<R>
    where
        F: FnOnce(&Reader) -> StoreResult<R>,
    {
        self.check_process()?;
        // Before, so that no new connection opens a file that isn't ours, and
        // after, because an answer or an error from a deleted log means
        // nothing.
        self.guard.check()?;
        let result = self.read_unchecked(f);
        self.guard.check()?;
        result
    }

    fn read_unchecked<R, F>(&self, f: F) -> StoreResult<R>
    where
        F: FnOnce(&Reader) -> StoreResult<R>,
    {
        let reader = match self.lock_readers().pop() {
            Some(c) => c,
            None => {
                let mut conn = open::open_reader(&self.path, &self.config)?;
                let user_sql = UserSql::install(&mut conn)?;
                Reader { conn, user_sql }
            }
        };
        let conn = &reader.conn;
        conn.execute_batch("BEGIN")
            .map_err(StoreError::from_sqlite)?;
        let outcome = catch_unwind(AssertUnwindSafe(|| f(&reader)));
        // Read-only: ending with ROLLBACK is always correct and releases the
        // snapshot so WAL checkpoints are not held back.
        let ended = conn.execute_batch("ROLLBACK");
        match outcome {
            Ok(result) => {
                if ended.is_ok() {
                    let mut pool = self.lock_readers();
                    if pool.len() < self.config.max_readers {
                        pool.push(reader);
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

    /// Current size of the `-wal` file in bytes (0 if there is none). A value
    /// that stays far above [`StoreConfig::max_wal_bytes`] means a reader,
    /// perhaps in another program, keeps a transaction open.
    pub fn wal_bytes(&self) -> u64 {
        writer::file_size(&writer::wal_path(&self.path))
    }

    /// Version of the bundled SQLite library.
    pub fn sqlite_version() -> &'static str {
        rusqlite::version()
    }

    fn lock_readers(&self) -> std::sync::MutexGuard<'_, Vec<Reader>> {
        // The pool holds only idle connections; a panic elsewhere cannot
        // leave it inconsistent.
        self.readers.lock().unwrap_or_else(|e| e.into_inner())
    }
}

struct Reader {
    conn: Connection,
    user_sql: UserSql,
}

/// Open the writer connection and bring the schema up to date.
fn connect(path: &Path, config: &StoreConfig) -> StoreResult<(Attached, Arc<WalGuard>, UserSql)> {
    let opening = presence::begin();
    WalGuard::check_others(path)?;
    let mut conn = open::open_writer(path, config)?;
    let user_sql = UserSql::install(&mut conn)?;
    // Reading makes SQLite open the log and its index.
    conn.query_row("SELECT count(*) FROM sqlite_schema", [], |_| Ok(()))
        .map_err(StoreError::from_sqlite)?;
    let guard = WalGuard::new(path)?;
    let attached = opening.attach(conn, path, &guard, config.busy_timeout)?;
    // The log could have been deleted until the locks were in place.
    guard.check()?;
    if let Some(conn) = attached.conn()
        && !config.must_exist
    {
        let _writing = attached.writing();
        schema::migrate(conn, path)?;
    }
    Ok((attached, guard, user_sql))
}

/// SQLite doesn't always wait out the busy timeout: where waiting could be a
/// deadlock, it fails at once. Switching a new file to WAL is such a case, so
/// of several processes that create one database together some would fail.
/// Starting over is safe, because nothing was handed out yet and migrations
/// are transactions.
// Real time is right here: this waits for other processes, as SQLite does
// inside.
#[allow(clippy::disallowed_methods)]
fn wait_while_busy<T>(
    config: &StoreConfig,
    mut open: impl FnMut() -> StoreResult<T>,
) -> StoreResult<T> {
    let deadline = Instant::now() + config.busy_timeout;
    loop {
        match open() {
            Err(StoreError::Busy) if Instant::now() < deadline => {
                std::thread::sleep(Duration::from_millis(2));
            }
            done => return done,
        }
    }
}

impl Drop for Store {
    /// Stops accepting writes, lets the writer finish what is queued, and
    /// waits for it, so every acknowledged write is committed before the
    /// store is gone.
    fn drop(&mut self) {
        if self.check_process().is_err() {
            // Forked child: there is no writer thread to wait for, and closing
            // the parent's connections could checkpoint under its feet. Leak
            // them; the parent still owns the real ones.
            std::mem::forget(self.sender.take());
            std::mem::forget(self.writer.take());
            if let Ok(readers) = self.readers.get_mut() {
                std::mem::forget(std::mem::take(readers));
            }
            return;
        }
        // Readers first. The last connection to close copies the log into the
        // database, and only the writer knows not to do that with a log that
        // was deleted (see `wal_guard`).
        self.lock_readers().clear();
        drop(self.sender.take());
        if let Some(handle) = self.writer.take() {
            let _ = handle.join();
        }
    }
}
