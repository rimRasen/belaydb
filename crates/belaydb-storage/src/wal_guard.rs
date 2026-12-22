//! Notices that the `-wal` file was deleted or replaced under an open store.
//!
//! On Unix, file locks belong to the process. A second copy of SQLite in the
//! same process (Python's `sqlite3` module, for example) doesn't see ours,
//! takes itself for the last user of the file, and deletes the `-wal` when it
//! closes. Our connections keep writing to the deleted file: commits still
//! succeed, but nobody finds them after a crash. So the file's identity is
//! compared before anything is acknowledged. Assumption A7, DECISIONS D161.
//!
//! While our writer connection is open, SQLite itself never deletes the file,
//! and truncating it keeps its identity, so any change means trouble. The
//! inode number can't be given to a new file either while we hold the old one
//! open.
//!
//! On Linux [`crate::presence`] prevents all this; the check stays for
//! whatever else may delete the file.
//!
//! On Windows an open file can't be deleted and locks belong to the handle:
//! there [`identity`] knows nothing and the check always passes.

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, Weak};

use crate::error::{StoreError, StoreResult};
use crate::writer::wal_path;

/// Device and inode number.
pub(crate) type FileId = (u64, u64);

#[cfg(unix)]
pub(crate) fn identity(path: &Path) -> Option<FileId> {
    use std::os::unix::fs::MetadataExt;
    // `stat`, never open and close: closing any handle on the database would
    // itself drop this process's locks.
    std::fs::metadata(path).ok().map(|m| (m.dev(), m.ino()))
}

#[cfg(not(unix))]
pub(crate) fn identity(_path: &Path) -> Option<FileId> {
    None
}

/// The guards of all stores open in this process.
static OPEN: Mutex<Vec<Weak<WalGuard>>> = Mutex::new(Vec::new());

fn open_guards() -> MutexGuard<'static, Vec<Weak<WalGuard>>> {
    // A list of weak pointers is valid whatever panicked.
    OPEN.lock().unwrap_or_else(|e| e.into_inner())
}

#[derive(Debug)]
pub(crate) struct WalGuard {
    db: PathBuf,
    db_id: Option<FileId>,
    wal: PathBuf,
    wal_id: Option<FileId>,
    /// Once true, true for ever: the file coming back would not bring back
    /// what was written in between.
    replaced: AtomicBool,
    /// See [`WalGuard::close`].
    closed: AtomicBool,
    /// A forked child inherits the list of guards, but not the stores.
    pid: u32,
}

impl WalGuard {
    /// Refuse to open `db` while a store of this process still uses its
    /// deleted log. SQLite shares the index of the log (`-shm`) between all
    /// connections of a process, so a new connection would use the old index
    /// with the new log.
    pub(crate) fn check_others(db: &Path) -> StoreResult<()> {
        let Some(id) = identity(db) else {
            return Ok(());
        };
        let others: Vec<_> = {
            let mut open = open_guards();
            open.retain(|g| g.strong_count() > 0);
            open.iter()
                .filter_map(Weak::upgrade)
                .filter(|g| !g.closed.load(Ordering::Acquire))
                .collect()
        };
        others
            .iter()
            .filter(|g| g.db_id == Some(id) && g.pid == std::process::id())
            .try_for_each(|g| g.check())
    }

    /// Remember the `-wal` file as it is now. The writer connection must have
    /// it open already.
    pub(crate) fn new(db: &Path) -> StoreResult<Arc<Self>> {
        let wal = wal_path(db);
        let guard = Arc::new(Self {
            db: db.to_owned(),
            db_id: identity(db),
            wal_id: identity(&wal),
            wal,
            replaced: AtomicBool::new(false),
            closed: AtomicBool::new(false),
            pid: std::process::id(),
        });
        if cfg!(unix) && guard.wal_id.is_none() {
            // Deleted between opening it and now.
            return Err(guard.error());
        }
        open_guards().push(Arc::downgrade(&guard));
        Ok(guard)
    }

    /// The store closes its writer connection, and SQLite may now delete the
    /// file itself. To be called under the lock of [`crate::presence::begin`],
    /// which whoever opens a store holds too: otherwise a store that is just
    /// being opened would take that for damage.
    pub(crate) fn close(&self) {
        self.closed.store(true, Ordering::Release);
    }

    /// Fails if the file is no longer the one that was opened.
    pub(crate) fn check(&self) -> StoreResult<()> {
        if self.wal_id.is_some()
            && !self.replaced.load(Ordering::Acquire)
            && identity(&self.wal) != self.wal_id
        {
            self.replaced.store(true, Ordering::Release);
        }
        if self.replaced.load(Ordering::Acquire) {
            Err(self.error())
        } else {
            Ok(())
        }
    }

    fn error(&self) -> StoreError {
        StoreError::WalReplaced {
            path: self.db.clone(),
        }
    }
}
