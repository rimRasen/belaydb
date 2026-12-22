//! Keeps another copy of SQLite in the same process from taking the database
//! for unused (assumption A7, DECISIONS D161).
//!
//! SQLite tells others "this file is in use" with POSIX locks. Those belong
//! to the process: a second copy in it, such as Python's `sqlite3` module,
//! doesn't see them, and when it closes the file the kernel drops them all.
//! It then does what only the first or the last user may do: it empties the
//! index of the log (`-shm`) when it opens the file, and deletes the log when
//! it closes it. That loses commits and can damage the database.
//!
//! Linux has a second kind, "open file description" locks. They conflict with
//! POSIX locks of the same process too, and only closing their own handle
//! drops them. So on Linux every open database also has such a read lock on
//! the two places SQLite looks at. They say nothing new to other processes:
//! our connections hold the same read locks there anyway.
//!
//! The kernel also drops SQLite's write lock when the other copy closes the
//! file, in the middle of a transaction if it happens then, and another
//! process could write at the same time. So belaydb's processes also exclude
//! each other with a lock of this kind around every write, on a byte that
//! SQLite doesn't use. SQLite's own locks are still taken: other programs
//! know only those.
//!
//! Elsewhere this does nothing. Windows doesn't have the problem; on macOS
//! only [`crate::wal_guard`] remains, which notices a deleted log afterwards.

use std::path::Path;
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

use rusqlite::Connection;

use crate::error::StoreResult;
use crate::wal_guard::{FileId, WalGuard, identity};

/// One database that this process has open.
struct InUse {
    id: FileId,
    /// A forked child inherits this list, but not the stores in it.
    pid: u32,
    stores: usize,
    /// Closing a handle on a file drops all POSIX locks of the process on it.
    /// So there is one pair for all stores, closed only after the last
    /// connection.
    #[cfg(target_os = "linux")]
    files: Arc<linux::Files>,
}

static IN_USE: Mutex<Vec<InUse>> = Mutex::new(Vec::new());

/// Held while a store opens or closes its writer connection. Otherwise a store
/// that closes last could close the handles while another one is just opening.
pub(crate) struct Opening(MutexGuard<'static, Vec<InUse>>);

pub(crate) fn begin() -> Opening {
    // Every change to the list is a single step; a panic can't leave it half
    // done.
    Opening(IN_USE.lock().unwrap_or_else(|e| e.into_inner()))
}

fn same(entry: &InUse, id: FileId) -> bool {
    entry.id == id && entry.pid == std::process::id()
}

impl Opening {
    /// Take the locks for `conn`, which must have read from `db` already, so
    /// that both files exist.
    pub(crate) fn attach(
        mut self,
        conn: Connection,
        db: &Path,
        guard: &Arc<WalGuard>,
        timeout: Duration,
    ) -> StoreResult<Attached> {
        let id = identity(db);
        #[cfg(target_os = "linux")]
        let mut files = None;
        if let Some(id) = id {
            let i = match self.0.iter().position(|e| same(e, id)) {
                Some(i) => i,
                None => {
                    self.0.push(InUse {
                        id,
                        pid: std::process::id(),
                        stores: 0,
                        #[cfg(target_os = "linux")]
                        files: Arc::new(
                            linux::Files::lock(db, timeout).inspect_err(|_| guard.close())?,
                        ),
                    });
                    self.0.len() - 1
                }
            };
            self.0[i].stores += 1;
            #[cfg(target_os = "linux")]
            {
                files = Some(Arc::clone(&self.0[i].files));
            }
        }
        Ok(Attached {
            conn: Some(conn),
            guard: Arc::clone(guard),
            id,
            timeout,
            #[cfg(target_os = "linux")]
            files,
        })
    }
}

/// The writer connection of a store, together with its share in the locks.
pub(crate) struct Attached {
    /// `None` only while being dropped.
    conn: Option<Connection>,
    guard: Arc<WalGuard>,
    id: Option<FileId>,
    timeout: Duration,
    /// Dropped after `conn`, see `InUse::files`.
    #[cfg(target_os = "linux")]
    files: Option<Arc<linux::Files>>,
}

/// While it lives, no other belaydb process writes to the database.
pub(crate) struct Writing<'a> {
    #[cfg(target_os = "linux")]
    _lock: Option<linux::WriteLock<'a>>,
    _attached: &'a Attached,
}

impl Attached {
    pub(crate) fn conn(&self) -> Option<&Connection> {
        self.conn.as_ref()
    }

    /// Wait for the other processes, at most as long as SQLite would.
    pub(crate) fn writing(&self) -> Writing<'_> {
        #[cfg(not(target_os = "linux"))]
        let _ = self.timeout;
        Writing {
            #[cfg(target_os = "linux")]
            _lock: self.files.as_ref().and_then(|f| f.write_lock(self.timeout)),
            _attached: self,
        }
    }
}

impl Drop for Attached {
    fn drop(&mut self) {
        let Opening(mut in_use) = begin();
        self.guard.close();
        let position = self
            .id
            .and_then(|id| in_use.iter().position(|e| same(e, id)));
        let last = position.and_then(|i| {
            in_use[i].stores -= 1;
            (in_use[i].stores == 0).then(|| in_use.remove(i))
        });
        // SQLite tidies up when the last connection closes: it copies the log
        // into the database and deletes it. Our lock would prevent that.
        #[cfg(target_os = "linux")]
        if let Some(entry) = &last {
            entry.files.unlock();
        }
        #[cfg(not(target_os = "linux"))]
        let _ = &last;
        drop(self.conn.take());
        // Only now `last` and `self.files` go, and with them the handles; see
        // `InUse::files`.
    }
}

// Real time is right here: this waits for other processes, as SQLite does
// inside. What the engine decides never depends on it.
#[allow(clippy::disallowed_methods)]
#[cfg(target_os = "linux")]
mod linux {
    use std::fs::File;
    use std::path::Path;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::{Mutex, MutexGuard, TryLockError};
    use std::time::{Duration, Instant};

    use nix::errno::Errno;
    use nix::fcntl::{FcntlArg, fcntl};
    use nix::libc;

    use crate::error::{StoreError, StoreResult};
    use crate::writer::sidecar;

    /// Start and length. The type is 32 bits wide on some systems.
    type Bytes = (libc::off_t, libc::off_t);

    /// Part of SQLite's file format: every connection holds a read lock on
    /// these bytes of the database while it is in WAL mode, and only one that
    /// can lock them exclusively may delete the log.
    const SHARED: Bytes = (0x4000_0000 + 2, 510);
    /// The "dead man's switch" in the `-shm` file (`UNIX_SHM_DMS`): while
    /// anyone holds a read lock on it, nobody empties the file.
    const IN_USE: Bytes = (128, 1);
    /// Ours, not SQLite's: just behind [`SHARED`]. SQLite never stores
    /// anything in this page.
    const WRITER: Bytes = (SHARED.0 + SHARED.1, 1);

    pub(crate) struct Files {
        db: File,
        shm: File,
        /// These locks belong to the handle, which all stores of this process
        /// share, so among themselves they need this one.
        writer: Mutex<()>,
        /// See [`Files::write_lock`].
        stuck: AtomicBool,
    }

    pub(crate) struct WriteLock<'a> {
        files: &'a Files,
        _in_process: MutexGuard<'a, ()>,
    }

    impl Drop for WriteLock<'_> {
        fn drop(&mut self) {
            // Before `_in_process`: fields are dropped after this.
            let _ = set(&self.files.db, libc::F_UNLCK, WRITER);
        }
    }

    impl Files {
        pub(super) fn lock(db: &Path, timeout: Duration) -> StoreResult<Self> {
            let open = |path: &Path| {
                File::open(path).map_err(|source| StoreError::Io {
                    path: path.to_owned(),
                    source,
                })
            };
            let files = Self {
                // A lock for writing needs a handle for writing.
                db: File::options()
                    .read(true)
                    .write(true)
                    .open(db)
                    .map_err(|source| StoreError::Io {
                        path: db.to_owned(),
                        source,
                    })?,
                shm: open(&sidecar(db, "-shm"))?,
                writer: Mutex::new(()),
                stuck: AtomicBool::new(false),
            };
            read_lock(&files.db, SHARED, timeout)?;
            read_lock(&files.shm, IN_USE, timeout)?;
            Ok(files)
        }

        /// `None` if it can't be had: then SQLite's own lock decides, which
        /// reports "busy" if someone really is writing.
        ///
        /// That matters when a process forks during a write and then dies: its
        /// child keeps the handle, and with it the lock, without writing. So
        /// after one wait in vain this only asks, until it works again.
        pub(super) fn write_lock(&self, timeout: Duration) -> Option<WriteLock<'_>> {
            let patience = if self.stuck.load(Ordering::Relaxed) {
                Duration::ZERO
            } else {
                timeout
            };
            let deadline = Instant::now() + patience;
            loop {
                let in_process = match self.writer.try_lock() {
                    Ok(guard) => Some(guard),
                    // It protects no data that a panic could leave half done.
                    Err(TryLockError::Poisoned(e)) => Some(e.into_inner()),
                    Err(TryLockError::WouldBlock) => None,
                };
                if let Some(guard) = in_process {
                    match set(&self.db, libc::F_WRLCK, WRITER) {
                        Ok(()) => {
                            self.stuck.store(false, Ordering::Relaxed);
                            return Some(WriteLock {
                                files: self,
                                _in_process: guard,
                            });
                        }
                        Err(Errno::EAGAIN | Errno::EACCES) => {}
                        Err(_) => return None, // no such locks here
                    }
                }
                if Instant::now() >= deadline {
                    self.stuck.store(true, Ordering::Relaxed);
                    return None;
                }
                std::thread::sleep(Duration::from_millis(1));
            }
        }

        pub(super) fn unlock(&self) {
            // Can't fail for a lock we hold; if it did, the log would only
            // stay behind.
            let _ = set(&self.db, libc::F_UNLCK, SHARED);
            let _ = set(&self.shm, libc::F_UNLCK, IN_USE);
        }
    }

    fn set(file: &File, kind: libc::c_int, (start, len): Bytes) -> nix::Result<()> {
        let lock = libc::flock {
            // The constants are 0 to 2; their type differs between C libraries.
            l_type: kind as libc::c_short,
            l_whence: libc::SEEK_SET as libc::c_short,
            l_start: start,
            l_len: len,
            l_pid: 0,
        };
        fcntl(file, FcntlArg::F_OFD_SETLK(&lock)).map(drop)
    }

    fn read_lock(file: &File, bytes: Bytes, timeout: Duration) -> StoreResult<()> {
        let deadline = Instant::now() + timeout;
        loop {
            match set(file, libc::F_RDLCK, bytes) {
                Ok(()) => return Ok(()),
                // The other copy is tidying up at this very moment.
                Err(Errno::EAGAIN | Errno::EACCES) if Instant::now() < deadline => {
                    std::thread::sleep(Duration::from_millis(1));
                }
                Err(Errno::EAGAIN | Errno::EACCES) => return Err(StoreError::Busy),
                // A file system or kernel without these locks. Not a reason
                // to refuse: `wal_guard` still watches.
                Err(_) => return Ok(()),
            }
        }
    }
}
