//! Store configuration.

use std::path::PathBuf;
use std::time::Duration;

/// SQLite `synchronous` setting. See spec/guarantees.md assumption A2.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Synchronous {
    /// fsync on every commit. Required for G1 and G3 under power loss.
    Full,
    /// fsync only at WAL checkpoints. Survives process crashes but may lose
    /// the last commits on power loss. Opening with this yields a warning.
    Normal,
}

impl Synchronous {
    pub(crate) fn pragma_value(self) -> i64 {
        match self {
            Synchronous::Full => 2,
            Synchronous::Normal => 1,
        }
    }
}

/// How to open a [`crate::Store`].
#[derive(Debug, Clone)]
pub struct StoreConfig {
    /// Path of the database file. Created if missing.
    pub path: PathBuf,
    /// Durability level. Default [`Synchronous::Full`].
    pub synchronous: Synchronous,
    /// How long a connection waits for a lock held by another process
    /// before failing with [`crate::StoreError::Busy`].
    pub busy_timeout: Duration,
    /// Most write operations grouped into one transaction.
    pub max_batch: usize,
    /// Most read-only connections kept open for reuse.
    pub max_readers: usize,
    /// Size of the `-wal` file above which the writer checkpoints it and cuts
    /// it back to zero. SQLite checkpoints on its own every 1000 pages but
    /// never shrinks the file, and can fall behind when readers overlap.
    pub max_wal_bytes: u64,
    /// Open only a database that already exists at exactly this build's schema
    /// version; never create or upgrade one. For tools that look at another
    /// application's data: a mistyped path must not leave a new file behind,
    /// and an upgrade would break the workers of an older version that may be
    /// running on the file.
    pub must_exist: bool,
}

impl StoreConfig {
    /// Defaults for the given path: `synchronous=FULL`, 5 s busy timeout,
    /// batches of up to 256 writes, 4 pooled readers, 64 MiB of WAL.
    pub fn new(path: impl Into<PathBuf>) -> Self {
        Self {
            path: path.into(),
            synchronous: Synchronous::Full,
            busy_timeout: Duration::from_secs(5),
            max_batch: 256,
            max_readers: 4,
            max_wal_bytes: 64 * 1024 * 1024,
            must_exist: false,
        }
    }
}
