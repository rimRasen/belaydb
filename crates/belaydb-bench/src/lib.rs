//! Shared fixtures for the storage benchmarks in `benches/storage.rs`.
//!
//! Every benchmark writes what the engine will really write most often: one
//! `steps` checkpoint row per write, with a 1 KiB payload, under one parent
//! `workflows` row that is created once when the database is opened.
//!
//! The method and the latest results are in `bench/README.md` at the
//! repository root.

use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicI64, Ordering};

use belaydb_storage::rusqlite::params;
use belaydb_storage::{Store, StoreConfig, StoreError, StoreResult, Synchronous};

/// Size of each step payload in bytes.
pub const PAYLOAD_LEN: usize = 1024;

/// Id of the single parent workflow every step row belongs to.
pub const WORKFLOW_ID: &str = "bench-workflow";

/// Deterministic pseudo-random bytes (splitmix64). Random rather than
/// zeros so that nothing on the path (SQLite, the file system, a
/// compressing SSD controller) can make the payload artificially cheap.
/// Seeded, not OS randomness, so runs write identical data.
pub fn payload(seed: u64, len: usize) -> Vec<u8> {
    let mut state = seed;
    let mut out = Vec::with_capacity(len + 8);
    while out.len() < len {
        state = state.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = state;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^= z >> 31;
        out.extend_from_slice(&z.to_le_bytes());
    }
    out.truncate(len);
    out
}

/// A fresh database in its own temporary directory, ready for step writes.
///
/// Field order matters: the store is dropped (writer thread joined, files
/// closed) before the temporary directory is deleted, which Windows needs.
pub struct BenchDb {
    store: Store,
    next_idx: AtomicI64,
    payload: Arc<[u8]>,
    _dir: tempfile::TempDir,
}

impl BenchDb {
    /// Create a new database with the given durability and batch limit and
    /// insert the parent workflow row.
    pub fn open(synchronous: Synchronous, max_batch: usize) -> StoreResult<Self> {
        let dir = tempfile::Builder::new()
            .prefix("belaydb-bench-")
            .tempdir()
            .map_err(|source| StoreError::Io {
                path: PathBuf::from("<temp dir>"),
                source,
            })?;
        let mut config = StoreConfig::new(dir.path().join("bench.db"));
        config.synchronous = synchronous;
        config.max_batch = max_batch;
        let store = Store::open(config)?;
        store.write(|conn| {
            conn.execute(
                "INSERT INTO workflows (id, name, status, created_at_ms, updated_at_ms)
                 VALUES (?1, 'bench', 'pending', 0, 0)",
                params![WORKFLOW_ID],
            )?;
            Ok(())
        })?;
        Ok(Self {
            store,
            next_idx: AtomicI64::new(0),
            payload: payload(0x5EED, PAYLOAD_LEN).into(),
            _dir: dir,
        })
    }

    /// Insert one checkpoint row and wait until it is committed (and, with
    /// `synchronous=FULL`, fsynced). Safe to call from many threads.
    pub fn write_step(&self) -> StoreResult<()> {
        // A unique index per write, so every write is an INSERT of a new
        // row, as in real step checkpointing, never an update.
        let idx = self.next_idx.fetch_add(1, Ordering::Relaxed);
        let payload = Arc::clone(&self.payload);
        self.store.write(move |conn| {
            let mut stmt = conn.prepare_cached(
                "INSERT INTO steps
                     (workflow_id, branch, idx, name, outcome, payload, encoding, attempts,
                      finished_at_ms)
                 VALUES (?1, '', ?2, 'step', 'ok', ?3, 'raw', 1, ?2)",
            )?;
            stmt.execute(params![WORKFLOW_ID, idx, &payload[..]])?;
            Ok(())
        })
    }

    /// The underlying store, for its group-commit counters.
    pub fn store(&self) -> &Store {
        &self.store
    }

    /// Number of step rows committed so far.
    pub fn step_count(&self) -> StoreResult<i64> {
        self.store
            .read(|conn| Ok(conn.query_row("SELECT count(*) FROM steps", [], |r| r.get(0))?))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn payload_is_deterministic_and_sized() {
        assert_eq!(payload(1, PAYLOAD_LEN), payload(1, PAYLOAD_LEN));
        assert_ne!(payload(1, PAYLOAD_LEN), payload(2, PAYLOAD_LEN));
        assert_eq!(payload(1, 1000).len(), 1000);
    }

    /// The fixture really writes what the benchmarks claim to measure.
    #[test]
    fn write_step_inserts_rows_from_many_threads() -> StoreResult<()> {
        let db = BenchDb::open(Synchronous::Normal, 256)?;
        std::thread::scope(|s| {
            let handles: Vec<_> = (0..4)
                .map(|_| s.spawn(|| (0..25).try_for_each(|_| db.write_step())))
                .collect();
            for h in handles {
                h.join().expect("writer thread panicked")?;
            }
            Ok::<_, StoreError>(())
        })?;
        assert_eq!(db.step_count()?, 100);
        let stats = db.store().stats();
        // 100 steps plus the parent workflow row.
        assert_eq!(stats.operations, 101);
        Ok(())
    }
}
