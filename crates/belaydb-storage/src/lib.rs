//! SQLite storage layer for the engine.
//!
//! - [`Store::open`] creates or opens the database file, refuses unsafe
//!   locations (G11), applies connection pragmas and runs migrations.
//! - [`Store::write`] runs a closure on the single writer thread. Concurrent
//!   writes are grouped into one transaction (group commit) and every caller
//!   is answered only after that transaction is durably committed.
//! - [`Store::transaction`] opens a transaction for SQL that the user writes.
//! - [`Store::read`] runs a closure on a pooled read-only connection.
//! - [`backup`] writes a complete copy of a database that may be in use.
//!
//! Design notes are in PLAN.md §5.3 and §5.7 and DECISIONS.md.

mod backup;
mod config;
mod error;
mod location;
mod open;
mod presence;
mod schema;
mod sql;
mod store;
mod transaction;
mod wal_guard;
mod writer;

pub use backup::backup;
pub use config::{StoreConfig, Synchronous};
pub use error::{StoreError, StoreResult};
pub use open::OpenWarning;
pub use schema::{APPLICATION_ID, SCHEMA_VERSION};
pub use sql::{SqlParams, SqlResult};
pub use store::Store;
pub use transaction::Transaction;
pub use writer::WriterStats;

/// Re-exported so callers of [`Store::read`] and [`Store::write`] name the
/// same `rusqlite` version the store uses.
pub use rusqlite;
