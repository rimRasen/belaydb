//! SQLite storage layer for the engine.
//!
//! Milestone M1 fills this in: schema and forward-only migrations, connection
//! pragmas (`journal_mode=WAL`, `synchronous=FULL`, `busy_timeout`), a single
//! writer thread with group commit, and reader connections. See PLAN.md Â§5.3.
