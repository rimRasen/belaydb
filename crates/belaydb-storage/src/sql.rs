//! SQL written by the user, on the engine's own connections (DECISIONS D164,
//! D167).
//!
//! The engine's tables, transactions and settings are out of its reach. An
//! SQLite authorizer enforces that while a statement is compiled, so it also
//! covers what a statement does through triggers, views and foreign keys.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use rusqlite::hooks::{AuthAction, AuthContext, Authorization};
use rusqlite::types::Value;
use rusqlite::{Connection, ErrorCode};

use crate::error::{StoreError, StoreResult};

/// The engine's tables from before names were reserved. New ones start with
/// [`RESERVED_PREFIX`]; a test in `schema.rs` checks that.
pub(crate) const ENGINE_TABLES: [&str; 6] = [
    "workflows",
    "steps",
    "step_failures",
    "messages",
    "waits",
    "queues",
];

/// Start of every name that belongs to the engine.
pub(crate) const RESERVED_PREFIX: &str = "belaydb_";

/// PRAGMAs that only read. Full-text search needs `data_version`.
const HARMLESS_PRAGMAS: [&str; 9] = [
    "data_version",
    "table_info",
    "table_xinfo",
    "table_list",
    "index_list",
    "index_info",
    "index_xinfo",
    "foreign_key_list",
    "foreign_key_check",
];

/// Values for the parameters of a statement.
#[derive(Debug, Clone, PartialEq)]
pub enum SqlParams {
    /// For `?`, `?1`, in order.
    Positional(Vec<Value>),
    /// For `:name`, `@name`, `$name`; the names without that first character.
    Named(Vec<(String, Value)>),
}

/// What a statement returned.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct SqlResult {
    /// Names of the result columns. Empty if the statement returns no rows.
    pub columns: Vec<String>,
    /// All rows.
    pub rows: Vec<Vec<Value>>,
    /// Rows inserted, updated or deleted by the statement itself, without
    /// those changed by triggers and foreign keys.
    pub changed: u64,
    /// Row id of the last row inserted, if the statement changed anything.
    /// Of no use after anything but an `INSERT`.
    pub last_insert_rowid: Option<i64>,
}

/// Decides what a connection may do. Installed once when the connection is
/// opened, because that needs exclusive access, and switched on only while
/// user SQL runs.
#[derive(Debug, Clone, Default)]
pub(crate) struct UserSql(Arc<Shared>);

#[derive(Debug, Default)]
struct Shared {
    on: AtomicBool,
    /// Why the last statement was refused. SQLite only says "not authorized".
    refused: Mutex<Option<String>>,
}

impl Shared {
    fn set_refused(&self, reason: Option<String>) -> Option<String> {
        let mut refused = self.refused.lock().unwrap_or_else(|e| e.into_inner());
        std::mem::replace(&mut *refused, reason)
    }
}

impl UserSql {
    pub(crate) fn install(conn: &mut Connection) -> StoreResult<Self> {
        let this = Self::default();
        let shared = Arc::clone(&this.0);
        conn.authorizer(Some(move |ctx: AuthContext<'_>| {
            if !shared.on.load(Ordering::Relaxed) {
                return Authorization::Allow;
            }
            match refusal(&ctx) {
                None => Authorization::Allow,
                Some(reason) => {
                    shared.set_refused(Some(reason));
                    Authorization::Deny
                }
            }
        }))
        .map_err(StoreError::from_sqlite)?;
        Ok(this)
    }

    /// Run one statement and collect its rows.
    pub(crate) fn run(
        &self,
        conn: &Connection,
        sql: &str,
        params: &SqlParams,
    ) -> StoreResult<SqlResult> {
        /// Switches it off again, also after a panic.
        struct Off<'a>(&'a AtomicBool);
        impl Drop for Off<'_> {
            fn drop(&mut self) {
                self.0.store(false, Ordering::Relaxed);
            }
        }
        self.0.set_refused(None);
        self.0.on.store(true, Ordering::Relaxed);
        let _off = Off(&self.0.on);
        run(conn, sql, params).map_err(|e| self.explain(e))
    }

    /// Tell the user's mistakes from a failing database.
    fn explain(&self, e: Failure) -> StoreError {
        let e = match e {
            Failure::Params(message) => {
                return StoreError::Sql {
                    message,
                    code: None,
                };
            }
            Failure::Sqlite(e) => e,
        };
        if let Some(message) = self.0.set_refused(None) {
            return StoreError::Sql {
                message,
                code: Some(rusqlite::ffi::SQLITE_AUTH),
            };
        }
        match e.sqlite_error_code() {
            Some(
                ErrorCode::DatabaseBusy
                | ErrorCode::DatabaseLocked
                | ErrorCode::DiskFull
                | ErrorCode::SystemIoFailure
                | ErrorCode::DatabaseCorrupt
                | ErrorCode::NotADatabase
                | ErrorCode::CannotOpen
                | ErrorCode::OutOfMemory,
            ) => StoreError::from_sqlite(e),
            _ => StoreError::Sql {
                code: e.sqlite_error().map(|e| e.extended_code.get()),
                message: match e {
                    rusqlite::Error::MultipleStatement => {
                        "only one statement can be executed at a time".into()
                    }
                    rusqlite::Error::Empty => "the statement is empty".into(),
                    e => e.to_string(),
                },
            },
        }
    }
}

enum Failure {
    Params(String),
    Sqlite(rusqlite::Error),
}

impl From<rusqlite::Error> for Failure {
    fn from(e: rusqlite::Error) -> Self {
        Self::Sqlite(e)
    }
}

fn run(conn: &Connection, sql: &str, params: &SqlParams) -> Result<SqlResult, Failure> {
    let mut stmt = conn.prepare(sql)?;
    bind(&mut stmt, params)?;
    let columns: Vec<String> = stmt.column_names().map(str::to_owned).collect();
    let before = conn.total_changes();
    let mut rows = Vec::new();
    let mut found = stmt.raw_query();
    while let Some(row) = found.next()? {
        rows.push(
            (0..columns.len())
                .map(|i| row.get(i))
                .collect::<Result<_, _>>()?,
        );
    }
    drop(found);
    // `changes` keeps the count of an earlier statement if this one changes
    // nothing by its nature, such as a SELECT.
    let wrote = conn.total_changes() != before;
    Ok(SqlResult {
        columns,
        rows,
        changed: if wrote { conn.changes() } else { 0 },
        last_insert_rowid: wrote.then(|| conn.last_insert_rowid()),
    })
}

/// Strict on purpose: SQLite itself takes a forgotten parameter for NULL.
fn bind(stmt: &mut rusqlite::Statement<'_>, params: &SqlParams) -> Result<(), Failure> {
    let wanted = stmt.parameter_count();
    match params {
        SqlParams::Positional(values) => {
            if values.len() != wanted {
                return Err(Failure::Params(format!(
                    "the statement has {wanted} parameter(s), but {} value(s) were given",
                    values.len()
                )));
            }
            for (i, value) in values.iter().enumerate() {
                stmt.raw_bind_parameter(i + 1, value)?;
            }
        }
        SqlParams::Named(values) => {
            for i in 1..=wanted {
                let name = stmt.parameter_name(i).map(str::to_owned);
                let Some(name) = name.filter(|n| !n.starts_with('?')) else {
                    return Err(Failure::Params(
                        "the statement has a parameter without a name".into(),
                    ));
                };
                let Some((_, value)) = values.iter().find(|(n, _)| *n == name[1..]) else {
                    return Err(Failure::Params(format!("no value for parameter {name}")));
                };
                stmt.raw_bind_parameter(i, value)?;
            }
        }
    }
    Ok(())
}

fn is_engines(name: &str) -> bool {
    let name = name.to_ascii_lowercase();
    ENGINE_TABLES.contains(&name.as_str()) || name.starts_with(RESERVED_PREFIX)
}

/// Why user SQL must not do this, or `None` if it may.
fn refusal(ctx: &AuthContext<'_>) -> Option<String> {
    use AuthAction as A;
    let names: &[&str] = match &ctx.action {
        A::Select | A::Recursive | A::Function { .. } | A::Reindex { .. } => &[],
        A::Read { table_name, .. }
        | A::Insert { table_name }
        | A::Update { table_name, .. }
        | A::Delete { table_name }
        | A::CreateTable { table_name }
        | A::DropTable { table_name }
        | A::AlterTable { table_name, .. }
        | A::CreateVtable { table_name, .. }
        | A::DropVtable { table_name, .. } => &[*table_name],
        A::CreateIndex {
            index_name: name,
            table_name,
        }
        | A::DropIndex {
            index_name: name,
            table_name,
        }
        | A::CreateTrigger {
            trigger_name: name,
            table_name,
        }
        | A::DropTrigger {
            trigger_name: name,
            table_name,
        } => &[*name, *table_name],
        A::CreateView { view_name } | A::DropView { view_name } => &[*view_name],
        A::Pragma { pragma_name, .. } => {
            let name = pragma_name.to_ascii_lowercase();
            return (!HARMLESS_PRAGMAS.contains(&name.as_str()))
                .then(|| format!("PRAGMA {name} is not allowed on a belaydb database"));
        }
        A::Transaction { .. } | A::Savepoint { .. } => {
            return Some(
                "BEGIN, COMMIT, ROLLBACK and SAVEPOINT are not allowed: belaydb ends the \
                 transaction itself"
                    .into(),
            );
        }
        A::Attach { .. } | A::Detach { .. } => {
            return Some("ATTACH and DETACH are not allowed".into());
        }
        A::Analyze { .. } => return Some("ANALYZE is not allowed".into()),
        A::CreateTempIndex { .. }
        | A::CreateTempTable { .. }
        | A::CreateTempTrigger { .. }
        | A::CreateTempView { .. }
        | A::DropTempIndex { .. }
        | A::DropTempTable { .. }
        | A::DropTempTrigger { .. }
        | A::DropTempView { .. } => {
            return Some("temporary tables, views and triggers are not allowed".into());
        }
        // Whatever a later SQLite adds: better refused than overlooked.
        _ => return Some("this kind of statement is not allowed".into()),
    };
    names.iter().find(|n| is_engines(n)).map(|name| {
        format!(
            "{name:?} is reserved: belaydb's own tables, and names that start with \
             {RESERVED_PREFIX:?}, can't be used"
        )
    })
}
