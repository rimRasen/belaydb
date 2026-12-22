//! An open write transaction that is driven from outside, statement by
//! statement (DECISIONS D164 to D166).
//!
//! The writer thread runs it like any other operation, except that this one
//! waits for its commands on a channel. The thread that asked for it sends
//! them. So user code runs on its own thread, and the connection never leaves
//! the writer.

use std::sync::mpsc::{Receiver, RecvTimeoutError, SyncSender, sync_channel};
use std::sync::{Arc, Mutex};
use std::thread::ThreadId;
use std::time::{Duration, Instant};

use rusqlite::Connection;

use crate::error::{StoreError, StoreResult};
use crate::sql::{SqlParams, SqlResult, UserSql};

/// The threads that have a transaction open. What such a thread writes
/// elsewhere would wait for its own transaction to end.
#[derive(Debug, Clone, Default)]
pub(crate) struct Holders(Arc<Mutex<Vec<ThreadId>>>);

impl Holders {
    fn with<R>(&self, f: impl FnOnce(&mut Vec<ThreadId>) -> R) -> R {
        // Each change is one step, so a panic can't leave the list broken.
        f(&mut self.0.lock().unwrap_or_else(|e| e.into_inner()))
    }

    pub(crate) fn check(&self) -> StoreResult<()> {
        let me = std::thread::current().id();
        if self.with(|held| held.contains(&me)) {
            Err(StoreError::InsideTransaction)
        } else {
            Ok(())
        }
    }

    fn enter(&self) -> Held {
        let me = std::thread::current().id();
        self.with(|held| held.push(me));
        Held {
            holders: self.clone(),
            thread: me,
        }
    }
}

#[derive(Debug)]
struct Held {
    holders: Holders,
    thread: ThreadId,
}

impl Drop for Held {
    fn drop(&mut self) {
        self.holders.with(|held| {
            if let Some(i) = held.iter().position(|t| *t == self.thread) {
                held.swap_remove(i);
            }
        });
    }
}

type Last<E> = Box<dyn FnOnce(&Connection) -> Result<(), E> + Send>;

enum Command<E> {
    Execute(String, SqlParams, SyncSender<StoreResult<SqlResult>>),
    Finish(Last<E>),
}

/// An open write transaction. Dropping it without [`Transaction::commit`]
/// rolls it back.
///
/// While it is open nothing else is written to the database, by any process.
pub struct Transaction<E> {
    commands: SyncSender<Command<E>>,
    /// The answer to the whole transaction; comes once.
    end: Receiver<Result<(), E>>,
    pid: u32,
    _held: Held,
}

impl<E> std::fmt::Debug for Transaction<E> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Transaction").finish_non_exhaustive()
    }
}

impl<E: From<StoreError> + Send + 'static> Transaction<E> {
    /// `submit` hands the operation to the writer thread and returns where
    /// its answer will arrive.
    pub(crate) fn begin(
        holders: &Holders,
        user_sql: UserSql,
        limit: Duration,
        first: impl FnOnce(&Connection) -> Result<(), E> + Send + 'static,
        submit: impl FnOnce(Last<E>) -> StoreResult<Receiver<Result<(), E>>>,
    ) -> Result<Self, E> {
        holders.check().map_err(E::from)?;
        let (commands, inbox) = sync_channel(1);
        let (ready, begun) = sync_channel(1);
        let end = submit(Box::new(move |conn| {
            first(conn)?;
            let _ = ready.send(());
            serve(conn, &user_sql, limit, &inbox)
        }))
        .map_err(E::from)?;
        if begun.recv().is_err() {
            // It ended before it began: busy, or `first` refused.
            return Err(Self::why(&end));
        }
        Ok(Self {
            commands,
            end,
            pid: std::process::id(),
            _held: holders.enter(),
        })
    }

    /// Run one statement of the user. An error in it undoes only this
    /// statement, and the transaction can go on, unless it says otherwise.
    pub fn execute(&self, sql: impl Into<String>, params: SqlParams) -> Result<SqlResult, E> {
        self.check_process()?;
        let (reply, answer) = sync_channel(1);
        self.commands
            .send(Command::Execute(sql.into(), params, reply))
            .map_err(|_| Self::why(&self.end))?;
        match answer.recv() {
            Ok(result) => result.map_err(E::from),
            Err(_) => Err(Self::why(&self.end)),
        }
    }

    /// Run `last` and commit. When this returns `Ok`, everything is durable.
    pub fn commit(
        self,
        last: impl FnOnce(&Connection) -> Result<(), E> + Send + 'static,
    ) -> Result<(), E> {
        self.check_process()?;
        // If the writer has given up already, the answer says why.
        let _ = self.commands.send(Command::Finish(Box::new(last)));
        match self.end.recv() {
            Ok(result) => result,
            Err(_) => Err(E::from(StoreError::TransactionOver)),
        }
    }

    fn why(end: &Receiver<Result<(), E>>) -> E {
        match end.recv() {
            Ok(Err(e)) => e,
            // The answer was already fetched by an earlier call.
            Ok(Ok(())) | Err(_) => E::from(StoreError::TransactionOver),
        }
    }

    /// In a forked child nobody is at the other end of the channel.
    fn check_process(&self) -> Result<(), E> {
        if std::process::id() == self.pid {
            Ok(())
        } else {
            Err(E::from(StoreError::Forked))
        }
    }
}

/// The writer thread's side.
fn serve<E: From<StoreError>>(
    conn: &Connection,
    user_sql: &UserSql,
    limit: Duration,
    inbox: &Receiver<Command<E>>,
) -> Result<(), E> {
    let mut left = limit;
    loop {
        match next(inbox, &mut left) {
            Ok(Command::Execute(sql, params, reply)) => {
                let result = user_sql.run(conn, &sql, &params);
                if conn.is_autocommit() {
                    // `INSERT OR ROLLBACK` and the like. A further statement
                    // would now commit by itself, so stop here.
                    let message = match result {
                        Err(e) => format!("{e} (this rolled back the whole transaction)"),
                        Ok(_) => "the statement ended the transaction".into(),
                    };
                    return Err(E::from(StoreError::Sql {
                        message,
                        code: None,
                    }));
                }
                let _ = reply.send(result);
            }
            Ok(Command::Finish(last)) => return last(conn),
            Err(RecvTimeoutError::Timeout) => {
                return Err(E::from(StoreError::TransactionTooLong { limit }));
            }
            // Dropped: roll back. Nobody reads this.
            Err(RecvTimeoutError::Disconnected) => {
                return Err(E::from(StoreError::TransactionOver));
            }
        }
    }
}

/// Wait for the user's code, which has `left` time for all its waits together.
// Real time is right here: it bounds how long real threads and processes are
// kept waiting. The simulator's commands come without delay.
#[allow(clippy::disallowed_methods)]
fn next<E>(
    inbox: &Receiver<Command<E>>,
    left: &mut Duration,
) -> Result<Command<E>, RecvTimeoutError> {
    let start = Instant::now();
    let command = inbox.recv_timeout(*left);
    *left = left.saturating_sub(start.elapsed());
    command
}
