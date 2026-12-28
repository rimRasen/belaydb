//! Transactional steps (G5, DECISIONS D164).

use std::sync::Arc;

use belaydb_storage::{SqlParams, SqlResult, Transaction};

use super::{Engine, OwnedCall, check_lease, ensure_slot_free, insert_checkpoint, to_i64};
use crate::error::{EngineError, EngineResult};
use crate::types::{Lease, Outcome, Payload, StepCall, StepPos};

/// A step in progress whose SQL is committed together with its checkpoint.
/// Dropping it undoes the SQL and records nothing.
///
/// While it is open nothing else is written to the database, by any process,
/// not even a lease renewal. [`super::EngineConfig::max_transaction`] limits
/// how long.
#[derive(Debug)]
pub struct StepTransaction {
    engine: Engine,
    tx: Transaction<EngineError>,
    lease: Lease,
    pos: StepPos,
    call: OwnedCall,
}

impl Engine {
    /// Begin a transactional step. Fails like [`Engine::record_step`], before
    /// any of the user's SQL runs.
    pub fn begin_step<'a>(
        &self,
        lease: &Lease,
        step: impl Into<StepPos>,
        call: impl Into<StepCall<'a>>,
    ) -> EngineResult<StepTransaction> {
        let call = OwnedCall::new(call.into())?;
        let pos = step.into();
        let tx = {
            let (lease, pos, name) = (lease.clone(), pos.clone(), call.name.clone());
            let clock = Arc::clone(&self.clock);
            self.store.transaction(self.max_transaction, move |c| {
                check_lease(c, &lease, to_i64(clock.now_unix_ms()))?;
                ensure_slot_free(c, &lease.workflow_id, &pos, &name).map(drop)
            })?
        };
        Ok(StepTransaction {
            engine: self.clone(),
            tx,
            lease: lease.clone(),
            pos,
            call,
        })
    }

    /// Begin a transaction for the user's SQL that is not part of a step.
    pub fn begin_transaction(&self) -> EngineResult<Transaction<EngineError>> {
        self.store.transaction(self.max_transaction, |_| Ok(()))
    }

    /// Run one statement of the user that only reads.
    pub fn query(&self, sql: &str, params: &SqlParams) -> EngineResult<SqlResult> {
        Ok(self.store.query(sql, params)?)
    }
}

impl StepTransaction {
    /// See [`Transaction::execute`].
    pub fn execute(&self, sql: impl Into<String>, params: SqlParams) -> EngineResult<SqlResult> {
        self.tx.execute(sql, params)
    }

    /// Save the step's result and commit it together with the SQL (G5). Once
    /// it returns, both are durable. If it fails neither is there, except
    /// after a failed commit of which nobody can tell; a later lookup of the
    /// step then shows it.
    ///
    /// A failed step has no checkpoint here: drop the transaction and call
    /// [`Engine::fail_step`] or [`Engine::postpone_step`].
    pub fn commit(self, result: Payload) -> EngineResult<()> {
        let Self {
            engine,
            tx,
            lease,
            pos,
            call,
        } = self;
        engine.check_size(&result)?;
        let clock = Arc::clone(&engine.clock);
        tx.commit(move |c| {
            let now = to_i64(clock.now_unix_ms());
            // Again, because the lease may have expired meanwhile (G6).
            check_lease(c, &lease, now)?;
            let tries = ensure_slot_free(c, &lease.workflow_id, &pos, &call.name)?;
            insert_checkpoint(
                c,
                &lease.workflow_id,
                &pos,
                &call,
                &Outcome::Ok(result),
                tries.this_one(),
                now,
            )
        })
    }
}
