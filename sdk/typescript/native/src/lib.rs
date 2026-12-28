//! Node bindings for the belaydb engine. The TypeScript in `../src` builds the
//! SDK on top; nothing here is public API.
//!
//! - Calls that touch the database run on threads of our own and return a
//!   promise (D172). Only the statements of an open transaction block the
//!   event loop, on purpose (D174).
//! - Payloads are JSON on this side, so they cross as text.
//! - Errors carry `{"code", "message", ...}` as JSON in their message; the
//!   TypeScript side turns them into its error classes.

// Not public API: `../API.md` is the contract.
#![allow(missing_docs)]

mod threads;

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use belaydb_core::{
    ChildStart, Clock, Engine as CoreEngine, EngineConfig, EngineError, EngineResult, FailOutcome,
    ManualClock as CoreClock, Outcome, ParkOutcome, Payload, PostponeOutcome, PruneFilter,
    QueueLimits, RateLimit, RetryPolicy, Schedule, SendOutcome, SplitMix64, StartOutcome, StepCall,
    StepPos, StepTransaction, SystemClock, WaitOutcome, WorkerId, WorkflowId, WorkflowStatus,
    step_idempotency_key,
};
use belaydb_storage::rusqlite::types::Value;
use belaydb_storage::{
    SqlParams, SqlResult, Store, StoreConfig, StoreError, Synchronous,
    Transaction as CoreTransaction,
};
use napi::bindgen_prelude::{
    BigInt, Buffer, Either5, Either6, Null, Object, ToNapiValue, Uint8Array,
};
use napi::{Env, Error, JsDeferred, Result};
use napi_derive::napi;

use threads::{Keeper, Kept, Pool};

const JSON: &str = "json";

fn coded(code: &str, message: &str, retryable: bool, sqlite: Option<i32>) -> Error {
    let detail = serde_json::json!({
        "code": code, "message": message, "retryable": retryable, "sqlite": sqlite,
    });
    Error::from_reason(detail.to_string())
}

fn failed(e: EngineError) -> Error {
    let message = e.to_string();
    let code = match &e {
        EngineError::Store(s) => match s {
            StoreError::Sql { code, .. } => return coded("sql", &message, false, *code),
            StoreError::TransactionTooLong { .. } | StoreError::TransactionOver => "sql",
            StoreError::InsideTransaction => "belay",
            StoreError::WalReplaced { .. } => "database_replaced",
            s => return coded("storage", &message, s.is_retryable(), None),
        },
        EngineError::LeaseLost { .. } => "lease_lost",
        EngineError::Divergence { .. } | EngineError::ArgumentsChanged { .. } => "divergence",
        EngineError::NotFound(_) => "not_found",
        EngineError::AlreadyFinished { .. } => "already_finished",
        EngineError::NotFailed { .. } => "not_failed",
        EngineError::PayloadTooLarge { .. } => "payload_too_large",
        EngineError::InvalidArgument(_) | EngineError::QueueNotFound(_) => "invalid",
        EngineError::Corrupt(_) => "storage",
        _ => "belay",
    };
    coded(code, &message, false, None)
}

fn closed() -> Error {
    coded("belay", "this App is closed", false, None)
}

fn ms(ms: f64) -> Duration {
    // Checked in TypeScript; a float cast saturates.
    Duration::from_millis(ms as u64)
}

fn invalid(e: impl std::fmt::Display) -> Error {
    coded("invalid", &e.to_string(), false, None)
}

fn wid(id: &str) -> Result<WorkflowId> {
    WorkflowId::new(id).map_err(invalid)
}

fn json(text: String) -> Result<Payload> {
    Payload::new(text.into_bytes(), JSON).map_err(invalid)
}

fn outcome(ok: bool, text: String) -> Result<Outcome> {
    let p = json(text)?;
    Ok(if ok { Outcome::Ok(p) } else { Outcome::Err(p) })
}

/// A step call: where it is, which step, and what its arguments hash to.
#[napi(object)]
pub struct StepRef {
    pub branch: String,
    pub index: u32,
    pub name: String,
    pub fingerprint: Option<String>,
}

impl StepRef {
    fn pos(&self) -> Result<StepPos> {
        StepPos::new(&self.branch, self.index).map_err(invalid)
    }

    fn call(&self) -> StepCall<'_> {
        StepCall::new(&self.name, self.fingerprint.as_deref().map(str::as_bytes))
    }
}

/// A recorded outcome. `text` is what is stored, `encoding` how to read it.
#[napi(object, object_from_js = false)]
pub struct Recorded {
    pub ok: bool,
    pub text: String,
    pub encoding: String,
    pub attempts: u32,
}

impl Recorded {
    fn new(o: Outcome, attempts: u32) -> Self {
        let (ok, p) = match o {
            Outcome::Ok(p) => (true, p),
            Outcome::Err(p) => (false, p),
        };
        Self {
            ok,
            // Written by SDKs as JSON and by the engine as text.
            text: String::from_utf8_lossy(&p.bytes).into_owned(),
            encoding: p.encoding,
            attempts,
        }
    }

    fn waited(out: WaitOutcome) -> Option<Self> {
        match out {
            WaitOutcome::Done(o) => Some(Self::new(o, 1)),
            WaitOutcome::Waiting { .. } => None,
        }
    }
}

#[napi(object, object_from_js = false)]
pub struct Pruned {
    pub runs: f64,
    /// There may be more to delete.
    pub more: bool,
}

#[napi(object, object_from_js = false)]
pub struct Started {
    pub started: bool,
    pub name: String,
    pub same_input: bool,
}

#[napi(object, object_from_js = false)]
pub struct StepFailure {
    /// Whether the step is tried again; the lease was then given back.
    pub retry: bool,
    pub failures: u32,
    pub wake_at_ms: Option<f64>,
}

/// What became of a step that says "not yet".
#[napi(object, object_from_js = false)]
pub struct Postponed {
    /// When it is executed again, in ms. Not set if its time is over: then the
    /// error is its outcome.
    pub until_ms: Option<f64>,
    /// Its executions, if its time is over.
    pub attempts: Option<u32>,
}

#[napi(object, object_from_js = false)]
pub struct RunInfo {
    pub name: String,
    pub status: String,
    pub outcome: Option<Recorded>,
}

#[napi(object, object_from_js = false)]
pub struct HistoryStep {
    pub branch: String,
    pub index: u32,
    pub name: String,
    pub outcome: Recorded,
}

#[napi(object, object_from_js = false)]
pub struct GivenUp {
    pub workflow_id: String,
    pub name: String,
}

/// A clock that only moves when told to. For tests.
#[napi]
pub struct ManualClock {
    inner: Arc<CoreClock>,
}

#[napi]
impl ManualClock {
    #[napi(constructor)]
    pub fn new(start_ms: Option<f64>) -> Self {
        let start = start_ms.unwrap_or(1_767_225_600_000.0);
        Self {
            inner: Arc::new(CoreClock::new(start as u64)),
        }
    }

    #[napi]
    pub fn advance_ms(&self, by: f64) {
        self.inner.advance(ms(by));
    }

    #[napi]
    pub fn set(&self, to: f64) {
        self.inner.set_wall_ms(to as u64);
    }

    #[napi]
    pub fn now_ms(&self) -> f64 {
        self.inner.now_unix_ms() as f64
    }
}

/// Permission to execute one run. Renewed by a native thread until it is
/// ended.
#[napi]
pub struct Lease {
    kept: Kept,
}

#[napi]
impl Lease {
    #[napi(getter)]
    pub fn workflow_id(&self) -> String {
        self.kept.lease.workflow_id.to_string()
    }

    #[napi(getter)]
    pub fn name(&self) -> String {
        self.kept.lease.name.clone()
    }

    #[napi(getter)]
    pub fn round(&self) -> u32 {
        self.kept.lease.round
    }

    #[napi(getter)]
    pub fn attempt(&self) -> u32 {
        self.kept.lease.attempt
    }

    #[napi(getter)]
    pub fn owner(&self) -> String {
        self.kept.lease.owner.to_string()
    }

    /// The input as text, if it is JSON.
    #[napi(getter)]
    pub fn input(&self) -> Option<String> {
        let input = self.kept.lease.input.as_ref()?;
        (input.encoding == JSON).then(|| String::from_utf8_lossy(&input.bytes).into_owned())
    }

    /// Another worker owns the run, or it was cancelled.
    #[napi(getter)]
    pub fn lost(&self) -> bool {
        self.kept.lost.load(Ordering::SeqCst)
    }
}

#[napi(object, object_from_js = false)]
pub struct Claimed {
    #[napi(ts_type = "Lease[]")]
    pub leases: Vec<Lease>,
    pub given_up: Vec<GivenUp>,
}

type Param = Either6<Null, bool, f64, BigInt, String, Uint8Array>;

fn value(p: Param) -> Result<Value> {
    // Every JavaScript number is a float. A whole one is meant as an integer;
    // SQLite converts it back where a column wants REAL.
    const SAFE: f64 = 9_007_199_254_740_991.0;
    Ok(match p {
        Either6::A(_) => Value::Null,
        Either6::B(b) => Value::Integer(b.into()),
        Either6::C(n) if n.fract() == 0.0 && n.abs() <= SAFE => Value::Integer(n as i64),
        Either6::C(n) => Value::Real(n),
        Either6::D(n) => match n.get_i64() {
            (n, true) => Value::Integer(n),
            _ => return Err(invalid("a bigint parameter must fit in 64 bits")),
        },
        Either6::E(s) => Value::Text(s),
        Either6::F(b) => Value::Blob(b.to_vec()),
    })
}

type Cell = Either5<Null, f64, BigInt, String, Buffer>;

fn cell(v: Value) -> Cell {
    const SAFE: i64 = 9_007_199_254_740_991;
    match v {
        Value::Null => Either5::A(Null),
        Value::Integer(n) if (-SAFE..=SAFE).contains(&n) => Either5::B(n as f64),
        // A number would silently be another one.
        Value::Integer(n) => Either5::C(BigInt::from(n)),
        Value::Real(x) => Either5::B(x),
        Value::Text(s) => Either5::D(s),
        Value::Blob(b) => Either5::E(b.into()),
    }
}

#[napi(object, object_from_js = false)]
pub struct Rows {
    pub columns: Vec<String>,
    #[napi(ts_type = "(null | number | bigint | string | Buffer)[][]")]
    pub rows: Vec<Vec<Cell>>,
    pub changed: f64,
    #[napi(ts_type = "number | bigint | null")]
    pub last_insert_rowid: Cell,
}

impl From<SqlResult> for Rows {
    fn from(r: SqlResult) -> Self {
        let row = |row: Vec<Value>| row.into_iter().map(cell).collect();
        Self {
            columns: r.columns,
            rows: r.rows.into_iter().map(row).collect(),
            changed: r.changed as f64,
            last_insert_rowid: r
                .last_insert_rowid
                .map_or(Either5::A(Null), |n| cell(Value::Integer(n))),
        }
    }
}

fn params(values: Vec<Param>, names: Option<Vec<String>>) -> Result<SqlParams> {
    let values = values.into_iter().map(value);
    Ok(match names {
        Some(names) => SqlParams::Named(
            names
                .into_iter()
                .zip(values)
                .map(|(name, v)| Ok((name, v?)))
                .collect::<Result<_>>()?,
        ),
        None => SqlParams::Positional(values.collect::<Result<_>>()?),
    })
}

type Resolve<T> = Box<dyn FnOnce(Env) -> Result<T> + Send>;

/// A promise for what `job` returns, which `run` executes on another thread.
fn promise<'e, T: ToNapiValue + Send + 'static>(
    env: &'e Env,
    run: impl FnOnce(Box<dyn FnOnce() + Send>) -> Result<()>,
    job: impl FnOnce() -> Result<T> + Send + 'static,
) -> Result<Object<'e>> {
    let (deferred, promise): (JsDeferred<T, Resolve<T>>, _) = env.create_deferred()?;
    run(Box::new(move || match job() {
        Ok(value) => deferred.resolve(Box::new(move |_| Ok(value))),
        Err(e) => deferred.reject(e),
    }))?;
    Ok(promise)
}

/// A thread for one job that must not wait for a place in the pool.
fn own_thread(job: Box<dyn FnOnce() + Send>) -> Result<()> {
    std::thread::Builder::new()
        .name("belaydb-tx".into())
        .spawn(job)
        .map(drop)
        .map_err(|e| coded("belay", &format!("cannot start a thread: {e}"), false, None))
}

enum OpenTransaction {
    Step(Box<StepTransaction>),
    Plain(CoreTransaction<EngineError>),
}

/// An open write transaction; `None` once it is over. Its statements block
/// the event loop on purpose (D174).
#[napi]
pub struct Transaction {
    inner: Mutex<Option<OpenTransaction>>,
}

impl Transaction {
    fn new(tx: OpenTransaction) -> Self {
        Self {
            inner: Mutex::new(Some(tx)),
        }
    }

    fn take(&self) -> Option<OpenTransaction> {
        self.inner
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take()
    }
}

#[napi]
impl Transaction {
    #[napi]
    pub fn execute(
        &self,
        sql: String,
        #[napi(ts_arg_type = "(null | boolean | number | bigint | string | Uint8Array)[]")]
        values: Vec<Param>,
        names: Option<Vec<String>>,
    ) -> Result<Rows> {
        let params = params(values, names)?;
        let inner = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        match &*inner {
            Some(OpenTransaction::Step(tx)) => tx.execute(sql, params),
            Some(OpenTransaction::Plain(tx)) => tx.execute(sql, params),
            None => Err(StoreError::TransactionOver.into()),
        }
        .map(Rows::from)
        .map_err(failed)
    }

    /// Commit, with the step's result if it is a step's transaction.
    ///
    /// Not on the pool: all its threads may be waiting for this transaction
    /// to end.
    #[napi(ts_return_type = "Promise<void>")]
    pub fn commit<'e>(&self, env: &'e Env, result: String) -> Result<Object<'e>> {
        let result = json(result)?;
        let tx = self.take();
        promise(env, own_thread, move || {
            match tx {
                Some(OpenTransaction::Step(tx)) => tx.commit(result),
                Some(OpenTransaction::Plain(tx)) => tx.commit(|_| Ok(())),
                None => Err(StoreError::TransactionOver.into()),
            }
            .map_err(failed)
        })
    }

    /// Undo everything. Does nothing if the transaction is over.
    #[napi]
    pub fn rollback(&self) {
        drop(self.take());
    }
}

/// Threads for engine calls. They mostly wait: for fsync, or for the writer.
const THREADS: usize = 16;

struct Open {
    engine: CoreEngine,
    pool: Pool,
    keeper: Keeper,
}

#[napi(object)]
pub struct EngineOptions {
    pub lease_ms: f64,
    pub synchronous: String,
    pub max_recoveries: u32,
    pub max_payload_bytes: u32,
    pub max_transaction_ms: f64,
}

#[napi(object)]
pub struct Rate {
    pub limit: u32,
    pub period_ms: f64,
}

#[napi(object)]
pub struct At {
    pub branch: String,
    pub index: u32,
}

#[napi(object)]
pub struct ChildRequest {
    pub workflow_id: Option<String>,
    pub workflow: String,
    pub input: String,
    pub queue: Option<String>,
}

#[napi(object)]
pub struct ScheduleRow {
    pub name: String,
    pub workflow: String,
    pub cron: String,
    pub timezone: String,
    pub queue: Option<String>,
    pub max_delay_ms: Option<f64>,
    pub next_at_ms: f64,
    pub last_at_ms: Option<f64>,
}

/// The engine over one database file.
#[napi]
pub struct Engine {
    open: Option<Open>,
    clock: Arc<dyn Clock>,
    warnings: Vec<String>,
}

impl Engine {
    fn open(&self) -> Result<&Open> {
        self.open.as_ref().ok_or_else(closed)
    }

    /// A promise for an engine call on the pool.
    fn call<'e, T: ToNapiValue + Send + 'static>(
        &self,
        env: &'e Env,
        job: impl FnOnce(&CoreEngine) -> EngineResult<T> + Send + 'static,
    ) -> Result<Object<'e>> {
        let open = self.open()?;
        let engine = open.engine.clone();
        let run = |job| {
            open.pool.run(job);
            Ok(())
        };
        promise(env, run, move || job(&engine).map_err(failed))
    }
}

#[napi]
impl Engine {
    /// Opens the file, on the calling thread.
    #[napi(constructor)]
    pub fn new(path: String, options: EngineOptions, clock: Option<&ManualClock>) -> Result<Self> {
        let mut config = StoreConfig::new(path);
        config.synchronous = match options.synchronous.as_str() {
            "full" => Synchronous::Full,
            "normal" => Synchronous::Normal,
            _ => return Err(invalid("synchronous must be \"full\" or \"normal\"")),
        };
        let store = Store::open(config).map_err(|e| failed(e.into()))?;
        let warnings = store.warnings().iter().map(ToString::to_string).collect();
        let clock: Arc<dyn Clock> = match clock {
            Some(c) => c.inner.clone(),
            None => Arc::new(SystemClock::new()),
        };
        let lease = ms(options.lease_ms).max(Duration::from_millis(1));
        let engine = CoreEngine::new(
            Arc::new(store),
            clock.clone(),
            EngineConfig {
                lease_duration: lease,
                max_recoveries: options.max_recoveries,
                max_payload_bytes: options.max_payload_bytes as usize,
                max_transaction: ms(options.max_transaction_ms),
            },
        );
        let threads = |e| coded("belay", &format!("cannot start threads: {e}"), false, None);
        let open = Open {
            keeper: Keeper::new(engine.clone(), lease).map_err(threads)?,
            pool: Pool::new(THREADS).map_err(threads)?,
            engine,
        };
        Ok(Self {
            open: Some(open),
            clock,
            warnings,
        })
    }

    /// Finish the calls under way and close the file. Resolves when it is
    /// closed.
    #[napi(ts_return_type = "Promise<void>")]
    pub fn close<'e>(&mut self, env: &'e Env) -> Result<Object<'e>> {
        let open = self.open.take();
        promise(env, own_thread, move || {
            if let Some(open) = open {
                open.pool.join();
                open.keeper.join();
                drop(open.engine);
            }
            Ok(())
        })
    }

    /// Settings that weaken a guarantee.
    #[napi(getter)]
    pub fn warnings(&self) -> Vec<String> {
        self.warnings.clone()
    }

    /// Engine time: the manual clock's, if there is one.
    #[napi]
    pub fn now_ms(&self) -> f64 {
        self.clock.now_unix_ms() as f64
    }

    #[napi(ts_return_type = "Promise<Started>")]
    pub fn start_workflow<'e>(
        &self,
        env: &'e Env,
        workflow_id: String,
        name: String,
        input: String,
        queue: Option<String>,
    ) -> Result<Object<'e>> {
        let (id, input) = (wid(&workflow_id)?, json(input)?);
        self.call(env, move |engine| {
            let out = match queue {
                Some(queue) => engine.start_in_queue(&id, &name, Some(input), &queue),
                None => engine.start_workflow(&id, &name, Some(input)),
            }?;
            Ok(match out {
                StartOutcome::Started => Started {
                    started: true,
                    name,
                    same_input: true,
                },
                StartOutcome::AlreadyExists {
                    name, same_input, ..
                } => Started {
                    started: false,
                    name,
                    same_input,
                },
            })
        })
    }

    /// The leases are renewed from here on, until `end`.
    #[napi(ts_return_type = "Promise<Claimed>")]
    pub fn claim<'e>(&self, env: &'e Env, worker_id: String, limit: u32) -> Result<Object<'e>> {
        let worker = WorkerId::new(worker_id).map_err(invalid)?;
        let kept = self.open()?.keeper.list();
        self.call(env, move |engine| {
            let claimed = engine.claim_reporting(&worker, limit as usize)?;
            let keep = |lease| {
                let lost = Arc::new(AtomicBool::new(false));
                let kept_lease = Kept { lease, lost };
                kept.add(kept_lease.clone());
                Lease { kept: kept_lease }
            };
            Ok(Claimed {
                leases: claimed.leases.into_iter().map(keep).collect(),
                given_up: claimed
                    .given_up
                    .into_iter()
                    .map(|(id, name)| GivenUp {
                        workflow_id: id.to_string(),
                        name,
                    })
                    .collect(),
            })
        })
    }

    /// Stop renewing a lease.
    #[napi]
    pub fn end(&self, lease: &Lease) {
        if let Some(open) = &self.open {
            open.keeper.list().remove(&lease.kept);
        }
    }

    #[napi(ts_return_type = "Promise<void>")]
    pub fn release<'e>(&self, env: &'e Env, lease: &Lease) -> Result<Object<'e>> {
        let lease = lease.kept.lease.clone();
        self.call(env, move |engine| engine.release(&lease))
    }

    #[napi(ts_return_type = "Promise<Recorded | null>")]
    pub fn lookup_step<'e>(
        &self,
        env: &'e Env,
        lease: &Lease,
        step: StepRef,
    ) -> Result<Object<'e>> {
        let (lease, at) = (lease.kept.lease.clone(), step.pos()?);
        self.call(env, move |engine| {
            let found = engine.find_step(&lease, at, step.call())?;
            Ok(found.map(|s| Recorded::new(s.outcome, s.attempts)))
        })
    }

    #[napi(ts_return_type = "Promise<void>")]
    pub fn record_step<'e>(
        &self,
        env: &'e Env,
        lease: &Lease,
        step: StepRef,
        result: String,
    ) -> Result<Object<'e>> {
        let (lease, at) = (lease.kept.lease.clone(), step.pos()?);
        let outcome = outcome(true, result)?;
        self.call(env, move |engine| {
            engine.record_step(&lease, at, step.call(), outcome)
        })
    }

    #[napi(ts_return_type = "Promise<StepFailure>")]
    #[allow(clippy::too_many_arguments)]
    pub fn fail_step<'e>(
        &self,
        env: &'e Env,
        lease: &Lease,
        step: StepRef,
        error: String,
        max_attempts: u32,
        initial_backoff_ms: f64,
        max_backoff_ms: f64,
    ) -> Result<Object<'e>> {
        let (lease, at, error) = (lease.kept.lease.clone(), step.pos()?, json(error)?);
        let policy = RetryPolicy {
            max_attempts,
            initial_backoff: ms(initial_backoff_ms),
            max_backoff: ms(max_backoff_ms),
        };
        self.call(env, move |engine| {
            let out = engine.fail_step(&lease, at, step.call(), error, &policy)?;
            Ok(match out {
                FailOutcome::RetryScheduled {
                    failures,
                    wake_at_ms,
                } => StepFailure {
                    retry: true,
                    failures,
                    wake_at_ms: Some(wake_at_ms as f64),
                },
                FailOutcome::GaveUp { attempts } => StepFailure {
                    retry: false,
                    failures: attempts,
                    wake_at_ms: None,
                },
            })
        })
    }

    /// The step says "not yet" (G18). The lease is kept. `error` becomes its
    /// outcome if it has been saying so for longer than `timeout_ms`.
    #[napi(ts_return_type = "Promise<Postponed>")]
    pub fn postpone_step<'e>(
        &self,
        env: &'e Env,
        lease: &Lease,
        step: StepRef,
        delay_ms: f64,
        error: String,
        timeout_ms: Option<f64>,
    ) -> Result<Object<'e>> {
        let (lease, at, error) = (lease.kept.lease.clone(), step.pos()?, json(error)?);
        self.call(env, move |engine| {
            let limit = timeout_ms.map(|t| (ms(t), error));
            let out = engine.postpone_step(&lease, at, step.call(), ms(delay_ms), limit)?;
            Ok(match out {
                PostponeOutcome::Postponed { until_ms } => Postponed {
                    until_ms: Some(until_ms as f64),
                    attempts: None,
                },
                PostponeOutcome::TimedOut { attempts } => Postponed {
                    until_ms: None,
                    attempts: Some(attempts),
                },
            })
        })
    }

    /// Until when a step that said "not yet" must not be executed (ms), or
    /// null if it may be now.
    #[napi(ts_return_type = "Promise<number | null>")]
    pub fn postponed_until<'e>(
        &self,
        env: &'e Env,
        lease: &Lease,
        step: StepRef,
    ) -> Result<Object<'e>> {
        let (lease, at) = (lease.kept.lease.clone(), step.pos()?);
        self.call(env, move |engine| {
            let until = engine.postponed_until(&lease, at)?;
            Ok(until.map(|t| t as f64))
        })
    }

    /// Begin a step whose SQL commits together with its result (G5). On a
    /// thread made for it: the engine remembers which thread has a
    /// transaction open, and refuses it other work (D168).
    #[napi(ts_return_type = "Promise<Transaction>")]
    pub fn begin_step<'e>(&self, env: &'e Env, lease: &Lease, step: StepRef) -> Result<Object<'e>> {
        let engine = self.open()?.engine.clone();
        let (lease, at) = (lease.kept.lease.clone(), step.pos()?);
        promise(env, own_thread, move || {
            engine
                .begin_step(&lease, at, step.call())
                .map(|tx| Transaction::new(OpenTransaction::Step(Box::new(tx))))
                .map_err(failed)
        })
    }

    #[napi(ts_return_type = "Promise<Transaction>")]
    pub fn begin_transaction<'e>(&self, env: &'e Env) -> Result<Object<'e>> {
        let engine = self.open()?.engine.clone();
        promise(env, own_thread, move || {
            engine
                .begin_transaction()
                .map(|tx| Transaction::new(OpenTransaction::Plain(tx)))
                .map_err(failed)
        })
    }

    #[napi(ts_return_type = "Promise<Rows>")]
    pub fn query<'e>(
        &self,
        env: &'e Env,
        sql: String,
        #[napi(ts_arg_type = "(null | boolean | number | bigint | string | Uint8Array)[]")]
        values: Vec<Param>,
        names: Option<Vec<String>>,
    ) -> Result<Object<'e>> {
        let params = params(values, names)?;
        self.call(env, move |engine| {
            engine.query(&sql, &params).map(Rows::from)
        })
    }

    #[napi(ts_return_type = "Promise<void>")]
    pub fn complete<'e>(
        &self,
        env: &'e Env,
        lease: &Lease,
        ok: bool,
        data: String,
    ) -> Result<Object<'e>> {
        let (lease, outcome) = (lease.kept.lease.clone(), outcome(ok, data)?);
        self.call(env, move |engine| engine.complete(&lease, outcome))
    }

    /// End this round of the run and begin the next one with this input (G17).
    #[napi(ts_return_type = "Promise<void>")]
    pub fn continue_as_new<'e>(
        &self,
        env: &'e Env,
        lease: &Lease,
        input: String,
    ) -> Result<Object<'e>> {
        let lease = lease.kept.lease.clone();
        let (Outcome::Ok(input) | Outcome::Err(input)) = outcome(true, input)?;
        self.call(env, move |engine| {
            engine.continue_as_new(&lease, Some(input))
        })
    }

    /// The name of the first recorded step of the main line at or after
    /// `index`, with its index.
    #[napi(ts_return_type = "Promise<StepRef | null>")]
    pub fn recorded_from<'e>(&self, env: &'e Env, lease: &Lease, index: u32) -> Result<Object<'e>> {
        let lease = lease.kept.lease.clone();
        let at = StepPos::new("", index).map_err(invalid)?;
        self.call(env, move |engine| {
            let found = engine.recorded_from(&lease, at)?;
            Ok(found.map(|(at, name)| StepRef {
                branch: at.branch(),
                index: at.index(),
                name,
                fingerprint: None,
            }))
        })
    }

    #[napi(ts_return_type = "Promise<void>")]
    pub fn retry_failed<'e>(&self, env: &'e Env, workflow_id: String) -> Result<Object<'e>> {
        let id = wid(&workflow_id)?;
        self.call(env, move |engine| engine.retry_failed(&id))
    }

    /// Delete one batch of old finished runs.
    #[napi(ts_return_type = "Promise<Pruned>")]
    pub fn prune<'e>(&self, env: &'e Env, older_than_ms: f64, failed: bool) -> Result<Object<'e>> {
        let filter = PruneFilter {
            older_than: ms(older_than_ms),
            failed,
        };
        self.call(env, move |engine| {
            engine.prune(&filter).map(|pruned| Pruned {
                runs: pruned.runs as f64,
                more: pruned.more,
            })
        })
    }

    #[napi(ts_return_type = "Promise<void>")]
    pub fn cancel<'e>(&self, env: &'e Env, workflow_id: String) -> Result<Object<'e>> {
        let id = wid(&workflow_id)?;
        self.call(env, move |engine| engine.cancel(&id))
    }

    #[napi(ts_return_type = "Promise<RunInfo | null>")]
    pub fn get<'e>(&self, env: &'e Env, workflow_id: String) -> Result<Object<'e>> {
        let id = wid(&workflow_id)?;
        self.call(env, move |engine| {
            Ok(engine.get(&id)?.map(|info| RunInfo {
                name: info.name,
                status: match info.status {
                    WorkflowStatus::Pending => "pending",
                    WorkflowStatus::Completed => "completed",
                    WorkflowStatus::Failed => "failed",
                    WorkflowStatus::Cancelled => "cancelled",
                }
                .to_owned(),
                outcome: info.outcome.map(|o| Recorded::new(o, 1)),
            }))
        })
    }

    #[napi(ts_return_type = "Promise<HistoryStep[]>")]
    pub fn history<'e>(&self, env: &'e Env, workflow_id: String) -> Result<Object<'e>> {
        let id = wid(&workflow_id)?;
        self.call(env, move |engine| {
            let steps = engine.history(&id)?.into_iter();
            Ok(steps
                .map(|(at, name, outcome)| HistoryStep {
                    branch: at.branch(),
                    index: at.index(),
                    name,
                    outcome: Recorded::new(outcome, 1),
                })
                .collect::<Vec<_>>())
        })
    }

    #[napi(ts_return_type = "Promise<number | null>")]
    pub fn next_wake_at<'e>(&self, env: &'e Env) -> Result<Object<'e>> {
        self.call(env, |engine| Ok(engine.next_wake_at()?.map(|t| t as f64)))
    }

    /// Store a message. False if its key was known.
    #[napi(ts_return_type = "Promise<boolean>")]
    pub fn send<'e>(
        &self,
        env: &'e Env,
        to: String,
        topic: String,
        body: String,
        key: Option<String>,
    ) -> Result<Object<'e>> {
        let (to, body) = (wid(&to)?, json(body)?);
        self.call(env, move |engine| {
            Ok(engine.send(&to, &topic, body, key.as_deref())? == SendOutcome::Sent)
        })
    }

    #[napi(ts_return_type = "Promise<Recorded>")]
    #[allow(clippy::too_many_arguments)]
    pub fn send_step<'e>(
        &self,
        env: &'e Env,
        lease: &Lease,
        step: StepRef,
        to: String,
        topic: String,
        body: String,
        key: Option<String>,
    ) -> Result<Object<'e>> {
        let (lease, at) = (lease.kept.lease.clone(), step.pos()?);
        let (to, body) = (wid(&to)?, json(body)?);
        self.call(env, move |engine| {
            let call = step.call();
            let out = engine.send_step(&lease, at, call, &to, &topic, body, key.as_deref())?;
            Ok(Recorded::new(out, 1))
        })
    }

    /// May the run take the changed code `next.name`? `next` is the position
    /// of the branch's next step, `next_child` the number of its next child.
    #[napi(ts_return_type = "Promise<boolean>")]
    pub fn patched<'e>(
        &self,
        env: &'e Env,
        lease: &Lease,
        next: StepRef,
        next_child: u32,
    ) -> Result<Object<'e>> {
        let (lease, at) = (lease.kept.lease.clone(), next.pos()?);
        self.call(env, move |engine| {
            engine.patched(&lease, at, next_child, &next.name)
        })
    }

    /// The recorded outcome, or null while the sleep isn't over.
    #[napi(ts_return_type = "Promise<Recorded | null>")]
    pub fn begin_sleep<'e>(
        &self,
        env: &'e Env,
        lease: &Lease,
        step: StepRef,
        duration_ms: f64,
    ) -> Result<Object<'e>> {
        let (lease, at) = (lease.kept.lease.clone(), step.pos()?);
        self.call(env, move |engine| {
            let out = engine.begin_sleep(&lease, at, &step.name, ms(duration_ms))?;
            Ok(Recorded::waited(out))
        })
    }

    /// The recorded outcome, or null while there is nothing to take.
    #[napi(ts_return_type = "Promise<Recorded | null>")]
    pub fn recv<'e>(
        &self,
        env: &'e Env,
        lease: &Lease,
        step: StepRef,
        topic: String,
        timeout_ms: Option<f64>,
    ) -> Result<Object<'e>> {
        let (lease, at) = (lease.kept.lease.clone(), step.pos()?);
        self.call(env, move |engine| {
            let out = engine.recv(&lease, at, &step.name, &topic, timeout_ms.map(ms))?;
            Ok(Recorded::waited(out))
        })
    }

    #[napi(ts_return_type = "Promise<Recorded>")]
    pub fn start_child<'e>(
        &self,
        env: &'e Env,
        lease: &Lease,
        step: StepRef,
        child: ChildRequest,
    ) -> Result<Object<'e>> {
        let (lease, at) = (lease.kept.lease.clone(), step.pos()?);
        let child = ChildStart {
            id: child.workflow_id.as_deref().map(wid).transpose()?,
            name: child.workflow,
            input: Some(json(child.input)?),
            queue: child.queue,
        };
        self.call(env, move |engine| {
            let out = engine.start_child(&lease, at, step.call(), child)?;
            Ok(Recorded::new(out, 1))
        })
    }

    /// The recorded result of another run, or null while it is unfinished.
    #[napi(ts_return_type = "Promise<Recorded | null>")]
    pub fn wait_run<'e>(
        &self,
        env: &'e Env,
        lease: &Lease,
        step: StepRef,
        target: String,
        timeout_ms: Option<f64>,
    ) -> Result<Object<'e>> {
        let (lease, at, target) = (lease.kept.lease.clone(), step.pos()?, wid(&target)?);
        self.call(env, move |engine| {
            let out = engine.wait_run(&lease, at, &step.name, &target, timeout_ms.map(ms))?;
            Ok(Recorded::waited(out))
        })
    }

    /// Suspend a run whose steps at these positions all wait. False if one of
    /// them is over by now: then the lease is kept.
    #[napi(ts_return_type = "Promise<boolean>")]
    pub fn park<'e>(&self, env: &'e Env, lease: &Lease, steps: Vec<At>) -> Result<Object<'e>> {
        let lease = lease.kept.lease.clone();
        let steps = steps
            .iter()
            .map(|at| StepPos::new(&at.branch, at.index).map_err(invalid))
            .collect::<Result<Vec<_>>>()?;
        self.call(env, move |engine| {
            let out = engine.park(&lease, &steps)?;
            Ok(matches!(out, ParkOutcome::Parked { .. }))
        })
    }

    #[napi(ts_return_type = "Promise<void>")]
    pub fn set_queue<'e>(
        &self,
        env: &'e Env,
        name: String,
        max_running: Option<u32>,
        rate: Option<Rate>,
    ) -> Result<Object<'e>> {
        let limits = QueueLimits {
            max_running,
            rate: rate.map(|r| RateLimit {
                limit: r.limit,
                period: ms(r.period_ms),
            }),
        };
        self.call(env, move |engine| engine.set_queue(&name, limits))
    }

    #[allow(clippy::too_many_arguments)]
    #[napi(ts_return_type = "Promise<void>")]
    pub fn set_schedule<'e>(
        &self,
        env: &'e Env,
        name: String,
        cron: String,
        workflow: String,
        input: String,
        timezone: String,
        queue: Option<String>,
        max_delay_ms: Option<f64>,
    ) -> Result<Object<'e>> {
        let schedule = Schedule {
            workflow,
            cron,
            timezone,
            input: Some(json(input)?),
            queue,
            max_delay: max_delay_ms.map(ms),
        };
        self.call(env, move |engine| engine.set_schedule(&name, schedule))
    }

    #[napi(ts_return_type = "Promise<boolean>")]
    pub fn remove_schedule<'e>(&self, env: &'e Env, name: String) -> Result<Object<'e>> {
        self.call(env, move |engine| engine.remove_schedule(&name))
    }

    #[allow(clippy::cast_precision_loss)] // times in ms are far below 2^53
    #[napi(ts_return_type = "Promise<Array<ScheduleRow>>")]
    pub fn schedules<'e>(&self, env: &'e Env) -> Result<Object<'e>> {
        self.call(env, |engine| {
            let rows = engine.schedules()?.into_iter().map(|s| ScheduleRow {
                name: s.name,
                workflow: s.workflow,
                cron: s.cron,
                timezone: s.timezone,
                queue: s.queue,
                max_delay_ms: s.max_delay.map(|d| d.as_millis() as f64),
                next_at_ms: s.next_at_ms as f64,
                last_at_ms: s.last_at_ms.map(|t| t as f64),
            });
            Ok(rows.collect::<Vec<_>>())
        })
    }
}

/// The encodings of what the engine records itself.
#[napi(object, object_from_js = false)]
pub struct Encodings {
    pub sleep: String,
    pub recovery_limit: String,
    pub send: String,
    pub undeliverable: String,
    pub timeout: String,
    pub child: String,
    pub child_conflict: String,
    pub cancelled: String,
    pub not_found: String,
}

#[napi]
pub fn encodings() -> Encodings {
    Encodings {
        sleep: belaydb_core::SLEEP_ENCODING.into(),
        recovery_limit: belaydb_core::RECOVERY_LIMIT_ENCODING.into(),
        send: belaydb_core::SEND_ENCODING.into(),
        undeliverable: belaydb_core::UNDELIVERABLE_ENCODING.into(),
        timeout: belaydb_core::TIMEOUT_ENCODING.into(),
        child: belaydb_core::CHILD_ENCODING.into(),
        child_conflict: belaydb_core::CHILD_CONFLICT_ENCODING.into(),
        cancelled: belaydb_core::CANCELLED_ENCODING.into(),
        not_found: belaydb_core::NOT_FOUND_ENCODING.into(),
    }
}

/// Version of this binding, to compare with the package's.
#[napi]
pub fn version() -> String {
    env!("CARGO_PKG_VERSION").to_owned()
}

/// Version of the SQLite library inside.
#[napi]
pub fn sqlite_version() -> String {
    Store::sqlite_version().to_owned()
}

/// A random worker id.
#[napi]
pub fn random_worker_id() -> String {
    WorkerId::random(&mut SplitMix64::from_entropy()).to_string()
}

/// Stable key for a step of a run (G4).
#[napi]
pub fn idempotency_key(
    workflow_id: String,
    round: u32,
    branch: String,
    index: u32,
) -> Result<String> {
    let at = StepPos::new(&branch, index).map_err(invalid)?;
    Ok(step_idempotency_key(&wid(&workflow_id)?, round, at))
}

/// The operator command line. `args` starts with the program's name; returns
/// the exit code.
#[napi]
pub fn cli_main(args: Vec<String>) -> u32 {
    belaydb_cli::main(args.into_iter().map(Into::into)).into()
}
