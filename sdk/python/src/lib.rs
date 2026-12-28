//! Native extension module `belaydb._native`: thin bindings to the engine.
//!
//! Not public API; the pure-Python package `belaydb` (python/belaydb/) builds
//! the user-facing SDK on top (sdk/python/API.md). Rules:
//! - Every engine call releases the GIL (`py.detach`), so a slow SQLite
//!   commit never blocks other Python threads.
//! - Payloads cross the boundary as `bytes` + encoding tag; the bindings never
//!   interpret them (DECISIONS D8).
//! - Engine errors map to the exception classes defined here, which the
//!   Python package re-exports.

use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use belaydb_core::{
    ChildStart, Clock, Engine as CoreEngine, EngineConfig, EngineError, FailOutcome,
    Lease as CoreLease, ManualClock as CoreManualClock, Outcome, ParkOutcome, Payload,
    PostponeOutcome, PruneFilter, QueueLimits, RateLimit, RetryPolicy, RunRef, Schedule,
    SendOutcome, SleepOutcome, SplitMix64, StartOutcome, StepCall, StepPos, StepTransaction,
    SystemClock, WaitOutcome, WorkerId, WorkflowId, WorkflowInfo, WorkflowStatus,
    step_idempotency_key,
};
use belaydb_storage::rusqlite::types::Value;
use belaydb_storage::{
    SqlParams, SqlResult, Store, StoreConfig, StoreError, Synchronous,
    Transaction as CoreTransaction,
};
use pyo3::exceptions::{PyException, PyTypeError, PyValueError};
use pyo3::prelude::*;
use pyo3::types::{PyBool, PyBytes, PyDict, PyFloat, PyInt, PyList, PyString, PyTuple};

pyo3::create_exception!(
    _native,
    BelayError,
    PyException,
    "Base class of all belaydb errors."
);
pyo3::create_exception!(
    _native,
    StorageError,
    BelayError,
    "Database failure. `.retryable` is True when retrying may succeed."
);
pyo3::create_exception!(
    _native,
    DatabaseReplacedError,
    StorageError,
    "The write-ahead log was deleted under the open database (assumption A7)."
);
pyo3::create_exception!(
    _native,
    SqlError,
    BelayError,
    "The user's SQL failed or was refused, or its transaction is over."
);
pyo3::create_exception!(_native, NotFoundError, BelayError, "Unknown workflow id.");
pyo3::create_exception!(
    _native,
    AlreadyFinishedError,
    BelayError,
    "The run is in a terminal state."
);
pyo3::create_exception!(
    _native,
    LeaseLostError,
    BelayError,
    "The caller's lease is no longer valid (G6)."
);
pyo3::create_exception!(
    _native,
    DivergenceError,
    BelayError,
    "Replay called a different step than the history has (G10)."
);
pyo3::create_exception!(
    _native,
    StepAlreadyRecordedError,
    BelayError,
    "This step position already has a checkpoint (G3)."
);

pyo3::create_exception!(
    _native,
    NotFailedError,
    BelayError,
    "Only a failed run can be retried."
);
pyo3::create_exception!(
    _native,
    PayloadTooLargeError,
    BelayError,
    "An input, step result or output is over the size limit."
);

fn storage_error(py: Python<'_>, msg: String, retryable: bool) -> PyErr {
    with_retryable(py, StorageError::new_err(msg), retryable)
}

fn with_retryable(py: Python<'_>, err: PyErr, retryable: bool) -> PyErr {
    // Attaching an attribute to a fresh exception object cannot fail in
    // practice; if it ever did, the error is still raised without it.
    let _ = err.value(py).setattr("retryable", retryable);
    err
}

fn store_err(py: Python<'_>, e: StoreError) -> PyErr {
    let (msg, retryable) = (e.to_string(), e.is_retryable());
    match e {
        StoreError::Sql { code, .. } => return sql_err(py, msg, code),
        StoreError::TransactionTooLong { .. } | StoreError::TransactionOver => {
            return sql_err(py, msg, None);
        }
        StoreError::InsideTransaction => return BelayError::new_err(msg),
        _ => {}
    }
    if matches!(e, StoreError::WalReplaced { .. }) {
        return with_retryable(py, DatabaseReplacedError::new_err(msg), retryable);
    }
    storage_error(py, msg, retryable)
}

fn sql_err(py: Python<'_>, msg: String, code: Option<i32>) -> PyErr {
    let err = SqlError::new_err(msg);
    // As in `with_retryable`.
    let _ = err.value(py).setattr("sqlite_errorcode", code);
    err
}

fn sql_value(v: &Bound<'_, PyAny>) -> PyResult<Value> {
    if v.is_none() {
        Ok(Value::Null)
    } else if v.is_instance_of::<PyBool>() || v.is_instance_of::<PyInt>() {
        Ok(Value::Integer(v.extract()?)) // OverflowError beyond 64 bits
    } else if v.is_instance_of::<PyFloat>() {
        Ok(Value::Real(v.extract()?))
    } else if v.is_instance_of::<PyString>() {
        Ok(Value::Text(v.extract()?))
    } else if v.is_instance_of::<PyBytes>() {
        Ok(Value::Blob(v.extract()?))
    } else {
        Err(PyTypeError::new_err(format!(
            "SQL parameters must be None, bool, int, float, str or bytes, not {}",
            v.get_type().name()?
        )))
    }
}

fn sql_params(params: &Bound<'_, PyAny>) -> PyResult<SqlParams> {
    if let Ok(named) = params.cast::<PyDict>() {
        let pairs = named
            .iter()
            .map(|(k, v)| Ok((k.extract()?, sql_value(&v)?)));
        return Ok(SqlParams::Named(pairs.collect::<PyResult<_>>()?));
    }
    // Not any iterable: a str would silently become one value per character.
    if !params.is_instance_of::<PyList>() && !params.is_instance_of::<PyTuple>() {
        return Err(PyTypeError::new_err(
            "SQL parameters must be a list, a tuple or a dict",
        ));
    }
    let values = params.try_iter()?.map(|v| sql_value(&v?));
    Ok(SqlParams::Positional(values.collect::<PyResult<_>>()?))
}

type SqlRows<'py> = (Vec<String>, Vec<Bound<'py, PyTuple>>, u64, Option<i64>);

/// (columns, rows, rowcount, lastrowid) for Python.
fn sql_result(py: Python<'_>, result: SqlResult) -> PyResult<SqlRows<'_>> {
    let value = |v: Value| -> PyResult<Bound<'_, PyAny>> {
        Ok(match v {
            Value::Null => py.None().into_bound(py),
            Value::Integer(n) => n.into_pyobject(py)?.into_any(),
            Value::Real(x) => x.into_pyobject(py)?.into_any(),
            Value::Text(s) => s.into_pyobject(py)?.into_any(),
            Value::Blob(b) => PyBytes::new(py, &b).into_any(),
        })
    };
    let rows = result.rows.into_iter().map(|row| {
        let row = row.into_iter().map(value).collect::<PyResult<Vec<_>>>()?;
        PyTuple::new(py, row)
    });
    Ok((
        result.columns,
        rows.collect::<PyResult<_>>()?,
        result.changed,
        result.last_insert_rowid,
    ))
}

enum OpenTransaction {
    Step(Box<StepTransaction>),
    Plain(CoreTransaction<EngineError>),
}

/// An open write transaction; `None` once it is over.
#[pyclass(frozen, module = "belaydb._native")]
struct Transaction {
    inner: Mutex<Option<OpenTransaction>>,
}

impl Transaction {
    fn new(tx: OpenTransaction) -> Self {
        Self {
            inner: Mutex::new(Some(tx)),
        }
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, Option<OpenTransaction>> {
        self.inner.lock().unwrap_or_else(|e| e.into_inner())
    }
}

#[pymethods]
impl Transaction {
    fn execute<'py>(
        &self,
        py: Python<'py>,
        sql: String,
        params: &Bound<'py, PyAny>,
    ) -> PyResult<SqlRows<'py>> {
        let params = sql_params(params)?;
        let result = py.detach(|| match &*self.lock() {
            Some(OpenTransaction::Step(tx)) => tx.execute(sql, params),
            Some(OpenTransaction::Plain(tx)) => tx.execute(sql, params),
            None => Err(StoreError::TransactionOver.into()),
        });
        sql_result(py, result.map_err(|e| engine_err(py, e))?)
    }

    /// Commit, with the step's result if it is a step's transaction.
    fn commit(&self, py: Python<'_>, data: &[u8], encoding: &str) -> PyResult<()> {
        let result = payload(data, encoding)?;
        py.detach(|| {
            let tx = self.lock().take();
            match tx {
                Some(OpenTransaction::Step(tx)) => tx.commit(result),
                Some(OpenTransaction::Plain(tx)) => tx.commit(|_| Ok(())),
                None => Err(StoreError::TransactionOver.into()),
            }
        })
        .map_err(|e| engine_err(py, e))
    }

    /// Undo everything. Does nothing if the transaction is over.
    fn rollback(&self, py: Python<'_>) {
        py.detach(|| drop(self.lock().take()));
    }
}

fn engine_err(py: Python<'_>, e: EngineError) -> PyErr {
    let msg = e.to_string();
    match e {
        EngineError::Store(s) => store_err(py, s),
        EngineError::LeaseLost { .. } => LeaseLostError::new_err(msg),
        EngineError::Divergence { .. } | EngineError::ArgumentsChanged { .. } => {
            DivergenceError::new_err(msg)
        }
        EngineError::StepAlreadyRecorded { .. } => StepAlreadyRecordedError::new_err(msg),
        EngineError::NotFound(_) => NotFoundError::new_err(msg),
        EngineError::AlreadyFinished { .. } => AlreadyFinishedError::new_err(msg),
        EngineError::NotFailed { .. } => NotFailedError::new_err(msg),
        EngineError::PayloadTooLarge { .. } => PayloadTooLargeError::new_err(msg),
        EngineError::InvalidArgument(_) | EngineError::QueueNotFound(_) => {
            PyValueError::new_err(msg)
        }
        EngineError::Corrupt(_) => storage_error(py, msg, false),
        _ => BelayError::new_err(msg),
    }
}

fn wid(id: &str) -> PyResult<WorkflowId> {
    WorkflowId::new(id).map_err(|e| PyValueError::new_err(e.to_string()))
}

/// A step position: `index` within the parallel branch with path `branch`
/// ("" is the run's main line).
fn pos(branch: &str, index: u32) -> PyResult<StepPos> {
    StepPos::new(branch, index).map_err(|e| PyValueError::new_err(e.to_string()))
}

fn payload(bytes: &[u8], encoding: &str) -> PyResult<Payload> {
    Payload::new(bytes, encoding).map_err(|e| PyValueError::new_err(e.to_string()))
}

fn outcome(kind: &str, bytes: &[u8], encoding: &str) -> PyResult<Outcome> {
    let p = payload(bytes, encoding)?;
    match kind {
        "ok" => Ok(Outcome::Ok(p)),
        "err" => Ok(Outcome::Err(p)),
        other => Err(PyValueError::new_err(format!(
            "outcome kind must be 'ok' or 'err', got {other:?}"
        ))),
    }
}

/// (kind, bytes, encoding) for Python.
fn outcome_tuple(py: Python<'_>, o: Outcome) -> (String, Py<PyBytes>, String) {
    let (kind, p) = match o {
        Outcome::Ok(p) => ("ok", p),
        Outcome::Err(p) => ("err", p),
    };
    (
        kind.to_owned(),
        PyBytes::new(py, &p.bytes).unbind(),
        p.encoding,
    )
}

fn wait_tuple(py: Python<'_>, out: WaitOutcome) -> Option<(String, Py<PyBytes>, String)> {
    match out {
        WaitOutcome::Done(outcome) => Some(outcome_tuple(py, outcome)),
        WaitOutcome::Waiting { .. } => None,
    }
}

fn ms(seconds_ms: u64) -> Duration {
    Duration::from_millis(seconds_ms)
}

/// A clock that only moves when told to. For tests (API.md section 9).
#[pyclass(frozen, module = "belaydb._native")]
struct ManualClock {
    inner: Arc<CoreManualClock>,
}

#[pymethods]
impl ManualClock {
    #[new]
    #[pyo3(signature = (start_ms = 1_767_225_600_000))]
    fn new(start_ms: u64) -> Self {
        Self {
            inner: Arc::new(CoreManualClock::new(start_ms)),
        }
    }

    /// Move time forward by `seconds` (wall clock and monotonic).
    fn advance(&self, seconds: f64) -> PyResult<()> {
        if !seconds.is_finite() || seconds < 0.0 {
            return Err(PyValueError::new_err(
                "seconds must be a finite number >= 0",
            ));
        }
        self.inner.advance(Duration::from_secs_f64(seconds));
        Ok(())
    }

    /// Set wall-clock time to `ms` since the epoch (may go backward).
    fn set(&self, ms: u64) {
        self.inner.set_wall_ms(ms);
    }

    fn now_ms(&self) -> u64 {
        self.inner.now_unix_ms()
    }
}

/// Permission to execute one run (engine `Lease`). Immutable.
#[pyclass(frozen, module = "belaydb._native")]
struct Lease {
    inner: CoreLease,
}

#[pymethods]
impl Lease {
    #[getter]
    fn workflow_id(&self) -> &str {
        self.inner.workflow_id.as_str()
    }
    #[getter]
    fn name(&self) -> &str {
        &self.inner.name
    }
    #[getter]
    fn input<'py>(&self, py: Python<'py>) -> Option<Bound<'py, PyBytes>> {
        self.inner
            .input
            .as_ref()
            .map(|p| PyBytes::new(py, &p.bytes))
    }
    #[getter]
    fn input_encoding(&self) -> Option<&str> {
        self.inner.input.as_ref().map(|p| p.encoding.as_str())
    }
    #[getter]
    fn owner(&self) -> &str {
        self.inner.owner.as_str()
    }
    #[getter]
    fn attempt(&self) -> u32 {
        self.inner.attempt
    }
    #[getter]
    fn round(&self) -> u32 {
        self.inner.round
    }
    #[getter]
    fn expires_at_ms(&self) -> u64 {
        self.inner.expires_at_ms
    }
    fn __repr__(&self) -> String {
        format!(
            "Lease(workflow_id={:?}, attempt={}, expires_at_ms={})",
            self.inner.workflow_id.as_str(),
            self.inner.attempt,
            self.inner.expires_at_ms
        )
    }
}

fn status_str(s: WorkflowStatus) -> &'static str {
    match s {
        WorkflowStatus::Pending => "pending",
        WorkflowStatus::Completed => "completed",
        WorkflowStatus::Failed => "failed",
        WorkflowStatus::Cancelled => "cancelled",
    }
}

fn info_dict<'py>(py: Python<'py>, info: WorkflowInfo) -> PyResult<Bound<'py, PyDict>> {
    let d = PyDict::new(py);
    d.set_item("workflow_id", info.id.as_str())?;
    d.set_item("name", &info.name)?;
    d.set_item("status", status_str(info.status))?;
    d.set_item("outcome", info.outcome.map(|o| outcome_tuple(py, o)))?;
    d.set_item("attempt", info.attempt)?;
    d.set_item("round", info.round)?;
    d.set_item("lease_owner", info.lease_owner)?;
    d.set_item("lease_expires_at_ms", info.lease_expires_at_ms)?;
    d.set_item("created_at_ms", info.created_at_ms)?;
    d.set_item("updated_at_ms", info.updated_at_ms)?;
    Ok(d)
}

/// The run whose history is asked for.
#[derive(FromPyObject)]
enum RunArg<'py> {
    Lease(PyRef<'py, Lease>),
    Id(String),
}

/// Owns what a [`RunRef`] borrows.
enum AskedRun<'a> {
    Lease(&'a CoreLease),
    Id(WorkflowId),
}

impl RunArg<'_> {
    fn as_run(&self) -> PyResult<AskedRun<'_>> {
        Ok(match self {
            RunArg::Lease(lease) => AskedRun::Lease(&lease.inner),
            RunArg::Id(id) => AskedRun::Id(wid(id)?),
        })
    }
}

impl<'a> From<&'a AskedRun<'a>> for RunRef<'a> {
    fn from(run: &'a AskedRun<'a>) -> Self {
        match run {
            AskedRun::Lease(lease) => (*lease).into(),
            AskedRun::Id(id) => id.into(),
        }
    }
}

/// The engine over one database file.
#[pyclass(frozen, module = "belaydb._native")]
struct Engine {
    /// `None` once closed.
    engine: Mutex<Option<CoreEngine>>,
    clock: Arc<dyn Clock>,
    warnings: Vec<String>,
}

impl Engine {
    /// The engine for one call. Closing doesn't cut off a call under way.
    fn open(&self) -> PyResult<CoreEngine> {
        let engine = self.engine.lock().unwrap_or_else(|e| e.into_inner());
        engine
            .clone()
            .ok_or_else(|| BelayError::new_err("this App is closed"))
    }
}

#[pymethods]
impl Engine {
    #[new]
    #[allow(clippy::too_many_arguments)] // mirrors the Python call signature
    #[pyo3(signature = (path, *, lease_ms = 30_000, synchronous = "full", clock = None, seed = None,
                        max_recoveries = None, max_payload_bytes = None,
                        max_transaction_ms = None))]
    fn new(
        py: Python<'_>,
        path: PathBuf,
        lease_ms: u64,
        synchronous: &str,
        clock: Option<&ManualClock>,
        seed: Option<u64>,
        max_recoveries: Option<u32>,
        max_payload_bytes: Option<usize>,
        max_transaction_ms: Option<u64>,
    ) -> PyResult<Self> {
        let mut config = StoreConfig::new(path);
        config.synchronous = match synchronous {
            "full" => Synchronous::Full,
            "normal" => Synchronous::Normal,
            other => {
                return Err(PyValueError::new_err(format!(
                    "synchronous must be 'full' or 'normal', got {other:?}"
                )));
            }
        };
        if lease_ms == 0 {
            return Err(PyValueError::new_err("lease_ms must be > 0"));
        }
        let store = py
            .detach(|| Store::open(config))
            .map_err(|e| store_err(py, e))?;
        let warnings = store.warnings().iter().map(ToString::to_string).collect();
        let clock: Arc<dyn Clock> = match clock {
            Some(c) => c.inner.clone(),
            None => Arc::new(SystemClock::new()),
        };
        let defaults = EngineConfig::default();
        let mut engine = CoreEngine::new(
            Arc::new(store),
            clock.clone(),
            EngineConfig {
                lease_duration: ms(lease_ms),
                max_recoveries: max_recoveries.unwrap_or(defaults.max_recoveries),
                max_payload_bytes: max_payload_bytes.unwrap_or(defaults.max_payload_bytes),
                max_transaction: max_transaction_ms.map_or(defaults.max_transaction, ms),
            },
        );
        if let Some(seed) = seed {
            engine = engine.with_rng(SplitMix64::from_seed(seed));
        }
        Ok(Self {
            engine: Mutex::new(Some(engine)),
            clock,
            warnings,
        })
    }

    /// Close the file, whoever still refers to this object. Later calls fail.
    fn close(&self, py: Python<'_>) {
        py.detach(|| {
            let engine = self.engine.lock().unwrap_or_else(|e| e.into_inner()).take();
            drop(engine);
        });
    }

    /// Warnings about weakened guarantees (e.g. synchronous=normal).
    #[getter]
    fn warnings(&self) -> Vec<String> {
        self.warnings.clone()
    }

    /// Engine time in ms since the epoch (the manual clock, if one is used).
    fn now_ms(&self) -> u64 {
        self.clock.now_unix_ms()
    }

    /// Returns (started, name, status, same_input). `started` is False when a
    /// run with this id already existed (G2); then the rest describes that run.
    #[pyo3(signature = (workflow_id, name, input = None, encoding = None, queue = None))]
    #[allow(clippy::too_many_arguments)]
    fn start_workflow(
        &self,
        py: Python<'_>,
        workflow_id: &str,
        name: &str,
        input: Option<&[u8]>,
        encoding: Option<&str>,
        queue: Option<&str>,
    ) -> PyResult<(bool, String, String, bool)> {
        let engine = self.open()?;
        let id = wid(workflow_id)?;
        let input = match (input, encoding) {
            (Some(b), Some(e)) => Some(payload(b, e)?),
            (None, None) => None,
            _ => {
                return Err(PyValueError::new_err(
                    "input and encoding must be given together",
                ));
            }
        };
        let out = py
            .detach(|| match queue {
                Some(queue) => engine.start_in_queue(&id, name, input, queue),
                None => engine.start_workflow(&id, name, input),
            })
            .map_err(|e| engine_err(py, e))?;
        Ok(match out {
            StartOutcome::Started => (true, name.to_owned(), "pending".to_owned(), true),
            StartOutcome::AlreadyExists {
                name,
                status,
                same_input,
            } => (false, name, status_str(status).to_owned(), same_input),
        })
    }

    fn claim(&self, py: Python<'_>, worker_id: &str, limit: usize) -> PyResult<Vec<Lease>> {
        let engine = self.open()?;
        let worker = WorkerId::new(worker_id).map_err(|e| PyValueError::new_err(e.to_string()))?;
        let leases = py
            .detach(|| engine.claim(&worker, limit))
            .map_err(|e| engine_err(py, e))?;
        Ok(leases.into_iter().map(|inner| Lease { inner }).collect())
    }

    fn renew(&self, py: Python<'_>, lease: &Lease) -> PyResult<Lease> {
        let engine = self.open()?;
        let inner = py
            .detach(|| engine.renew(&lease.inner))
            .map_err(|e| engine_err(py, e))?;
        Ok(Lease { inner })
    }

    fn release(&self, py: Python<'_>, lease: &Lease) -> PyResult<()> {
        let engine = self.open()?;
        py.detach(|| engine.release(&lease.inner))
            .map_err(|e| engine_err(py, e))
    }

    /// (leases, given_up): like `claim`, plus [(workflow_id, name)] of the runs
    /// this call failed because they kept losing their worker.
    #[allow(clippy::type_complexity)] // the Python return type
    fn claim_reporting(
        &self,
        py: Python<'_>,
        worker_id: &str,
        limit: usize,
    ) -> PyResult<(Vec<Lease>, Vec<(String, String)>)> {
        let engine = self.open()?;
        let worker = WorkerId::new(worker_id).map_err(|e| PyValueError::new_err(e.to_string()))?;
        let claimed = py
            .detach(|| engine.claim_reporting(&worker, limit))
            .map_err(|e| engine_err(py, e))?;
        let leases = claimed.leases.into_iter();
        let given_up = claimed.given_up.into_iter();
        Ok((
            leases.map(|inner| Lease { inner }).collect(),
            given_up.map(|(id, name)| (id.to_string(), name)).collect(),
        ))
    }

    /// End this round of the run and begin the next one with this input (G17).
    fn continue_as_new(
        &self,
        py: Python<'_>,
        lease: &Lease,
        data: &[u8],
        encoding: &str,
    ) -> PyResult<()> {
        let engine = self.open()?;
        let input = payload(data, encoding)?;
        py.detach(|| engine.continue_as_new(&lease.inner, Some(input)))
            .map_err(|e| engine_err(py, e))
    }

    /// None, or (kind, bytes, encoding, attempts) with kind 'ok' | 'err'.
    /// `run`: a lease, or an ID for whichever round the run is in.
    #[allow(clippy::type_complexity)] // the Python return type
    #[pyo3(signature = (run, index, name, branch = "", fingerprint = None))]
    fn lookup_step(
        &self,
        py: Python<'_>,
        run: RunArg<'_>,
        index: u32,
        name: &str,
        branch: &str,
        fingerprint: Option<&[u8]>,
    ) -> PyResult<Option<(String, Py<PyBytes>, String, u32)>> {
        let engine = self.open()?;
        let run = run.as_run()?;
        let at = pos(branch, index)?;
        let found = py
            .detach(|| {
                let call = StepCall::new(name, fingerprint);
                engine.find_step(&run, at, call)
            })
            .map_err(|e| engine_err(py, e))?;
        Ok(found.map(|step| {
            let (kind, bytes, encoding) = outcome_tuple(py, step.outcome);
            (kind, bytes, encoding, step.attempts)
        }))
    }

    #[allow(clippy::too_many_arguments)] // mirrors the Python call signature
    #[pyo3(signature = (lease, index, name, kind, data, encoding, branch = "",
                        fingerprint = None))]
    fn record_step(
        &self,
        py: Python<'_>,
        lease: &Lease,
        index: u32,
        name: &str,
        kind: &str,
        data: &[u8],
        encoding: &str,
        branch: &str,
        fingerprint: Option<&[u8]>,
    ) -> PyResult<()> {
        let engine = self.open()?;
        let o = outcome(kind, data, encoding)?;
        let at = pos(branch, index)?;
        let call = StepCall::new(name, fingerprint);
        py.detach(|| engine.record_step(&lease.inner, at, call, o))
            .map_err(|e| engine_err(py, e))
    }

    /// Begin a step whose SQL commits together with its result (G5).
    #[pyo3(signature = (lease, index, name, branch = "", fingerprint = None))]
    fn begin_step(
        &self,
        py: Python<'_>,
        lease: &Lease,
        index: u32,
        name: &str,
        branch: &str,
        fingerprint: Option<&[u8]>,
    ) -> PyResult<Transaction> {
        let engine = self.open()?;
        let at = pos(branch, index)?;
        let call = StepCall::new(name, fingerprint);
        py.detach(|| engine.begin_step(&lease.inner, at, call))
            .map(|tx| Transaction::new(OpenTransaction::Step(Box::new(tx))))
            .map_err(|e| engine_err(py, e))
    }

    fn begin_transaction(&self, py: Python<'_>) -> PyResult<Transaction> {
        let engine = self.open()?;
        py.detach(|| engine.begin_transaction())
            .map(|tx| Transaction::new(OpenTransaction::Plain(tx)))
            .map_err(|e| engine_err(py, e))
    }

    /// Run a statement of the user that only reads.
    fn query<'py>(
        &self,
        py: Python<'py>,
        sql: &str,
        params: &Bound<'py, PyAny>,
    ) -> PyResult<SqlRows<'py>> {
        let engine = self.open()?;
        let params = sql_params(params)?;
        let result = py
            .detach(|| engine.query(sql, &params))
            .map_err(|e| engine_err(py, e))?;
        sql_result(py, result)
    }

    /// None if the sleep is over (or zero); else the wake-up deadline in ms.
    /// A non-None result means the lease was given back: stop the run.
    #[pyo3(signature = (lease, index, name, duration_ms, branch = ""))]
    fn sleep(
        &self,
        py: Python<'_>,
        lease: &Lease,
        index: u32,
        name: &str,
        duration_ms: u64,
        branch: &str,
    ) -> PyResult<Option<u64>> {
        let engine = self.open()?;
        let at = pos(branch, index)?;
        let out = py
            .detach(|| engine.sleep(&lease.inner, at, name, ms(duration_ms)))
            .map_err(|e| engine_err(py, e))?;
        Ok(match out {
            SleepOutcome::Elapsed => None,
            SleepOutcome::Sleeping { wake_at_ms } => Some(wake_at_ms),
        })
    }

    /// The recorded outcome once the sleep is over, or None before. The run
    /// keeps its lease; `park` suspends it.
    #[pyo3(signature = (lease, index, name, duration_ms, branch = ""))]
    fn begin_sleep(
        &self,
        py: Python<'_>,
        lease: &Lease,
        index: u32,
        name: &str,
        duration_ms: u64,
        branch: &str,
    ) -> PyResult<Option<(String, Py<PyBytes>, String)>> {
        let engine = self.open()?;
        let at = pos(branch, index)?;
        let out = py
            .detach(|| engine.begin_sleep(&lease.inner, at, name, ms(duration_ms)))
            .map_err(|e| engine_err(py, e))?;
        Ok(wait_tuple(py, out))
    }

    /// May the run take the changed code `name`? `index` is the branch's next
    /// step, `next_child` the number of the next branch it starts.
    fn patched(
        &self,
        py: Python<'_>,
        lease: &Lease,
        branch: &str,
        index: u32,
        next_child: u32,
        name: &str,
    ) -> PyResult<bool> {
        let engine = self.open()?;
        let at = pos(branch, index)?;
        py.detach(|| engine.patched(&lease.inner, at, next_child, name))
            .map_err(|e| engine_err(py, e))
    }

    /// ('retry', failures, wake_at_ms) — lease given back, stop the run — or
    /// ('gave_up', attempts, None) — the error is now the step's outcome.
    #[allow(clippy::too_many_arguments)] // mirrors the Python call signature
    #[pyo3(signature = (lease, index, name, error, encoding, max_attempts,
                        initial_backoff_ms, max_backoff_ms, branch = "", fingerprint = None))]
    fn fail_step(
        &self,
        py: Python<'_>,
        lease: &Lease,
        index: u32,
        name: &str,
        error: &[u8],
        encoding: &str,
        max_attempts: u32,
        initial_backoff_ms: u64,
        max_backoff_ms: u64,
        branch: &str,
        fingerprint: Option<&[u8]>,
    ) -> PyResult<(String, u32, Option<u64>)> {
        let engine = self.open()?;
        let at = pos(branch, index)?;
        let err = payload(error, encoding)?;
        let policy = RetryPolicy {
            max_attempts,
            initial_backoff: ms(initial_backoff_ms),
            max_backoff: ms(max_backoff_ms),
        };
        let out = py
            .detach(|| {
                let call = StepCall::new(name, fingerprint);
                engine.fail_step(&lease.inner, at, call, err, &policy)
            })
            .map_err(|e| engine_err(py, e))?;
        Ok(match out {
            FailOutcome::RetryScheduled {
                failures,
                wake_at_ms,
            } => ("retry".to_owned(), failures, Some(wake_at_ms)),
            FailOutcome::GaveUp { attempts } => ("gave_up".to_owned(), attempts, None),
        })
    }

    /// The step says "not yet" (G18). (True, until_ms): it is executed again
    /// from then on, and the lease is kept. (False, attempts): it said so
    /// longer than `timeout_ms`, and `error` is now its outcome.
    #[allow(clippy::too_many_arguments)] // mirrors the Python call signature
    #[pyo3(signature = (lease, index, name, delay_ms, timeout_ms, error, encoding,
                        branch = "", fingerprint = None))]
    fn postpone_step(
        &self,
        py: Python<'_>,
        lease: &Lease,
        index: u32,
        name: &str,
        delay_ms: u64,
        timeout_ms: Option<u64>,
        error: &[u8],
        encoding: &str,
        branch: &str,
        fingerprint: Option<&[u8]>,
    ) -> PyResult<(bool, u64)> {
        let engine = self.open()?;
        let at = pos(branch, index)?;
        let error = payload(error, encoding)?;
        let out = py
            .detach(|| {
                let call = StepCall::new(name, fingerprint);
                let limit = timeout_ms.map(|t| (ms(t), error));
                engine.postpone_step(&lease.inner, at, call, ms(delay_ms), limit)
            })
            .map_err(|e| engine_err(py, e))?;
        Ok(match out {
            PostponeOutcome::Postponed { until_ms } => (true, until_ms),
            PostponeOutcome::TimedOut { attempts } => (false, u64::from(attempts)),
        })
    }

    /// Until when a step that said "not yet" must not be executed (ms), or
    /// None if it may be now.
    #[pyo3(signature = (lease, index, branch = ""))]
    fn postponed_until(
        &self,
        py: Python<'_>,
        lease: &Lease,
        index: u32,
        branch: &str,
    ) -> PyResult<Option<u64>> {
        let engine = self.open()?;
        let at = pos(branch, index)?;
        py.detach(|| engine.postponed_until(&lease.inner, at))
            .map_err(|e| engine_err(py, e))
    }

    fn complete(
        &self,
        py: Python<'_>,
        lease: &Lease,
        kind: &str,
        data: &[u8],
        encoding: &str,
    ) -> PyResult<()> {
        let engine = self.open()?;
        let o = outcome(kind, data, encoding)?;
        py.detach(|| engine.complete(&lease.inner, o))
            .map_err(|e| engine_err(py, e))
    }

    /// (branch, index, name) of the first recorded step of `branch` at or
    /// after `index`, or None. `run`: as in `lookup_step`.
    #[pyo3(signature = (run, index, branch = ""))]
    fn recorded_from(
        &self,
        py: Python<'_>,
        run: RunArg<'_>,
        index: u32,
        branch: &str,
    ) -> PyResult<Option<(String, u32, String)>> {
        let engine = self.open()?;
        let run = run.as_run()?;
        let at = pos(branch, index)?;
        let found = py
            .detach(|| engine.recorded_from(&run, at))
            .map_err(|e| engine_err(py, e))?;
        Ok(found.map(|(at, name)| (at.branch(), at.index(), name)))
    }

    /// Put a failed run back to pending.
    fn retry_failed(&self, py: Python<'_>, workflow_id: &str) -> PyResult<()> {
        let engine = self.open()?;
        let id = wid(workflow_id)?;
        py.detach(|| engine.retry_failed(&id))
            .map_err(|e| engine_err(py, e))
    }

    /// Delete one batch of old finished runs: (how many, whether more are left).
    fn prune(&self, py: Python<'_>, older_than_ms: u64, failed: bool) -> PyResult<(u64, bool)> {
        let engine = self.open()?;
        let filter = PruneFilter {
            older_than: ms(older_than_ms),
            failed,
        };
        py.detach(|| engine.prune(&filter))
            .map(|pruned| (pruned.runs, pruned.more))
            .map_err(|e| engine_err(py, e))
    }

    fn cancel(&self, py: Python<'_>, workflow_id: &str) -> PyResult<()> {
        let engine = self.open()?;
        let id = wid(workflow_id)?;
        py.detach(|| engine.cancel(&id))
            .map_err(|e| engine_err(py, e))
    }

    /// None, or a dict: workflow_id, name, status, outcome (None or
    /// (kind, bytes, encoding)), attempt, lease_owner, lease_expires_at_ms,
    /// created_at_ms, updated_at_ms.
    fn get<'py>(&self, py: Python<'py>, workflow_id: &str) -> PyResult<Option<Bound<'py, PyDict>>> {
        let engine = self.open()?;
        let id = wid(workflow_id)?;
        let info = py
            .detach(|| engine.get(&id))
            .map_err(|e| engine_err(py, e))?;
        info.map(|i| info_dict(py, i)).transpose()
    }

    /// Runs, newest first; `status` filters ('pending', 'completed', ...).
    #[pyo3(signature = (status = None, limit = 100))]
    fn list<'py>(
        &self,
        py: Python<'py>,
        status: Option<&str>,
        limit: usize,
    ) -> PyResult<Vec<Bound<'py, PyDict>>> {
        let engine = self.open()?;
        let status = match status {
            None => None,
            Some("pending") => Some(WorkflowStatus::Pending),
            Some("completed") => Some(WorkflowStatus::Completed),
            Some("failed") => Some(WorkflowStatus::Failed),
            Some("cancelled") => Some(WorkflowStatus::Cancelled),
            Some(other) => {
                return Err(PyValueError::new_err(format!("unknown status {other:?}")));
            }
        };
        let rows = py
            .detach(|| engine.list(status, limit))
            .map_err(|e| engine_err(py, e))?;
        rows.into_iter().map(|i| info_dict(py, i)).collect()
    }

    /// [(index, name, kind, bytes, encoding, branch)]: the main line (branch
    /// "") first, then each parallel branch, in index order.
    #[allow(clippy::type_complexity)]
    fn history(
        &self,
        py: Python<'_>,
        workflow_id: &str,
    ) -> PyResult<Vec<(u32, String, String, Py<PyBytes>, String, String)>> {
        let engine = self.open()?;
        let id = wid(workflow_id)?;
        let steps = py
            .detach(|| engine.history(&id))
            .map_err(|e| engine_err(py, e))?;
        Ok(steps
            .into_iter()
            .map(|(at, name, o)| {
                let (kind, bytes, enc) = outcome_tuple(py, o);
                (at.index(), name, kind, bytes, enc, at.branch())
            })
            .collect())
    }

    /// Earliest suspended-run deadline (ms), or None.
    fn next_wake_at(&self, py: Python<'_>) -> PyResult<Option<u64>> {
        let engine = self.open()?;
        py.detach(|| engine.next_wake_at())
            .map_err(|e| engine_err(py, e))
    }

    /// Store a message. True if it is new, False if its key was known.
    #[pyo3(signature = (to, topic, data, encoding, key = None))]
    fn send(
        &self,
        py: Python<'_>,
        to: &str,
        topic: &str,
        data: &[u8],
        encoding: &str,
        key: Option<&str>,
    ) -> PyResult<bool> {
        let engine = self.open()?;
        let (to, body) = (wid(to)?, payload(data, encoding)?);
        let sent = py
            .detach(|| engine.send(&to, topic, body, key))
            .map_err(|e| engine_err(py, e))?;
        Ok(sent == SendOutcome::Sent)
    }

    /// Send as a step. Returns the recorded outcome.
    #[pyo3(signature = (lease, index, name, to, topic, data, encoding, key = None, branch = "", fingerprint = None))]
    #[allow(clippy::too_many_arguments)]
    fn send_step(
        &self,
        py: Python<'_>,
        lease: &Lease,
        index: u32,
        name: &str,
        to: &str,
        topic: &str,
        data: &[u8],
        encoding: &str,
        key: Option<&str>,
        branch: &str,
        fingerprint: Option<&[u8]>,
    ) -> PyResult<(String, Py<PyBytes>, String)> {
        let engine = self.open()?;
        let (at, to, body) = (pos(branch, index)?, wid(to)?, payload(data, encoding)?);
        let call = StepCall::new(name, fingerprint);
        let out = py
            .detach(|| engine.send_step(&lease.inner, at, call, &to, topic, body, key))
            .map_err(|e| engine_err(py, e))?;
        Ok(outcome_tuple(py, out))
    }

    /// The recorded outcome, or None while there is nothing to take.
    #[pyo3(signature = (lease, index, name, topic, timeout_ms = None, branch = ""))]
    #[allow(clippy::too_many_arguments)]
    fn recv(
        &self,
        py: Python<'_>,
        lease: &Lease,
        index: u32,
        name: &str,
        topic: &str,
        timeout_ms: Option<u64>,
        branch: &str,
    ) -> PyResult<Option<(String, Py<PyBytes>, String)>> {
        let engine = self.open()?;
        let at = pos(branch, index)?;
        let out = py
            .detach(|| engine.recv(&lease.inner, at, name, topic, timeout_ms.map(ms)))
            .map_err(|e| engine_err(py, e))?;
        Ok(wait_tuple(py, out))
    }

    /// Start a run as a step. Returns the recorded outcome.
    #[pyo3(signature = (lease, index, name, child_id, workflow, data, encoding, queue = None, branch = "", fingerprint = None))]
    #[allow(clippy::too_many_arguments)]
    fn start_child(
        &self,
        py: Python<'_>,
        lease: &Lease,
        index: u32,
        name: &str,
        child_id: Option<&str>,
        workflow: &str,
        data: &[u8],
        encoding: &str,
        queue: Option<&str>,
        branch: &str,
        fingerprint: Option<&[u8]>,
    ) -> PyResult<(String, Py<PyBytes>, String)> {
        let engine = self.open()?;
        let at = pos(branch, index)?;
        let call = StepCall::new(name, fingerprint);
        let child = ChildStart {
            id: child_id.map(wid).transpose()?,
            name: workflow.to_owned(),
            input: Some(payload(data, encoding)?),
            queue: queue.map(str::to_owned),
        };
        let out = py
            .detach(|| engine.start_child(&lease.inner, at, call, child))
            .map_err(|e| engine_err(py, e))?;
        Ok(outcome_tuple(py, out))
    }

    /// The recorded result of another run, or None while it is unfinished.
    #[pyo3(signature = (lease, index, name, target, timeout_ms = None, branch = ""))]
    #[allow(clippy::too_many_arguments)]
    fn wait_run(
        &self,
        py: Python<'_>,
        lease: &Lease,
        index: u32,
        name: &str,
        target: &str,
        timeout_ms: Option<u64>,
        branch: &str,
    ) -> PyResult<Option<(String, Py<PyBytes>, String)>> {
        let engine = self.open()?;
        let (at, target) = (pos(branch, index)?, wid(target)?);
        let out = py
            .detach(|| engine.wait_run(&lease.inner, at, name, &target, timeout_ms.map(ms)))
            .map_err(|e| engine_err(py, e))?;
        Ok(wait_tuple(py, out))
    }

    /// Suspend a run whose steps at these (branch, index) all wait. False if
    /// one of them is over by now: then the lease is kept.
    fn park(&self, py: Python<'_>, lease: &Lease, steps: Vec<(String, u32)>) -> PyResult<bool> {
        let engine = self.open()?;
        let steps = steps
            .iter()
            .map(|(branch, index)| pos(branch, *index))
            .collect::<PyResult<Vec<_>>>()?;
        let out = py
            .detach(|| engine.park(&lease.inner, &steps))
            .map_err(|e| engine_err(py, e))?;
        Ok(matches!(out, ParkOutcome::Parked { .. }))
    }

    /// `rate` is (limit, period in ms).
    #[pyo3(signature = (name, max_running = None, rate = None))]
    fn set_queue(
        &self,
        py: Python<'_>,
        name: &str,
        max_running: Option<u32>,
        rate: Option<(u32, u64)>,
    ) -> PyResult<()> {
        let engine = self.open()?;
        let limits = QueueLimits {
            max_running,
            rate: rate.map(|(limit, period)| RateLimit {
                limit,
                period: ms(period),
            }),
        };
        py.detach(|| engine.set_queue(name, limits))
            .map_err(|e| engine_err(py, e))
    }

    #[allow(clippy::too_many_arguments)]
    fn set_schedule(
        &self,
        py: Python<'_>,
        name: &str,
        cron: String,
        workflow: String,
        input: &[u8],
        encoding: &str,
        timezone: String,
        queue: Option<String>,
        max_delay_ms: Option<u64>,
    ) -> PyResult<()> {
        let engine = self.open()?;
        let schedule = Schedule {
            workflow,
            cron,
            timezone,
            input: Some(payload(input, encoding)?),
            queue,
            max_delay: max_delay_ms.map(ms),
        };
        py.detach(|| engine.set_schedule(name, schedule))
            .map_err(|e| engine_err(py, e))
    }

    fn remove_schedule(&self, py: Python<'_>, name: &str) -> PyResult<bool> {
        let engine = self.open()?;
        py.detach(|| engine.remove_schedule(name))
            .map_err(|e| engine_err(py, e))
    }

    /// Dicts with the fields of `ScheduleInfo`, times in ms.
    fn schedules<'py>(&self, py: Python<'py>) -> PyResult<Vec<Bound<'py, PyDict>>> {
        let engine = self.open()?;
        let found = py
            .detach(|| engine.schedules())
            .map_err(|e| engine_err(py, e))?;
        found
            .into_iter()
            .map(|s| {
                let d = PyDict::new(py);
                d.set_item("name", s.name)?;
                d.set_item("workflow", s.workflow)?;
                d.set_item("cron", s.cron)?;
                d.set_item("timezone", s.timezone)?;
                d.set_item("queue", s.queue)?;
                d.set_item("max_delay_ms", s.max_delay.map(|t| t.as_millis()))?;
                d.set_item("next_at_ms", s.next_at_ms)?;
                d.set_item("last_at_ms", s.last_at_ms)?;
                Ok(d)
            })
            .collect()
    }
}

/// Version of the native extension (the `belaydb-py` crate).
#[pyfunction]
fn version() -> &'static str {
    env!("CARGO_PKG_VERSION")
}

/// Run the operator command line. `args` starts with the program name; returns
/// the exit code. Writes to the process's stdout and stderr, not `sys.stdout`.
#[pyfunction]
fn cli_main(py: Python<'_>, args: Vec<std::ffi::OsString>) -> u8 {
    py.detach(|| belaydb_cli::main(args))
}

/// Version of the SQLite library bundled into the engine.
#[pyfunction]
fn sqlite_version() -> &'static str {
    Store::sqlite_version()
}

/// A random worker id (128 bits, hex).
#[pyfunction]
fn random_worker_id() -> String {
    let mut rng = SplitMix64::from_entropy();
    WorkerId::random(&mut rng).to_string()
}

/// Stable idempotency key for step `index` of run `workflow_id` (G4).
#[pyfunction(name = "step_idempotency_key", signature = (workflow_id, index, branch = "", round = 1))]
fn idempotency_key(workflow_id: &str, index: u32, branch: &str, round: u32) -> PyResult<String> {
    Ok(step_idempotency_key(
        &wid(workflow_id)?,
        round,
        pos(branch, index)?,
    ))
}

/// The `belaydb._native` module.
#[pymodule]
fn _native(m: &Bound<'_, PyModule>) -> PyResult<()> {
    let py = m.py();
    m.add_function(wrap_pyfunction!(version, m)?)?;
    m.add_function(wrap_pyfunction!(sqlite_version, m)?)?;
    m.add_function(wrap_pyfunction!(random_worker_id, m)?)?;
    m.add_function(wrap_pyfunction!(cli_main, m)?)?;
    m.add_function(wrap_pyfunction!(idempotency_key, m)?)?;
    m.add_class::<Engine>()?;
    m.add_class::<Lease>()?;
    m.add_class::<ManualClock>()?;
    m.add_class::<Transaction>()?;
    m.add("SqlError", py.get_type::<SqlError>())?;
    m.add("SLEEP_ENCODING", belaydb_core::SLEEP_ENCODING)?;
    m.add("SEND_ENCODING", belaydb_core::SEND_ENCODING)?;
    m.add(
        "UNDELIVERABLE_ENCODING",
        belaydb_core::UNDELIVERABLE_ENCODING,
    )?;
    m.add("TIMEOUT_ENCODING", belaydb_core::TIMEOUT_ENCODING)?;
    m.add("CHILD_ENCODING", belaydb_core::CHILD_ENCODING)?;
    m.add(
        "CHILD_CONFLICT_ENCODING",
        belaydb_core::CHILD_CONFLICT_ENCODING,
    )?;
    m.add("CANCELLED_ENCODING", belaydb_core::CANCELLED_ENCODING)?;
    m.add("NOT_FOUND_ENCODING", belaydb_core::NOT_FOUND_ENCODING)?;
    m.add(
        "RECOVERY_LIMIT_ENCODING",
        belaydb_core::RECOVERY_LIMIT_ENCODING,
    )?;
    m.add("NotFailedError", py.get_type::<NotFailedError>())?;
    m.add(
        "PayloadTooLargeError",
        py.get_type::<PayloadTooLargeError>(),
    )?;
    m.add("BelayError", py.get_type::<BelayError>())?;
    m.add("StorageError", py.get_type::<StorageError>())?;
    m.add(
        "DatabaseReplacedError",
        py.get_type::<DatabaseReplacedError>(),
    )?;
    m.add("NotFoundError", py.get_type::<NotFoundError>())?;
    m.add(
        "AlreadyFinishedError",
        py.get_type::<AlreadyFinishedError>(),
    )?;
    m.add("LeaseLostError", py.get_type::<LeaseLostError>())?;
    m.add("DivergenceError", py.get_type::<DivergenceError>())?;
    m.add(
        "StepAlreadyRecordedError",
        py.get_type::<StepAlreadyRecordedError>(),
    )?;
    Ok(())
}
