//! Native extension module `belaydb._native`.
//!
//! Packaging scaffold for milestone M5: it proves the Rust -> wheel -> Python
//! pipeline with two trivial functions. The real workflow API lands in M5.
//! Users import the pure-Python package `belaydb`, which re-exports from here.

use pyo3::prelude::*;

/// Version of the `belaydb-py` crate (the native extension).
#[pyfunction]
fn version() -> &'static str {
    env!("CARGO_PKG_VERSION")
}

/// Version of the SQLite library bundled into the engine.
#[pyfunction]
fn sqlite_version() -> &'static str {
    belaydb_storage::Store::sqlite_version()
}

/// The `belaydb._native` module.
#[pymodule]
fn _native(m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add_function(wrap_pyfunction!(version, m)?)?;
    m.add_function(wrap_pyfunction!(sqlite_version, m)?)?;
    Ok(())
}
