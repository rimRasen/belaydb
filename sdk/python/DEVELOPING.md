# Developing the Python SDK

- Guide for users: [`docs/src/python.md`](../../docs/src/python.md)
- API contract: [`API.md`](API.md)
- Runnable examples: [`examples/`](examples/)

## Layout

```
sdk/python/
  Cargo.toml          Rust crate `belaydb-py` (cdylib, PyO3, stable ABI abi3-py311)
  src/lib.rs          native module `belaydb._native`
  pyproject.toml      maturin build config (mixed Rust/Python layout)
  python/belaydb/     pure-Python package: __init__.py, _native.pyi stubs, py.typed
  tests/              pytest suite, run against the built package
```

The crate is a member of the root Cargo workspace, so `cargo clippy --workspace`
checks it. It has no Rust tests (`test = false`): it is tested from Python.

One wheel per OS/architecture works on every CPython from 3.11 up (stable ABI).

## Build and test (development)

Needs Rust (MSRV in the root `Cargo.toml`) and Python 3.11 or newer.

Linux / macOS:

```sh
cd sdk/python
python3 -m venv .venv
. .venv/bin/activate
pip install maturin pytest
maturin develop          # builds the extension and installs `belaydb` into .venv
pytest
```

Windows (PowerShell):

```powershell
cd sdk\python
py -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install maturin pytest
maturin develop
pytest
```

On Windows, if a global `CC` environment variable points at gcc, remove it for
the session (`Remove-Item Env:CC`): it breaks the bundled SQLite build.

Re-run `maturin develop` after changing Rust code. Python-only changes under
`python/belaydb/` are picked up immediately (editable install).

## Build distributable artifacts

```sh
maturin build --release --out dist   # wheel for this OS/arch
maturin sdist --out dist             # source distribution (includes crates/ path deps)
```

CI (`.github/workflows/python.yml`) builds the wheel on Linux (manylinux),
macOS and Windows, installs each wheel into a clean Python, and runs pytest
against it (latest CPython on all three, plus CPython 3.11 on Linux). Releases
are built by `release.yml`; see `RELEASING.md`.

`README.md` is the page on PyPI. Its quickstart is `examples/quickstart.py`, and
a test checks that they are the same.
