# Decisions: Python SDK packaging scaffold (2026-12-19)

Prep for milestone M5. Decided by Claude under the standing instruction to keep
working without asking; any can be reversed. To be merged into DECISIONS.md by
the lead.

**PY1. PyO3 0.30.1 (latest stable) with `abi3-py39`.** One wheel per OS/arch
covers CPython 3.9 and every later version, so a release needs 3–5 wheels, not
one per Python minor version. PyO3 0.30 declares MSRV 1.85, same as ours.
Rejected: version-specific wheels (more CI, more artifacts, small speed gain we
do not need); `abi3-py310`+ (3.9 is end-of-life since Oct 2025 and could be
dropped later, but the brief asked for 3.9 and it costs nothing today).

**PY2. maturin, mixed Rust/Python layout with `python-source = "python"`.**
The pure-Python package lives in `sdk/python/python/engine/` (now `belaydb/`, D64); the native module
is `belaydb._native`. The M5 decorator API will be ordinary Python on top of a
small native layer, so it needs a real Python package. Putting the package in a
`python/` subfolder (not next to `pyproject.toml`) stops `import engine` from
picking up the uncompiled source tree when tests run from `sdk/python/`.
Rejected: setuptools-rust (more config, less maintained path for PyO3);
pure-Rust layout (no place for Python code).

**PY3. Crate `belaydb-py`, library name `_native`, distribution name `engine`.**
Keeps the `belaydb-*` placeholder prefix (D12) so the rename stays one
search-and-replace. The leading underscore marks the native module as private:
users import `engine`, which re-exports.

**PY4. Wheel version comes from the Rust crate** (`dynamic = ["version"]`).
The wheel and `engine.version()` cannot disagree; a test checks it.

**PY5. No `[lints]` override needed.** The workspace `forbid(unsafe_code)`
compiles cleanly with PyO3 0.30 macros (they do not trip the lint), so the crate
uses `lints.workspace = true` unchanged. No hand-written unsafe. If a future
PyO3 version trips it, give this crate its own lints table and document why.

**PY6. `test = false`, `doctest = false` on the crate.** The bindings are
tested from Python. A Rust test binary for a PyO3 cdylib links libpython and
must find it at run time; that would make `cargo test --workspace` fail on
machines (and CI runners) whose Python is not on the loader path. `cargo clippy
--workspace --all-targets` still checks the crate. It needs a Python
interpreter on PATH at build time (pyo3-build-config); all three GitHub runners
have one.

**PY7. No `extension-module` Cargo feature.** Recent PyO3 with maturin
>= 1.9.4 signals an extension-module build through an environment variable
(`PYO3_BUILD_EXTENSION_MODULE`), so the feature is unnecessary, and enabling it
would break linking of non-maturin builds. Verified locally: the wheel built
and imported without it. `pyproject.toml` pins `maturin>=1.9.4,<2` accordingly.

**PY8 (jobs split per system since D159). Separate workflow `.github/workflows/python.yml`; test the built
wheel, not an editable install.** Jobs: `wheel` (maturin-action, release build,
manylinux container on Linux) on Linux/macOS/Windows; `sdist` (checks the
source distribution packs the `crates/` path dependency); `test` installs the
downloaded wheel into a clean Python and runs pytest (latest CPython on all
three OSes plus CPython 3.9 on Linux, the oldest the wheel claims). Testing
the artifact catches packaging mistakes an editable install hides. Pull-request
runs are filtered to paths that affect the wheel; pushes to main always run.
Rejected: adding jobs to `ci.yml` (kept separate so Python breakage is visibly
separate from core breakage, and per the brief).

**PY9. Type stubs ship now** (`_native.pyi`, `py.typed`). Cheap, and it fixes
the convention before the API grows: every native function gets a stub.

**PY10. Python build outputs ignored** in `.gitignore`: `.pytest_cache/`,
`*.pyd`, `*.so`, `*.pdb` (Windows debug symbols maturin drops next to the
`.pyd`), `sdk/python/dist/`. `.venv/` and `__pycache__/` were already there.

## Open
- Wheel targets: today one native wheel per runner (Linux x86_64, macOS arm64,
  Windows x86_64). Linux aarch64, macOS x86_64/universal2 and musllinux are M5/M7
  decisions.
- Python 3.9 floor: revisit at M5 (raising to 3.10 lets the SDK use newer typing
  syntax at runtime).
- Distribution name `engine` is a placeholder and very likely taken on PyPI (not checked); must change
  before any publish (PLAN.md §13 naming).
