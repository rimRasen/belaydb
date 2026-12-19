"""Smoke tests: the wheel builds, imports, and reaches the Rust core."""

import re

import belaydb
from belaydb import _native

SEMVER = re.compile(r"^\d+\.\d+\.\d+")


def test_version_is_semver() -> None:
    v = belaydb.version()
    assert isinstance(v, str)
    assert SEMVER.match(v), v


def test_version_matches_package_metadata() -> None:
    # The wheel's version is taken from the Rust crate; they must agree.
    from importlib.metadata import version as dist_version

    assert dist_version("belaydb") == belaydb.version()


def test_sqlite_version_is_bundled_sqlite3() -> None:
    v = belaydb.sqlite_version()
    assert isinstance(v, str)
    assert SEMVER.match(v), v
    # The engine bundles SQLite 3.x; anything else means the wrong library.
    assert v.startswith("3."), v


def test_reexports_are_the_native_functions() -> None:
    assert belaydb.version is _native.version
    assert belaydb.sqlite_version is _native.sqlite_version
    assert {"sqlite_version", "version"} <= set(belaydb.__all__)
    # Every name in __all__ exists (the SDK's public API, API.md).
    assert all(hasattr(belaydb, name) for name in belaydb.__all__)
