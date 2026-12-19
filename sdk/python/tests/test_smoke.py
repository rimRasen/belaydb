"""Smoke tests: the wheel builds, imports, and reaches the Rust core."""

import re

import engine
from engine import _native

SEMVER = re.compile(r"^\d+\.\d+\.\d+")


def test_version_is_semver() -> None:
    v = engine.version()
    assert isinstance(v, str)
    assert SEMVER.match(v), v


def test_version_matches_package_metadata() -> None:
    # The wheel's version is taken from the Rust crate; they must agree.
    from importlib.metadata import version as dist_version

    assert dist_version("engine") == engine.version()


def test_sqlite_version_is_bundled_sqlite3() -> None:
    v = engine.sqlite_version()
    assert isinstance(v, str)
    assert SEMVER.match(v), v
    # The engine bundles SQLite 3.x; anything else means the wrong library.
    assert v.startswith("3."), v


def test_reexports_are_the_native_functions() -> None:
    assert engine.version is _native.version
    assert engine.sqlite_version is _native.sqlite_version
    assert set(engine.__all__) == {"sqlite_version", "version"}
