"""The table in docs/src/correctness.md: every guarantee has a row, and every
test it names exists (DECISIONS D205)."""

import pathlib
import re

import pytest

ROOT = pathlib.Path(__file__).parents[3]
REPORT = ROOT / "docs" / "src" / "correctness.md"


def test_every_guarantee_has_evidence_that_exists():
    if not REPORT.exists():
        pytest.skip("needs the repository")
    spec = (ROOT / "spec" / "guarantees.md").read_text("utf-8")
    promised = set(re.findall(r"^\| (G\d+) \|", spec, re.M))
    rows = re.findall(r"^\| (G\d+) \|(.*)$", REPORT.read_text("utf-8"), re.M)
    assert len(promised) >= 16
    assert sorted(name for name, _ in rows) == sorted(promised)

    sources = [*ROOT.glob("crates/*/tests/**/*.rs"), *ROOT.glob("crates/*/src/**/*.rs")]
    sources += ROOT.glob("sdk/python/tests/test_*.py")
    code = "\n".join(path.read_text("utf-8") for path in sources)
    tests = set(re.findall(r"^\s*(?:fn|def) (\w+)\(", code, re.M))
    for guarantee, row in rows:
        named = re.findall(r"`((?:test_)?g\d+_\w+)`", row)
        assert named or re.search(r", as G\d+", row), f"{guarantee} names no test"
        assert set(named) <= tests, f"{guarantee}: {set(named) - tests} not found"
