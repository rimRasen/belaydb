"""Tests of the raw native bindings (belaydb._native), below the SDK."""

import pytest

from belaydb import _native as n


@pytest.fixture
def env(tmp_path):
    clock = n.ManualClock()
    engine = n.Engine(str(tmp_path / "e.db"), lease_ms=30_000, clock=clock, seed=1)
    return engine, clock


def test_start_is_idempotent(env):
    engine, _ = env
    assert engine.start_workflow("wf", "flow", b"{}", "json") == (True, "flow", "pending", True)
    assert engine.start_workflow("wf", "other") == (False, "flow", "pending", False)
    with pytest.raises(ValueError):
        engine.start_workflow("wf2", "flow", b"{}", None)


def test_claim_record_lookup_complete(env):
    engine, _ = env
    engine.start_workflow("wf", "flow", b'{"args":[1]}', "json")
    [lease] = engine.claim("w1", 5)
    assert (lease.workflow_id, lease.name, lease.attempt) == ("wf", "flow", 1)
    assert lease.input == b'{"args":[1]}' and lease.input_encoding == "json"
    assert engine.lookup_step("wf", 0, "s") is None
    engine.record_step(lease, 0, "s", "ok", b"42", "json")
    assert engine.lookup_step("wf", 0, "s") == ("ok", b"42", "json", 1)
    with pytest.raises(n.StepAlreadyRecordedError):
        engine.record_step(lease, 0, "s", "ok", b"43", "json")
    with pytest.raises(n.DivergenceError):
        engine.lookup_step("wf", 0, "other")
    engine.complete(lease, "ok", b'"done"', "json")
    info = engine.get("wf")
    assert info["status"] == "completed"
    assert info["outcome"] == ("ok", b'"done"', "json")
    assert engine.history("wf") == [(0, "s", "ok", b"42", "json", "")]


def test_lease_lost_and_errors_map(env):
    engine, clock = env
    engine.start_workflow("wf", "flow")
    [a] = engine.claim("w1", 1)
    clock.advance(31)
    [b] = engine.claim("w2", 1)
    assert b.attempt == 2
    with pytest.raises(n.LeaseLostError):
        engine.record_step(a, 0, "s", "ok", b"1", "json")
    with pytest.raises(n.NotFoundError):
        engine.cancel("nope")
    engine.complete(b, "err", b'{"type":"X"}', "json")
    with pytest.raises(n.AlreadyFinishedError):
        engine.cancel("wf")
    assert issubclass(n.LeaseLostError, n.BelayError)
    assert issubclass(n.BelayError, Exception)


def test_sleep_and_retry(env):
    engine, clock = env
    engine.start_workflow("wf", "flow")
    [lease] = engine.claim("w", 1)
    wake = engine.sleep(lease, 0, "nap", 10_000)
    assert wake == clock.now_ms() + 10_000
    assert engine.next_wake_at() == wake
    assert engine.claim("w", 1) == []
    clock.advance(10)
    [lease] = engine.claim("w", 1)
    assert engine.sleep(lease, 0, "nap", 10_000) is None

    kind, failures, wake = engine.fail_step(lease, 1, "flaky", b'"boom"', "json", 2, 1000, 1000)
    assert (kind, failures) == ("retry", 1)
    assert clock.now_ms() + 500 <= wake <= clock.now_ms() + 1000
    clock.advance(1)
    [lease] = engine.claim("w", 1)
    assert engine.fail_step(lease, 1, "flaky", b'"boom"', "json", 2, 1000, 1000) == (
        "gave_up",
        2,
        None,
    )
    assert engine.lookup_step("wf", 1, "flaky") == ("err", b'"boom"', "json", 2)
    with pytest.raises(ValueError):
        engine.fail_step(lease, 2, "x", b"1", "json", 0, 0, 0)


def test_manual_clock_and_helpers():
    clock = n.ManualClock(1000)
    clock.advance(1.5)
    assert clock.now_ms() == 2500
    clock.set(10)
    assert clock.now_ms() == 10
    with pytest.raises(ValueError):
        clock.advance(-1)
    assert len(n.random_worker_id()) == 32
    k = n.step_idempotency_key("wf", 3)
    assert k == n.step_idempotency_key("wf", 3) != n.step_idempotency_key("wf", 4)
    assert n.SLEEP_ENCODING == "belaydb.sleep"


def test_storage_errors_and_warnings(tmp_path):
    other = tmp_path / "other.db"
    import sqlite3

    con = sqlite3.connect(other)
    con.execute("CREATE TABLE t (x)")
    con.close()
    with pytest.raises(n.StorageError) as info:
        n.Engine(str(other))
    assert info.value.retryable is False
    e = n.Engine(str(tmp_path / "w.db"), synchronous="normal")
    assert any("synchronous=NORMAL" in w for w in e.warnings)
    with pytest.raises(ValueError):
        n.Engine(str(tmp_path / "x.db"), synchronous="off")


def test_list_and_status_filter(env):
    engine, _ = env
    engine.start_workflow("a", "flow")
    engine.start_workflow("b", "flow")
    engine.cancel("b")
    assert {r["workflow_id"] for r in engine.list()} == {"a", "b"}
    assert [r["workflow_id"] for r in engine.list("cancelled")] == ["b"]
    with pytest.raises(ValueError):
        engine.list("running")
