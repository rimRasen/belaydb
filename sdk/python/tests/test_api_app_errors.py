"""Acceptance tests for API.md sections 2 (App), 8 (errors), 9 (testing
support) and 10 (other helpers).

Black-box, from sdk/python/API.md alone.
"""

from __future__ import annotations

import sqlite3
import warnings

import pytest

import belaydb

FAST = 0.01


@pytest.fixture
def clock():
    return belaydb.ManualClock()


@pytest.fixture
def app(tmp_path, clock):
    a = belaydb.App(tmp_path / "app.db", clock=clock)
    yield a
    a.close()


def run(app):
    app.run_worker(until_idle=True, poll_interval=FAST)


# --- Section 2: App -------------------------------------------------------


def test_s2_app_creates_database_file(tmp_path):
    path = tmp_path / "new.db"
    assert not path.exists()
    with belaydb.App(path):
        pass
    assert path.exists()


def test_s2_app_accepts_str_and_pathlike(tmp_path):
    with belaydb.App(str(tmp_path / "s.db")):
        pass
    with belaydb.App(tmp_path / "p.db"):
        pass


def test_s2_app_real_clock_runs_a_workflow(tmp_path):
    with belaydb.App(tmp_path / "real.db", lease_seconds=5.0) as app:

        @app.workflow()
        def wf(x):
            return x + 1

        h = app.start(wf, 1)
        run(app)
        assert h.result(timeout=10) == 2


def test_s2_foreign_database_raises_storage_error(tmp_path):
    other = tmp_path / "foreign.db"
    con = sqlite3.connect(other)
    con.execute("CREATE TABLE unrelated (x)")
    con.commit()
    con.close()
    with pytest.raises(belaydb.StorageError) as info:
        belaydb.App(other)
    assert info.value.retryable is False
    assert isinstance(info.value, belaydb.BelayError)


def test_s2_synchronous_normal_emits_durability_warning_at_open(tmp_path):
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        app = belaydb.App(tmp_path / "n.db", synchronous="normal")
    try:
        durability = [w for w in caught if issubclass(w.category, belaydb.DurabilityWarning)]
        assert len(durability) >= 1
        # Emitted at open, not again on use.
        with warnings.catch_warnings(record=True) as later:
            warnings.simplefilter("always")

            @app.workflow()
            def wf():
                return 1

            h = app.start(wf)
            run(app)
            assert h.result(timeout=10) == 1
        assert not [w for w in later if issubclass(w.category, belaydb.DurabilityWarning)]
    finally:
        app.close()


def test_s2_synchronous_full_emits_no_durability_warning(tmp_path):
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        app = belaydb.App(tmp_path / "f.db", synchronous="full")
    app.close()
    assert not [w for w in caught if issubclass(w.category, belaydb.DurabilityWarning)]


def test_s2_close_then_use_raises_belay_error(tmp_path):
    app = belaydb.App(tmp_path / "c.db")

    @app.workflow()
    def wf():
        return 1

    app.close()
    with pytest.raises(belaydb.BelayError):
        app.start(wf)


def test_s2_context_manager_closes(tmp_path):
    with belaydb.App(tmp_path / "cm.db") as app:

        @app.workflow()
        def wf():
            return 1

    with pytest.raises(belaydb.BelayError):
        app.start(wf)


def test_s2_two_apps_on_one_file_see_the_same_runs(tmp_path):
    path = tmp_path / "shared.db"
    with belaydb.App(path) as a1, belaydb.App(path) as a2:

        @a1.workflow(name="shared")
        def wf1(x):
            return f"a1:{x}"

        @a2.workflow(name="shared")
        def wf2(x):
            return f"a2:{x}"

        h1 = a1.start(wf1, "in", workflow_id="r1")
        # a2 sees the run a1 started, and executes it with its own code.
        assert a2.handle("r1").status() == "pending"
        run(a2)
        assert h1.result(timeout=10) == "a2:in"
        # And a1 sees a2's runs; start with the same id is idempotent across apps.
        h2 = a2.start(wf2, "x", workflow_id="r2")
        assert a1.start(wf1, "y", workflow_id="r2").workflow_id == "r2"
        run(a1)
        assert h2.result(timeout=10) == "a1:x"


def test_s2_app_shared_between_threads(app):
    import threading

    @app.workflow()
    def wf(i):
        return i

    handles = []
    lock = threading.Lock()

    def starter(base):
        for i in range(base, base + 10):
            h = app.start(wf, i)
            with lock:
                handles.append((i, h))

    threads = [threading.Thread(target=starter, args=(b,)) for b in (0, 100, 200)]
    for t in threads:
        t.start()
    for t in threads:
        t.join(timeout=30)
    run(app)
    assert len(handles) == 30
    for i, h in handles:
        assert h.result(timeout=10) == i


# --- Section 8: errors -----------------------------------------------------

ERROR_NAMES = [
    "StorageError",
    "NotFoundError",
    "AlreadyFinishedError",
    "WorkflowConflictError",
    "WorkflowFailedError",
    "WorkflowCancelledError",
    "StepError",
    "DivergenceError",
    "NotInWorkflowError",
    "NotInStepError",
    "LeaseLostError",
]


def test_s8_belay_error_is_an_exception():
    assert issubclass(belaydb.BelayError, Exception)


@pytest.mark.parametrize("name", ERROR_NAMES)
def test_s8_every_public_error_derives_from_belay_error(name):
    cls = getattr(belaydb, name)
    assert isinstance(cls, type)
    assert issubclass(cls, belaydb.BelayError)


def test_s8_durability_warning_is_user_warning():
    assert issubclass(belaydb.DurabilityWarning, UserWarning)


def test_s8_storage_error_on_foreign_file_is_catchable_as_belay_error(tmp_path):
    other = tmp_path / "x.db"
    con = sqlite3.connect(other)
    con.execute("CREATE TABLE t (x)")
    con.commit()
    con.close()
    with pytest.raises(belaydb.BelayError):
        belaydb.App(other)


# --- Section 9: ManualClock -----------------------------------------------


def test_s9_manual_clock_defaults_and_moves():
    c = belaydb.ManualClock()
    assert c.now_ms() == 1_767_225_600_000
    c.advance(1.5)
    assert c.now_ms() == 1_767_225_601_500
    c.set(10)  # jump backward
    assert c.now_ms() == 10
    assert belaydb.ManualClock(start_ms=42).now_ms() == 42


def test_s9_g8_backward_clock_jump_only_delays_waking(app, clock):
    @app.workflow()
    def wf():
        belaydb.sleep(10)
        return "ok"

    h = app.start(wf)
    start = clock.now_ms()
    run(app)
    clock.set(start - 60_000)  # backward jump
    clock.advance(30)  # 30 s of manual time, still before the deadline
    run(app)
    assert h.status() == "pending"
    clock.set(start + 10_000)
    run(app)
    assert h.result(timeout=10) == "ok"


# --- Section 10: idempotency_key and version helpers -------------------------


def test_s10_idempotency_key_outside_step_raises():
    with pytest.raises(belaydb.NotInStepError):
        belaydb.idempotency_key()


def test_s10_idempotency_key_in_workflow_body_raises(app):
    @app.workflow()
    def wf():
        try:
            belaydb.idempotency_key()
        except belaydb.NotInStepError:
            return "NotInStepError"
        return "no error"

    h = app.start(wf)
    run(app)
    assert h.result(timeout=10) == "NotInStepError"


def test_s10_idempotency_key_stable_across_retries_unique_across_steps(app, clock):
    keys = {"flaky": [], "other": []}

    @app.step(retry=belaydb.Retry(max_attempts=3, initial_backoff=1.0, max_backoff=1.0))
    def flaky():
        keys["flaky"].append(belaydb.idempotency_key())
        if len(keys["flaky"]) < 3:
            raise RuntimeError("again")
        return keys["flaky"][-1]

    @app.step()
    def other():
        k = belaydb.idempotency_key()
        keys["other"].append(k)
        return k

    @app.workflow()
    def wf():
        return [flaky(), other()]

    h = app.start(wf, workflow_id="keys-1")
    for _ in range(10):
        run(app)
        if h.status() != "pending":
            break
        clock.advance(5)
    k_flaky, k_other = h.result(timeout=10)
    assert len(keys["flaky"]) == 3
    assert len(set(keys["flaky"])) == 1  # same on every retry
    assert keys["flaky"][0] == k_flaky
    assert k_other != k_flaky
    assert all(isinstance(k, str) and k for k in (k_flaky, k_other))


def test_s10_idempotency_key_differs_between_runs(app):
    @app.step()
    def s():
        return belaydb.idempotency_key()

    @app.workflow()
    def wf():
        return s()

    h1 = app.start(wf, workflow_id="run-a")
    h2 = app.start(wf, workflow_id="run-b")
    run(app)
    assert h1.result(timeout=10) != h2.result(timeout=10)


def test_s10_idempotency_key_is_deterministic_per_run_and_index(tmp_path):
    # "the stable key for this step of this run": the same (workflow id,
    # step index) gives the same key in a fresh database.
    results = []
    for n in range(2):
        with belaydb.App(tmp_path / f"k{n}.db") as app:

            @app.step()
            def s():
                return belaydb.idempotency_key()

            @app.workflow(name="kw")
            def wf():
                return s()

            h = app.start(wf, workflow_id="fixed-id")
            run(app)
            results.append(h.result(timeout=10))
    assert results[0] == results[1]


def test_s10_version_helpers():
    assert isinstance(belaydb.version(), str)
    assert belaydb.sqlite_version().startswith("3.")
