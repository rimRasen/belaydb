"""Schedules (API.md section 19, G16). The calendar itself is tested in Rust,
in ``crates/belaydb-core/src/calendar.rs``."""

from __future__ import annotations

import contextlib
import datetime as dt
import random
import sqlite3
import subprocess
import sys
import time
import zoneinfo

import pytest

import belaydb

START = 1_767_225_600_000  # 2026-01-01T00:00:00Z
HOUR = 3600


@pytest.fixture
def clock():
    return belaydb.ManualClock(START)


@pytest.fixture
def app(tmp_path, clock):
    with belaydb.App(tmp_path / "s.db", clock=clock) as app:
        yield app


def drain(app):
    app.run_worker(until_idle=True, poll_interval=0.01)


def utc(*args):
    return dt.datetime(*args, tzinfo=dt.timezone.utc)


def test_g16_a_workflow_starts_at_its_times(app, clock):
    seen = []

    @app.workflow(name="report")
    def report(kind, *, copies):
        seen.append((belaydb.current_workflow_id(), kind, copies))

    app.queue("slow", max_running=1)
    app.schedule("daily", "30 8 * * *", report, "sales", copies=2, queue="slow", max_delay=60)
    assert app.schedules() == [
        belaydb.ScheduleInfo(
            name="daily",
            workflow="report",
            cron="30 8 * * *",
            timezone="UTC",
            queue="slow",
            max_delay=60.0,
            next_at=utc(2026, 1, 1, 8, 30),
            last_at=None,
        )
    ]
    clock.advance(8.5 * HOUR - 1)
    drain(app)
    assert seen == []
    clock.advance(1)
    drain(app)
    assert seen == [("daily@2026-01-01T08:30:00Z", "sales", 2)]
    # The next day a minute and a bit too late: left out.
    clock.advance(24 * HOUR + 61)
    drain(app)
    assert len(seen) == 1
    [info] = app.schedules()
    assert (info.last_at, info.next_at) == (utc(2026, 1, 1, 8, 30), utc(2026, 1, 3, 8, 30))


def test_g16_after_a_pause_only_the_latest_missed_time_runs(app, clock):
    seen = []

    @app.workflow()
    async def tick():
        seen.append(belaydb.current_workflow_id())

    app.schedule("t", "*/5 * * * *", tick)
    clock.advance(10 * HOUR + 60)
    app.schedule("t", "*/5 * * * *", tick)  # as at every start of the program
    drain(app)
    assert seen == ["t@2026-01-01T10:00:00Z"]


def test_unschedule(app, clock):
    @app.workflow()
    def flow():
        pass

    app.schedule("s", "0 * * * *", flow)
    clock.advance(HOUR)
    drain(app)
    assert app.unschedule("s") is True
    assert app.unschedule("s") is False
    assert app.schedules() == []
    assert app.handle("s@2026-01-01T01:00:00Z").status() == "completed"


def test_refused(app):
    @app.workflow()
    def flow():
        pass

    def refused(error, *args, **kwargs):
        with pytest.raises(error) as e:
            app.schedule(*args, **kwargs)
        return str(e.value)

    assert "5 fields" in refused(ValueError, "s", "@daily", flow)
    assert "time zone" in refused(ValueError, "s", "* * * * *", flow, timezone="Berlin")
    assert "nowhere" in refused(ValueError, "s", "* * * * *", flow, queue="nowhere")
    refused(ValueError, "", "* * * * *", flow)
    refused(ValueError, "s", "* * * * *", flow, max_delay=0)
    refused(TypeError, "s", "* * * * *", flow, max_delay="1")
    refused(TypeError, "s", "* * * * *", flow, timezone=None)
    refused(TypeError, "s", 5, flow)
    refused(TypeError, "s", "* * * * *", lambda: None)
    refused(TypeError, "s", "* * * * *", flow, object())
    assert app.schedules() == []


@pytest.mark.parametrize("what", ["schedule", "unschedule", "schedules"])
def test_not_in_workflow_code(app, what):
    @app.workflow()
    def flow():
        args = {"schedule": ("s", "* * * * *", flow), "unschedule": ("s",), "schedules": ()}
        getattr(app, what)(*args[what])

    h = app.start(flow)
    drain(app)
    with pytest.raises(belaydb.WorkflowFailedError, match=f"app.{what} can't be used"):
        h.result(timeout=0)


@pytest.mark.parametrize(
    "zone", ["Europe/Berlin", "America/New_York", "Australia/Sydney", "Asia/Tokyo", "America/St_Johns"]
)
def test_next_times_agree_with_zoneinfo(app, clock, zone):
    """Python's own zone data, two years with their clock changes."""
    try:
        tz = zoneinfo.ZoneInfo(zone)
    except zoneinfo.ZoneInfoNotFoundError:
        pytest.skip("no zone data on this system")

    @app.workflow()
    def flow():
        pass

    skipped = 0
    for hour, minute in [(0, 0), (2, 30), (3, 15), (12, 5)]:
        clock.set(START)
        app.schedule("s", f"{minute} {hour} * * *", flow, timezone=zone)
        today = dt.datetime.fromtimestamp(START / 1000, tz)
        day = today.date()
        if (today.hour, today.minute) >= (hour, minute):
            day += dt.timedelta(days=1)
        for _ in range(730):
            wall = dt.datetime.combine(day, dt.time(hour, minute), tz)  # fold=0: the first
            expected = wall.astimezone(dt.timezone.utc)
            skipped += expected.astimezone(tz).time() != wall.time()
            [info] = app.schedules()
            assert info.next_at == expected, (hour, minute, day)
            clock.set(int(expected.timestamp() * 1000))
            app._engine.claim("w", 1)
            day += dt.timedelta(days=1)
    assert skipped == (0 if zone == "Asia/Tokyo" else 2)


TICKS = 40
PROGRAM = """
import sys, time, belaydb
path, state, first = sys.argv[1], sys.argv[2], int(sys.argv[3])
clock = belaydb.ManualClock({start})
app = belaydb.App(path, clock=clock)

@app.step()
def work():
    time.sleep(0.005)  # so that a kill often comes in the middle
    return 1

@app.workflow()
def flow():
    return work()

app.schedule("s", "* * * * *", flow)
for tick in range(first, {ticks} + 1):
    with open(state, "w") as f:
        f.write(str(tick))
    clock.set({start} + tick * 60_000)
    app.run_worker(until_idle=True, poll_interval=0.001)
""".format(start=START, ticks=TICKS)


def assert_each_tick_ran_once(path):
    # After the leases of killed workers.
    clock = belaydb.ManualClock(START + TICKS * 60_000 + 40_000)
    with belaydb.App(path, clock=clock) as app:

        @app.step(name="work")  # as in PROGRAM, which may have died after it
        def work():
            return 1

        @app.workflow(name="flow")
        def flow():
            return work()

        app.unschedule("s")
        drain(app)
        ids = [f"s@2026-01-01T00:{tick:02}:00Z" for tick in range(1, TICKS + 1)]
        assert [app.handle(i).result(timeout=0) for i in ids] == [1] * TICKS
    # Closed first: a second SQLite in this process (DECISIONS D160).
    with contextlib.closing(sqlite3.connect(path)) as db:
        assert [row[0] for row in db.execute("SELECT id FROM workflows ORDER BY id")] == ids


def test_g16_several_processes_at_the_same_times(tmp_path):
    """Each has its own clock, so that they also run ahead of one another."""
    args = [sys.executable, "-c", PROGRAM, str(tmp_path / "s.db")]
    workers = [subprocess.Popen([*args, str(tmp_path / f"{n}"), "1"]) for n in range(3)]
    assert [w.wait(60) for w in workers] == [0, 0, 0]
    assert_each_tick_ran_once(tmp_path / "s.db")


def test_g16_killed_between_the_step_and_the_end_of_a_run(tmp_path):
    """The last run has its step, but not its end. Another program finishes it."""
    program = PROGRAM.replace("    return work()\n", f"""    done = work()
    if tick == {TICKS}:
        import os
        os._exit(9)
    return done
""")
    args = [sys.executable, "-c", program, str(tmp_path / "s.db"), str(tmp_path / "tick"), "1"]
    assert subprocess.run(args, timeout=60).returncode == 9
    assert_each_tick_ran_once(tmp_path / "s.db")


def test_g16_killed_again_and_again(tmp_path):
    seed = random.randrange(2**32)
    print(f"seed {seed}")
    rng = random.Random(seed)
    state = tmp_path / "tick"
    first, kills = 1, 0
    while True:
        args = [sys.executable, "-c", PROGRAM, str(tmp_path / "s.db"), str(state), str(first)]
        worker = subprocess.Popen(args)
        # Kill it a moment after it began a tick that is new.
        limit = time.monotonic() + 30
        while worker.poll() is None and time.monotonic() < limit:
            text = state.read_text() if state.exists() else ""
            if text and int(text) > first + rng.randrange(1, 6):
                time.sleep(rng.random() * 0.02)
                worker.kill()
                break
            time.sleep(0.001)
        if worker.wait(30) == 0:
            break
        kills += 1
        # The same tick again: it may have been interrupted at any point.
        first = int(state.read_text() or first)
    assert kills >= 3
    assert_each_tick_ran_once(tmp_path / "s.db")
