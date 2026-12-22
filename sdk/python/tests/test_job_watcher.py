"""The job watcher example, against a GitHub made of one JSON file."""

import importlib.util
import json
import os
import subprocess
import sys
from pathlib import Path

import pytest

import belaydb

SDK = Path(__file__).parent.parent
SPEC = importlib.util.spec_from_file_location("job_watcher", SDK / "examples" / "job_watcher.py")
watcher = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(watcher)

GREEN = {"status": "completed", "conclusion": "success", "runner_id": 7}
BUSY = {"status": "queued", "conclusion": None, "runner_id": 0}
DROPPED = {"status": "completed", "conclusion": "cancelled", "runner_id": 0}
STOPPED = {"status": "completed", "conclusion": "cancelled", "runner_id": 7}
FAILED = {"status": "completed", "conclusion": "failure", "runner_id": 7}


class GitHub:
    """One run. `script` has the jobs of each attempt. After a restart, two looks
    still show the attempt before. With `die_at`, the process ends right after that
    call, before the caller learns of it."""

    def __init__(self, path, die_at=None):
        self.path, self.die_at = path, die_at

    def load(self):
        return json.loads(self.path.read_text())

    def api(self, path, method="GET"):
        data = self.load()
        data["calls"].append(f"{method} {path.split('/actions/')[1].split('?')[0]}")
        attempt = data["attempt"]
        if "?" in path and data["late"]:  # a list, not the run itself
            attempt -= 1
            data["late"] -= "/jobs" in path
        jobs = data["script"][attempt - 1]
        over = all(job["status"] == "completed" for job in jobs)
        run = {"id": 5, "name": "CI", "run_attempt": attempt}
        run["status"] = "completed" if over else "queued"
        answer = run
        if method == "POST":
            if not over:
                self.path.write_text(json.dumps(data))
                raise RuntimeError("GitHub refuses to restart a run that is not over")
            data["attempt"] += 1
            data["late"] = 2
        elif "/jobs" in path:
            answer = {"jobs": [{"name": f"job {n}", **job} for n, job in enumerate(jobs)]}
        elif "head_sha" in path:
            answer = {"workflow_runs": [run]}
        self.path.write_text(json.dumps(data))
        if len(data["calls"]) == self.die_at:
            os._exit(9)
        return answer


@pytest.fixture
def github(tmp_path):
    return GitHub(tmp_path / "github.json")


def follow(github, tmp_path, script, monkeypatch, minutes=20):
    github.path.write_text(json.dumps({"script": script, "attempt": 1, "late": 0, "calls": []}))
    told = []
    monkeypatch.setattr(watcher, "api", github.api)
    monkeypatch.setattr(watcher, "notify", lambda title, text: told.append((title, text)))
    clock = belaydb.ManualClock()
    app = watcher.make_app(tmp_path / "w.db", clock=clock)
    watcher.add(app, "me/it", "c0ffee1234567890")
    for _ in range(minutes):
        app.run_worker(until_idle=True, poll_interval=0.01)
        clock.advance(60)
    return app, told


def test_dropped_jobs_are_restarted_until_all_are_green(github, tmp_path, monkeypatch):
    script = [[GREEN, DROPPED], [GREEN, DROPPED], [GREEN, GREEN]]
    app, told = follow(github, tmp_path, script, monkeypatch)
    assert told == [("me/it c0ffee1 green", "all jobs")]
    assert github.load()["attempt"] == 3
    # Watched to the end, so adding it once more starts a new watch.
    assert watcher.add(app, "me/it", "c0ffee1234567890") == "me/it@c0ffee123456#2"
    assert watcher.add(app, "me/it", "c0ffee1234567890") == "me/it@c0ffee123456#2"


@pytest.mark.parametrize(
    ("jobs", "told"),
    [
        ([FAILED, BUSY, DROPPED], [("me/it c0ffee1 failed", "CI / job 0")]),
        ([GREEN, STOPPED], [("me/it c0ffee1 cancelled", "CI / job 1")]),
        ([GREEN, BUSY], []),
        ([DROPPED, BUSY], []),
    ],
)
def test_nothing_is_restarted_after_a_failure_or_too_early(github, tmp_path, monkeypatch, jobs, told):
    assert follow(github, tmp_path, [jobs], monkeypatch)[1] == told
    assert not any(call.startswith("POST") for call in github.load()["calls"])


def test_it_gives_up_after_too_many_restarts(github, tmp_path, monkeypatch):
    monkeypatch.setattr(watcher, "MAX_RESTARTS", 3)
    _, told = follow(github, tmp_path, [[DROPPED]] * 9, monkeypatch)
    assert told == [("me/it c0ffee1 gave up", "3 restarts were not enough")]
    assert github.load()["attempt"] == 4


def test_waiting_for_days_saves_almost_nothing(github, tmp_path, monkeypatch):
    app, told = follow(github, tmp_path, [[BUSY]], monkeypatch, minutes=300)
    assert told == [] and len(github.load()["calls"]) >= 600
    assert app.handle("me/it@c0ffee123456").history() == []


CHILD = """
import pathlib, sys
sys.path.insert(0, sys.argv[1])
import test_job_watcher as t
t.watcher.LOOK_EVERY = 0.01
folder = pathlib.Path(sys.argv[2])
t.watcher.api = t.GitHub(folder / "github.json", int(sys.argv[3])).api
t.watcher.notify = lambda title, text: print(title, flush=True)
app = t.watcher.make_app(folder / "w.db", lease_seconds=0.3)
t.watcher.add(app, "me/it", "c0ffee1234567890")
import threading
threading.Thread(target=app.run_worker, daemon=True).start()
app.handle("me/it@c0ffee123456").result(timeout=30)
"""


@pytest.mark.parametrize("die_at", range(1, 19))
def test_g4_killed_at_any_call_it_restarts_each_attempt_once(github, die_at):
    script = [[DROPPED], [DROPPED], [GREEN]]
    github.path.write_text(json.dumps({"script": script, "attempt": 1, "late": 0, "calls": []}))
    args = [sys.executable, "-c", CHILD, str(Path(__file__).parent), str(github.path.parent)]
    first = subprocess.run([*args, str(die_at)], capture_output=True, text=True, timeout=60)
    assert first.returncode == 9, first.stderr
    second = subprocess.run([*args, "0"], capture_output=True, text=True, timeout=60)
    assert "me/it c0ffee1 green" in second.stdout, second.stderr
    data = github.load()
    assert data["attempt"] == 3
    assert sum(call.startswith("POST") for call in data["calls"]) == 2
