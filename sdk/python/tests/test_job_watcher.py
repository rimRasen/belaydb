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
# A person cancelled the run while this job had no machine yet. The job looks like a
# dropped one. Only the run differs: it is "cancelled", with a dropped job it is "failure".
CALLED_OFF = {**DROPPED, "run": "cancelled"}


def held(environment, *reviewers):
    """A job that waits for the protection rules of its environment."""
    return {"status": "waiting", "conclusion": None, "runner_id": 0, "holds": [environment, *reviewers]}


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
        run["html_url"] = "https://github.test/5"
        ends = {job["conclusion"] for job in jobs} - {"success", "skipped"}
        run["conclusion"] = None if not over else "failure" if ends or not jobs else "success"
        if over and any(job.get("run") for job in jobs):
            run["conclusion"] = "cancelled"
        answer = run
        if method == "POST":
            if not over:
                self.path.write_text(json.dumps(data))
                raise RuntimeError("GitHub refuses to restart a run that is not over")
            data["attempt"] += 1
            data["late"] = 2
        elif path.endswith("/pending_deployments"):
            holds = [job["holds"] for job in jobs if "holds" in job]
            answer = [{"environment": {"name": h[0]}, "reviewers": [{"reviewer": r} for r in h[1:]]} for h in holds]
        elif "/jobs" in path:
            answer = {"jobs": [{"name": f"job {n}", **job} for n, job in enumerate(jobs)]}
        elif "head_sha" in path:
            answer = {"workflow_runs": [run]}
        self.path.write_text(json.dumps(data))
        if len(data["calls"]) == self.die_at:
            os._exit(9)
        return answer

    def notify(self, title, text):
        """Prints it. A person who is asked for approval gives it at once."""
        print(title, flush=True)
        data = self.load()
        data["script"] = [[GREEN if "holds" in job else job for job in jobs] for jobs in data["script"]]
        self.path.write_text(json.dumps(data))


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
    app.minute = lambda: (app.run_worker(until_idle=True, poll_interval=0.01), clock.advance(60))
    for _ in range(minutes):
        app.minute()
    return app, told


def go_on(app, github, script):
    """GitHub's jobs are now these. Five more minutes pass."""
    github.path.write_text(json.dumps({**github.load(), "script": script}))
    for _ in range(5):
        app.minute()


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
        ([GREEN, CALLED_OFF], [("me/it c0ffee1 cancelled", "CI")]),
        ([DROPPED, CALLED_OFF], [("me/it c0ffee1 cancelled", "CI")]),
        ([STOPPED, CALLED_OFF], [("me/it c0ffee1 cancelled", "CI")]),
        ([FAILED, CALLED_OFF], [("me/it c0ffee1 failed", "CI / job 0")]),
        # GitHub could not even start it, for example because the workflow file is broken.
        ([], [("me/it c0ffee1 failed", "CI (failure)")]),
        ([GREEN, BUSY], []),
        ([STOPPED, BUSY], []),
        ([DROPPED, BUSY], []),
    ],
)
def test_nothing_is_restarted_after_a_failure_or_too_early(github, tmp_path, monkeypatch, jobs, told):
    assert follow(github, tmp_path, [jobs], monkeypatch)[1] == told
    assert not any(call.startswith("POST") for call in github.load()["calls"])


ASKED = ("me/it c0ffee1 waits for approval", "CI: pypi, crates-io https://github.test/5")


def test_it_says_once_per_environment_and_attempt_that_a_run_waits(github, tmp_path, monkeypatch):
    waiting = [GREEN, held("pypi", "me"), held("crates-io", "me"), held("timer")]
    app, told = follow(github, tmp_path, [waiting], monkeypatch)
    assert told == [ASKED]
    # Approved. Now another environment asks, then GitHub drops a job.
    go_on(app, github, [[GREEN, held("docs", "me")]])
    assert told[1:] == [("me/it c0ffee1 waits for approval", "CI: docs https://github.test/5")]
    go_on(app, github, [[GREEN, DROPPED], [GREEN, held("docs", "me")]])
    assert github.load()["attempt"] == 2
    assert told[2:] == told[1:2]
    go_on(app, github, [[], [GREEN, GREEN]])
    assert told[3:] == [("me/it c0ffee1 green", "all jobs")]


def test_a_timer_is_not_a_person(github, tmp_path, monkeypatch):
    assert follow(github, tmp_path, [[held("timer")]], monkeypatch)[1] == []


@pytest.mark.parametrize(
    ("other", "state"),
    [([held("pypi", "me")], "waits for approval"), ([DROPPED], "dropped"), ([FAILED], "failed"), ([GREEN], "cancelled")],
)
def test_a_cancelled_run_does_not_hide_the_others(other, state):
    """Seen with the release of 0.2.0: its rehearsal was cancelled, the real run went on."""
    over = other[0]["status"] == "completed"
    cancelled = {"id": 4, "name": "old", "run_attempt": 1, "status": "completed", "conclusion": "cancelled"}
    run = {"id": 5, "name": "CI", "run_attempt": 1, "html_url": "", "status": "completed" if over else "waiting"}
    run["conclusion"] = other[0]["conclusion"] if other != [DROPPED] else "failure"
    jobs = {4: [DROPPED | {"name": "a"}], 5: [other[0] | {"name": "b"}]}
    holds = {5: ["pypi"]} if not over else {}
    assert watcher.judge([cancelled, run], jobs, holds, [], [])["state"] == state


def test_a_run_that_was_restarted_between_two_answers_is_not_over():
    run = {"id": 5, "name": "CI", "run_attempt": 1, "status": "completed", "conclusion": "failure"}
    with pytest.raises(belaydb.NotYet):
        watcher.judge([run], {5: [GREEN | {"name": "a"}, BUSY | {"name": "b"}]}, {}, [], [])


def test_it_gives_up_after_too_many_restarts(github, tmp_path, monkeypatch):
    monkeypatch.setattr(watcher, "MAX_RESTARTS", 3)
    _, told = follow(github, tmp_path, [[DROPPED]] * 9, monkeypatch)
    assert told == [("me/it c0ffee1 gave up", "3 restarts were not enough")]
    assert github.load()["attempt"] == 4


def test_waiting_for_days_saves_almost_nothing(github, tmp_path, monkeypatch):
    app, told = follow(github, tmp_path, [[BUSY]], monkeypatch, minutes=300)
    assert told == [] and len(github.load()["calls"]) >= 600
    assert app.handle("me/it@c0ffee123456").history() == []


def test_it_gives_up_after_three_days_and_not_because_looks_failed(github, tmp_path, monkeypatch):
    monkeypatch.setattr(watcher, "WAIT", 100 * 60)
    monkeypatch.setattr(watcher, "OFFLINE", 3)
    app, told = follow(github, tmp_path, [[BUSY]], monkeypatch, minutes=0)
    clock_minutes = 0

    def api(path, method="GET"):
        # Two of three looks fail, for as long as it lasts.
        if clock_minutes % 3:
            raise RuntimeError("no network")
        return github.api(path, method)

    monkeypatch.setattr(watcher, "api", api)
    for clock_minutes in range(99):
        app.minute()
    assert told == []
    for clock_minutes in range(99, 110):
        app.minute()
    assert [title for title, _ in told] == ["me/it c0ffee1 gave up"]
    assert "not yet" in told[0][1]


CHILD = """
import pathlib, sys
sys.path.insert(0, sys.argv[1])
import test_job_watcher as t
t.watcher.LOOK_EVERY = 0.01
folder = pathlib.Path(sys.argv[2])
github = t.GitHub(folder / "github.json", int(sys.argv[3]))
t.watcher.api, t.watcher.notify = github.api, github.notify
app = t.watcher.make_app(folder / "w.db", lease_seconds=0.3)
t.watcher.add(app, "me/it", "c0ffee1234567890")
import threading
threading.Thread(target=app.run_worker, daemon=True).start()
app.handle("me/it@c0ffee123456").result(timeout=30)
"""


@pytest.mark.parametrize("die_at", range(1, 22))
def test_g4_killed_at_any_call_it_restarts_each_attempt_once(github, die_at):
    script = [[DROPPED], [DROPPED], [held("pypi", "me")]]
    github.path.write_text(json.dumps({"script": script, "attempt": 1, "late": 0, "calls": []}))
    args = [sys.executable, "-c", CHILD, str(Path(__file__).parent), str(github.path.parent)]
    first = subprocess.run([*args, str(die_at)], capture_output=True, text=True, timeout=60)
    assert first.returncode == 9, first.stderr
    second = subprocess.run([*args, "0"], capture_output=True, text=True, timeout=60)
    assert "me/it c0ffee1 green" in second.stdout, second.stderr
    assert "me/it c0ffee1 waits for approval" in first.stdout + second.stdout
    data = github.load()
    assert data["attempt"] == 3
    assert sum(call.startswith("POST") for call in data["calls"]) == 2
