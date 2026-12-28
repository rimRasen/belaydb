"""Watches the GitHub Actions jobs of a commit, for days if necessary.

    python job_watcher.py add OWNER/REPO COMMIT   watch a commit, tag or branch
    python job_watcher.py run                     do the watching; stop with Ctrl-C

Jobs that never got a machine are restarted, unless somebody cancelled their run.
You get a desktop notification when all jobs are green, when one really failed, and
when a run waits for an approval; that one is yours to give, on GitHub. Close it, restart the computer,
start it again: it goes on where it was.

Needs belaydb after 0.3.0 (`belaydb.NotYet`) and GitHub's `gh`, logged in. What it changes on
GitHub is only that: it restarts jobs that GitHub dropped.

    python -m belaydb list ~/job_watcher.db         what is being watched
    python -m belaydb cancel ~/job_watcher.db ID    stop watching a commit
"""

import argparse
import json
import subprocess
import sys
import time
from pathlib import Path

import belaydb

LOOK_EVERY = 60  # seconds
WAIT = 3 * 24 * 60 * 60  # three days for each round of waiting
OFFLINE = 24 * 60  # failed looks in a row, one a minute: a day without network
MAX_RESTARTS = 50
SOUND = {"success", "skipped", "neutral"}


def api(path: str, method: str = "GET"):
    """Call GitHub through `gh`, which has the login."""
    done = subprocess.run(
        ["gh", "api", "-X", method, path], capture_output=True, text=True, encoding="utf-8", timeout=60
    )
    if done.returncode:
        raise RuntimeError(done.stderr.strip() or f"gh failed: {path}")
    return json.loads(done.stdout or "{}")


def pages(path: str, key: str) -> list[dict]:
    found, page = [], 1
    while True:
        items = api(f"{path}{'&' if '?' in path else '?'}per_page=100&page={page}")[key]
        found += items
        if len(items) < 100:
            return found
        page += 1


def notify(title: str, text: str) -> None:
    """A desktop notification where that is easy; always a line in the terminal."""
    print(f"{time.strftime('%H:%M')} {title}: {text}", flush=True)
    if sys.platform == "win32":
        # The text goes in through stdin, so that nothing in it can be a command.
        script = (
            "$t, $m = [Console]::In.ReadToEnd() -split \"`n\", 2;"
            "Add-Type -AssemblyName System.Windows.Forms, System.Drawing;"
            "$n = New-Object System.Windows.Forms.NotifyIcon;"
            "$n.Icon = [System.Drawing.SystemIcons]::Information; $n.Visible = $true;"
            "$n.ShowBalloonTip(10000, $t, $m, 'Info'); Start-Sleep 10; $n.Dispose()"
        )
        command = ["powershell", "-NoProfile", "-Command", script]
    elif sys.platform == "darwin":
        script = "on run argv\ndisplay notification (item 2 of argv) with title (item 1 of argv)\nend run"
        command = ["osascript", "-e", script, title, text]
    else:
        command = ["notify-send", "--", title, text]
    try:
        subprocess.run(command, input=f"{title}\n{text}", text=True, capture_output=True, timeout=60)
    except (OSError, subprocess.TimeoutExpired):
        pass  # the line in the terminal has to do


def judge(runs: list[dict], jobs: dict[int, list[dict]], holds: dict, restarted: list, asked: list) -> dict:
    """What the jobs of a commit add up to. Raises NotYet while they are running."""
    failed, cancelled, dropped, approvals, asks, busy = [], [], [], [], [], not runs
    for run in runs:
        attempt = [run["id"], run["run_attempt"]]
        # GitHub needs a moment until a restart shows.
        if attempt in restarted:
            busy = True
            continue
        over, end = run["status"] == "completed", run["conclusion"]
        waiting = any(job["status"] != "completed" for job in jobs[run["id"]])
        busy |= waiting or not over
        bad = []
        for job in jobs[run["id"]]:
            if job["status"] != "completed" or job["conclusion"] in SOUND:
                continue
            bad.append(name := f"{run['name']} / {job['name']}")
            if job["conclusion"] != "cancelled":
                failed.append(name)
            elif end == "cancelled":
                pass  # the whole run was cancelled, see below
            elif job["runner_id"]:
                cancelled.append(name)  # it was running: somebody stopped it
            elif over:
                dropped.append([*attempt, name])
        # A job that got no machine looks the same whether GitHub dropped it or somebody
        # cancelled the run. The run tells: dropped jobs make it a "failure".
        if end == "cancelled":
            cancelled.append(run["name"])
        elif over and end not in SOUND and not bad and not waiting:
            failed.append(f"{run['name']} ({end})")  # it never got as far as having jobs
        new = [name for name in holds.get(run["id"], []) if [*attempt, name] not in asked]
        if new:
            approvals.append(f"{run['name']}: {', '.join(new)} {run['html_url']}")
            asks += [[*attempt, name] for name in new]
    if failed:
        return {"state": "failed", "jobs": failed}
    if approvals:
        return {"state": "waits for approval", "jobs": approvals, "asks": asks}
    if dropped:
        return {"state": "dropped", "jobs": dropped}
    if busy:
        raise belaydb.NotYet(LOOK_EVERY, timeout=WAIT)
    # Last, because whoever cancelled it knows. It must not end the watch of the other runs.
    return {"state": "cancelled" if cancelled else "green", "jobs": cancelled}


def make_app(db: str | Path, **options) -> belaydb.App:
    app = belaydb.App(db, **options)

    # One step that says "not yet", not a loop that sleeps: a loop would save a
    # step for every look and read thousands of them again after each restart.
    # The retries are only for looks that fail, because the network is down.
    @app.step(name="look", retry=belaydb.Retry(OFFLINE, initial_backoff=LOOK_EVERY, max_backoff=LOOK_EVERY))
    def look(repo: str, commit: str, restarted: list, asked: list) -> dict:
        runs = pages(f"repos/{repo}/actions/runs?head_sha={commit}", "workflow_runs")
        jobs = {r["id"]: pages(f"repos/{repo}/actions/runs/{r['id']}/jobs", "jobs") for r in runs}
        holds = {}
        for run, its_jobs in jobs.items():
            if any(job["status"] == "waiting" for job in its_jobs):
                pending = api(f"repos/{repo}/actions/runs/{run}/pending_deployments")
                # Without reviewers it's only a timer.
                holds[run] = [p["environment"]["name"] for p in pending if p["reviewers"]]
        return judge(runs, jobs, holds, restarted, asked)

    @app.step(name="restart", retry=belaydb.Retry(10, initial_backoff=10, max_backoff=300))
    def restart(repo: str, run: int, attempt: int) -> None:
        # If this step was interrupted, it runs again: don't restart twice.
        if api(f"repos/{repo}/actions/runs/{run}")["run_attempt"] == attempt:
            api(f"repos/{repo}/actions/runs/{run}/rerun-failed-jobs", "POST")
            print(f"{time.strftime('%H:%M')} {repo}: restarted run {run}", flush=True)

    @app.step(name="tell")
    def tell(title: str, text: str) -> None:
        notify(title, text)

    @app.workflow(name="watch")
    def watch(repo: str, commit: str) -> str:
        restarted: list = []
        asked: list = []
        while True:
            try:
                found = look(repo, commit, restarted, asked)
            except belaydb.StepError as error:
                found = {"state": "gave up", "jobs": [str(error)]}
            if found["state"] == "dropped" and len(restarted) >= MAX_RESTARTS:
                found = {"state": "gave up", "jobs": [f"{len(restarted)} restarts were not enough"]}
            if found["state"] != "dropped":
                tell(f"{repo} {commit[:7]} {found['state']}", ", ".join(found["jobs"]) or "all jobs")
                if "asks" not in found:
                    return found["state"]
                asked = [*asked, *found["asks"]]
                continue
            for run, attempt in sorted({(run, attempt) for run, attempt, _ in found["jobs"]}):
                restart(repo, run, attempt)
                restarted = [*restarted, [run, attempt]]

    app.watch = watch
    return app


def add(app: belaydb.App, repo: str, commit: str) -> str:
    """Watch a commit. One that was watched to the end before is watched anew."""
    number = 1
    while True:
        workflow_id = f"{repo}@{commit[:12]}" + (f"#{number}" if number > 1 else "")
        handle = app.start(app.watch, repo, commit, workflow_id=workflow_id)
        if handle.status() not in ("completed", "failed", "cancelled"):
            return workflow_id
        number += 1


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawTextHelpFormatter)
    parser.add_argument("--db", default=Path.home() / "job_watcher.db")
    commands = parser.add_subparsers(dest="command", required=True)
    adding = commands.add_parser("add")
    adding.add_argument("repo", metavar="OWNER/REPO")
    adding.add_argument("commit")
    commands.add_parser("run")
    args = parser.parse_args()
    app = make_app(args.db)
    if args.command == "add":
        commit = api(f"repos/{args.repo}/commits/{args.commit}")["sha"]
        print("watching", add(app, args.repo, commit))
        return
    print("watching; stop with Ctrl-C", flush=True)
    try:
        app.run_worker()
    except KeyboardInterrupt:
        print("stopped; `run` goes on from here")


if __name__ == "__main__":
    main()
