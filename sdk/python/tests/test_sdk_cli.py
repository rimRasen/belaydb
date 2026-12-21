"""The ``belaydb`` command as the package installs it. What the commands do is
tested in crates/belaydb-cli; here, that they are reachable from Python and
work on a database that an App has open."""

import json
import shutil
import subprocess
import sys
import sysconfig

import pytest

import belaydb


def command(*args):
    run = subprocess.run(
        [sys.executable, "-m", "belaydb", *map(str, args)],
        capture_output=True,
        encoding="utf-8",
        timeout=60,
    )
    return run.returncode, run.stdout, run.stderr


def test_operate_runs_of_an_open_app(tmp_path):
    db = tmp_path / "büro.db"  # not ASCII: the path crosses two languages
    broken = True

    with belaydb.App(db) as app:

        @app.workflow()
        def wf(x):
            if broken:
                raise ValueError("nope")
            return x + 1

        handle = app.start(wf, 41, workflow_id="über-1")
        other = app.start(wf, 1, workflow_id="queued")
        other.cancel()
        app.run_worker(until_idle=True)

        code, out, _ = command("list", db, "--state", "failed", "--json")
        assert code == 0
        assert [r["id"] for r in json.loads(out)] == ["über-1"]
        code, out, err = command("cancel", db, "über-1")
        assert (code, out) == (1, "") and "already" in err

        broken = False
        assert command("retry", db, "über-1")[0] == 0
        app.run_worker(until_idle=True)
        assert handle.result(timeout=5) == 42
        code, out, _ = command("show", db, "über-1", "--payloads", "--json")
        assert code == 0 and json.loads(out)["outcome"]["payload"]["json"] == 42


def test_missing_database_is_not_created(tmp_path):
    code, _, err = command("list", tmp_path / "typo.db")
    assert code == 1 and "no database" in err
    assert list(tmp_path.iterdir()) == []
    assert command("frobnicate")[0] == 2


def test_command_is_installed():
    exe = shutil.which("belaydb", path=sysconfig.get_path("scripts"))
    if exe is None:
        pytest.skip("belaydb is on the path, but not installed")
    run = subprocess.run([exe, "--version"], capture_output=True, text=True, timeout=60)
    assert (run.returncode, run.stdout.strip()) == (0, f"belaydb {belaydb.version()}")
