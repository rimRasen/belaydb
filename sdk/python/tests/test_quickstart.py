"""The README's quickstart, killed in the middle like the README says."""

import re
import subprocess
import sys
import time
from pathlib import Path

import pytest

SDK = Path(__file__).parent.parent
QUICKSTART = SDK / "examples" / "quickstart.py"


def test_g3_quickstart_continues_after_a_kill(tmp_path):
    def start():
        return subprocess.Popen(
            [sys.executable, str(QUICKSTART)], cwd=tmp_path, stdout=subprocess.PIPE, text=True
        )

    first = start()
    lines = []
    for line in first.stdout:
        lines.append(line.strip())
        if line.startswith("computing 4"):
            break
    first.kill()
    first.wait()
    first.stdout.close()
    assert lines == [f"computing {n} * {n} ..." for n in (1, 2, 3, 4)]

    began = time.monotonic()
    out, _ = start().communicate(timeout=60)
    # 1 to 3 were finished. 4 was not, so it runs again.
    want = [f"computing {n} * {n} ..." for n in range(4, 9)] + ["result: 204"]
    assert out.split("\n")[:-1] == want
    assert time.monotonic() - began < 30

    # Finished: the result is there at once.
    assert start().communicate(timeout=30)[0].strip() == "result: 204"


@pytest.mark.parametrize("readme", [SDK / "README.md", SDK.parent.parent / "README.md"])
def test_readme_shows_the_tested_quickstart(readme):
    if not readme.exists():
        pytest.skip("not a full checkout")
    blocks = re.findall(r"```python\n(.*?)```", readme.read_text(encoding="utf-8"), re.S)
    assert QUICKSTART.read_text(encoding="utf-8") in blocks
