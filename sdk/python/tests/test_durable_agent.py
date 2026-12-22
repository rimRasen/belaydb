"""The agent example, killed at every stage (G3, G4)."""

import json
import os
import subprocess
import sys
import threading
from concurrent.futures import ThreadPoolExecutor
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

import pytest

SDK = Path(__file__).parent.parent
AGENT = SDK / "examples" / "durable_agent.py"
ANSWER = "answer: I'm sorry about the lamp. Your 39.00 EUR are on the way."

# What a run without a crash prints.
FULL = [
    "model: call 1",
    "tool: look_up_order(1042)",
    "model: call 2",
    "tool: refund_order(1042)",
    "bank: money sent",
    "model: call 3",
    ANSWER,
]


def start(cwd, *args, env=None):
    return subprocess.Popen(
        [sys.executable, str(AGENT), *args],
        cwd=cwd,
        env={**os.environ, **(env or {})},
        stdout=subprocess.PIPE,
        text=True,
    )


def run_until(cwd, last, *args, env=None):
    """Kill the agent as soon as it prints the line `last`."""
    agent = start(cwd, *args, env=env)
    lines = []
    for line in agent.stdout:
        lines.append(line.strip())
        if lines[-1] == last:
            break
    agent.kill()
    agent.wait()
    agent.stdout.close()
    return lines


def finish(cwd, *args, env=None):
    return start(cwd, *args, env=env).communicate(timeout=60)[0].splitlines()


def test_g3_g4_agent_continues_after_a_kill(tmp_path):
    # The stages are independent and mostly wait, so they run side by side.
    folders = [tmp_path / str(stage) for stage in range(len(FULL) - 1)]
    for folder in folders:
        folder.mkdir()
    with ThreadPoolExecutor(len(folders)) as pool:
        list(pool.map(kill_and_continue, folders, range(len(folders))))


def kill_and_continue(tmp_path, stage):
    assert run_until(tmp_path, FULL[stage]) == FULL[: stage + 1]

    # Everything before the interrupted step was saved and isn't repeated.
    # The interrupted step runs again, but the money isn't sent twice.
    if FULL[stage] == "bank: money sent":
        want = ["tool: refund_order(1042)", *FULL[stage + 1 :]]
    elif FULL[stage].startswith("tool: refund_order"):
        want = None  # the kill can fall before or after the payment
    else:
        want = FULL[stage:]
    got = finish(tmp_path)
    if want is None:
        assert [line for line in got if not line.startswith("bank:")] == [FULL[3], *FULL[5:]]
    else:
        assert got == want
    assert len((tmp_path / "bank.txt").read_text().splitlines()) == 1

    # Finished: the same command only shows the answer.
    assert finish(tmp_path) == [ANSWER]


def test_docs_show_the_tested_agent():
    page = SDK.parent.parent / "docs" / "src" / "agents.md"
    if not page.exists():
        pytest.skip("not a full checkout")
    shown = page.read_text(encoding="utf-8").split("```python\n")[1].split("```")[0]
    assert shown in AGENT.read_text(encoding="utf-8")


def test_agent_talks_to_the_claude_api(tmp_path):
    """Against a local stand-in for the API: this shows that the requests are
    built as intended and that nothing is paid for twice, not what Claude does."""
    pytest.importorskip("anthropic")
    thinking = {"type": "thinking", "thinking": "", "signature": "c2lnbmF0dXJl"}
    replies = [
        [thinking, {"type": "tool_use", "id": "a", "name": "look_up_order"}],
        [{"type": "tool_use", "id": "b", "name": "refund_order"}],
        [{"type": "text", "text": "Done."}],
    ]
    for reply in replies[:2]:
        reply[-1]["input"] = {"order_id": "1042"}
    requests = []

    class Api(BaseHTTPRequestHandler):
        def do_POST(self):
            body = json.loads(self.rfile.read(int(self.headers["content-length"])))
            requests.append((self.path, self.headers["anthropic-beta"], body))
            content = replies[len(body["messages"]) // 2]
            answer = json.dumps(
                {
                    "id": f"msg_{len(requests)}",
                    "type": "message",
                    "role": "assistant",
                    "model": body["model"],
                    "content": content,
                    "stop_reason": "end_turn" if content == replies[2] else "tool_use",
                    "stop_sequence": None,
                    "usage": {"input_tokens": 1, "output_tokens": 1},
                }
            ).encode()
            self.send_response(200)
            self.send_header("content-type", "application/json")
            self.send_header("content-length", str(len(answer)))
            self.end_headers()
            self.wfile.write(answer)

        def log_message(self, *args):
            pass

    server = ThreadingHTTPServer(("127.0.0.1", 0), Api)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    env = {
        "ANTHROPIC_BASE_URL": f"http://127.0.0.1:{server.server_port}",
        "ANTHROPIC_API_KEY": "not-a-key",
        "NO_PROXY": "127.0.0.1",
    }
    try:
        assert run_until(tmp_path, "bank: money sent", "--claude", env=env) == FULL[:5]
        assert len(requests) == 2
        got = finish(tmp_path, "--claude", env=env)
    finally:
        server.shutdown()
        server.server_close()
    assert got == ["tool: refund_order(1042)", "model: call 3", "answer: Done."]
    assert len(requests) == 3  # the two finished calls were not made again
    assert len((tmp_path / "bank.txt").read_text().splitlines()) == 1

    path, beta, last = requests[-1]
    assert path.startswith("/v1/messages")
    assert beta == "server-side-fallback-2026-07-01"
    assert last["fallbacks"] == "default"
    # The new process sends the old history back exactly as the API gave it.
    assert [m["content"] for m in last["messages"] if m["role"] == "assistant"] == replies[:2]
    for earlier, later in zip(requests, requests[1:], strict=False):
        sent = earlier[2]["messages"]
        assert later[2]["messages"][: len(sent)] == sent
