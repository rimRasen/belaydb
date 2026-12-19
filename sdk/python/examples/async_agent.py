"""A small "agent" as an async workflow: model calls and a tool call as steps.

Run it with `python examples/async_agent.py`. It uses a fresh database in a
temporary folder and finishes on its own in a few seconds.

The LLM and the tool are fakes (no network). The tool hangs on its first
call; the step's `timeout` cancels it, and the retry policy runs it again.
Every finished step is saved, so after a crash the agent would resume without
paying for the model calls it already made.
"""

from __future__ import annotations

import asyncio
import tempfile
import threading
from pathlib import Path

import belaydb

workdir = Path(tempfile.mkdtemp(prefix="belaydb-example-"))
app = belaydb.App(workdir / "agent.db")

tool_calls = 0


@app.step()
async def call_llm(prompt: str) -> str:
    print(f"  LLM <- {prompt!r}")
    await asyncio.sleep(0.1)  # pretend network latency
    if "weather" in prompt and "result" not in prompt:
        return "TOOL weather Paris"
    return "It is sunny in Paris, 21 C."


@app.step(timeout=0.5, retry=belaydb.Retry(max_attempts=3, initial_backoff=0.2, max_backoff=1.0))
async def call_tool(name: str, arg: str) -> dict:
    global tool_calls
    tool_calls += 1
    print(f"  tool {name}({arg}) attempt {tool_calls}")
    if tool_calls == 1:
        await asyncio.sleep(10)  # hangs: the 0.5 s timeout cancels it
    return {"city": arg, "sky": "sunny", "temp_c": 21}


@app.step()
def log_answer(answer: str) -> None:
    # A sync step may be called directly from an async workflow; keep it short.
    print(f"  answer logged ({len(answer)} chars)")


@app.workflow()
async def agent(question: str) -> str:
    reply = await call_llm(question)
    if reply.startswith("TOOL "):
        _, tool, arg = reply.split(" ", 2)
        try:
            result = await call_tool(tool, arg)
        except belaydb.StepError as e:
            return f"tool failed for good: {e.error_type} after {e.attempts} attempts"
        await belaydb.sleep_async(0.2)  # durable pause, e.g. a rate limit
        reply = await call_llm(f"{question} (tool result: {result})")
    log_answer(reply)
    return reply


def main() -> None:
    handle = app.start(agent, "What is the weather in Paris?")
    stop = threading.Event()
    worker = threading.Thread(target=app.run_worker, kwargs={"stop": stop, "poll_interval": 0.1})
    worker.start()
    try:
        print(f"answer: {handle.result(timeout=30)}")
    finally:
        stop.set()
        worker.join()
    for rec in handle.history():
        print(f"  #{rec.index} {rec.name} ok={rec.ok}")
    app.close()


if __name__ == "__main__":
    main()
