# An AI agent that survives crashes

An agent is a loop: ask the model, run the tool it chose, give it the result,
ask again. Each round costs time and money, and tools change things in the real
world. If the process dies in round 8, starting over pays for seven rounds again
and may refund a customer twice.

With belaydb the loop is a workflow, and each model call and each tool call is a
step. This is the whole agent:

```python
@app.workflow()
def support_agent(model: str, request: str) -> str:
    # `messages` lives only in memory. After a crash this function runs again
    # from the top and rebuilds it from the saved results of its steps.
    messages = [{"role": "user", "content": request}]
    while True:
        reply = ask_model(model, messages)
        if reply["stop_reason"] == "end_turn":
            return "".join(b["text"] for b in reply["content"] if b["type"] == "text")
        if reply["stop_reason"] != "tool_use":
            raise RuntimeError(f"the model stopped early: {reply['stop_reason']}")
        results = [
            {
                "type": "tool_result",
                "tool_use_id": block["id"],
                "content": TOOLS[block["name"]](**block["input"]),
            }
            for block in reply["content"]
            if block["type"] == "tool_use"
        ]
        messages = [
            *messages,
            {"role": "assistant", "content": reply["content"]},
            {"role": "user", "content": results},
        ]
```

The complete program is
[`durable_agent.py`](https://github.com/rimRasen/belaydb/blob/main/sdk/python/examples/durable_agent.py),
one file of about 150 lines.

## Try it

```sh
pip install belaydb
python durable_agent.py
```

It uses a scripted model, so it needs no key and costs nothing. Press Ctrl-C
after `bank: money sent` and run the same command again:

```text
model: call 1
tool: look_up_order(1042)
model: call 2
tool: refund_order(1042)
bank: money sent
^C

$ python durable_agent.py
tool: refund_order(1042)
model: call 3
answer: I'm sorry about the lamp. Your 39.00 EUR are on the way.
```

Three things happened here:

1. **Finished calls were not repeated.** Model calls 1 and 2 and the first tool
   came from the database.
2. **The interrupted step ran again.** belaydb can't know whether a step that
   never reported back did its work. The same holds for a model call: if the
   process dies while the model is answering, that one call is paid for again.
3. **The money was still sent once.** The tool passes
   `belaydb.idempotency_key()` to the bank, which is the same in both attempts,
   and the bank ignores a key it has seen. The service has to support this; many
   payment services do. If the effect is a row in your own table, a
   [transaction step](transactions.md) needs no key.

With Claude instead of the script:

```sh
pip install anthropic
ant auth login   # or set ANTHROPIC_API_KEY, ant CLI: https://platform.claude.com/docs/en/cli-sdks-libraries/cli/quickstart
python durable_agent.py --claude
```

## When you build your own

- **Return the model's whole reply from the step**, not only its text. The next
  call has to send it back unchanged, and it must be the same after a restart.
- **Everything the loop decides on must come from a step.** The loop runs again
  after a crash. Reading the clock or a file between the steps could send it
  another way; belaydb then stops the run with an error.
- **Let a person approve risky actions** with
  [`belaydb.recv`](messaging.md#messages). The run waits without a worker, for
  weeks if necessary.
- **Limit calls per minute** with a [queue](messaging.md#queues).
- **Prompts and replies are stored in the database file**, unencrypted. Protect
  it as you would protect a log of the conversations, and
  [delete old runs](retention.md).

## What is tested

A test kills the process at each of the six stages, starts it again, and checks
that nothing finished is repeated and that the bank paid once. The `--claude`
path is tested against a local stand-in for the API, which checks the requests.
It has not been run against the real API.
