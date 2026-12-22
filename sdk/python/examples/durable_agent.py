"""An AI agent that you can kill at any moment. Start it again and it goes on.

    python durable_agent.py            a scripted model: no key, no cost
    python durable_agent.py --claude   Claude (pip install anthropic; costs money)

A customer reports a broken lamp. The agent looks up the order, refunds it and
answers. Press Ctrl-C in the middle and run the same command again: finished
model calls and tool calls are not repeated, and the refund is paid only once.
"""

import sys
import threading
import time
from pathlib import Path

import belaydb

# lease_seconds: how long a run stays reserved for a worker that has vanished.
app = belaydb.App("agent.db", lease_seconds=2)

# --- The tools --------------------------------------------------------------

BANK = Path("bank.txt")  # stands for a payment service: one line per payment


@app.step()
def look_up_order(order_id: str) -> str:
    print(f"tool: look_up_order({order_id})", flush=True)
    time.sleep(1)
    return f"Order {order_id}: 1 desk lamp, 39.00 EUR, delivered yesterday, not refunded."


@app.step()
def refund_order(order_id: str) -> str:
    # A crash can fall between paying and saving this step's result. Then the
    # step runs again, with the same key, and the service sees that it has
    # already paid. Real payment services offer such keys, too.
    key = belaydb.idempotency_key()
    print(f"tool: refund_order({order_id})", flush=True)
    paid = BANK.read_text() if BANK.exists() else ""
    if key not in paid:
        with BANK.open("a") as file:
            file.write(f"{key} refund for order {order_id}\n")
        print("bank: money sent", flush=True)
    time.sleep(1)
    return f"Order {order_id} is refunded."


TOOLS = {"look_up_order": look_up_order, "refund_order": refund_order}

# --- The model --------------------------------------------------------------


@app.step()
def ask_model(model: str, messages: list) -> dict:
    print(f"model: call {len(messages) // 2 + 1}", flush=True)
    return ask_claude(messages) if model == "claude" else ask_script(messages)


def ask_script(messages: list) -> dict:
    time.sleep(1)
    script = [
        [{"type": "tool_use", "id": "t1", "name": "look_up_order", "input": {"order_id": "1042"}}],
        [{"type": "tool_use", "id": "t2", "name": "refund_order", "input": {"order_id": "1042"}}],
        [{"type": "text", "text": "I'm sorry about the lamp. Your 39.00 EUR are on the way."}],
    ]
    content = script[len(messages) // 2]
    return {"content": content, "stop_reason": "tool_use" if len(messages) < 5 else "end_turn"}


def ask_claude(messages: list) -> dict:
    import anthropic

    reply = anthropic.Anthropic().beta.messages.create(
        model="claude-opus-5-6",
        max_tokens=16000,
        output_config={"effort": "medium"},
        system="You are a support agent. Refund an order only if it arrived broken, "
        "and look it up first. Then answer the customer in one or two sentences.",
        tools=[
            {
                "name": name,
                "description": description,
                "strict": True,
                "input_schema": {
                    "type": "object",
                    "properties": {"order_id": {"type": "string"}},
                    "required": ["order_id"],
                    "additionalProperties": False,
                },
            }
            for name, description in [
                ("look_up_order", "Get the items, price and state of an order."),
                ("refund_order", "Pay back the full price of an order."),
            ]
        ],
        messages=messages,
        # If a safety filter declines the request, another model answers it.
        betas=["server-side-fallback-2026-07-01"],
        fallbacks="default",
    )
    # Steps return JSON. The whole content is kept, because the API wants it
    # back unchanged in the next call.
    return reply.to_dict(mode="json")


# --- The agent --------------------------------------------------------------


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


if __name__ == "__main__":
    model = "claude" if "--claude" in sys.argv else "script"
    # The same workflow_id again means the same run, not a second one.
    run = app.start(
        support_agent,
        model,
        "My lamp from order 1042 arrived broken. I want my money back.",
        workflow_id=f"ticket-7-{model}",
    )
    threading.Thread(target=app.run_worker, daemon=True).start()
    print("answer:", run.result())
