# Messages, child workflows, queues

> New since 0.1.0: not in the version on PyPI yet.

These three let runs work together: a run can wait for news from outside, start
other runs and use their results, and be held back so that not everything
happens at once.

## Messages

A workflow often has to wait for something that only happens elsewhere: a
person approves, a payment arrives, another workflow finishes a part. `recv`
waits for such a message, for minutes or for weeks:

```python
@app.workflow()
def order(order_id: str) -> str:
    try:
        decision = belaydb.recv("approval", timeout=7 * 24 * 3600)
    except belaydb.WaitTimeoutError:
        return "expired"
    return "shipped" if decision["ok"] else "refused"
```

Somebody else sends it, for example a web handler:

```python
app.start(order, "42", workflow_id="order-42")
app.send("order-42", {"ok": True}, topic="approval", idempotency_key="click-7")
```

- **Waiting costs nothing.** The run is stored and leaves its worker, as in a
  durable sleep. It continues when the message arrives.
- **Sending first is fine.** A message is kept until the run asks for it.
  Messages of one topic are taken in the order they were sent.
- **No message is lost or taken twice.** Taking a message and recording that
  the step has it are one transaction: a crash leaves both or neither.
- **Sending twice can happen on your side**, when a client repeats a request
  because it never saw the answer. With the same `idempotency_key`, the second
  one is ignored, and `send` returns `False`.
- `send` fails with `NotFoundError` or `AlreadyFinishedError` if nobody can
  ever read the message.

Inside a workflow, use `belaydb.send(...)` instead of `app.send(...)`. It is a
step, so a replay doesn't send again.

## Child workflows

`start_child` starts another workflow as a run of its own. It returns at once,
so several can work at the same time:

```python
@app.workflow()
def thumbnail(image: str) -> str:
    return f"small-{image}"

@app.workflow()
def album(images: list[str]) -> list[str]:
    children = [belaydb.start_child(thumbnail, image) for image in images]
    return [child.result() for child in children]
```

Why not just call a step? A child has its own history, can run on another
worker, can be looked at, cancelled and retried by itself, and can have its own
queue. For a single action, a step is simpler.

- One call starts one child, whatever crashes in between.
- If the child fails, `result()` raises `WorkflowFailedError` in the parent.
- **Cancelling the parent cancels its unfinished children.** A parent that
  completes or fails leaves them running.

## Queues

A queue limits how much runs at once, over all worker processes:

```python
app.queue("emails", max_running=5, rate=(100, 60))
app.start(send_newsletter, "ada@example.com", queue="emails")
```

- `max_running=5`: at most five of its runs execute at the same time. A run
  that sleeps or waits doesn't count.
- `rate=(100, 60)`: at most 100 of its runs start within any 60 seconds. This
  is what you need for an API that allows so many calls per minute. If one run
  makes several calls, count them.
- If a worker process dies, its runs keep their places until their leases end
  (30 seconds by default). The limit is therefore never exceeded, but the queue
  can be slower for that time.
- The limits are stored in the database. Calling `app.queue` again changes them
  for everyone.

`belaydb queues app.db` shows how full the queues are.

## In async workflows

The functions are called `recv_async`, `send_async`, `start_child_async` and
`result_async`. Branches can wait at the same time:

```python
@app.workflow()
async def both() -> list[str]:
    return await asyncio.gather(belaydb.recv_async("a"), belaydb.recv_async("b"))
```

The run leaves its worker only when none of its branches can go on. In a branch
that has created tasks, await only steps, those tasks and belaydb's own
functions. While such a branch is in, say, `asyncio.sleep`, belaydb can't tell
that it is busy, and may suspend the run; the branch then starts over.

## What to keep in mind

- Two runs that wait for each other wait for ever. Use timeouts.
- A message to a run that never calls `recv` for its topic stays in the
  database. `belaydb show` lists unread messages.
- A message from another process is noticed at the worker's next poll
  (`poll_interval`, one second by default).
