# belaydb Python API: Messages, child workflows, queues

Part of the contract in [`API.md`](../API.md); section numbers are global. New in v0.2.

The functions of sections 12 and 13 are steps: they take the next position of
their branch, and a replay returns what was recorded. They work only inside a
running workflow, not inside a step (`NotInWorkflowError`). An async workflow
uses the `_async` form, a sync workflow the plain one; the wrong one raises
`TypeError`.

## 12. Messages

```python
belaydb.send(workflow_id, value, *, topic="default", idempotency_key=None) -> bool
await belaydb.send_async(...)                     # same arguments
belaydb.recv(topic="default", *, timeout=None) -> Any
await belaydb.recv_async(...)                     # same arguments

app.send(workflow_id, value, *, topic="default", idempotency_key=None) -> bool
handle.send(value, *, topic="default", idempotency_key=None) -> bool

belaydb.current_workflow_id() -> str              # in a workflow or a step
```

- `value` is JSON, like a step's result.
- `app.send` and `handle.send` are for code outside workflows, such as a web
  handler. Called in workflow code they raise `RuntimeError`, because a replay
  would send again. Inside a step they are allowed; pass a key there, because
  a step can run twice.
- All of them return `True` if the message was stored, and `False` if one with
  this `idempotency_key` was already sent to that run.
- They raise `NotFoundError` if the run doesn't exist and
  `AlreadyFinishedError` if it has finished. From `belaydb.send`, that result
  is recorded: a replay raises it again.
- `recv` returns the oldest message of the topic that this run hasn't taken,
  and waits if there is none. While waiting, the run is **suspended** like in
  a sleep: it uses no thread and no slot of a queue, and survives restarts.
- `timeout` (seconds) counts from the first call, not from a replay. When it
  has passed without a message, `recv` raises `WaitTimeoutError`. `0` only
  looks. A message that is there wins over a timeout that has passed.
- A message that arrives while the run only sleeps, or waits for a retry,
  doesn't wake it; `recv` finds it later.
- Messages that a run never takes stay in the database.

**Waiting in parallel branches.** An async run is suspended only when none of
its branches can go on; until then the waiting ones look for their message
again, at least once a second. A branch counts as unable to go on if it waits
in `recv_async`, `result_async` or `sleep_async`, or if tasks it created are unfinished and
it isn't executing a step. So in a branch that has created tasks, don't await
anything but steps, those tasks, and the functions of this file: during an
`asyncio.sleep`, for example, the run may be suspended, and the branch then
starts again from the beginning.

## 13. Child workflows

```python
child = belaydb.start_child(workflow_fn, *args, workflow_id=None, queue=None, **kwargs)
child = await belaydb.start_child_async(...)      # same arguments
child.workflow_id
child.result(timeout=None) -> Any
await child.result_async(timeout=None)
belaydb.ChildHandle(workflow_id)                  # wait for any other run
```

- The child is a run of its own: it has its own history, may run on another
  worker, and goes on if the parent completes or fails.
- One call starts exactly one child, whatever crashes.
- Without `workflow_id`, the ID is `<parent>/<position>`, such as `order-1/2`.
  With one that exists already: same workflow and same input, then this is
  the child; otherwise `WorkflowConflictError`.
- `result` waits like `recv`. It returns the child's result, or raises
  `WorkflowFailedError`, `WorkflowCancelledError`, `NotFoundError` or
  `WaitTimeoutError`. If the parent fails because of that, `handle.retry()` on
  the parent waits for the child again; retry the child first.
- **Cancelling a run cancels its unfinished children, and theirs.** A run that
  was only attached to (its ID existed) is not cancelled.
- Two runs that wait for each other wait for ever; nothing detects that.

## 14. Queues

```python
app.queue(name, *, max_running=None, rate=None) -> None
app.start(fn, ..., queue="name")
```

- `app.queue` creates the queue in the database or replaces its limits. They
  hold for all workers of all processes that use the file.
- `max_running`: at most so many runs of the queue execute at once. A run that
  sleeps or waits doesn't count, so a parent may wait for children in its own
  queue. If a worker vanishes, its runs count until they are taken over.
- `rate=(n, seconds)`: at most `n` runs start within any period of that
  length. Resuming a run after a sleep, a wait or a crash is not a start.
- Runs of a queue start oldest first. An unknown queue raises `ValueError`.
- `queue=` and `workflow_id=` are taken by `start` and `start_child` and can't
  be passed on to a workflow function that has parameters with these names.
