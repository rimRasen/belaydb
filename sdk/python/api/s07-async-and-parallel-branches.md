# belaydb Python API: Async and parallel branches

Part of the contract in [`API.md`](../API.md); section numbers are global.

## 7. Async workflows and steps

- `@app.workflow()` and `@app.step()` accept `async def` functions.
- An async workflow awaits async steps (`await charge(...)`) and may call
  sync steps directly (they run inline on the loop thread; keep them short).
- A sync workflow calling an async step raises `TypeError`.
- `belaydb.sleep_async` in async workflows; `belaydb.sleep` there raises
  `TypeError`. `belaydb.sleep_async` in a sync workflow raises `TypeError`
  when awaited (it is an `async def`, so it cannot raise before).
- **Parallel branches.** Every task that workflow code creates
  (`asyncio.gather`, `asyncio.TaskGroup`, `asyncio.create_task`) is a branch
  that numbers its own steps from 0. Branches are numbered in the order they
  are created: `"0"`, `"1"`, and `"1.0"` for the first one created inside
  `"1"`. So a replay gives every branch its own results, whichever finishes
  first. Step calls passed straight to `gather`, as in `gather(a(), b())`, are
  made by the caller and count in the caller's branch.
- **Do not let completion order steer a workflow.** It can differ on a replay.
  Do not use `asyncio.as_completed`, `asyncio.wait(..., FIRST_COMPLETED)` or
  queues between branches to decide which steps to call. If two calls of the
  same step swap places, the engine cannot detect it.
- When one branch suspends the run (a sleep or a scheduled retry), steps still
  executing in other branches are not recorded and run again on resume (G4).
  Sleeps in several branches therefore run one after the other: two parallel
  sleeps of an hour take two hours. Waits for messages and child workflows
  don't have this limit (section 12).
- Calling an async step outside a workflow returns the coroutine of the
  plain function, which the caller awaits (no durability), like section 3.
