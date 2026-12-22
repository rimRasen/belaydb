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
- **Sleeps in several branches overlap.** Two parallel sleeps of an hour take
  one hour. Each deadline is stored at the first call and doesn't move,
  whatever else suspends the run. (In 0.1.0 parallel sleeps ran one after the
  other.) If the run fails while a branch sleeps, `retry` starts that sleep
  again from the beginning. A sleep begins when it is stored: if another
  branch suspends the run before that, it begins when the run goes on.
- While one branch sleeps, the others go on. The run is suspended when no
  branch can go on, by the rule of section 12, or when for one second no step
  was running and no step or wait has ended. The second case is for branches blocked by something
  belaydb doesn't know, such as an `asyncio.Semaphore`. Code outside steps
  that takes longer than that beside a sleep starts again on resume.
- A scheduled retry in one branch suspends the run at once. Steps still
  executing in other branches are not recorded and run again on resume (G4).
- Calling an async step outside a workflow returns the coroutine of the
  plain function, which the caller awaits (no durability), like section 3.
