# belaydb Python API: Changing workflow code

Part of the contract in [`API.md`](../API.md); section numbers are global. The
guide is [`docs/src/changing-code.md`](../../../docs/src/changing-code.md).

## 18. Changing workflow code

### `belaydb.patched(name: str) -> bool`

May this run take the changed code called `name` from here on? (G15)

- `False` if anything is stored for this branch at the position of its next step
  or later, or for a branch started from here on: a finished step, a failed
  attempt, a sleep or a wait. Also if it was stored once and removed because the
  run failed or was retried. Otherwise `True`.
- The answer belongs to the branch, the position of the next step and `name`. It
  is the same on every replay. A `True` is on disk before the call returns.
- It is not a step: it uses up no position, isn't in `handle.history()`, and
  changes no idempotency key.
- `name` follows the rules for step names (section 3): `TypeError`, `ValueError`.
- Outside a workflow or inside a step: `NotInWorkflowError`. In an async
  workflow: `TypeError`.

### `belaydb.patched_async(name: str) -> Awaitable[bool]`

The same for async workflows: `if await belaydb.patched_async("x"):`. The place
is the one of the call, not of the `await`. Using the result without `await` as
a condition raises `TypeError`. In a sync workflow: `TypeError`.
