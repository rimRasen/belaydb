# Workflows that run for months

> New in 0.3.0.

A run remembers every step it has finished. When a worker resumes the run, your
function starts again from its first line, and each finished step gives back its
saved result instead of running. With ten steps you never notice. A workflow that
checks something every minute has 40,000 steps after four weeks, and looks up all
of them each time it wakes.

`continue_as_new` cuts that off. It ends this *round* of the run and calls the
workflow again from the beginning, with new arguments and an empty history:

```python
@app.workflow()
def watch(url, last_seen=None):
    for _ in range(100):
        page = fetch(url)                  # a step
        if page != last_seen:
            notify(url)                    # a step
            last_seen = page
        belaydb.sleep(60)
    belaydb.continue_as_new(url, last_seen=last_seen)
```

In TypeScript: `await continueAsNew(url, lastSeen);`

Pass on what the next round needs. Everything else of the old round is deleted.

## What stays and what goes

It is still the same run with the same ID.

| Stays | Goes |
|---|---|
| The ID, so `app.handle(...)`, `result()` and a parent that waits | Saved steps and sleeps |
| Its place in a queue | Failed tries that were counted for retries |
| Messages that nobody has read | Answers of [`patched`](changing-code.md) |
| Child workflows, finished or not | Local variables that you don't pass on |

Idempotency keys are different in every round. So a payment in round 2 is a new
payment, not a repetition of the one in round 1.

## What happens in a crash

The switch is one transaction. After a crash the run is in the old round with its
whole history, or in the new one: never in both, and never in neither (guarantee
[G17](guarantees.md)). If it is in the old one, the worker replays to the call and
switches then.

## When you don't need it

If you only wait for something outside, one step that says "not yet" is simpler:
it adds nothing to the history. See
[Waiting for something outside](python.md#waiting-for-something-outside).

## Rules

- Call it in the workflow itself, not in a step and not in a parallel branch.
  Parallel tasks must have finished; await or cancel them first.
- It never returns. Code after it doesn't run.
- In Python, `except Exception` doesn't catch it, but `finally` blocks run.
- The next round runs the code that is deployed then. Switching often therefore
  also makes [changing the code](changing-code.md) easier: old rounds end sooner.

`belaydb show` prints the round that a run is in.
