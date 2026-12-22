# Your own tables: transaction steps

> New since 0.1.0: not in the version on PyPI yet.

A normal step can run twice: if the process dies after the step has acted but
before its result is saved, nobody knows that it acted, so it runs again. For a
payment service you solve that with an idempotency key. For data in *your own
tables* there is a better way: keep them in belaydb's file. Then your changes and
the note "this step is done" are saved in one transaction. After any crash,
either both are there or neither is, so the change happens exactly once
(guarantee G5).

```python
import belaydb

app = belaydb.App("bank.db")

with app.transaction() as tx:
    tx.execute("CREATE TABLE IF NOT EXISTS accounts (id TEXT PRIMARY KEY, cents INTEGER)")
    tx.execute("INSERT OR IGNORE INTO accounts VALUES ('ann', 1000), ('bob', 0)")


@app.transaction_step()
def transfer(tx: belaydb.Transaction, source: str, target: str, cents: int) -> int:
    row = tx.execute(
        "UPDATE accounts SET cents = cents - ? WHERE id = ? AND cents >= ? RETURNING cents",
        (cents, source, cents),
    ).fetchone()
    if row is None:
        raise ValueError("not enough money")
    tx.execute("UPDATE accounts SET cents = cents + ? WHERE id = ?", (cents, target))
    return row[0]


@app.workflow()
def pay(source: str, target: str, cents: int) -> int:
    return transfer(source, target, cents)


run = app.start(pay, "ann", "bob", 300, workflow_id="payment-1")
app.run_worker(until_idle=True)
print(run.result())                                                # 700
print(app.query("SELECT id, cents FROM accounts").fetchall())      # [('ann', 700), ('bob', 300)]
```

- **The function gets the transaction as its first argument.** The workflow
  calls the step without it.
- **An exception undoes everything** the function wrote. After that it is a
  failed step like any other, with the same `retry=`.
- **Only the SQL is exactly-once.** An email sent from the function may go out
  twice, as in any step.

`app.transaction()` is the same without a step, for creating tables and for code
outside workflows. `app.query()` reads.

## Be quick inside

SQLite lets one process write at a time. While your function runs, nothing else
is written to the file: no other step finishes and no lease is renewed, in any
process. So your code may take 4 seconds in total between its statements
(`App(transaction_timeout=...)`); after that everything is undone and the step
fails with a `SqlError`. Fetch data from the network in a normal step first, and
pass the result in.

For the same reason a transaction step can't be `async def`: whatever it waited
for would keep everyone else waiting.

## What is refused

Your SQL can't touch belaydb's own tables, nor names that start with
`belaydb_`. It can't end the transaction itself (`COMMIT`), attach other files,
create temporary tables or change settings (`PRAGMA`). Watch out for migration
tools that set `PRAGMA user_version`: belaydb keeps its own version number
there. These raise `belaydb.SqlError`.

`app.start()`, `app.send()` and other calls that write raise an error at once
when the same thread has a transaction open. They would wait for it to end, and
it would wait for them.

Don't open the file with Python's `sqlite3` in the same process
([why](python.md#durability-settings)). Other processes may read it with any
tool.

## How it works, and how it is tested

belaydb has a single thread that writes. For a transaction step, this thread opens
the transaction, checks that the run still belongs to this worker, and then
executes the statements your function sends it. At the end it checks again, adds
the step's result and commits.

In 300 process kills, 2,013 such steps were confirmed. After every kill, your
tables showed exactly the steps that were recorded, each one once. The same held
over 100 simulated power cuts. Details: [correctness report](correctness.md).
