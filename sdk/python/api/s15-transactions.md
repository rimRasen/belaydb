# belaydb Python API: Your own tables, transaction steps

Part of the contract in [`API.md`](../API.md); section numbers are global.

## 15. Your own tables in the same file

You can keep your own tables in belaydb's database file. The point is the
**transaction step**: what it writes to your tables and the fact that the step
is done are committed together (G5). After any crash both are there or neither
is, so the writes happen exactly once.

```python
with app.transaction() as tx:            # setup, outside workflows
    tx.execute("CREATE TABLE IF NOT EXISTS accounts (id TEXT PRIMARY KEY, cents INTEGER)")

@app.transaction_step()
def withdraw(tx: belaydb.Transaction, account: str, cents: int) -> int:
    row = tx.execute(
        "UPDATE accounts SET cents = cents - ? WHERE id = ? AND cents >= ? RETURNING cents",
        (cents, account, cents),
    ).fetchone()
    if row is None:
        raise ValueError("not enough money")  # undoes everything, the step failed
    return row[0]

@app.workflow()
def pay(account: str, cents: int) -> int:
    return withdraw(account, cents)      # called without the transaction

app.query("SELECT cents FROM accounts WHERE id = ?", ("a",)).fetchone()
```

This covers only the SQL run through `tx`. Anything else the function does,
such as an HTTP request, may happen again after a crash, as in any step.

### `app.transaction_step`

```python
@app.transaction_step(name: str | None = None, retry: Retry | None = None, check_args: bool = True)
```

- A step (section 3) whose function gets a `belaydb.Transaction` as its first
  argument. The caller leaves it out; the fingerprint doesn't cover it.
- If the function returns, its result and its SQL are committed together. If
  it raises, its SQL is undone, and then the failure is reported as for any
  step, with the same retries. A result that isn't JSON or is too large also
  undoes the SQL and raises into the workflow.
- Plain `def` only: `async def` raises `TypeError` at decoration, and so does a
  function without a positional first parameter. It can be called from async
  workflows, and blocks the event loop meanwhile, like every plain step.
- Outside a running workflow, or inside another step, it runs in a transaction
  of its own, without a checkpoint.

### `app.transaction` and `app.query`

- `with app.transaction() as tx:` commits at the end of the block, or undoes
  everything if the block raises. For creating tables, and for code outside
  workflows.
- `app.query(sql, params=()) -> SqlResult` runs one statement that only reads.
  It sees what is committed, not what an open transaction has written.
- In workflow code both raise `RuntimeError`, since a replay would run them
  again. Inside a step both work; `app.transaction()` is then a commit of its
  own, *not* together with the step.

### `Transaction.execute(sql, params=()) -> SqlResult`

- One statement per call. `params`: a list or tuple for `?` and `?1`, a dict
  (names without prefix) for `:name`, `@name` and `$name`. They must match the
  statement exactly. Values: `None`, `bool` (stored as 0 or 1), `int` (64 bits,
  else `OverflowError`), `float`, `str`, `bytes`; anything else raises
  `TypeError`.
- `SqlResult`: iterating it gives the rows as tuples; `.fetchone()` (`None` at
  the end), `.fetchall()`, `.columns` (names), `.rowcount` (rows changed, `0`
  for a statement that only reads), `.lastrowid` (`None` unless a row was
  inserted). All rows are loaded into memory at once.
- An SQL error raises `belaydb.SqlError` with `.sqlite_errorcode`, SQLite's
  extended code, or `None` if the error doesn't come from SQLite. Only the
  failed statement is undone; code that catches the error can go on. If the
  whole transaction is over, every further use raises `SqlError`.

### Rules

- **Be quick.** SQLite has one writer. While a transaction is open, nothing
  else is written to the file, by any process, not even lease renewals. The
  code between the statements may take `transaction_timeout` seconds in total
  (an `App` parameter, default 4); then everything is undone and the next use
  of `tx` raises `SqlError`. Do slow work, above all network calls, in a normal
  step before. The time of the statements themselves is not limited, but a step
  that takes longer than `lease_seconds` loses its run, so do long migrations
  in `app.transaction()`.
- **Keep `transaction_timeout` below 5 seconds**, which is how long other
  processes wait before they fail with a retryable `StorageError`.
- **No other belaydb writes meanwhile.** `app.start`, `app.send`, a second
  transaction and the like raise `BelayError` at once in a thread that has a
  transaction open; they would wait for it forever.
- **Out of reach:** belaydb's own tables (`workflows`, `steps`,
  `step_failures`, `messages`, `waits`, `queues`), names that start with
  `belaydb_`, `BEGIN`/`COMMIT`/`ROLLBACK`/`SAVEPOINT`, `ATTACH`, `VACUUM`,
  `ANALYZE`, temporary tables, and every `PRAGMA` except a few that only read.
  They raise `SqlError`.
- Foreign keys are enforced.
- **Don't open the file with Python's `sqlite3` in the same process**, not even
  to read (assumption A7 in `spec/guarantees.md`). That is what `app.query` is
  for.
