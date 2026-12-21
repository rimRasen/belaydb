# belaydb Python API: Example and App

Part of the contract in [`API.md`](../API.md); section numbers are global.

## 1. Quick example

```python
import belaydb

app = belaydb.App("orders.db")

@app.step(retry=belaydb.Retry(max_attempts=5, initial_backoff=1.0, max_backoff=60.0))
def charge(order_id: str, cents: int) -> dict:
    key = belaydb.idempotency_key()          # same on every retry of this step
    return payments.charge(order_id, cents, idempotency_key=key)

@app.step()
def send_receipt(order_id: str, charge: dict) -> None:
    email.send(order_id, charge["id"])

@app.workflow()
def process_order(order_id: str, cents: int) -> str:
    receipt = charge(order_id, cents)
    belaydb.sleep(3600)                      # durable: survives restarts
    send_receipt(order_id, receipt)
    return receipt["id"]

handle = app.start(process_order, "o-42", 1999, workflow_id="order-o-42")
app.run_worker(until_idle=True)              # or app.run_worker() forever
print(handle.result())
```

## 2. `App`

```python
belaydb.App(
    path: str | os.PathLike,
    *,
    lease_seconds: float = 30.0,
    synchronous: Literal["full", "normal"] = "full",
    clock: belaydb.ManualClock | None = None,
)
```

- Opens (creating if needed) the database at `path`. All the storage
  refusals apply (network file systems, foreign databases, newer schema);
  they raise `belaydb.StorageError`.
- Every engine warning (for example `synchronous="normal"`) is emitted with
  `warnings.warn(..., belaydb.DurabilityWarning)` once, at open.
- `clock`: for tests only. A `ManualClock` makes all engine time manual (see
  section 9). Default: the real clock.
- An `App` is safe to share between threads. Several `App`s (in one or
  several processes) may open the same file.
- `app.close()` closes the engine; the `App` is also a context manager.
  Using it after `close()` raises `belaydb.BelayError`.
