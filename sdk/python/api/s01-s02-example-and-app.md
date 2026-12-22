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
    max_recoveries: int = 20,
    max_payload_bytes: int = 2 * 1024 * 1024,
    transaction_timeout: float = 4.0,
    retention: float | None = None,
    telemetry: bool = False,
)
```

- Opens (creating if needed) the database at `path`. All the storage
  refusals apply (network file systems, foreign databases, newer schema);
  they raise `belaydb.StorageError`.
- Every engine warning (for example `synchronous="normal"`) is emitted with
  `warnings.warn(..., belaydb.DurabilityWarning)` once, at open.
- `clock`: for tests only. A `ManualClock` makes all engine time manual (see
  section 9). Default: the real clock.
- `max_recoveries`: a run whose worker died or stalled (its lease expired)
  this many times in a row, without finishing a step, a sleep or a failed
  attempt in between, fails at the next expiry with error type
  `"RecoveryLimitError"`. Without a limit, a step that crashes its whole
  process would do so forever, because it never gets to use up its `Retry`
  budget. `0` means a run is never taken over.
- `max_payload_bytes`: largest workflow input, step result and workflow
  result, as JSON. Larger ones raise `belaydb.PayloadTooLargeError` (section
  3). At least 131,072 (128 KiB), so that errors always fit.
- `transaction_timeout`: seconds that user code may keep a transaction open
  (section 15).
- `retention`: workers delete completed and cancelled runs that finished more
  than so many seconds ago (section 16). Default: nothing is deleted.
- `telemetry`: spans and metrics through OpenTelemetry (section 17).
- **Fork.** An `App` can't be used in a process forked after it was opened
  (`multiprocessing` with the `fork` method, `gunicorn --preload`): its methods
  raise `belaydb.StorageError`. Open an `App` in each process.
- An `App` is safe to share between threads. Several `App`s (in one or
  several processes) may open the same file.
- `app.close()` closes the file; the `App` is also a context manager. While a
  worker of this App is still running, the file stays open until that ends.
  Using it after `close()` raises `belaydb.BelayError`.
