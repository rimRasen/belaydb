# belaydb

Durable execution that runs inside your app on a single SQLite file, with crash safety that is tested, not just claimed.

**Status: pre-alpha.** The Rust core and the Python SDK work and are heavily tested, but nothing is published to PyPI or crates.io yet, and the API may still change. Follow `PROGRESS.md`.

```python
import belaydb

app = belaydb.App("orders.db")

@app.step(retry=belaydb.Retry(max_attempts=5))
def charge(order_id: str, cents: int) -> dict:
    return payments.charge(order_id, cents, idempotency_key=belaydb.idempotency_key())

@app.workflow()
def process_order(order_id: str, cents: int) -> str:
    receipt = charge(order_id, cents)   # runs once, even across crashes
    belaydb.sleep(3600)                 # durable: survives restarts
    return receipt["id"]

app.start(process_order, "o-42", 1999, workflow_id="order-o-42")
app.run_worker()
```

- Python guide: [`docs/src/python.md`](docs/src/python.md); full API contract: [`sdk/python/API.md`](sdk/python/API.md)
- Command line to inspect, cancel and retry runs: [`docs/src/cli.md`](docs/src/cli.md)
- What is tested and what isn't: [`docs/src/correctness.md`](docs/src/correctness.md)

- What it will promise: [`spec/guarantees.md`](spec/guarantees.md)
- How we get there: [`PLAN.md`](PLAN.md)

## Licence

Dual-licensed under either of [MIT](LICENSE-MIT) or [Apache-2.0](LICENSE-APACHE), at your option.
