"""Order processing: steps, a retry policy and a durable sleep.

Run it with `python examples/order_flow.py`. It uses a fresh database in a
temporary folder and finishes on its own in a few seconds.

The fake payment service fails twice before it succeeds, so you can watch the
retry policy at work. Each charge attempt receives the same idempotency key,
which is what a real payment API would use to ignore duplicates.
"""

from __future__ import annotations

import tempfile
import threading
from pathlib import Path

import belaydb

workdir = Path(tempfile.mkdtemp(prefix="belaydb-example-"))
app = belaydb.App(workdir / "orders.db")


# --- Fake external services -------------------------------------------------

charge_attempts = 0


def fake_payment_api(order_id: str, cents: int, idempotency_key: str) -> dict:
    global charge_attempts
    charge_attempts += 1
    print(f"  payment API call #{charge_attempts} (key {idempotency_key[:12]}...)")
    if charge_attempts < 3:
        raise ConnectionError("payment service unavailable")
    return {"id": f"ch_{order_id}", "amount": cents}


# --- Steps ----------------------------------------------------------------


@app.step(retry=belaydb.Retry(max_attempts=5, initial_backoff=0.2, max_backoff=1.0))
def charge(order_id: str, cents: int) -> dict:
    key = belaydb.idempotency_key()  # same on every retry of this step
    return fake_payment_api(order_id, cents, idempotency_key=key)


@app.step()
def reserve_stock(order_id: str) -> str:
    print(f"  stock reserved for {order_id}")
    return f"res_{order_id}"


@app.step()
def send_receipt(order_id: str, charge_id: str) -> None:
    print(f"  receipt for {order_id} sent (charge {charge_id})")


# --- Workflow -------------------------------------------------------------


@app.workflow()
def process_order(order_id: str, cents: int) -> dict:
    reservation = reserve_stock(order_id)
    receipt = charge(order_id, cents)
    # Durable: if the process stopped here, any worker would resume the run
    # after the deadline, without charging again.
    belaydb.sleep(1.0)
    send_receipt(order_id, receipt["id"])
    return {"charge": receipt["id"], "reservation": reservation}


def main() -> None:
    handle = app.start(process_order, "o-42", 1999, workflow_id="order-o-42")
    print(f"started run {handle.workflow_id}")

    # A worker in a background thread; `stop` lets us end it cleanly.
    stop = threading.Event()
    worker = threading.Thread(target=app.run_worker, kwargs={"stop": stop, "poll_interval": 0.1})
    worker.start()
    try:
        result = handle.result(timeout=30)
    finally:
        stop.set()
        worker.join()

    print(f"result: {result}")
    print("history:")
    for rec in handle.history():
        print(f"  #{rec.index} {rec.name} ok={rec.ok} value={rec.value}")
    app.close()


if __name__ == "__main__":
    main()
