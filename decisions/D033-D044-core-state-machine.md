# Decisions: Core state machine (M2)

Index and rules: [`DECISIONS.md`](../DECISIONS.md).

## Core state machine, M2 (2026-12-19)

**D33. `belaydb-core` talks to `belaydb-storage` directly; no storage trait.** The simulator must test real SQLite (via a fault-injecting file layer later), so an abstract storage interface would only hide what we need to test. Time and randomness stay behind traits. Rejected: an in-memory storage implementation for tests (would test the fake, not SQLite).

**D34. `Store::write_with` added: write closures may fail with the caller's error type.** Any `Err` rolls back that operation, so engine-level errors (LeaseLost, Divergence) never leave partial writes. `write` keeps its signature, so other crates were unaffected.

**D35. Recovery = lease expiry.** No separate recovery routine: a crashed worker stops renewing, its lease expires, and `claim` picks the run up again. One code path for "first run" and "resume after crash", so it gets all the testing.

**D36. Fencing by attempt number (G6).** Every claim increments `attempt`; every write under a lease checks owner, attempt, pending status and expiry inside the same transaction. Consequence found while testing: G6 holds whatever the clocks do. Clock jumps can only cause an extra re-execution (already allowed by G4). Spec A4 and G6 rewritten accordingly (guarantees draft v1).

**D37. "Now" is read inside the write transaction,** not when the request is queued, so lease checks use the time the change commits.

**D38. Worker IDs are random per process.** A restarted worker is a new worker; its predecessor's leases just expire. Rejected: stable worker IDs that reclaim their own leases on restart (faster recovery, but a second process started with the same ID would be indistinguishable from the first).

**D39. Claim order: oldest first (created time, then ID).** Fair and deterministic, which the model test relies on.

**D40. Cancel needs no lease and is idempotent.** Cancelling a cancelled run succeeds; cancelling a completed or failed run fails (G7). The running worker learns on its next write (LeaseLost).

**D41. Idempotency key format `len:id:index`.** Length-prefixed so no workflow ID can make two different (ID, step) pairs produce the same key (a plain `id:index` can collide).

**D42. IDs, names and encodings: 1-255 bytes, no control characters.**

**D43. Model-based testing.** A ~100-line in-memory reference model of the guarantees runs random sequences of start/claim/advance-time/record/lookup/complete/cancel/renew/release against both the model and the real engine, comparing every result and the stored state after every operation (64 cases of up to 80 operations per run).

**D44. Not in M2, by design:** step parallelism rules (whether step N+1 may be recorded before N), retries/backoff and timers API (M4), messages (M8). The schema already has the timers table and `claim` already skips sleeping runs.
