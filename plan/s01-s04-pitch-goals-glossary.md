# Plan: Pitch, positioning, goals, glossary

Index: [`PLAN.md`](../PLAN.md).

## 1. One-sentence pitch

A durable execution engine that runs *inside* your app on a single SQLite file, written in Rust with Python and TypeScript bindings, whose crash safety is **proven by published fault-injection and simulation testing**, not just claimed.

## 2. Why this, and why it can win

**The landscape (researched 2026-12-19):**

| Player | What it is | Weakness we exploit |
|---|---|---|
| Temporal | Server cluster, event-sourced replay | Heavy to operate; SQLite only for local dev |
| DBOS | Library on Postgres; SQLite in Python and Go | SQLite positioned for dev/test ("use Postgres for production"); each language is a separate implementation |
| Restate, Hatchet | Separate server/binary | Not embedded |
| Cloudflare Agents/Workflows | SQLite per Durable Object | Locked to Cloudflare |
| ~10 small GitHub engines (Go, Python, TS, .NET, Rust) | SQLite-backed, embedded | No evidence of crash testing, power-loss testing, or a written guarantee |

**Our wedge:** the first SQLite engine that treats *single-machine production* as the target and publishes evidence: a written guarantees spec, a deterministic simulator, power-loss tests, and a Jepsen-style correctness report. One Rust core means every language gets the same tested behaviour.

**Correction (2026-12-21, D133).** Closer research showed that part of this is wrong. We are not the first to aim SQLite at production on one machine: OpenWorkflow (TypeScript) says the same of itself. Some small engines do test crashes (duroxide restarts on a SQLite file and has TLA+ models; tool-journal kills processes), and so do Temporal, DBOS and Restate. What we found in none of the small SQLite engines is power-loss testing. The wedge is therefore the evidence, above all under power loss, and not the target. Facts with sources: `docs/src/comparison.md`.

**Honest threat:** DBOS could declare SQLite production-ready. Our defence is the correctness evidence and a multi-language single core, both of which take them real work to match.

## 3. Goals and non-goals

**Goals**
1. Open-source adoption: other developers depend on it (target: real users filing issues within 3 months of v0.1).
2. Learning and portfolio: deep, demonstrable skill in storage durability, recovery protocols, and verification.

**Non-goals (say no to these until v1.0)**
- Multi-machine clusters, consensus, multiple writers across hosts.
- A Postgres backend (maybe after v1.0, never before).
- A hosted cloud service.
- A web dashboard (a CLI inspector is enough at first).
- Running on network file systems (NFS, SMB): SQLite locking is unreliable there; we detect and refuse.

## 4. Glossary (the terms this project lives on)

- **Durable execution:** the runtime records progress so a crashed program resumes where it stopped, without redoing finished work.
- **Workflow:** the long-running function the user writes. **Step:** one unit of work inside it (an API call, an LLM call) whose result gets checkpointed.
- **Checkpoint:** the saved record of a finished step (its output or error).
- **Recovery:** on restart, find unfinished workflows and resume them.
- **Idempotent:** running it twice has the same effect as once. Needed because a step can run, crash before its checkpoint is saved, and run again.
- **At-least-once / exactly-once:** how many times a step's effect happens. Honest truth: external side effects (sending an email) can only be at-least-once plus idempotency keys. True exactly-once is possible only when the effect lives in the same database transaction as the checkpoint.
- **Idempotency key:** a unique ID sent with an external call so the other side ignores duplicates.
- **Determinism (workflow code):** on resume, the workflow must call the same steps in the same order. If code changed or used randomness/time directly, the recorded history and the new run **diverge**; we must detect that, not silently corrupt.
- **WAL (write-ahead log):** SQLite's journal mode where changes go to a log first; allows readers during writes.
- **fsync:** the OS call that forces data onto disk. Until it returns, a power cut can lose the write. SQLite's `synchronous=FULL` fsyncs on every commit.
- **Lease:** a time-limited claim ("process 7 owns workflow X until 12:00:30") so a crashed process's work can be taken over safely.
- **Deterministic simulation testing (DST):** run the whole system with fake time, fake disk, and a seeded random scheduler, inject faults, and replay any failure exactly from its seed.
- **Linearizability / history checking:** record what operations happened and check them against the spec afterward.
- **FFI:** foreign function interface, how Python or TypeScript calls into Rust.
- **RPO (recovery point objective):** how much recent data you can lose in a disaster. Relevant to async replication.
