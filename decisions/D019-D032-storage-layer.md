# Decisions: Storage layer (M1)

Index and rules: [`DECISIONS.md`](../DECISIONS.md).

## Storage layer, M1 (2026-12-19)

**D19. One writer thread with group commit.** All writes go to one thread that runs every already-queued operation in one transaction and commits once; callers are answered only after the commit. One fsync serves many writes. Rejected: a mutex around one connection (no batching), multiple writer connections (SQLite serialises them anyway, with lock contention).

**D20. Batching never waits.** The writer takes only what is already queued; it never sleeps to collect more. No added latency when idle, and no clock needed.

**D21. Each operation runs in its own SAVEPOINT.** A failing or panicking operation rolls back only its own changes; the rest of the batch commits. Tested, including a property test over random mixes of success, failure and panic.

**D22. An operation that ends the transaction itself (COMMIT/ROLLBACK) poisons the batch.** The whole batch rolls back and every caller gets an error; the writer keeps running. Detected via `is_autocommit()`.

**D23. Bounded write queue (4096).** Back-pressure instead of unbounded memory growth.

**D24. `synchronous=FULL` default; `NORMAL` allowed with a warning.** Warnings are returned by `Store::warnings()` rather than logged, because the engine has no logging dependency and the SDK decides how to show them (G11: never silent).

**D25. `fullfsync=ON` and `checkpoint_fullfsync=ON`.** On macOS a plain fsync only reaches the drive cache. No effect on other systems.

**D26. Database file created owner-only (0600 on Unix).** Checkpoints may contain secrets. SQLite gives the WAL files the same permissions.

**D27. Refuse network file systems, best effort.** Windows: UNC paths. Linux: statfs magic numbers (NFS, SMB/CIFS, AFS, Ceph, 9p, Lustre, GPFS). macOS/BSD: statfs type name. FUSE is allowed on purpose (our power-loss tests will use LazyFS, which is FUSE). Known gap: mapped network drive letters on Windows are not detected.

**D28. File ownership and schema versioning.** `PRAGMA application_id = 0x44455831` ("DEX1") marks our files; foreign or unmarked non-empty databases are refused. `PRAGMA user_version` is the schema version; migrations are forward-only, each in the same transaction as its version bump, and a file from a newer engine is refused.

**D29. Schema v1 stores fewer states.** Workflow status is only pending / completed / failed / cancelled. "Running" = pending with a valid lease; "sleeping" = has a timer row. A step row exists only once the step finished: the row is the checkpoint (G3). STRICT tables, CHECK constraints, foreign keys with cascade.

**D30. Reads run in a snapshot transaction on pooled `query_only` connections.** Consistent multi-query reads; a connection whose closure panicked is discarded, never reused.

**D31. Dependencies: `rusqlite` (bundled SQLite), `thiserror`, `nix` (Unix statfs only).** Bundling means every platform runs the same tested SQLite version.

## Team (2026-12-19)

**D32. Multi-agent build (you asked).** The critical path (M2 core state machine, which everything depends on) stays with the lead (Claude, this session). Independent work goes to parallel agents, each in its own git worktree and branch, touching disjoint files. The lead reviews and merges each branch only after tests pass.
