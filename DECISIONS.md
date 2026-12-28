# Decisions log (index)

Every decision made on the project. Each entry: what, why, what was rejected. "You" = decided by the project owner; everything else was decided by Claude under the standing instruction to keep working without asking. Any of these can be reversed; say which.

The entries are in `decisions/`. File names start with the range of D-numbers they hold, so D36 is in `D033-D044-…`. Open only the file you need, or search all: `grep -n "D36\." decisions/*.md`.

| File in `decisions/` | About |
|---|---|
| [`D001-D018-direction-architecture-tooling.md`](decisions/D001-D018-direction-architecture-tooling.md) | Why this project, step memoization, core/SDK split, clocks and randomness, licence, MSRV, CI, Windows quirks |
| [`D019-D032-storage-layer.md`](decisions/D019-D032-storage-layer.md) | Writer thread, group commit, savepoints, `synchronous`, file permissions, refusals, schema v1, reads |
| [`D033-D044-core-state-machine.md`](decisions/D033-D044-core-state-machine.md) | Leases, recovery, fencing (G6), claim order, cancel, idempotency keys, ID limits, model testing |
| [`D045-D063-agents-simulator-benchmarks.md`](decisions/D045-D063-agents-simulator-benchmarks.md) | Parallel agents' work, sync core, simulator design, benchmark findings |
| [`D064-D072-name-repo-ci-build-cache.md`](decisions/D064-D072-name-repo-ci-build-cache.md) | Name, GitHub repository, `rusqlite` upgrade, MSRV 1.89, Python 3.11, build-cache cleanup |
| [`D073-D078-power-loss-testing.md`](decisions/D073-D078-power-loss-testing.md) | LazyFS, negative controls, correctness report |
| [`D079-D087-timers-and-retries.md`](decisions/D079-D087-timers-and-retries.md) | Suspension, durable sleep, retry budgets, backoff, step timeouts, schema v2 |
| [`D088-D099-python-sdk.md`](decisions/D088-D099-python-sdk.md) | API contract, native layer, suspension by exception, divergence, defaults |
| [`D100-D103-review-parallel-branches-docs-split.md`](decisions/D100-D103-review-parallel-branches-docs-split.md) | Fixes for the review's two serious bugs, parallel branches, schema v3, document split |
| [`D104-D113-review-limits-recovery-schema-v4.md`](decisions/D104-D113-review-limits-recovery-schema-v4.md) | The review's other findings. Recovery limit, retry of failed runs, payload limit, claim indexes, schema v4, fork, WAL size, nightly tests |
| [`D114-D120-operator-cli-and-logs.md`](decisions/D114-D120-operator-cli-and-logs.md) | The `belaydb` command, hidden payloads, run states, structured logs |
| [`D121-v0.1-release.md`](decisions/D121-v0.1-release.md) | D121 to D134: argument fingerprints, schema v5, crate names, release workflow, what v0.1 leaves out |
| [`D135-messages-children-queues.md`](decisions/D135-messages-children-queues.md) | D135–D159: messages, child workflows, queues (M8), schema v6 to v8; parallel sleeps; Python CI per system |
| [`D160-second-sqlite-in-the-process.md`](decisions/D160-second-sqlite-in-the-process.md) | D160–D163: another copy of SQLite in the same process, extra locks, `WalReplaced` |
| [`D164-transactional-steps.md`](decisions/D164-transactional-steps.md) | D164–D169: transactional steps (G5), user SQL, reserved table names, `sys.exit` in workflow code |
| [`D170-typescript-sdk.md`](decisions/D170-typescript-sdk.md) | D170-D186: TypeScript SDK (M9): suspension, `parallel`, threads, JSON |
| [`D187-retention-and-telemetry.md`](decisions/D187-retention-and-telemetry.md) | D187 to D196: deleting finished runs, telemetry (M10), the agent example (M11) |
| [`D197-versioning-and-cron.md`](decisions/D197-versioning-and-cron.md) | D197 to D205: changing workflow code while runs are unfinished, schedules, backup guide, correctness report (M12) |
| [`D206-backup-command.md`](decisions/D206-backup-command.md) | D206 to D210: `belaydb backup`, a race while parking (Python), the job watcher, builds for Apple chips on Intel Macs |
| [`D211-continue-as-new.md`](decisions/D211-continue-as-new.md) | D211 to D216: going on in a fresh run (`continue_as_new`, G17); release 0.3.0 and upgrade tests; power cuts while opening, torn writes |
| [`D217-not-yet.md`](decisions/D217-not-yet.md) | D217 onward: a step that says "not yet" (`NotYet`, G18) |

Full logs of the parallel agents, with their own numbering:

| File in `decisions/` | Numbers | About |
|---|---|---|
| [`agent-B-benchmarks.md`](decisions/agent-B-benchmarks.md) | B | Storage benchmarks |
| [`agent-C-crash-loop.md`](decisions/agent-C-crash-loop.md) | C | Real-process crash tests |
| [`agent-DOC-docs-site.md`](decisions/agent-DOC-docs-site.md) | DOC | Documentation site, repository hygiene |
| [`agent-MM-model-test-m4.md`](decisions/agent-MM-model-test-m4.md) | MM | Model test for sleeps and retries |
| [`agent-PS-python-sdk-m5.md`](decisions/agent-PS-python-sdk-m5.md) | PS | Python SDK implementation |
| [`agent-PY-python-packaging.md`](decisions/agent-PY-python-packaging.md) | PY | PyO3 and wheel packaging |
| [`agent-S-simulator-m4.md`](decisions/agent-S-simulator-m4.md) | S | Simulator for sleeps and retries |
| [`agent-ST-python-spec-tests-m5.md`](decisions/agent-ST-python-spec-tests-m5.md) | ST | Acceptance tests from the spec |

**Adding a decision:** append it to the newest `D…` file. When a milestone ends, or the file passes about 10 KB, put the last number in its name and start a new one (`D130-<topic>.md`). Add new files to the table above; never put entries in this index.
