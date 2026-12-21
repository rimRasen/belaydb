# Project plan (index): rigor-first durable execution on SQLite

Written 2026-12-19, before the code. Section numbers (§) are global and are cited from code and docs. The plan is in `plan/`; open only the file you need. Where the plan and a later decision differ, [`DECISIONS.md`](DECISIONS.md) wins.

| Sections | File |
|---|---|
| §1 Pitch, §2 Why it can win, §3 Goals and non-goals, §4 Glossary | [`plan/s01-s04-pitch-goals-glossary.md`](plan/s01-s04-pitch-goals-glossary.md) |
| §5 Key design decisions (§5.1 execution model, §5.2 core/SDK split, §5.3 concurrency, §5.4 payloads, §5.5 time, §5.6 async, §5.7 details that bite later: WAL growth, forking, clocks, secrets) | [`plan/s05-key-design-decisions.md`](plan/s05-key-design-decisions.md) |
| §6 Guarantees draft (current text: [`spec/guarantees.md`](spec/guarantees.md)), §7 Scope by release, §8 Architecture | [`plan/s06-s08-guarantees-scope-architecture.md`](plan/s06-s08-guarantees-scope-architecture.md) |
| §9 Correctness and testing strategy | [`plan/s09-testing-strategy.md`](plan/s09-testing-strategy.md) |
| §10 Milestones, §11 Infrastructure checklist, §12 Adoption, §13 Open decisions, §14 Risks, §15 Working method, §16 Checklist | [`plan/s10-s16-milestones-adoption-risks.md`](plan/s10-s16-milestones-adoption-risks.md) |
