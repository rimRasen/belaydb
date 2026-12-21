# belaydb-core

The engine of [belaydb](https://github.com/rimRasen/belaydb): durable execution on a single SQLite file. It records workflows and the results of their steps, leases runs to workers, and recovers the runs of workers that vanished.

The engine never calls your code. It is meant for people who build an SDK for a language, or their own worker in Rust: you run the steps and report the results. There is no ready-made Rust SDK yet. For Python, there is one: `pip install belaydb`.

- [What it guarantees](https://github.com/rimRasen/belaydb/blob/main/spec/guarantees.md)
- [How that is tested, and what is not covered](https://github.com/rimRasen/belaydb/blob/main/docs/src/correctness.md)
