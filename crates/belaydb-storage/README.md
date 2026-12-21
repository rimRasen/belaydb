# belaydb-storage

The SQLite layer of [belaydb](https://github.com/rimRasen/belaydb), a durable execution engine: schema and migrations, durability settings, checks that refuse unsafe setups, and one writer thread that groups commits.

It is a separate crate so that everything that touches the disk is in one place. Its API serves `belaydb-core` and may change in any release. Use [`belaydb-core`](https://crates.io/crates/belaydb-core) instead.
