# belaydb

The command line of [belaydb](https://github.com/rimRasen/belaydb), a durable execution engine on a single SQLite file: list runs, show their steps, cancel them, and retry failed ones.

```sh
cargo install belaydb
belaydb list app.db --state failed
```

`pip install belaydb` installs the same command, together with the Python SDK. All commands are described in the [guide](https://github.com/rimRasen/belaydb/blob/main/docs/src/cli.md).

The engine itself is the crate [`belaydb-core`](https://crates.io/crates/belaydb-core). The library part of this crate exists only so that the Python package can contain the command; it is not a stable API.
