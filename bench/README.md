# Storage benchmarks

What these numbers are: how fast `belaydb-storage` can durably write step
checkpoints on **one particular Windows laptop**, measured three times in a
row on 2026-12-19. They are a baseline for spotting regressions in our own
code and for seeing whether group commit works. They are **not** a claim about
how fast the engine is in general.

> **Read this before quoting any number below.**
> - These results come from one Windows machine where `synchronous=FULL`
>   means a real flush (`FlushFileBuffers`) to an NVMe SSD. Flush cost
>   depends heavily on the OS, the file system, the drive and its firmware
>   and cache settings. **Numbers from this machine are not comparable to
>   numbers from any other machine**, and not even very stable on this one
>   (see "Variance").
> - **No comparison with any other engine (DBOS, Temporal, Restate, or
>   anything else) has been run.** Nothing here says we are faster or
>   slower than anyone. PLAN.md §9 item 10 asks for a fair comparison with
>   DBOS-on-SQLite; that is still to do.

## How to run

```
cargo bench -p belaydb-bench
```

The whole suite takes about 70 seconds of benchmarking (plus compile time).
Criterion writes its reports to `target/criterion/`. Lines starting with
`SUMMARY` are extra numbers criterion does not compute (latency percentiles,
group-commit batch sizes).

On this machine (Windows) cargo commands were run with the `CC` environment
variable removed, because a global `CC=gcc` breaks the bundled SQLite build.

## Method

Code: `crates/belaydb-bench/benches/storage.rs`, fixture in
`crates/belaydb-bench/src/lib.rs`.

**What one write is.** One call of `Store::write` that inserts one row into
`steps` (the checkpoint table) with a 1 KiB payload, under a single parent
`workflows` row created once when the database is opened. The call returns
only after the transaction holding the row has committed, so with
`synchronous=FULL` the time includes the flush. Every write inserts a new row
(unique `idx`); nothing is updated. The payload is 1 KiB of seeded
pseudo-random bytes (splitmix64), so nothing on the path can make it cheaper
by compressing it; the same bytes are reused for every row.

**Fresh database per configuration.** Every benchmark configuration (each
sync mode, thread count and `max_batch` value) opens a brand-new database in
its own temporary directory (`%TEMP%`, on the system NVMe drive here), so no
run inherits a WAL, a page cache or a grown file from another. The database
grows during a run (tens of thousands of 1 KiB rows); WAL auto-checkpoints
happen inside the measured time, as they would in production.

**Groups.**

| Group | Threads | Sync | `max_batch` | Measures |
|---|---|---|---|---|
| `single_writer_latency` | 1 | FULL, NORMAL | 256 (default) | Time per write. Criterion reports the mean; afterwards a separate pass of 1000 individually timed writes on the same database gives p50/p90/p99/max. |
| `throughput` | 1, 4, 16, 64 | FULL, NORMAL | 256 (default) | Writes per second. Each criterion iteration is one write on every thread. Threads are spawned first and released together through a barrier; the clock starts after the barrier, so thread start-up is not counted. |
| `max_batch` | 16 | FULL | 1 vs 256 | Effect of group commit. `max_batch = 1` means one write per transaction (no group commit). |

**Batch size.** For `throughput` and `max_batch`, the average batch size is
`operations / batches` from `Store::stats()`, taken as the difference between
before and after the benchmark. That interval includes criterion's warm-up as
well as the measured samples.

**Criterion settings.** `single_writer_latency`: 20 samples, 1 s warm-up, 5 s
measurement. `throughput` and `max_batch`: 10 samples, flat sampling mode
(each sample runs the same number of iterations, which suits slow
iterations), 1 s warm-up, 4 s measurement. Throughput is criterion's middle
estimate; the full confidence intervals are in the raw logs.

**Raw output** of all three runs (unedited criterion output from the bench
binary, build noise removed): `bench/results/2026-12-19-windows/run1.txt`,
`run2.txt`, `run3.txt`. Every number in the tables below is copied from those
files or computed from them as stated.

## Machine

Detected with PowerShell (`Win32_OperatingSystem`, `Win32_Processor`,
`Get-PhysicalDisk`) at the time of the runs.

| | |
|---|---|
| OS | Windows 11 Home 10.0.26300 (build 26300) |
| CPU | 13th Gen Intel Core i5-13500HX, 14 cores (6 performance + 8 efficiency), 20 logical processors |
| RAM | 15.7 GiB |
| Disk holding the database | SK hynix HFS512GEJ9X115N, NVMe SSD, NTFS (`%TEMP%` on `C:`) |
| Disk write cache / power-loss protection | unknown |
| Power plan | vendor "performance" plan; laptop power source not recorded |
| Rust | 1.92.0 stable, `bench` profile (optimised) |
| SQLite | bundled with `rusqlite` 0.40.2 (`libsqlite3-sys` 0.38.2, SQLite 3.53.2). Since upgraded to `rusqlite` 0.44 / SQLite 3.55.0 for RUSTSEC-2026-0459 (DECISIONS D67); these results predate the upgrade. |
| Other load | other build jobs were running on the same machine at times (parallel agents working on this repository). CPU load sampled just before runs 2 and 3: 11 % and 3 %. Not controlled. |

The core count split (6P + 8E) is Intel's published spec for this CPU, not
detected; Windows reported 14 cores and 20 logical processors.

## Results

Three consecutive runs of `cargo bench -p belaydb-bench --bench storage`
(run 1 via `cargo bench -p belaydb-bench`).

### Single-writer latency (one thread, sequential)

Criterion mean time per write (middle estimate):

| Sync | Run 1 | Run 2 | Run 3 |
|---|---|---|---|
| FULL | 709 µs | 2.26 ms | 2.13 ms |
| NORMAL | 172 µs | 171 µs | 165 µs |

Percentiles from the separate pass of 1000 individually timed writes:

| Sync | Run | p50 | p90 | p99 | max |
|---|---|---|---|---|---|
| FULL | 1 | 545 µs | 683 µs | 1.19 ms | 5.96 ms |
| FULL | 2 | 1.99 ms | 2.25 ms | 3.98 ms | 9.31 ms |
| FULL | 3 | 1.99 ms | 2.32 ms | 4.47 ms | 11.53 ms |
| NORMAL | 1 | 112 µs | 181 µs | 757 µs | 8.20 ms |
| NORMAL | 2 | 113 µs | 192 µs | 786 µs | 8.73 ms |
| NORMAL | 3 | 97 µs | 149 µs | 678 µs | 10.32 ms |

### Throughput (writes per second) and average batch size

| Sync | Threads | Run 1 | Run 2 | Run 3 | Avg batch (runs 1 / 2 / 3) |
|---|---|---|---|---|---|
| FULL | 1 | 1,510 | 1,171 | 1,688 | 1.00 / 1.00 / 1.00 |
| FULL | 4 | 932 | 817 | 3,139 | 2.02 / 2.03 / 2.07 |
| FULL | 16 | 3,299 | 3,143 | 3,348 | 8.35 / 8.58 / 8.36 |
| FULL | 64 | 8,884 | 9,730 | 10,071 | 44.66 / 55.49 / 34.43 |
| NORMAL | 1 | 4,821 | 4,228 | 7,055 | 1.00 / 1.00 / 1.00 |
| NORMAL | 4 | 7,764 | 7,919 | 11,249 | 2.36 / 2.43 / 2.62 |
| NORMAL | 16 | 13,469 | 13,217 | 18,557 | 11.05 / 11.43 / 10.20 |
| NORMAL | 64 | 17,608 | 25,610 | 18,975 | 53.56 / 47.61 / 44.47 |

### Group commit on and off (16 threads, FULL)

| `max_batch` | Run 1 | Run 2 | Run 3 | Avg batch (runs 1 / 2 / 3) |
|---|---|---|---|---|
| 1 (no group commit) | 483 | 529 | 468 | 1.00 / 1.00 / 1.00 |
| 256 (default) | 3,210 | 3,862 | 3,575 | 8.64 / 8.86 / 8.24 |

## Interpretation

**Group commit works.** With 16 threads and `synchronous=FULL`, allowing
batches raised throughput from about 470–530 to about 3,200–3,900 writes per
second, 6.6–7.6× within each of the three runs. Under FULL, throughput rises
with concurrency from 16 to 64 threads (about 3,100–3,300 to 8,900–10,100
writes/s) while each caller still waits for its own flush.

**Batches are about half the thread count.** The average batch is close to
T/2 for T = 4 and 16 (≈2 and ≈8.4), and 34–55 for 64 threads. This is what
the design predicts: the writer never waits to collect more (D20), and callers
in a batch are only answered after its commit, so while one batch commits the
writers just answered are not yet in the queue. The queue then alternates
between two groups of roughly T/2. Waiting briefly to fill batches would trade
latency for throughput; D20 rejected that on purpose. Recorded here as an
observation, not a proposal.

**A FULL commit on this machine costs either about 0.6 ms or about 2 ms,
and we do not know why.** In run 1, single-writer FULL had p50 545 µs; in
runs 2 and 3, p50 was 1.99 ms, with the same code and the same kind of fresh
database. `throughput/full/4` shows the same two modes: 932 and 817 writes/s
in runs 1 and 2 (about 2.1–2.5 ms per commit, derived as batches per second
from writes/s ÷ avg batch) and 3,139 in run 3 (about 0.66 ms per commit).
That is why FULL/4 is *slower* than FULL/1 in runs 1 and 2 and faster in
run 3: the difference is the flush cost of that moment, not the thread
count. Possible causes we have not checked: drive power-state transitions,
other I/O from parallel builds, NTFS metadata flushes as the file grows, or
which core the writer thread was scheduled on. Until this is understood, any
FULL number from this machine should be treated as accurate only to within
about 3×.

**NORMAL is about 4–13× faster than FULL here** (single writer: about
165–172 µs mean vs 0.7–2.3 ms). NORMAL does not flush on commit and may lose
the last commits on power loss (spec/guarantees.md A2, D24), so this is the
price of the default durability, not a free speed-up.

**Tail latency.** NORMAL's max (8–10 ms) is far above its p99 (0.7–0.8 ms);
most likely WAL checkpoints (which do flush, even in NORMAL) landing on an
unlucky write. Not verified.

## Known limits of this method

- One machine, one OS, one drive; no Linux or macOS numbers yet.
- Three runs only, back to back; background load not controlled.
- One table, one parent workflow, fixed 1 KiB payload. No reads running
  alongside the writes, no workflow-level transactions (claiming, leasing,
  completing), so these are storage-layer numbers, not engine steps/second.
- `max_batch` was compared only under FULL with 16 threads.
- The 1000-write percentile pass is a single sample per run; its p99 rests
  on 10 writes and its max on one.
- The temporary database lives on the system drive alongside the OS and the
  build output.
