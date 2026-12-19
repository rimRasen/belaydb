//! Storage benchmarks: step-checkpoint writes through `Store::write`.
//!
//! Three groups (method and results in `bench/README.md`):
//! - `single_writer_latency`: one thread, sequential writes, FULL vs NORMAL.
//!   Criterion reports the mean; a fixed extra pass prints p50/p99/max.
//! - `throughput`: 1/4/16/64 threads, FULL and NORMAL. Prints the average
//!   group-commit batch size (operations / batches) per configuration.
//! - `max_batch`: 16 threads, FULL, max_batch 1 (no group commit) vs 256.
//!
//! Each configuration gets a brand-new database, so no run inherits a WAL,
//! a page cache or a grown file from a previous one.
//!
//! Lines starting with `SUMMARY` are machine-readable extras that criterion
//! does not compute itself.

use std::sync::Barrier;
use std::time::Duration;

use belaydb_bench::BenchDb;
use belaydb_storage::{Synchronous, WriterStats};
use criterion::{BenchmarkId, Criterion, SamplingMode, Throughput, criterion_main};

/// Default `max_batch` of `StoreConfig::new`.
const DEFAULT_MAX_BATCH: usize = 256;

/// Writes timed one by one, after criterion's run, for latency percentiles.
const PERCENTILE_WRITES: usize = 1000;

fn sync_label(s: Synchronous) -> &'static str {
    match s {
        Synchronous::Full => "full",
        Synchronous::Normal => "normal",
    }
}

fn open_db(sync: Synchronous, max_batch: usize) -> BenchDb {
    BenchDb::open(sync, max_batch).expect("open benchmark database")
}

/// Time `writes_per_thread` writes on each of `threads` threads. The clock
/// starts only once every thread is spawned and waiting at the barrier, so
/// thread start-up is not counted as write time.
#[allow(clippy::disallowed_methods)] // Benchmark timing needs the real clock.
fn timed_concurrent_writes(db: &BenchDb, threads: usize, writes_per_thread: u64) -> Duration {
    let barrier = Barrier::new(threads + 1);
    std::thread::scope(|s| {
        let handles: Vec<_> = (0..threads)
            .map(|_| {
                s.spawn(|| {
                    barrier.wait();
                    for _ in 0..writes_per_thread {
                        db.write_step().expect("benchmark write failed");
                    }
                })
            })
            .collect();
        barrier.wait();
        let start = std::time::Instant::now();
        for h in handles {
            h.join().expect("writer thread panicked");
        }
        start.elapsed()
    })
}

/// Time each of `n` sequential writes individually.
#[allow(clippy::disallowed_methods)] // Benchmark timing needs the real clock.
fn individual_latencies(db: &BenchDb, n: usize) -> Vec<Duration> {
    let mut out = Vec::with_capacity(n);
    for _ in 0..n {
        let start = std::time::Instant::now();
        db.write_step().expect("benchmark write failed");
        out.push(start.elapsed());
    }
    out
}

fn percentile(sorted: &[Duration], p: f64) -> Duration {
    // Nearest-rank percentile.
    let rank = ((p / 100.0) * sorted.len() as f64).ceil() as usize;
    sorted[rank.clamp(1, sorted.len()) - 1]
}

fn print_batch_summary(group: &str, id: &str, before: WriterStats, after: WriterStats) {
    let ops = after.operations - before.operations;
    let batches = after.batches - before.batches;
    let avg = if batches == 0 {
        0.0
    } else {
        ops as f64 / batches as f64
    };
    println!(
        "SUMMARY {group}/{id}: operations={ops} batches={batches} avg_batch={avg:.2} \
         largest_batch_so_far={} failed_batches={}",
        after.largest_batch,
        after.failed_batches - before.failed_batches
    );
}

fn single_writer_latency(c: &mut Criterion) {
    let mut group = c.benchmark_group("single_writer_latency");
    group
        .sample_size(20)
        .warm_up_time(Duration::from_secs(1))
        .measurement_time(Duration::from_secs(5))
        .throughput(Throughput::Elements(1));
    for sync in [Synchronous::Full, Synchronous::Normal] {
        let db = open_db(sync, DEFAULT_MAX_BATCH);
        group.bench_function(sync_label(sync), |b| {
            b.iter_custom(|iters| timed_concurrent_writes(&db, 1, iters));
        });

        let mut lat = individual_latencies(&db, PERCENTILE_WRITES);
        lat.sort_unstable();
        println!(
            "SUMMARY single_writer_latency/{}: n={} p50={:?} p90={:?} p99={:?} max={:?}",
            sync_label(sync),
            lat.len(),
            percentile(&lat, 50.0),
            percentile(&lat, 90.0),
            percentile(&lat, 99.0),
            percentile(&lat, 100.0),
        );
    }
    group.finish();
}

fn throughput(c: &mut Criterion) {
    let mut group = c.benchmark_group("throughput");
    group
        .sample_size(10)
        .sampling_mode(SamplingMode::Flat)
        .warm_up_time(Duration::from_secs(1))
        .measurement_time(Duration::from_secs(4));
    for sync in [Synchronous::Full, Synchronous::Normal] {
        for threads in [1usize, 4, 16, 64] {
            let db = open_db(sync, DEFAULT_MAX_BATCH);
            // One criterion iteration = one write on every thread.
            group.throughput(Throughput::Elements(threads as u64));
            let id = BenchmarkId::new(sync_label(sync), threads);
            let before = db.store().stats();
            group.bench_with_input(id, &threads, |b, &threads| {
                b.iter_custom(|iters| timed_concurrent_writes(&db, threads, iters));
            });
            print_batch_summary(
                "throughput",
                &format!("{}/{threads}", sync_label(sync)),
                before,
                db.store().stats(),
            );
        }
    }
    group.finish();
}

fn max_batch(c: &mut Criterion) {
    const THREADS: usize = 16;
    let mut group = c.benchmark_group("max_batch");
    group
        .sample_size(10)
        .sampling_mode(SamplingMode::Flat)
        .warm_up_time(Duration::from_secs(1))
        .measurement_time(Duration::from_secs(4))
        .throughput(Throughput::Elements(THREADS as u64));
    for max in [1usize, DEFAULT_MAX_BATCH] {
        let db = open_db(Synchronous::Full, max);
        let id = BenchmarkId::new("full_16_threads", max);
        let before = db.store().stats();
        group.bench_with_input(id, &max, |b, _| {
            b.iter_custom(|iters| timed_concurrent_writes(&db, THREADS, iters));
        });
        print_batch_summary(
            "max_batch",
            &format!("full_16_threads/{max}"),
            before,
            db.store().stats(),
        );
    }
    group.finish();
}

// The macro generates an undocumented `pub fn`; nothing here is public API.
#[allow(missing_docs)]
mod group {
    use super::{max_batch, single_writer_latency, throughput};
    criterion::criterion_group!(benches, single_writer_latency, throughput, max_batch);
}
criterion_main!(group::benches);
