//! The power is cut in the middle of a write. Only a part of it reaches the
//! disk (LazyFS's `torn-op`), or of several writes since the last fsync a
//! later one does and an earlier one doesn't (`torn-seq`).
//!
//! `power_loss.rs` and `power_loss_open.rs` drop everything that was not
//! fsynced. A real disk may keep any part of it. SQLite must notice such
//! leftovers: by the checksums in the log, and by keeping the log until the
//! database file is fsynced.
//!
//! - Opening: every write of creating or upgrading a database is torn, one
//!   after the other (see `common/opening.rs`).
//! - Work: `crash-writer` runs workflows on one growing database, and each
//!   time a random write or sequence is torn, with the checks of
//!   `crash_loop.rs`.
//!
//! LazyFS sees writes as FUSE hands them over: a write that crosses a 4 KiB
//! boundary of the file arrives as two. One torn write or sequence per power
//! cut, in one file.
//!
//! Environment: `LAZYFS_BIN` (required), `TORN_SEED`, `TORN_ITERATIONS`
//! (default 60).

#![allow(missing_docs)]

mod common;

use belaydb_core::{RandomSource, SplitMix64};
use common::lazyfs::{Fault, LazyFs};
use common::opening::{
    Cut, DB, FILES, Reference, Start, check, count_calls, cut, for_every_start, sweep,
};
use common::{Acked, Counts, Sync, env_u64, first_run, run_until_killed, seed, summarize, verify};

/// The first half, the second half, or every other quarter.
const PIECES: [(u32, &[u32]); 3] = [(2, &[1]), (2, &[2]), (4, &[1, 3])];
/// Which writes since the last fsync survive. `[1]` alone is a write that got
/// ahead of an fsync; in the others an earlier one is missing.
const SEQUENCES: [&[u32]; 4] = [&[1], &[2], &[1, 3], &[2, 4]];

fn torn_write(file: &str, nth: u32, (parts, persist): (u32, &[u32])) -> Fault {
    Fault::TornWrite {
        file: file.to_owned(),
        nth,
        parts,
        persist: persist.to_vec(),
    }
}

fn torn_sequence(file: &str, group: u32, persist: &[u32]) -> Fault {
    Fault::TornSequence {
        file: file.to_owned(),
        group,
        persist: persist.to_vec(),
    }
}

/// G1, G3: whichever write of creating or upgrading a database is torn, the
/// upgrade is there completely or not at all, no old run is lost, the file
/// opens again, and the confirmed runs are there.
#[test]
#[ignore = "needs LazyFS; run by the power-loss CI workflow"]
fn g1_g3_a_torn_write_while_opening_loses_nothing() {
    let results = for_every_start(|start| {
        let reference = Reference::new(start)?;
        let judge = |cut: &Cut| {
            if cut.fault != Fault::None && cut.pieces == 0 {
                return Err("nothing torn reached the disk".to_owned());
            }
            match check(&reference, cut.disk(), &cut.acked)? {
                lost if lost.is_empty() => Ok(()),
                lost => Err(format!("lost confirmed runs: {lost:?}")),
            }
        };
        let (mut writes, mut sequences) = (0, 0);
        for (file, calls) in count_calls(start, Sync::Full, judge)? {
            let faults = (1..=calls.writes)
                .flat_map(|nth| PIECES.map(|pieces| torn_write(&file, nth, pieces)));
            let done = sweep(start, Sync::Full, faults, judge)?;
            if done != calls.writes * PIECES.len() as u32 {
                return Err(format!(
                    "{start:?}: {done} torn writes to {file}, {calls:?}"
                ));
            }
            writes += done;
            // At most one sequence before each fsync. Some are too short.
            let faults = (1..=calls.fsyncs)
                .flat_map(|group| SEQUENCES.map(|persist| torn_sequence(&file, group, persist)));
            sequences += sweep(start, Sync::Full, faults, judge)?;
        }
        if sequences == 0 {
            return Err(format!("{start:?}: no sequence was torn"));
        }
        Ok(format!(
            "{start:?}: {writes} torn writes, {sequences} torn sequences"
        ))
    });
    match results {
        Ok(lines) => eprintln!("torn writes while opening: ok\n{}", lines.join("\n")),
        Err(e) => panic!("{e}"),
    }
}

/// Are the tears real, and would the checks see them? Tear a write to the
/// database file and then take away the log that repairs it, as an engine
/// would that empties its log too early. The database must then be found
/// damaged, not merely behind.
#[test]
#[ignore = "needs LazyFS; run by the power-loss CI workflow"]
fn negative_control_a_torn_write_without_the_log_is_damage() {
    let start = Start::V0_2_0;
    let run = || -> Result<(u32, u32), String> {
        let reference = Reference::new(start)?;
        let calls = count_calls(start, Sync::Full, |_| Ok(()))?;
        let writes = calls
            .iter()
            .find(|(file, _)| file == DB)
            .map_or(0, |(_, calls)| calls.writes);
        let mut damaged = 0;
        for nth in 1..=writes {
            let fault = torn_write(DB, nth, PIECES[0]);
            let cut = cut(start, fault, Sync::Full)?.ok_or("the write was not torn")?;
            // Copied first: the check opens the file, which repairs it.
            let bare = tempfile::tempdir().map_err(|e| e.to_string())?;
            std::fs::copy(cut.disk().join(DB), bare.path().join(DB)).map_err(|e| e.to_string())?;
            // With the log everything is there.
            check(&reference, cut.disk(), &cut.acked)?;
            damaged += u32::from(reference.check_all_or_nothing(bare.path()).is_err());
        }
        Ok((damaged, writes))
    };
    match run() {
        Ok((0, writes)) => panic!("none of {writes} torn writes was noticed without the log"),
        Ok((damaged, writes)) => {
            eprintln!("negative control: ok, {damaged} of {writes} torn writes did damage");
        }
        Err(e) => panic!("{e}"),
    }
}

const DEFAULT_ITERATIONS: u64 = 60;
/// How long a writer may work until the planned write comes.
const MAX_RUN_MS: u64 = 1_500;

/// A random torn write or sequence, mostly in the log: the database file is
/// written only when the log is moved into it.
fn random_fault(rng: &mut SplitMix64) -> Fault {
    let in_log = rng.next_below(4) > 0;
    let file = FILES[usize::from(in_log)];
    // Up to 2^0 .. 2^11, so that early and late writes are both common.
    let mut up_to = |max_bits| {
        let limit = 1 << rng.next_below(max_bits);
        1 + rng.next_below(limit) as u32
    };
    let (nth, group) = (up_to(12), up_to(8));
    if rng.next_below(2) == 0 {
        torn_write(file, nth, PIECES[rng.next_below(3) as usize])
    } else {
        torn_sequence(
            file,
            if in_log { group } else { 1 },
            SEQUENCES[rng.next_below(4) as usize],
        )
    }
}

/// G1, G3, G5, G7, G9, G13, G17: with a torn write at a random moment of real
/// work, every acknowledged call is intact and the file is sound.
#[test]
#[ignore = "needs LazyFS; run by the power-loss CI workflow"]
fn g1_g3_g5_g7_g9_g13_g17_acknowledged_calls_survive_torn_writes() {
    let seed = seed("TORN_SEED");
    let iterations = env_u64("TORN_ITERATIONS").unwrap_or(DEFAULT_ITERATIONS);
    eprintln!("torn writes: seed={seed} iterations={iterations}");
    match work(seed, iterations) {
        Ok(line) => eprintln!("torn writes: ok, {line} (seed={seed})"),
        Err(e) => panic!("{e}\nreplay with TORN_SEED={seed} TORN_ITERATIONS={iterations}"),
    }
}

fn work(seed: u64, iterations: u64) -> Result<String, String> {
    let disk = tempfile::tempdir().map_err(|e| e.to_string())?;
    let mut rng = SplitMix64::from_seed(seed);
    let (mut expected, mut acked) = (Acked::default(), Counts::default());
    // By file: 0 is the database, 1 the log.
    let mut torn = [0_u32; 2];
    for i in 0..iterations {
        let fault = random_fault(&mut rng);
        let at = |e: String| format!("iteration {i}, {fault:?}: {e}");
        let folder = tempfile::tempdir().map_err(|e| e.to_string())?;
        let mut fs = LazyFs::mount(folder.path(), disk.path(), &fault).map_err(at)?;
        let db = fs.path().join(DB);
        let (acks, early) =
            run_until_killed(&db, first_run(i), MAX_RUN_MS, Sync::Full).map_err(at)?;
        let (died, pieces) = (fs.died(), fs.pieces_on_disk());
        fs.cut_power();
        if let (false, Some(e)) = (died, early) {
            return Err(at(format!("crash-writer failed without a cut: {e}")));
        }
        if died {
            if pieces == 0 {
                return Err(at("nothing torn reached the disk".into()));
            }
            let (Fault::TornWrite { file, .. } | Fault::TornSequence { file, .. }) = &fault else {
                return Err(at("not a torn write".into()));
            };
            torn[usize::from(file != DB)] += 1;
        }
        for ack in acks {
            if !expected.insert(ack) {
                return Err(at(format!("\"{ack}\" acknowledged twice")));
            }
            acked.add(ack);
        }
        let missing = verify(&disk.path().join(DB), &expected)
            .map_err(|e| at(format!("database damaged: {e}")))?;
        if !missing.is_empty() {
            return Err(at(format!("lost {}", summarize(&missing))));
        }
    }
    if torn.contains(&0) || !acked.all_kinds() {
        return Err(format!(
            "too little happened: {torn:?} torn writes in the database and the log, {acked}"
        ));
    }
    Ok(format!(
        "all acknowledged calls intact after {iterations} power cuts, {} of them with a torn \
         write or sequence in the log and {} in the database file: {acked}",
        torn[1], torn[0]
    ))
}
