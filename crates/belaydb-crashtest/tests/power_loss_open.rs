//! The power is cut while a database is opened: at every write and every
//! fsync, one after the other, of creating a new file and of upgrading one
//! that an older version wrote.
//!
//! `power_loss.rs` cuts at random moments, and nearly always long after the
//! database was opened. Opening is one short, fixed sequence of writes, so
//! here every point of it is tried. `first-open` opens the database, starts
//! three runs and closes it; LazyFS dies at the chosen operation (see
//! `common/lazyfs.rs`), and what was fsynced until then is checked (see
//! `common/opening.rs`).
//!
//! Not covered: folder entries. LazyFS creates and deletes files at once, so
//! it can't show a file whose data was fsynced but whose name was not.
//! Several processes opening the file together are not cut here either.
//!
//! The tests that need LazyFS are `#[ignore]` (D76) and want `LAZYFS_BIN`, the
//! path of its executable. They mount it themselves. Linux only.

#![allow(missing_docs)]

mod common;

use belaydb_crashtest::Ack;
use belaydb_storage::rusqlite::Connection;
use common::Sync;
use common::lazyfs::Fault;
use common::opening::{
    Content, Cut, DB, Reference, Start, check, copy_files, count_calls, for_every_start, open,
    sweep,
};

/// Cut at every write and fsync of every file. Returns the number of cuts.
fn every_point(
    start: Start,
    sync: Sync,
    mut judge: impl FnMut(&Cut) -> Result<(), String>,
) -> Result<u32, String> {
    let mut cuts = 1;
    for (file, calls) in count_calls(start, sync, &mut judge)? {
        let writes = (1..=calls.writes).map(|nth| Fault::AfterWrite {
            file: file.clone(),
            nth,
        });
        let done = sweep(start, sync, writes, &mut judge)?;
        // LazyFS turns a write that begins after the end of the file into two,
        // one inside the other, and then the outer one has no "after" of its
        // own. Nothing reaches the disk between the two. More than that
        // would mean that the faults don't work.
        if done * 2 < calls.writes {
            return Err(format!(
                "{start:?}: only {done} of {} writes to {file} were cut",
                calls.writes
            ));
        }
        let before = (2..=calls.fsyncs).map(|nth| Fault::BeforeFsync {
            file: file.clone(),
            nth,
        });
        let after = (1..=calls.fsyncs).map(|nth| Fault::AfterFsync {
            file: file.clone(),
            nth,
        });
        let fsyncs = sweep(start, sync, before.chain(after), &mut judge)?;
        if fsyncs != (2 * calls.fsyncs).saturating_sub(1) {
            return Err(format!(
                "{start:?}: not every fsync of {file} was cut: {fsyncs} cuts, {calls:?}"
            ));
        }
        cuts += done + fsyncs;
    }
    Ok(cuts)
}

/// G1, G3: wherever the power goes while a database is created or upgraded,
/// the upgrade is there completely or not at all, no old run is lost, the
/// file opens again, and the first runs that were confirmed are still there.
#[test]
#[ignore = "needs LazyFS; run by the power-loss CI workflow"]
fn g1_g3_a_power_cut_at_any_point_of_opening_loses_nothing() {
    let results = for_every_start(|start| {
        let reference = Reference::new(start)?;
        let (mut before, mut after, mut confirmed) = (0, 0, 0);
        let cuts = every_point(start, Sync::Full, |cut| {
            // Both sides of the upgrade must occur, or nothing was tested.
            match Content::read(cut.disk())? {
                c if c == reference.before => before += 1,
                _ => after += 1,
            }
            confirmed += cut.acked.len();
            match check(&reference, cut.disk(), &cut.acked)? {
                lost if lost.is_empty() => Ok(()),
                lost => Err(format!("lost confirmed runs: {lost:?}")),
            }
        })?;
        if before == 0 || after == 0 || confirmed == 0 {
            return Err(format!(
                "{start:?}: the cuts missed a phase: {before} before the upgrade, {after} after \
                 it, {confirmed} confirmed runs"
            ));
        }
        Ok(format!(
            "{start:?}: {cuts} power cuts, {before} before the upgrade was on the disk, {after} \
             after it, {confirmed} confirmed runs intact"
        ))
    });
    match results {
        Ok(lines) => eprintln!("power loss while opening: ok\n{}", lines.join("\n")),
        Err(e) => panic!("{e}"),
    }
}

/// The same with `synchronous=NORMAL` must lose confirmed runs, or the test
/// above could not see a loss. Even then nothing may be half done.
#[test]
#[ignore = "needs LazyFS; run by the power-loss CI workflow"]
fn negative_control_opening_with_synchronous_normal_loses_runs() {
    let results = for_every_start(|start| {
        let reference = Reference::new(start)?;
        let mut losses = 0;
        let cuts = every_point(start, Sync::Normal, |cut| {
            losses += u32::from(!check(&reference, cut.disk(), &cut.acked)?.is_empty());
            Ok(())
        })?;
        if losses == 0 {
            return Err(format!("{start:?}: no loss in {cuts} cuts with NORMAL"));
        }
        Ok(format!(
            "{start:?}: {losses} of {cuts} cuts lost confirmed runs"
        ))
    });
    match results {
        Ok(lines) => eprintln!("negative control: ok\n{}", lines.join("\n")),
        Err(e) => panic!("{e}"),
    }
}

/// The checker must refuse what it is there to find. Needs no LazyFS.
#[test]
fn the_checker_sees_half_an_upgrade_and_a_lost_run() {
    let run = || -> Result<(), String> {
        let sql = |e: belaydb_storage::rusqlite::Error| e.to_string();
        let start = Start::V0_2_0;
        let reference = Reference::new(start)?;

        // Untouched and fully upgraded files are both fine.
        let old = tempfile::tempdir().map_err(|e| e.to_string())?;
        start.prepare(old.path())?;
        let new = tempfile::tempdir().map_err(|e| e.to_string())?;
        start.prepare(new.path())?;
        let opened = open(&new.path().join(DB), Sync::Full)?;
        assert_eq!(opened.acked, [1, 2, 3].map(Ack::Started));
        assert_eq!(check(&reference, new.path(), &opened.acked)?, []);

        let plant = |from: &std::path::Path, change: &str| -> Result<_, String> {
            let dir = tempfile::tempdir().map_err(|e| e.to_string())?;
            copy_files(from, dir.path())?;
            let conn = Connection::open(dir.path().join(DB)).map_err(sql)?;
            conn.execute_batch(change).map_err(sql)?;
            drop(conn);
            Ok(dir)
        };
        for (from, change) in [
            // A migration without its version number, and the reverse.
            (&old, "CREATE TABLE belaydb_patches (x)"),
            (&old, "PRAGMA user_version = 12"),
            (&new, "PRAGMA user_version = 11"),
            (&new, "DROP INDEX belaydb_messages_by_run"),
            // An old run, or a row of the user, that did not survive.
            (&old, "DELETE FROM bookings WHERE amount = 7"),
            (&new, "DELETE FROM steps"),
            (
                &new,
                "UPDATE workflows SET attempt = attempt + 1 WHERE id = 'order'",
            ),
        ] {
            let dir = plant(from.path(), change)?;
            let found = check(&reference, dir.path(), &[]);
            assert!(found.is_err(), "{change:?} was not noticed");
        }
        let dir = plant(new.path(), "DELETE FROM workflows WHERE id = 'w2'")?;
        assert_eq!(
            check(&reference, dir.path(), &opened.acked)?,
            [Ack::Started(2)]
        );
        Ok(())
    };
    if let Err(e) = run() {
        panic!("{e}");
    }
}
