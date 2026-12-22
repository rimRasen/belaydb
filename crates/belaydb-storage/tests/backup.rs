//! `backup`: a complete copy of a database in use, and what it refuses.

#![allow(clippy::unwrap_used, missing_docs)]

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};

use belaydb_storage::rusqlite::{Connection, OpenFlags};
use belaydb_storage::{Store, StoreConfig, StoreError, backup};

struct Files {
    store: Store,
    // Last, so that the database is closed before its folder is deleted.
    dir: tempfile::TempDir,
}

fn files() -> Files {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::open(StoreConfig::new(dir.path().join("app.db"))).unwrap();
    let files = Files { dir, store };
    files.add(1);
    files
}

impl Files {
    fn path(&self, name: &str) -> PathBuf {
        self.dir.path().join(name)
    }

    fn add(&self, n: i64) {
        let sql = "INSERT INTO workflows (id, name, status, created_at_ms, updated_at_ms)
                   VALUES ('r' || ?1, 'w', 'pending', 0, 0)";
        self.store
            .write(move |c| Ok(c.execute(sql, [n]).map(drop)?))
            .unwrap();
    }

    fn names(&self) -> Vec<String> {
        let mut names: Vec<_> = std::fs::read_dir(self.dir.path())
            .unwrap()
            .map(|e| e.unwrap().file_name().into_string().unwrap())
            .filter(|n| !n.starts_with("app.db"))
            .collect();
        names.sort();
        names
    }
}

fn runs(path: &Path) -> i64 {
    let c = Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_ONLY).unwrap();
    c.query_row("SELECT count(*) FROM workflows", [], |r| r.get(0))
        .unwrap()
}

fn reason(result: Result<u64, StoreError>) -> &'static str {
    match result {
        Err(StoreError::BackupTarget { reason, .. }) => reason,
        other => panic!("{other:?}"),
    }
}

#[test]
fn copies_what_is_only_in_the_log() {
    let f = files();
    let copy = f.path("copy.db");
    let bytes = backup(&f.path("app.db"), &copy, false).unwrap();
    assert_eq!(bytes, std::fs::metadata(&copy).unwrap().len());
    assert_eq!(runs(&copy), 1);
    assert_eq!(f.names(), ["copy.db"]);
    // It is a database that belaydb opens.
    Store::open(StoreConfig::new(&copy)).unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mode = std::fs::metadata(&copy).unwrap().permissions().mode();
        assert_eq!(mode & 0o777, 0o600, "others can read it");
    }
}

/// Stops the writer also when an assertion fails, or the test would hang.
struct StopOnDrop<'a>(&'a AtomicBool);

impl Drop for StopOnDrop<'_> {
    fn drop(&mut self) {
        self.0.store(true, Ordering::Relaxed);
    }
}

/// Rows are written in pairs, so an odd number would be half a transaction.
#[test]
fn is_one_moment_of_a_busy_database() {
    let f = files();
    f.add(2);
    let stop = AtomicBool::new(false);
    std::thread::scope(|s| {
        s.spawn(|| {
            let sql = "INSERT INTO workflows (id, name, status, created_at_ms, updated_at_ms)
                       VALUES ('r' || ?1, 'w', 'pending', 0, 0)";
            let mut n = 3;
            while !stop.load(Ordering::Relaxed) {
                f.store
                    .write(move |c| {
                        c.execute(sql, [n])?;
                        Ok(c.execute(sql, [n + 1]).map(drop)?)
                    })
                    .unwrap();
                n += 2;
            }
        });
        let _stop = StopOnDrop(&stop);
        let mut last = 0;
        for _ in 0..20 {
            backup(&f.path("app.db"), &f.path("copy.db"), true).unwrap();
            let now = runs(&f.path("copy.db"));
            assert!(now % 2 == 0 && now >= last, "{last} {now}");
            last = now;
        }
        assert!(last > 2, "nothing was written meanwhile");
    });
    assert_eq!(f.names(), ["copy.db"]);
}

#[test]
fn replaces_only_when_asked() {
    let f = files();
    let (db, copy) = (f.path("app.db"), f.path("copy.db"));
    backup(&db, &copy, false).unwrap();
    f.add(2);
    assert_eq!(reason(backup(&db, &copy, false)), "it exists already");
    assert_eq!(runs(&copy), 1);
    backup(&db, &copy, true).unwrap();
    assert_eq!(runs(&copy), 2);
}

/// Swapped arguments, a typo: whatever is there must survive.
#[test]
fn never_overwrites_something_else() {
    let f = files();
    let (db, copy) = (f.path("app.db"), f.path("copy.db"));
    backup(&db, &copy, false).unwrap();
    f.add(2);
    assert!(reason(backup(&copy, &db, true)).contains("in use"));
    assert_eq!(runs(&db), 2);
    assert!(reason(backup(&copy, &copy, true)).contains("itself"));

    for (name, content) in [("empty", ""), ("notes.txt", "important")] {
        std::fs::write(f.path(name), content).unwrap();
        assert!(reason(backup(&db, &f.path(name), true)).contains("not a belaydb"));
        assert_eq!(std::fs::read_to_string(f.path(name)).unwrap(), content);
    }
    let other = f.path("other.db");
    let c = Connection::open(&other).unwrap();
    c.execute_batch("CREATE TABLE t (x)").unwrap();
    drop(c);
    assert!(reason(backup(&db, &other, true)).contains("not a belaydb"));

    // The log of a database that crashed and whose main file is gone.
    std::fs::write(f.path("gone.db-wal"), "x").unwrap();
    assert!(reason(backup(&db, &f.path("gone.db"), false)).contains("-wal"));
    assert_eq!(f.names().iter().filter(|n| n.contains("unfin")).count(), 0);
}

#[test]
fn the_source_must_be_a_belaydb_database() {
    let f = files();
    let missing = f.path("missing.db");
    let to = f.path("copy.db");
    assert!(matches!(
        backup(&missing, &to, false),
        Err(StoreError::NoDatabase { .. })
    ));
    assert!(!missing.exists(), "a typo created a database");
    let other = f.path("other.db");
    for sql in ["", "CREATE TABLE t (x)"] {
        let c = Connection::open(&other).unwrap();
        c.execute_batch(sql).unwrap();
        drop(c);
        std::fs::OpenOptions::new()
            .append(true)
            .create(true)
            .open(&other)
            .unwrap();
        assert!(matches!(
            backup(&other, &to, false),
            Err(StoreError::ForeignDatabase { .. })
        ));
    }
    assert!(!to.exists());
}

/// Before an upgrade is when a copy is wanted most.
#[test]
fn an_older_version_is_copied_unchanged() {
    let f = files();
    let old = f.path("old.db");
    backup(&f.path("app.db"), &old, false).unwrap();
    let c = Connection::open(&old).unwrap();
    c.pragma_update(None, "user_version", 5).unwrap();
    drop(c);
    backup(&old, &f.path("copy.db"), false).unwrap();
    for name in ["old.db", "copy.db"] {
        let c = Connection::open(f.path(name)).unwrap();
        let v: i64 = c
            .query_row("PRAGMA user_version", [], |r| r.get(0))
            .unwrap();
        assert_eq!(v, 5, "{name}");
    }
}

/// A process died and left its log. The copy has what is in it, and the
/// source stays as it was, byte for byte.
#[test]
fn leaves_the_source_alone() {
    let f = files();
    let crashed = f.path("crashed.db");
    for suffix in ["", "-wal"] {
        let to = f.path(&format!("crashed.db{suffix}"));
        std::fs::copy(f.path(&format!("app.db{suffix}")), to).unwrap();
    }
    let read = || {
        (
            std::fs::read(&crashed).unwrap(),
            std::fs::read(f.path("crashed.db-wal")).unwrap(),
        )
    };
    let before = read();
    backup(&crashed, &f.path("copy.db"), false).unwrap();
    assert_eq!(runs(&f.path("copy.db")), 1);
    assert!(before == read(), "the source has changed");
}

#[test]
fn a_damaged_source_never_replaces_a_good_copy() {
    let f = files();
    (2..400).for_each(|n| f.add(n));
    let (bad, copy) = (f.path("bad.db"), f.path("copy.db"));
    backup(&f.path("app.db"), &bad, false).unwrap();
    backup(&f.path("app.db"), &copy, false).unwrap();
    let mut refused = 0;
    let good = std::fs::read(&bad).unwrap();
    // One page after the other is overwritten. Page 1 has the header.
    for page in 1..good.len() / 4096 {
        let mut bytes = good.clone();
        bytes[page * 4096..(page + 1) * 4096].fill(0xA5);
        std::fs::write(&bad, bytes).unwrap();
        if backup(&bad, &copy, true).is_err() {
            refused += 1;
            assert_eq!(runs(&copy), 399);
        }
        let names = f.names();
        assert!(names.iter().all(|n| !n.contains("unfin")), "{names:?}");
    }
    assert!(refused > 3, "{refused}");
}

/// Two at once to the same target: one wins, and the file is complete.
#[test]
fn two_backups_to_one_target() {
    let f = files();
    (2..200).for_each(|n| f.add(n));
    // What a killed attempt left behind is in nobody's way.
    std::fs::write(f.path("copy.db.unfinished-1"), "half").unwrap();
    for _ in 0..10 {
        std::thread::scope(|s| {
            for _ in 0..4 {
                s.spawn(|| backup(&f.path("app.db"), &f.path("copy.db"), true));
            }
        });
        assert_eq!(runs(&f.path("copy.db")), 199);
    }
    assert_eq!(f.names(), ["copy.db", "copy.db.unfinished-1"]);
}

/// SQLite copies a row with an impossible value without a word; only the check
/// of the copy finds it.
#[test]
fn an_impossible_value_is_noticed() {
    let f = files();
    let (bad, copy) = (f.path("bad.db"), f.path("copy.db"));
    backup(&f.path("app.db"), &bad, false).unwrap();
    let c = Connection::open(&bad).unwrap();
    c.execute_batch(
        "PRAGMA ignore_check_constraints = ON; UPDATE workflows SET status = 'nonsense'",
    )
    .unwrap();
    drop(c);
    let result = backup(&bad, &copy, false);
    assert!(
        matches!(&result, Err(StoreError::DamagedBackup { found }) if found.contains("CHECK")),
        "{result:?}"
    );
    assert_eq!(f.names(), ["bad.db"]);
}
