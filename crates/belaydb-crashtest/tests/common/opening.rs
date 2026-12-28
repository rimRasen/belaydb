//! Databases to open, and what must be true of them after a power cut in the
//! middle of that. Used by `power_loss_open.rs` and `power_loss_torn.rs`.

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};

use belaydb_crashtest::{Ack, FIRST_RUNS, Slot, WORKFLOW_NAME, expected_bytes, run_id};
use belaydb_storage::rusqlite::{Connection, types::Value};
use belaydb_storage::{APPLICATION_ID, SCHEMA_VERSION, Store, StoreConfig};

use super::lazyfs::{Fault, LazyFs};
use super::{Sync, read_acks};

/// The database's name in every folder.
pub const DB: &str = "open.db";
/// The files that hold its content. (`-shm` is only an index of the log.)
pub const FILES: [&str; 3] = ["open.db", "open.db-wal", "open.db-journal"];

/// The state in which a database is opened.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Start {
    /// There is no file yet.
    New,
    /// Written by the released 0.1.0 (schema v5).
    V0_1_0,
    /// Written by the released 0.2.0 (schema v9).
    V0_2_0,
    /// The same, but its process died: a change is only in the `-wal` file.
    V0_2_0WithLog,
}

impl Start {
    pub const ALL: [Start; 4] = [
        Start::New,
        Start::V0_1_0,
        Start::V0_2_0,
        Start::V0_2_0WithLog,
    ];

    /// Put the files into the empty folder `dir`.
    pub fn prepare(self, dir: &Path) -> Result<(), String> {
        let data = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../sdk/python/tests/data");
        let copy = |name: &str, to: &Path| {
            std::fs::copy(data.join(name), to)
                .map(|_| ())
                .map_err(|e| format!("copy {name}: {e}"))
        };
        match self {
            Start::New => Ok(()),
            Start::V0_1_0 => copy("v0.1.0.sqlite3", &dir.join(DB)),
            Start::V0_2_0 => copy("v0.2.0.sqlite3", &dir.join(DB)),
            Start::V0_2_0WithLog => {
                let live = tempfile::tempdir().map_err(|e| e.to_string())?;
                copy("v0.2.0.sqlite3", &live.path().join(DB))?;
                let sql = |e| format!("prepare the log: {e}");
                let conn = Connection::open(live.path().join(DB)).map_err(sql)?;
                conn.execute_batch("INSERT INTO bookings (amount) VALUES (77)")
                    .map_err(sql)?;
                // Copied while open: closing would empty the log.
                copy_files(live.path(), dir)?;
                if !dir.join("open.db-wal").exists() {
                    return Err("the log was not left behind".into());
                }
                Ok(())
            }
        }
    }
}

/// Copy the database's files that exist.
pub fn copy_files(from: &Path, to: &Path) -> Result<(), String> {
    for name in FILES {
        if from.join(name).exists() {
            std::fs::copy(from.join(name), to.join(name))
                .map_err(|e| format!("copy {name}: {e}"))?;
        }
    }
    Ok(())
}

/// Everything in a database, without the runs that `first-open` starts.
#[derive(Debug, Clone, PartialEq)]
pub struct Content {
    application_id: i64,
    pub version: i64,
    schema: BTreeSet<String>,
    rows: BTreeMap<String, Vec<String>>,
}

impl Content {
    /// Read a copy of the database in `dir`, with plain SQLite: neither the
    /// files nor belaydb's own recovery are touched.
    pub fn read(dir: &Path) -> Result<Self, String> {
        let copy = tempfile::tempdir().map_err(|e| e.to_string())?;
        copy_files(dir, copy.path())?;
        let conn = Connection::open(copy.path().join(DB)).map_err(|e| e.to_string())?;
        Self::of(&conn).map_err(|e| e.to_string())?
    }

    fn of(c: &Connection) -> Result<Result<Self, String>, belaydb_storage::rusqlite::Error> {
        let integrity: String = c.query_row("PRAGMA integrity_check", [], |r| r.get(0))?;
        if integrity != "ok" {
            return Ok(Err(format!("PRAGMA integrity_check: {integrity}")));
        }
        if c.prepare("PRAGMA foreign_key_check")?.exists([])? {
            return Ok(Err("PRAGMA foreign_key_check found a broken link".into()));
        }
        let mut content = Content {
            application_id: c.query_row("PRAGMA application_id", [], |r| r.get(0))?,
            version: c.query_row("PRAGMA user_version", [], |r| r.get(0))?,
            schema: BTreeSet::new(),
            rows: BTreeMap::new(),
        };
        let mut tables = Vec::new();
        let mut st = c.prepare("SELECT type, name, coalesce(sql, '') FROM sqlite_schema")?;
        let mut rows = st.query([])?;
        while let Some(r) = rows.next()? {
            let (kind, name, sql): (String, String, String) = (r.get(0)?, r.get(1)?, r.get(2)?);
            content.schema.insert(format!("{kind} {name}: {sql}"));
            if kind == "table" {
                tables.push(name);
            }
        }
        for table in tables {
            let mine = if table == "workflows" {
                format!("WHERE name <> '{WORKFLOW_NAME}'")
            } else {
                String::new()
            };
            let mut st = c.prepare(&format!("SELECT * FROM \"{table}\" {mine}"))?;
            let columns = st.column_count();
            let mut found = st
                .query_map([], |r| {
                    let row: Result<Vec<Value>, _> = (0..columns).map(|i| r.get(i)).collect();
                    Ok(format!("{:?}", row?))
                })?
                .collect::<Result<Vec<_>, _>>()?;
            found.sort();
            content.rows.insert(table, found);
        }
        Ok(Ok(content))
    }

    /// The first difference, for messages.
    fn difference(&self, other: &Self) -> String {
        if (self.application_id, self.version) != (other.application_id, other.version) {
            return format!(
                "application {:x}, schema v{} instead of {:x}, v{}",
                self.application_id, self.version, other.application_id, other.version
            );
        }
        if let Some(object) = self.schema.symmetric_difference(&other.schema).next() {
            return format!("the schemas differ in {object}");
        }
        let table = self
            .rows
            .iter()
            .find(|(t, r)| other.rows.get(*t) != Some(r));
        format!("the rows differ in {:?}", table.map(|(t, _)| t))
    }
}

/// What a database holds before it is opened and after it was opened without
/// any fault.
pub struct Reference {
    pub before: Content,
    pub after: Content,
}

impl Reference {
    pub fn new(start: Start) -> Result<Self, String> {
        let dir = tempfile::tempdir().map_err(|e| e.to_string())?;
        start.prepare(dir.path())?;
        let before = Content::read(dir.path())?;
        let opened = open(&dir.path().join(DB), Sync::Full)?;
        if let Some(e) = opened.error {
            return Err(format!("{start:?} does not open without a fault: {e}"));
        }
        let after = Content::read(dir.path())?;
        if after.version != SCHEMA_VERSION || after.application_id != APPLICATION_ID {
            return Err(format!("{start:?} was not upgraded"));
        }
        Ok(Self { before, after })
    }

    /// Before belaydb touches the file again: the upgrade happened completely
    /// or not at all, and nothing that was there is gone.
    pub fn check_all_or_nothing(&self, disk: &Path) -> Result<(), String> {
        let found = Content::read(disk)?;
        if found == self.before || found == self.after {
            return Ok(());
        }
        let nearest = if found.version == self.before.version {
            &self.before
        } else {
            &self.after
        };
        Err(format!("half done: {}", found.difference(nearest)))
    }
}

/// Check what a power cut left in `disk`. Returns the acknowledged runs that
/// are lost; `Err` is worse than that.
///
/// 1. The upgrade is there completely or not at all.
/// 2. belaydb opens the file again, and then it has exactly the schema and the
///    rows that it has after an undisturbed open (G1 and G3 for old runs).
/// 3. Every run started here is whole, and [`Reference::after`] has no others.
pub fn check(reference: &Reference, disk: &Path, acked: &[Ack]) -> Result<Vec<Ack>, String> {
    reference.check_all_or_nothing(disk)?;

    let db = disk.join(DB);
    let store = Store::open(StoreConfig::new(&db)).map_err(|e| format!("reopen failed: {e}"))?;
    let mut stored = BTreeSet::new();
    let started = store
        .read(|c| {
            let mut st = c.prepare("SELECT id, input FROM workflows WHERE name = ?1")?;
            let rows = st.query_map([WORKFLOW_NAME], |r| Ok((r.get(0)?, r.get(1)?)))?;
            Ok(rows.collect::<Result<Vec<(String, Option<Vec<u8>>)>, _>>()?)
        })
        .map_err(|e| format!("read the runs: {e}"))?;
    for (id, input) in started {
        let run = (1..=FIRST_RUNS)
            .find(|&n| run_id(n).is_ok_and(|w| w.as_str() == id))
            .ok_or_else(|| format!("run {id:?} was never started"))?;
        if input != Some(expected_bytes(run, Slot::Input)) {
            return Err(format!("run {id} has a wrong input"));
        }
        stored.insert(run);
    }
    drop(store);

    let found = Content::read(disk)?;
    if found != reference.after {
        let difference = found.difference(&reference.after);
        return Err(format!("wrong after opening it again: {difference}"));
    }
    let lost = |a: &&Ack| !matches!(a, Ack::Started(n) if stored.contains(n));
    Ok(acked.iter().filter(lost).copied().collect())
}

/// What `first-open` did.
pub struct Opened {
    pub acked: Vec<Ack>,
    /// Why it stopped early.
    pub error: Option<String>,
}

/// Run `first-open` to its end.
pub fn open(db: &PathBuf, sync: Sync) -> Result<Opened, String> {
    let out = Command::new(env!("CARGO_BIN_EXE_first-open"))
        .arg(db)
        .env("CRASH_WRITER_SYNC", sync.as_env())
        .stdin(Stdio::null())
        .output()
        .map_err(|e| format!("start first-open: {e}"))?;
    let acked = read_acks(&*out.stdout)?;
    let error = (!out.status.success())
        .then(|| format!("{}: {}", out.status, String::from_utf8_lossy(&out.stderr)));
    Ok(Opened { acked, error })
}

/// One power cut: what was on the disk and what `first-open` had confirmed.
pub struct Cut {
    pub fault: Fault,
    pub acked: Vec<Ack>,
    /// Torn pieces that reached the disk.
    pub pieces: usize,
    /// Writes and fsyncs of each of [`FILES`], if there was no fault.
    calls: [Calls; FILES.len()],
    disk: tempfile::TempDir,
}

/// How often a file was written and fsynced, as LazyFS counts it.
#[derive(Debug, Clone, Copy, Default)]
pub struct Calls {
    pub writes: u32,
    pub fsyncs: u32,
}

impl Cut {
    pub fn disk(&self) -> &Path {
        self.disk.path()
    }
}

/// Open a fresh copy of `start` on a LazyFS with this fault. `None`: the
/// process finished without meeting it.
pub fn cut(start: Start, fault: Fault, sync: Sync) -> Result<Option<Cut>, String> {
    let disk = tempfile::tempdir().map_err(|e| e.to_string())?;
    let work = tempfile::tempdir().map_err(|e| e.to_string())?;
    start.prepare(disk.path())?;
    let mut fs = LazyFs::mount(work.path(), disk.path(), &fault)?;
    let opened = open(&fs.path().join(DB), sync)?;
    let died = fs.died();
    let pieces = fs.pieces_on_disk();
    let calls = FILES.map(|file| Calls {
        writes: fs.calls("write", disk.path(), file),
        fsyncs: fs.calls("fsync", disk.path(), file),
    });
    fs.cut_power();
    if let (false, Some(e)) = (died, &opened.error) {
        return Err(format!("{fault:?}: first-open failed without a cut: {e}"));
    }
    Ok((died || fault == Fault::None).then_some(Cut {
        fault,
        acked: opened.acked,
        pieces,
        calls,
        disk,
    }))
}

/// Open without a fault and count the calls to each file: the points at which
/// the power can be cut. The power goes after the end, and that cut is judged
/// too.
pub fn count_calls(
    start: Start,
    sync: Sync,
    judge: impl FnOnce(&Cut) -> Result<(), String>,
) -> Result<Vec<(String, Calls)>, String> {
    let whole = cut(start, Fault::None, sync)?.ok_or("no result without a fault")?;
    judge(&whole).map_err(|e| format!("{start:?}, cut after the end: {e}"))?;
    let calls = FILES.map(str::to_owned).into_iter().zip(whole.calls);
    Ok(calls.collect())
}

/// Cut with each of `faults` in turn. Returns the number of cuts; a fault the
/// process never met is not one.
pub fn sweep(
    start: Start,
    sync: Sync,
    faults: impl IntoIterator<Item = Fault>,
    mut judge: impl FnMut(&Cut) -> Result<(), String>,
) -> Result<u32, String> {
    let mut cuts = 0;
    for fault in faults {
        if let Some(cut) = cut(start, fault, sync)? {
            judge(&cut).map_err(|e| format!("{start:?}, {:?}: {e}", cut.fault))?;
            cuts += 1;
        }
    }
    Ok(cuts)
}

/// Run `job` for every way to start, at the same time, and add up the results.
pub fn for_every_start<T: Send>(
    job: impl Fn(Start) -> Result<T, String> + std::marker::Sync,
) -> Result<Vec<T>, String> {
    std::thread::scope(|s| {
        let job = &job;
        let threads = Start::ALL.map(|start| s.spawn(move || job(start)));
        threads
            .into_iter()
            .map(|t| t.join().map_err(|_| "a sweep panicked".to_owned())?)
            .collect()
    })
}
