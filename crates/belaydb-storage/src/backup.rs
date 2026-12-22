//! A complete copy of a database that may be in use (DECISIONS D206).

use std::ffi::OsString;
use std::fs::{File, OpenOptions};
use std::io::ErrorKind;
use std::path::{Path, PathBuf};
use std::time::Duration;

use rusqlite::config::DbConfig;
use rusqlite::{Connection, OpenFlags};

use crate::error::{StoreError, StoreResult};
use crate::{location, schema};

/// Write a complete copy of the database `source` to the new file `target`
/// and return its size in bytes. Other processes can go on using `source`; the
/// copy holds what was committed when it began.
///
/// `target` appears only once the copy is complete, checked and on disk.
/// Until then it is called `<target>.unfinished-<n>`; a crash leaves that file
/// behind. An existing `target` is refused, or, with `replace`, exchanged for
/// the new copy, but only if it is a belaydb database that is not in use.
///
/// Databases of older versions are copied as they are, not upgraded.
pub fn backup(source: &Path, target: &Path, replace: bool) -> StoreResult<u64> {
    let source = std::path::absolute(source).map_err(|e| io(source, e))?;
    let target = std::path::absolute(target).map_err(|e| io(target, e))?;
    let from = open_source(&source)?;
    check_target(&source, &target, replace)?;

    let (part, file) = create_part(&target)?;
    drop(file);
    let bytes = write_part(&from, &part)
        // Again: the copy may have taken long. Still not atomic, so somebody
        // who creates the target right now loses.
        .and_then(|bytes| check_target(&source, &target, replace).map(|()| bytes))
        .and_then(|bytes| {
            std::fs::rename(&part, &target).map_err(|e| io(&target, e))?;
            Ok(bytes)
        });
    if bytes.is_err() {
        // The first error is the interesting one.
        let _ = std::fs::remove_file(&part);
    }
    let bytes = bytes?;
    sync_directory(&target)?;
    Ok(bytes)
}

fn io(path: &Path, source: std::io::Error) -> StoreError {
    StoreError::Io {
        path: path.to_owned(),
        source,
    }
}

fn refused(path: &Path, reason: &'static str) -> StoreError {
    StoreError::BackupTarget {
        path: path.to_owned(),
        reason,
    }
}

/// Not through `Store`: that would refuse a file of an older version, and a
/// copy is wanted most just before an upgrade.
fn open_source(path: &Path) -> StoreResult<Connection> {
    if let Some(reason) = location::refuse_reason(path) {
        return Err(StoreError::UnsupportedLocation {
            path: path.to_owned(),
            reason,
        });
    }
    match std::fs::metadata(path) {
        Ok(_) => {}
        Err(e) if e.kind() == ErrorKind::NotFound => {
            return Err(StoreError::NoDatabase {
                path: path.to_owned(),
            });
        }
        Err(e) => return Err(io(path, e)),
    }
    let conn = Connection::open_with_flags(
        path,
        OpenFlags::SQLITE_OPEN_READ_WRITE | OpenFlags::SQLITE_OPEN_NO_MUTEX,
    )
    .map_err(StoreError::from_sqlite)?;
    // A backup must not change the source, not even tidy up its log.
    conn.set_db_config(DbConfig::SQLITE_DBCONFIG_NO_CKPT_ON_CLOSE, true)
        .map_err(StoreError::from_sqlite)?;
    conn.busy_timeout(Duration::from_secs(5))
        .map_err(StoreError::from_sqlite)?;
    let (app_id, _) = schema::check_ownership(&conn, path)?;
    if app_id == 0 {
        return Err(StoreError::ForeignDatabase {
            path: path.to_owned(),
            found: app_id,
        });
    }
    Ok(conn)
}

fn check_target(source: &Path, target: &Path, replace: bool) -> StoreResult<()> {
    // A log beside the target belongs to a database that is in use or that
    // crashed. SQLite would mix it into the new copy.
    for suffix in ["-wal", "-journal"] {
        if exists(&with_suffix(target, suffix))? {
            return Err(refused(
                target,
                "a -wal or -journal file is next to it, so it is a database in use, or one that \
                 was not closed",
            ));
        }
    }
    if !exists(target)? {
        return Ok(());
    }
    let same = |a: &Path, b: &Path| -> std::io::Result<bool> {
        Ok(std::fs::canonicalize(a)? == std::fs::canonicalize(b)?)
    };
    if same(source, target).map_err(|e| io(target, e))? {
        return Err(refused(target, "it is the database itself"));
    }
    if !replace {
        return Err(refused(target, "it exists already"));
    }
    if !is_ours(target)? {
        return Err(refused(target, "it exists and is not a belaydb database"));
    }
    Ok(())
}

fn exists(path: &Path) -> StoreResult<bool> {
    path.try_exists().map_err(|e| io(path, e))
}

/// From the file's header, without SQLite, which could create files beside it.
fn is_ours(path: &Path) -> StoreResult<bool> {
    use std::io::Read;
    let mut header = [0u8; 72];
    let mut file = File::open(path).map_err(|e| io(path, e))?;
    match file.read_exact(&mut header) {
        Ok(()) => {}
        Err(e) if e.kind() == ErrorKind::UnexpectedEof => return Ok(false),
        Err(e) => return Err(io(path, e)),
    }
    // https://sqlite.org/fileformat2.html: the application ID is at offset 68.
    let id = i32::from_be_bytes([header[68], header[69], header[70], header[71]]);
    Ok(header.starts_with(b"SQLite format 3\0") && i64::from(id) == schema::APPLICATION_ID)
}

fn with_suffix(path: &Path, suffix: &str) -> PathBuf {
    let mut name = OsString::from(path);
    name.push(suffix);
    name.into()
}

/// A new file next to the target that no other backup uses, even one to the
/// same target at the same time. Readable only by its owner from the first
/// byte, as the database itself: SQLite would use the default permissions.
fn create_part(target: &Path) -> StoreResult<(PathBuf, File)> {
    let mut options = OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    for n in 1..1000 {
        let part = with_suffix(target, &format!(".unfinished-{n}"));
        match options.open(&part) {
            Ok(file) => return Ok((part, file)),
            Err(e) if e.kind() == ErrorKind::AlreadyExists => {}
            Err(e) => return Err(io(&part, e)),
        }
    }
    Err(refused(
        target,
        "too many .unfinished files of earlier attempts are next to it",
    ))
}

fn write_part(from: &Connection, part: &Path) -> StoreResult<u64> {
    let Some(name) = part.to_str() else {
        return Err(refused(part, "its path is not valid Unicode"));
    };
    from.execute("VACUUM INTO ?1", [name])
        .map_err(StoreError::from_sqlite)?;
    {
        // A damaged source gives a damaged copy. Better to hear it now than
        // when the copy is needed, and before it replaces a good one.
        // Not read-only: SQLite leaves out the CHECK constraints then.
        let copy = Connection::open_with_flags(
            part,
            OpenFlags::SQLITE_OPEN_READ_WRITE | OpenFlags::SQLITE_OPEN_NO_MUTEX,
        )
        .map_err(StoreError::from_sqlite)?;
        let found: String = copy
            .query_row("PRAGMA integrity_check(1)", [], |r| r.get(0))
            .map_err(StoreError::from_sqlite)?;
        if found != "ok" {
            return Err(StoreError::DamagedBackup { found });
        }
    }
    // Before the rename, or a power cut could leave the final name with
    // missing content. Opened for writing: Windows syncs nothing otherwise.
    let file = OpenOptions::new()
        .write(true)
        .open(part)
        .map_err(|e| io(part, e))?;
    file.sync_all().map_err(|e| io(part, e))?;
    Ok(file.metadata().map_err(|e| io(part, e))?.len())
}

/// Makes the new name durable. Windows has no such call for folders.
fn sync_directory(target: &Path) -> StoreResult<()> {
    #[cfg(unix)]
    if let Some(dir) = target.parent() {
        File::open(dir)
            .and_then(|d| d.sync_all())
            .map_err(|e| io(dir, e))?;
    }
    let _ = target;
    Ok(())
}
