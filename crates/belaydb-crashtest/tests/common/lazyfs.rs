//! A LazyFS of its own for every power cut, with one fault planned in advance.
//!
//! `power_loss.rs` kills the writer at a random moment and then clears the
//! cache of one long-lived LazyFS. Here LazyFS itself dies, at an exact
//! operation on an exact file: SIGKILL, so everything in its cache is gone,
//! and what is left in the folder below it (`disk`) is what was fsynced. The
//! writer is still running at that moment and sees its file system vanish.
//!
//! The faults are read from the configuration file at mount time, because
//! through its FIFO LazyFS only accepts torn writes for the very next write.

use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};

use super::sleep_ms;

/// What happens to the file system. `nth` and `group` count from 1.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Fault {
    /// Nothing: the power is cut after the writer has ended.
    None,
    /// The power goes right after the nth write to `file`.
    AfterWrite { file: String, nth: u32 },
    /// The power goes just before the nth fsync of `file` takes effect. LazyFS
    /// can't do that for the first one (see [`Fault::first_is_missing`]).
    BeforeFsync { file: String, nth: u32 },
    /// The power goes right after the nth fsync of `file` took effect, before
    /// the writer hears of it.
    AfterFsync { file: String, nth: u32 },
    /// LazyFS's `torn-op`: the nth write to `file` is split into `parts` equal
    /// parts, only those in `persist` reach the disk, and the power goes.
    TornWrite {
        file: String,
        nth: u32,
        parts: u32,
        persist: Vec<u32>,
    },
    /// LazyFS's `torn-seq`: of the writes to `file` between two fsyncs only
    /// those in `persist` reach the disk, then the power goes. `group` counts
    /// the sequences of two or more writes.
    TornSequence {
        file: String,
        group: u32,
        persist: Vec<u32>,
    },
}

impl Fault {
    /// LazyFS counts from 0 for "before" but refuses 0, so the first fsync
    /// can't be named. The state then is the one after the last write to the
    /// file before it, which [`Fault::AfterWrite`] covers.
    pub fn first_is_missing(&self) -> bool {
        matches!(self, Fault::BeforeFsync { nth: 1, .. })
    }

    fn config(&self, disk: &Path) -> String {
        let clear = |file: &str, op: &str, timing: &str, occurrence: u32| {
            format!(
                "[[injection]]\ntype=\"clear-cache\"\nfrom=\"{}\"\nop=\"{op}\"\n\
                 timing=\"{timing}\"\noccurrence={occurrence}\ncrash=true\n",
                disk.join(file).display()
            )
        };
        match self {
            Fault::None => String::new(),
            Fault::AfterWrite { file, nth } => clear(file, "write", "after", *nth),
            Fault::BeforeFsync { file, nth } => clear(file, "fsync", "before", *nth - 1),
            Fault::AfterFsync { file, nth } => clear(file, "fsync", "after", *nth),
            Fault::TornWrite {
                file,
                nth,
                parts,
                persist,
            } => format!(
                "[[injection]]\ntype=\"torn-op\"\nfile=\"{}\"\noccurrence={nth}\n\
                 parts={parts}\npersist={persist:?}\n",
                disk.join(file).display()
            ),
            Fault::TornSequence {
                file,
                group,
                persist,
            } => format!(
                "[[injection]]\ntype=\"torn-seq\"\nop=\"write\"\nfile=\"{}\"\n\
                 occurrence={group}\npersist={persist:?}\n",
                disk.join(file).display()
            ),
        }
    }
}

/// How long LazyFS may take to appear.
const MOUNT_MS: u64 = 30_000;

/// A mounted LazyFS. Dropping it cuts the power.
pub struct LazyFs {
    process: Child,
    mount: PathBuf,
    log: PathBuf,
}

impl LazyFs {
    /// Mount LazyFS over `disk`. `work` is a folder of its own for the mount
    /// point and the logs, and must not be inside `disk`.
    ///
    /// Panics without `LAZYFS_BIN`: these tests are run on purpose, so doing
    /// nothing must not look like a pass (D76).
    pub fn mount(work: &Path, disk: &Path, fault: &Fault) -> Result<Self, String> {
        let bin = std::env::var_os("LAZYFS_BIN")
            .unwrap_or_else(|| panic!("LAZYFS_BIN is not set: this test needs LazyFS"));
        assert!(!fault.first_is_missing(), "LazyFS can't inject {fault:?}");
        let err = |what: &str, e: std::io::Error| format!("LazyFS, {what}: {e}");
        let mount = work.join("mnt");
        std::fs::create_dir_all(&mount).map_err(|e| err("mount point", e))?;
        let log = work.join("lazyfs.log");
        let config = work.join("lazyfs.toml");
        let text = format!(
            "[faults]\nfifo_path=\"{}\"\n[cache]\napply_eviction=false\n[cache.simple]\n\
             custom_size=\"256mb\"\nblocks_per_page=1\n[filesystem]\n\
             log_all_operations={}\nlogfile=\"{}\"\n{}",
            work.join("faults.fifo").display(),
            *fault == Fault::None,
            log.display(),
            fault.config(disk)
        );
        std::fs::write(&config, text).map_err(|e| err("configuration", e))?;
        let out = std::fs::File::create(work.join("lazyfs.out")).map_err(|e| err("output", e))?;
        let errors = out.try_clone().map_err(|e| err("output", e))?;
        // LazyFS reads at most ten arguments, so no more options than these.
        let process = Command::new(bin)
            .arg(&mount)
            .arg("--config-path")
            .arg(&config)
            .args(["-o", "modules=subdir", "-o"])
            .arg(format!("subdir={}", disk.display()))
            .arg("-f")
            .stdin(Stdio::null())
            .stdout(out)
            .stderr(errors)
            .spawn()
            .map_err(|e| err("start", e))?;
        let mut fs = Self {
            process,
            mount,
            log,
        };
        for _ in 0..MOUNT_MS {
            if fs.is_mounted()? {
                return Ok(fs);
            }
            if let Ok(Some(status)) = fs.process.try_wait() {
                return Err(format!(
                    "LazyFS ended before it was mounted: {status}\n{}",
                    fs.log()
                ));
            }
            sleep_ms(1);
        }
        Err(format!("LazyFS did not appear\n{}", fs.log()))
    }

    fn is_mounted(&self) -> Result<bool, String> {
        let mounts =
            std::fs::read_to_string("/proc/mounts").map_err(|e| format!("/proc/mounts: {e}"))?;
        let mount = self.mount.display().to_string();
        Ok(mounts.lines().any(|l| l.split(' ').nth(1) == Some(&*mount)))
    }

    pub fn path(&self) -> &Path {
        &self.mount
    }

    fn log(&self) -> String {
        std::fs::read_to_string(&self.log).unwrap_or_default()
    }

    /// Whether the planned fault has happened. LazyFS writes this line, and
    /// flushes it, before it kills itself.
    pub fn died(&self) -> bool {
        self.log().contains("Killing LazyFS pid")
    }

    /// How many torn pieces or single writes LazyFS put on the disk without
    /// an fsync.
    pub fn pieces_on_disk(&self) -> usize {
        let log = self.log();
        log.matches("will persist").count() + log.matches("Going to persist the write").count()
    }

    /// How many times `op` (`write` or `fsync`) was called on `file` of
    /// `disk`. Known only for [`Fault::None`], when LazyFS logs every call.
    pub fn calls(&self, op: &str, disk: &Path, file: &str) -> u32 {
        let call = format!("lfs_{op}(path={},", disk.join(file).display());
        self.log().matches(&call).count() as u32
    }

    /// Everything that was not fsynced is gone. Safe to call twice.
    pub fn cut_power(&mut self) {
        // SIGKILL first: an orderly unmount could still write.
        let _ = self.process.kill();
        let _ = self.process.wait();
        let _ = Command::new("fusermount3")
            .arg("-uz")
            .arg(&self.mount)
            .stderr(Stdio::null())
            .status();
    }
}

impl Drop for LazyFs {
    fn drop(&mut self) {
        self.cut_power();
    }
}
