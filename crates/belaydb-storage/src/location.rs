//! Refuse database locations where SQLite's locking or fsync cannot be
//! trusted (G11, assumption A3).
//!
//! Detection is best effort and documented as such:
//! - Windows: UNC paths (`\\server\share\...`) are refused. Mapped network
//!   drive letters are NOT detected yet (would need the Win32 API).
//! - Linux: `statfs` magic numbers for NFS, SMB/CIFS, AFS, Ceph and similar.
//! - macOS and other BSDs: `statfs` file-system type name.
//!
//! FUSE file systems are deliberately allowed: our own power-loss tests run
//! on LazyFS, which is FUSE.

use std::path::Path;

/// Returns `Some(reason)` if the directory holding `db_path` is on a file
/// system we refuse.
pub(crate) fn refuse_reason(db_path: &Path) -> Option<String> {
    if is_unc(db_path) {
        return Some(
            "network (UNC) paths are not supported: SQLite locking is unreliable over SMB".into(),
        );
    }
    platform::network_fs_name(db_path).map(|fs| {
        format!("network file system ({fs}) is not supported: SQLite locking and fsync are unreliable there")
    })
}

/// `\\server\share` and the verbatim form `\\?\UNC\server\share`.
/// Plain verbatim local paths (`\\?\C:\...`) are not UNC.
fn is_unc(p: &Path) -> bool {
    let s = p.as_os_str().to_string_lossy();
    let s = s.replace('/', "\\");
    if let Some(rest) = s.strip_prefix(r"\\?\") {
        return rest.len() >= 4 && rest[..4].eq_ignore_ascii_case(r"UNC\");
    }
    // `\\.\` is the Win32 device namespace, not a network share.
    s.starts_with(r"\\") && !s.starts_with(r"\\.\")
}

#[cfg(target_os = "linux")]
mod platform {
    use std::path::Path;

    // Values from linux/magic.h and statfs(2).
    const NETWORK_MAGICS: &[(i64, &str)] = &[
        (0x6969, "nfs"),
        (0x517B, "smb"),
        (0xFF53_4D42, "cifs"),
        (0xFE53_4D42, "smb2"),
        (0x5346_414F, "afs"),
        (0x00C3_6400, "ceph"),
        (0x0102_1997, "9p"),
        (0x6B41_4653, "kafs"),
        (0x0BD0_0BD0, "lustre"),
        (0x4750_4653, "gpfs"),
    ];

    pub(super) fn network_fs_name(db_path: &Path) -> Option<&'static str> {
        let dir = db_path.parent().filter(|d| !d.as_os_str().is_empty())?;
        let st = nix::sys::statfs::statfs(dir).ok()?;
        // The field's width and signedness differ between architectures and
        // libcs; the magic numbers are 32-bit, so compare the low 32 bits.
        #[allow(clippy::unnecessary_cast)]
        let magic = (st.filesystem_type().0 as i64) & 0xFFFF_FFFF;
        NETWORK_MAGICS
            .iter()
            .find(|(m, _)| *m == magic)
            .map(|(_, n)| *n)
    }
}

#[cfg(all(unix, not(target_os = "linux")))]
mod platform {
    use std::path::Path;

    const NETWORK_NAMES: &[&str] = &["nfs", "smbfs", "afpfs", "webdav", "cifs", "ftp"];

    pub(super) fn network_fs_name(db_path: &Path) -> Option<&'static str> {
        let dir = db_path.parent().filter(|d| !d.as_os_str().is_empty())?;
        let st = nix::sys::statfs::statfs(dir).ok()?;
        let name = st.filesystem_type_name();
        NETWORK_NAMES.iter().copied().find(|n| *n == name)
    }
}

#[cfg(not(unix))]
mod platform {
    use std::path::Path;

    pub(super) fn network_fs_name(_db_path: &Path) -> Option<&'static str> {
        None
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn g11_unc_paths_are_refused() {
        for p in [
            r"\\server\share\db.sqlite",
            r"\\?\UNC\server\share\db.sqlite",
            r"\\?\unc\server\share\db.sqlite",
            "//server/share/db.sqlite",
        ] {
            assert!(is_unc(Path::new(p)), "{p} should be UNC");
            assert!(refuse_reason(Path::new(p)).is_some());
        }
    }

    #[test]
    fn local_paths_are_not_unc() {
        for p in [
            r"C:\data\db.sqlite",
            r"\\?\C:\data\db.sqlite",
            r"\\.\C:\data\db.sqlite",
            "/var/lib/app/db.sqlite",
            "db.sqlite",
        ] {
            assert!(!is_unc(Path::new(p)), "{p} should not be UNC");
        }
    }

    #[test]
    fn temp_dir_is_allowed() {
        let dir = tempfile::tempdir().expect("tempdir");
        assert_eq!(refuse_reason(&dir.path().join("db.sqlite")), None);
    }
}
