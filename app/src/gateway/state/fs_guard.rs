//! Owner-only path checks, the runtime.lock identity and the directory flock behind `StateStore`.

use std::fs::{self, File, OpenOptions};
use std::io::Write;
use std::path::Path;

use crate::gateway::environment::check_no_symlink_ancestors;
use crate::gateway::error::GatewayFault;

#[cfg(unix)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct FileIdentity {
    dev: u64,
    ino: u64,
}

#[cfg(unix)]
pub(super) fn file_identity(f: &File) -> Option<FileIdentity> {
    Some(meta_identity(&f.metadata().ok()?))
}

#[cfg(unix)]
pub(super) fn meta_identity(meta: &fs::Metadata) -> FileIdentity {
    use std::os::unix::fs::MetadataExt;
    FileIdentity {
        dev: meta.dev(),
        ino: meta.ino(),
    }
}

pub(super) fn verify_and_remove_stale_pid_file(pid_path: &Path) -> Result<(), GatewayFault> {
    let meta =
        fs::symlink_metadata(pid_path).map_err(|_| GatewayFault::new("STATE_IN_USE", 503))?;
    if meta.file_type().is_symlink() || !meta.is_file() || meta.len() > 64 {
        return Err(GatewayFault::new("STATE_IN_USE", 503));
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        if meta.nlink() != 1 || (meta.mode() & 0o077) != 0 {
            return Err(GatewayFault::new("STATE_IN_USE", 503));
        }
        let Some(uid) = crate::gateway::environment::current_euid() else {
            return Err(GatewayFault::new("STATE_IN_USE", 503));
        };
        if meta.uid() != uid {
            return Err(GatewayFault::new("STATE_IN_USE", 503));
        }
    }
    // Recover an empty 0-byte runtime.lock left by a crash between create_new and write (`A-014`).
    if meta.len() > 0 {
        let raw =
            fs::read_to_string(pid_path).map_err(|_| GatewayFault::new("STATE_IN_USE", 503))?;
        let trimmed = raw.trim();
        if trimmed.is_empty()
            || trimmed.len() > 10
            || trimmed.starts_with('0')
            || !trimmed.bytes().all(|b| b.is_ascii_digit())
        {
            return Err(GatewayFault::new("STATE_IN_USE", 503));
        }
    }
    fs::remove_file(pid_path).map_err(|_| GatewayFault::new("STATE_IN_USE", 503))
}

pub(super) fn ensure_private_dir(dir: &Path) -> Result<(), GatewayFault> {
    let clean = check_no_symlink_ancestors(dir, "UNSAFE_STATE_PATH")?;
    match fs::symlink_metadata(&clean) {
        Ok(_) => {}
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
            fs::create_dir_all(&clean).map_err(|_| GatewayFault::new("UNSAFE_STATE_PATH", 503))?;
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                fs::set_permissions(&clean, fs::Permissions::from_mode(0o700))
                    .map_err(|_| GatewayFault::new("UNSAFE_STATE_PERMISSIONS", 503))?;
            }
        }
        Err(_) => return Err(GatewayFault::new("UNSAFE_STATE_PATH", 503)),
    }
    check_private_path(&clean, true)
}

pub(super) fn check_private_path(path: &Path, expect_dir: bool) -> Result<(), GatewayFault> {
    let meta =
        fs::symlink_metadata(path).map_err(|_| GatewayFault::new("UNSAFE_STATE_PATH", 503))?;
    if meta.file_type().is_symlink() {
        return Err(GatewayFault::new("UNSAFE_STATE_PATH", 503));
    }
    if expect_dir && !meta.is_dir() {
        return Err(GatewayFault::new("UNSAFE_STATE_PATH", 503));
    }
    if !expect_dir && !meta.is_file() {
        return Err(GatewayFault::new("UNSAFE_STATE_PATH", 503));
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        if !expect_dir && meta.nlink() != 1 {
            return Err(GatewayFault::new("UNSAFE_STATE_PATH", 503));
        }
        if (meta.mode() & 0o077) != 0 {
            return Err(GatewayFault::new("UNSAFE_STATE_PERMISSIONS", 503));
        }
        let Some(uid) = crate::gateway::environment::current_euid() else {
            return Err(GatewayFault::new("UNSAFE_STATE_PERMISSIONS", 503));
        };
        if meta.uid() != uid {
            return Err(GatewayFault::new("UNSAFE_STATE_PERMISSIONS", 503));
        }
    }
    Ok(())
}

#[cfg(unix)]
pub(super) fn acquire_dir_flock(dir: &Path) -> Result<File, GatewayFault> {
    use std::fs::TryLockError;
    use std::os::unix::fs::OpenOptionsExt;

    let file = OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_DIRECTORY | libc::O_NOFOLLOW)
        .open(dir)
        .map_err(|_| GatewayFault::new("STATE_LOCK_UNAVAILABLE", 503))?;
    match file.try_lock() {
        Ok(()) => Ok(file),
        Err(TryLockError::WouldBlock) => Err(GatewayFault::new("STATE_IN_USE", 503)),
        Err(TryLockError::Error(_)) => Err(GatewayFault::new("STATE_LOCK_UNAVAILABLE", 503)),
    }
}

#[cfg(not(unix))]
pub(super) fn acquire_dir_flock(dir: &Path) -> Result<File, GatewayFault> {
    use std::fs::TryLockError;

    let lock_path = dir.join(".state.lock");
    let file = OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(&lock_path)
        .map_err(|_| GatewayFault::new("STATE_LOCK_UNAVAILABLE", 503))?;
    match file.try_lock() {
        Ok(()) => Ok(file),
        Err(TryLockError::WouldBlock) => Err(GatewayFault::new("STATE_IN_USE", 503)),
        Err(TryLockError::Error(_)) => Err(GatewayFault::new("STATE_LOCK_UNAVAILABLE", 503)),
    }
}

/// Atomically writes `serialized` to `file` inside `directory` via a `0600` temp file,
/// `sync_all`, rename, and Unix parent-directory `sync_all`.
pub(super) fn write_state_file_atomic(
    directory: &Path,
    file: &Path,
    serialized: &str,
) -> Result<(), GatewayFault> {
    ensure_private_dir(directory)?;
    match fs::symlink_metadata(file) {
        Ok(_) => check_private_path(file, false)?,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
        Err(_) => return Err(GatewayFault::new("UNSAFE_STATE_PATH", 503)),
    }
    let tmp = directory.join(format!(".state-{}.tmp", super::random_hex(12)));
    let mut opts = OpenOptions::new();
    opts.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        opts.mode(0o600);
    }
    let mut f = opts
        .open(&tmp)
        .map_err(|_| GatewayFault::new("INTERNAL_ERROR", 500))?;
    f.write_all(serialized.as_bytes())
        .and_then(|()| f.sync_all())
        .map_err(|_| {
            let _ = fs::remove_file(&tmp);
            GatewayFault::new("INTERNAL_ERROR", 500)
        })?;
    drop(f);
    fs::rename(&tmp, file).map_err(|_| {
        let _ = fs::remove_file(&tmp);
        GatewayFault::new("INTERNAL_ERROR", 500)
    })?;
    // Rename committed the new state. Returning an error here would roll back only memory.
    #[cfg(unix)]
    if let Err(err) = File::open(directory).and_then(|dir| dir.sync_all()) {
        eprintln!("state.directory_sync_failed {}", err.kind());
    }
    Ok(())
}
