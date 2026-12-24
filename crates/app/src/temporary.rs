//! Temporary files for atomic writes in an application's state directory.

use std::ffi::OsStr;
use std::fs::{File, OpenOptions};
use std::io;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

/// A process id can be reused while a previous writer's file still exists.
/// Only return a file this call created, so cleanup owns the name on error.
pub(crate) fn create(
    dir: &Path,
    prefix: &str,
    options: &mut OpenOptions,
) -> io::Result<(PathBuf, File)> {
    options.write(true).create_new(true);
    loop {
        let path = dir.join(next_name(prefix));
        match options.open(&path) {
            Ok(file) => return Ok((path, file)),
            Err(e) if e.kind() == io::ErrorKind::AlreadyExists => continue,
            Err(e) => return Err(e),
        }
    }
}

/// Callers must create exclusively and retry on a collision.
pub(crate) fn next_name(prefix: &str) -> String {
    static NEXT: AtomicU64 = AtomicU64::new(0);
    let n = NEXT.fetch_add(1, Ordering::Relaxed);
    format!("{prefix}{}.{n}", std::process::id())
}

/// Recognize exactly the decimal process id and counter emitted by create.
pub(crate) fn matches(name: &OsStr, prefix: &str) -> bool {
    let Some((pid, counter)) = name
        .to_str()
        .and_then(|s| s.strip_prefix(prefix))
        .and_then(|s| s.split_once('.'))
    else {
        return false;
    };
    pid.parse::<u32>().is_ok_and(|n| n.to_string() == pid)
        && counter
            .parse::<u64>()
            .is_ok_and(|n| n.to_string() == counter)
}
