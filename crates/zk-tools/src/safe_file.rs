//! Descriptor-anchored reads; callers must separately authorize the requested path.

use std::path::Path;

/// Open each directory from an owned root descriptor. Frozen authorization has
/// already resolved aliases; a subsequent symlink replacement must fail closed.
/// # Errors
/// Rejects non-absolute paths, symlinks, non-regular files and failed OS reads.
#[cfg(unix)]
pub fn open_bound_regular(path: &Path) -> std::io::Result<std::fs::File> {
    let file = open_bound(path, false)?;
    if !file.metadata()?.is_file() {
        return Err(std::io::Error::other("bound path is not a regular file"));
    }
    Ok(file)
}

/// Open a frozen physical directory without following any replaced ancestor.
/// The caller is responsible for the authorization of this root. Descendant
/// operations can then remain relative to the returned owned descriptor.
/// # Errors
/// Rejects relative/non-normalized paths, symlinks and non-directories.
#[cfg(unix)]
pub fn open_bound_directory(path: &Path) -> std::io::Result<std::fs::File> {
    open_bound(path, true)
}

#[cfg(unix)]
fn open_bound(path: &Path, is_directory: bool) -> std::io::Result<std::fs::File> {
    use nix::fcntl::{OFlag, open, openat};
    use nix::sys::stat::Mode;
    use std::path::Component;
    let flags = OFlag::O_RDONLY | OFlag::O_CLOEXEC | OFlag::O_NOFOLLOW;
    let mut directory = open("/", flags | OFlag::O_DIRECTORY, Mode::empty())?;
    let mut parts = path.components().peekable();
    if parts.next() != Some(Component::RootDir) {
        return Err(std::io::Error::other("path must be bound and absolute"));
    }
    while let Some(component) = parts.next() {
        let Component::Normal(name) = component else {
            return Err(std::io::Error::other("path must be normalized"));
        };
        let options = if parts.peek().is_none() && !is_directory {
            flags | OFlag::O_NONBLOCK
        } else {
            flags | OFlag::O_DIRECTORY
        };
        directory = openat(&directory, name, options, Mode::empty())?;
    }
    let file = std::fs::File::from(directory);
    Ok(file)
}

#[cfg(not(unix))]
pub fn open_bound_regular(_path: &Path) -> std::io::Result<std::fs::File> {
    Err(std::io::Error::other(
        "descriptor-anchored reads require a Unix host",
    ))
}

#[cfg(not(unix))]
pub fn open_bound_directory(_path: &Path) -> std::io::Result<std::fs::File> {
    Err(std::io::Error::other(
        "descriptor-anchored reads require a Unix host",
    ))
}

/// Ignore protected names below an explicitly authorized search root. No
/// untrusted ranking hint or ignore-file option may remove this filter.
pub(crate) fn search_entry(entry: &ignore::DirEntry) -> bool {
    entry.depth() == 0
        || !protected_descendant(
            &entry.file_name().to_string_lossy(),
            entry.file_type().is_some_and(|kind| kind.is_dir()),
        )
}

/// Check a relative file path before resolution and after resolving any aliases.
/// This does not authorize opening a file or following symlinks.
#[must_use]
pub fn searchable_relative_file(relative: &Path) -> bool {
    let mut parts = relative.components().peekable();
    if parts.peek().is_none() {
        return false;
    }
    while let Some(part) = parts.next() {
        let std::path::Component::Normal(name) = part else {
            return false;
        };
        if protected_descendant(&name.to_string_lossy(), parts.peek().is_some()) {
            return false;
        }
    }
    true
}

pub(crate) fn protected_descendant(name: &str, directory: bool) -> bool {
    use zk_core::protected_paths::{DANGEROUS_DIRECTORIES, DANGEROUS_FILES};
    if [".git", ".svn", ".hg", ".bzr", ".jj", ".sl"]
        .iter()
        .any(|entry| name.eq_ignore_ascii_case(entry))
    {
        return true;
    }
    if directory {
        DANGEROUS_DIRECTORIES
            .iter()
            .any(|entry| name.eq_ignore_ascii_case(entry))
    } else {
        name.to_ascii_lowercase().starts_with(".env")
            || DANGEROUS_FILES
                .iter()
                .any(|entry| name.eq_ignore_ascii_case(entry))
    }
}
