//! Project hints are supplemental to PROJECT.md. Only the fixed, public marker
//! names below can enter an automatic snapshot. No Git subprocess, file contents,
//! directory enumeration, parent lookup or worktree indirection is needed.

use std::path::Path;

use sha2::{Digest, Sha256};
use zk_db::Db;

#[cfg(unix)]
fn inspect(path: &Path) -> Option<Vec<&'static str>> {
    use nix::fcntl::AtFlags;
    use nix::sys::stat::{SFlag, fstatat};

    let directory = zk_tools::safe_file::open_bound_directory(path).ok()?;
    let has_kind = |name: &str, kind: SFlag| {
        fstatat(&directory, name, AtFlags::AT_SYMLINK_NOFOLLOW)
            .is_ok_and(|st| st.st_mode & SFlag::S_IFMT.bits() == kind.bits())
    };
    let mut labels = Vec::new();
    for (marker, label) in [
        ("Cargo.toml", "Rust/Cargo"),
        ("Cargo.lock", "Cargo.lock"),
        ("package.json", "Node.js"),
        ("package-lock.json", "npm"),
        ("pnpm-lock.yaml", "pnpm"),
        ("yarn.lock", "Yarn"),
        ("tsconfig.json", "TypeScript"),
        ("pyproject.toml", "Python/pyproject"),
        ("requirements.txt", "Python/requirements"),
        ("uv.lock", "uv"),
        ("pom.xml", "Java/Maven"),
        ("build.gradle", "Gradle"),
        ("build.gradle.kts", "Gradle Kotlin DSL"),
        ("go.mod", "Go"),
        ("Gemfile", "Ruby"),
        ("CMakeLists.txt", "CMake"),
        ("Makefile", "Make"),
        ("Package.swift", "Swift"),
    ] {
        if has_kind(marker, SFlag::S_IFREG) {
            labels.push(label);
        }
    }
    if !labels.is_empty() {
        for name in [
            "src", "tests", "test", "crates", "frontend", "backend", "scripts", "docs",
        ] {
            if has_kind(name, SFlag::S_IFDIR) {
                labels.push(name);
            }
        }
    }
    Some(labels)
}

#[cfg(not(unix))]
fn inspect(_: &Path) -> Option<Vec<&'static str>> {
    None
}

/// Never project stale automatic metadata after a workspace or capability
/// change. Manual context remains authoritative and is never refreshed here.
pub(crate) async fn project_hints(
    db: &Db,
    authorized_root: &str,
    may_inspect: bool,
    may_cache: bool,
) -> Option<String> {
    if authorized_root.trim().is_empty() {
        return None;
    }
    let hash = format!("{:x}", Sha256::digest(authorized_root.as_bytes()));
    let snapshot = db.find_project_context(&hash).await;
    if let Ok(Some(record)) = &snapshot
        && !record.is_workspace_marker_cache()
    {
        return match &record.snapshot {
            serde_json::Value::String(text) => Some(text.clone()),
            value => serde_json::to_string_pretty(value).ok(),
        };
    }
    if !may_inspect {
        return None;
    }
    let path = Path::new(authorized_root).to_owned();
    let markers = tokio::task::spawn_blocking(move || inspect(&path))
        .await
        .ok()??;
    if may_cache && let Ok(record) = snapshot {
        let current = serde_json::json!(markers);
        let changed = record.as_ref().map_or(!markers.is_empty(), |record| {
            record.snapshot["markers"] != current
        });
        if changed && db.cache_workspace_markers(&hash, current).await.is_err() {
            tracing::warn!("Project marker cache unavailable");
        }
    }
    (!markers.is_empty()).then(|| {
        format!(
            "工作区根目录检测到的项目标记和常见目录（仅按存在性推断，未核实版本或内容）\n{}",
            markers.join(", ")
        )
    })
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;
    use std::fs;
    use std::os::unix::fs::symlink;

    #[tokio::test]
    async fn bounded_workspace_markers_refresh_without_following_links_or_parent_metadata() {
        let db = Db::open_in_memory().unwrap();
        let temp = std::env::temp_dir().join(format!("zk-marker-{}", uuid::Uuid::new_v4()));
        let selected = temp.join("selected");
        fs::create_dir_all(selected.join("src")).unwrap();
        fs::write(temp.join("package.json"), "parent-secret").unwrap();
        symlink(temp.join("package.json"), selected.join("package.json")).unwrap();
        symlink(&temp, selected.join("frontend")).unwrap();
        fs::write(selected.join(".git"), "gitdir: ../other").unwrap();
        fs::write(selected.join("Cargo.toml"), "manifest-private-content").unwrap();
        let selected = selected.canonicalize().unwrap();
        let dir = selected.to_str().unwrap();
        let hash = format!("{:x}", Sha256::digest(dir.as_bytes()));
        let hints = project_hints(&db, dir, true, false).await.unwrap();
        assert!(hints.ends_with("Rust/Cargo, src"));
        assert!(db.find_project_context(&hash).await.unwrap().is_none());
        assert_eq!(project_hints(&db, dir, true, true).await.unwrap(), hints);
        assert!(project_hints(&db, dir, false, true).await.is_none());
        let record = db.find_project_context(&hash).await.unwrap().unwrap();
        assert!(record.is_workspace_marker_cache());
        assert_eq!(
            record.snapshot["markers"],
            serde_json::json!(["Rust/Cargo", "src"])
        );
        fs::remove_file(selected.join("Cargo.toml")).unwrap();
        assert!(project_hints(&db, dir, true, true).await.is_none());
        assert_eq!(
            db.find_project_context(&hash)
                .await
                .unwrap()
                .unwrap()
                .snapshot["markers"],
            serde_json::json!([])
        );
        fs::remove_dir_all(temp).unwrap();
    }
}
