//! A bounded observation of the actual checkout, independent of command status.
//! Paths always come from the session binding. Never open a path from a receipt.
use super::{artifact::hash_file_bounded, git_read::read_git};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{
    collections::HashMap,
    path::{Path, PathBuf},
    time::{Duration, Instant},
};
use tokio_util::sync::CancellationToken;
use zk_db::{EvidenceBundleRecord, VerificationKind};

pub(super) async fn capture(root: &Path) -> Value {
    if !root.join(".git").exists() {
        return json!({"scope":"directory"});
    }
    sample(root.to_path_buf())
        .await
        .unwrap_or_else(|| json!({"scope":"unavailable"}))
}

async fn sample(root: PathBuf) -> Option<Value> {
    let deadline = Instant::now() + Duration::from_secs(5);
    let check = root.clone();
    if !tokio::task::spawn_blocking(move || {
        zk_authz::workspace::WorkspaceIdentityService.is_validated_git_repository_root(&check)
    })
    .await
    .ok()?
    {
        return None;
    }
    let cancel = CancellationToken::new();
    let git = async |args: &[&str]| {
        let args: Vec<String> = args.iter().map(|arg| (*arg).to_owned()).collect();
        read_git(&root, &cancel, deadline, &args).await.ok()
    };
    let head = git(&["rev-parse", "--verify", "HEAD^{commit}"]).await?;
    let index = git(&["ls-files", "--stage", "-z"]).await?;
    let extra = git(&["ls-files", "--others", "--exclude-standard", "-z"]).await?;
    tokio::task::spawn_blocking(move || {
        let mut remaining = 256*1024*1024;
        let mut hasher = Sha256::new();
        let mut tracked = 0;
        let mut added = 0;
        let mut excluded = 0;
        for (staged,entries) in [(true, index.as_str()),(false, extra.as_str())] {
            for entry in entries.split_terminator('\0') {
                if entry.contains('\u{fffd}') || Instant::now() >= deadline { return None; }
                let name = if staged { entry.split_once('\t')?.1 } else {entry};
                let relative = Path::new(name);
                if !relative.components().all(|p| matches!(p, std::path::Component::Normal(_))) { return None; }
                if relative.starts_with(".zk/blobs") { continue; }
                if !zk_tools::safe_file::searchable_relative_file(relative) {
                    excluded += 1;
                    continue;
                }
                if staged { tracked+=1; } else { added+=1; }
                hasher.update([u8::from(staged)]);
                hasher.update(entry.as_bytes());
                hasher.update([0]);
                let path = root.join(relative);
                match std::fs::symlink_metadata(&path) {
                    Ok(metadata) if metadata.is_file() => {
                        let (digest,_) = hash_file_bounded(&path, deadline, &mut remaining).ok()?;
                        hasher.update(digest.as_bytes());
                        #[cfg(unix)] {
                            use std::os::unix::fs::PermissionsExt as _;
                            hasher.update((metadata.permissions().mode() & 0o111).to_be_bytes());
                        }
                    }
                    Err(error) if staged && error.kind() == std::io::ErrorKind::NotFound => hasher.update(b"deleted"),
                    _ => return None,
                }
                hasher.update([0]);
            }
        }
        Some(json!({
            "scope":"worktree", "head":head.trim(),
            "workspaceSha256":format!("{:x}", Sha256::digest(root.as_os_str().as_encoded_bytes())),
            "sha256":format!("{:x}",hasher.finalize()),"tracked":tracked,"untracked":added,"excluded":excluded,
        }))
    }).await.ok()?
}

/// Reuse one observation across all checks in this read. A changed checkout
/// invalidates the displayed result without overwriting the historic receipt.
pub(super) async fn recheck<'a>(
    db: &zk_db::Db,
    bundles: impl IntoIterator<Item = &'a mut EvidenceBundleRecord>,
) -> Result<(), zk_db::DbError> {
    let mut observed = HashMap::new();
    for bundle in bundles {
        if bundle.kind != VerificationKind::Engineering.kind()
            || bundle.producer_invocation_id.is_none()
        {
            continue;
        }
        let Some(before) = bundle
            .items
            .first()
            .and_then(|i| i.meta.as_ref()?.get("baseline"))
        else {
            continue;
        };
        if before["scope"] != "worktree" {
            continue;
        }
        if !observed.contains_key(&bundle.session_id) {
            let current = if let Some(dir) =
                db.session_working_directory(&bundle.session_id).await?
                && let Ok(root) = crate::workspace::require_current_binding_identity(&dir)
            {
                capture(&root).await
            } else {
                Value::Null
            };
            observed.insert(bundle.session_id.clone(), current);
        }
        if observed.get(&bundle.session_id) != Some(before) {
            bundle.verdict = "stale".into();
        }
    }
    Ok(())
}
