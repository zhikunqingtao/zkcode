//! Build an on-demand view of files that are still available. Never replay a tool,
//! reseal a manifest or promote a saved check on the basis of a filename alone.
use std::collections::BTreeMap;
use std::path::Path;
use std::time::{Duration, Instant};

use serde_json::{Value, json};
use zk_db::{ArtifactEntryRecord, ArtifactManifestRecord};

use super::super::artifact::{deleted_bound_path_integrity, hash_file_bounded};

pub(super) struct Inspection {
    deadline: Instant,
    remaining: u64,
}

impl Inspection {
    pub(super) fn new() -> Self {
        Self {
            deadline: Instant::now() + Duration::from_secs(2),
            remaining: 128 * 1024 * 1024,
        }
    }
}

fn priority(path: &Path) -> usize {
    let ext = path
        .extension()
        .and_then(|s| s.to_str())
        .unwrap_or_default();
    [
        "html", "htm", "md", "pdf", "docx", "xlsx", "pptx", "csv", "txt", "png", "jpg", "jpeg",
        "svg",
    ]
    .iter()
    .position(|candidate| ext.eq_ignore_ascii_case(candidate))
    .unwrap_or(100)
}

type File<'a> = (&'a ArtifactManifestRecord, &'a ArtifactEntryRecord);

fn latest(manifests: &[ArtifactManifestRecord]) -> Vec<File<'_>> {
    let mut paths = BTreeMap::new();
    // Within a manifest, repeated writes reuse the same entry id and creation
    // time. Use the last update, including tombstones, before inspecting disk.
    for manifest in manifests {
        for entry in &manifest.entries {
            let key = Path::new(&entry.canonical_path);
            let time = (
                zk_db::time::parse_rfc3339_millis(&entry.updated_at),
                entry.operation == "deleted",
            );
            let slot = paths.entry(key).or_insert((time, manifest, entry));
            if time >= slot.0 {
                *slot = (time, manifest, entry);
            }
        }
    }
    let mut files = paths
        .into_values()
        .map(|(_, m, e)| (m, e))
        .collect::<Vec<_>>();
    files.sort_by_key(|(_, e)| {
        (
            e.state != "integrity_verified",
            priority(Path::new(&e.canonical_path)),
        )
    });
    files
}

fn inspect(entry: &ArtifactEntryRecord, budget: &mut Inspection) -> Result<(), &'static str> {
    let path = Path::new(&entry.canonical_path);
    let digest = entry.sealed_hash.as_deref().ok_or("ARTIFACT_NOT_SEALED")?;
    let (observed, size) = hash_file_bounded(path, budget.deadline, &mut budget.remaining)
        .map_err(|_| "ARTIFACT_RECHECK_INCOMPLETE")?;
    if entry.file_size != Some(size) || observed != digest {
        return Err("ARTIFACT_CONTENT_CHANGED");
    }
    Ok(())
}

fn unavailable_state(root: &Path, path: &Path, deleted: bool) -> Option<&'static str> {
    if deleted {
        if deleted_bound_path_integrity(root, path).is_ok() {
            Some("deleted")
        } else {
            Some("deletion_unconfirmed")
        }
    } else if let Err(error) = zk_tools::safe_file::open_bound_regular(path) {
        Some(if error.kind() == std::io::ErrorKind::NotFound {
            "missing"
        } else {
            "unavailable"
        })
    } else {
        None
    }
}

pub(super) fn delivery_view(
    manifests: &[ArtifactManifestRecord],
    budget: &mut Inspection,
    historical: bool,
) -> Value {
    let mut files = Vec::new();
    let mut unavailable = Vec::new();
    let mut stale = false;
    for (manifest, entry) in latest(manifests) {
        let path = Path::new(&entry.canonical_path);
        let root = Path::new(&manifest.workspace_root);
        if !root.is_absolute() || !path.starts_with(root) || path == root {
            stale = true;
            continue;
        }
        if Instant::now() >= budget.deadline {
            stale = true;
            break;
        }
        if let Some(state) = unavailable_state(root, path, entry.operation == "deleted") {
            stale |= state != "deleted";
            if !historical {
                unavailable.push(json!({
                    "relativePath": path.strip_prefix(root).expect("checked prefix"),
                    "state": state,
                }));
            }
            continue;
        }
        let issue = inspect(entry, budget).err();
        stale |= issue.is_some();
        // Recreated or overwritten files must never stand in for a previous output.
        if historical && issue.is_some() {
            continue;
        }
        let verified = entry.state == "integrity_verified" && issue.is_none();
        files.push(json!({
            "manifestId": manifest.manifest_id,
            "workspaceRoot": manifest.workspace_root,
            "id": entry.artifact_id,
            "filePath": entry.canonical_path,
            "relativePath": path.strip_prefix(root).expect("checked prefix"),
            "operation": entry.operation,
            "state": if issue.is_some() {"stale"} else {entry.state.as_str()},
            "fileSize": entry.file_size,
            "verified": verified,
            "mismatchDetail": issue.or(entry.failure_code.as_deref()),
            "primary": false,
        }));
    }
    files.sort_by_key(|f| {
        (
            !f["verified"].as_bool().unwrap_or(false),
            f["state"] == "stale",
            priority(Path::new(f["filePath"].as_str().unwrap_or_default())),
        )
    });
    if let Some(first) = files.first_mut().filter(|v| v["state"] != "stale") {
        first["primary"] = Value::Bool(true);
    }
    let primary = files
        .first()
        .filter(|v| v["primary"] == true)
        .and_then(|file| file["filePath"].as_str());
    let manifest_views = manifests
        .iter()
        .map(|manifest| json!({
            "id": manifest.manifest_id,
            "runId": manifest.run_id,
            "sessionId": manifest.session_id,
            "workspaceRoot": manifest.workspace_root,
            "status": manifest.state,
            "createdAt": manifest.created_at,
            "updatedAt": manifest.updated_at,
            "totalFiles": manifest.entries.len(),
            "verifiedFiles": manifest.entries.iter().filter(|entry| entry.state == "integrity_verified").count(),
            "failedFiles": manifest.entries.iter().filter(|entry| entry.state == "failed").count(),
            "entries": manifest.entries.iter().map(|entry| json!({
                "id": entry.artifact_id,
                "filePath": entry.canonical_path,
                "operation": entry.operation,
                "state": entry.state,
                "fileSize": entry.file_size,
                "verified": entry.state == "integrity_verified",
                "mismatchDetail": entry.failure_code,
            })).collect::<Vec<_>>(),
        }))
        .collect::<Vec<_>>();
    json!({
        "manifests": manifest_views,
        "stale": stale,
        "totalFiles": files.len(),
        "primaryArtifactPath": primary,
        "files": files,
        "unavailable": unavailable,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use sha2::{Digest, Sha256};

    fn entry(root: &Path, name: &str) -> ArtifactEntryRecord {
        let path = root.join(name);
        std::fs::write(&path, b"abc").unwrap();
        let hash = format!("{:x}", Sha256::digest(b"abc"));
        ArtifactEntryRecord {
            artifact_id: name.into(),
            tool_use_id: name.into(),
            producer_invocation_id: None,
            canonical_path: path.to_string_lossy().into_owned(),
            operation: "created".into(),
            state: "integrity_verified".into(),
            sealed_hash: Some(hash.clone()),
            actual_hash: Some(hash),
            file_size: Some(3),
            required_validator_id: None,
            validator_result: None,
            failure_code: None,
            created_at: "2026-12-12T10:00:00Z".into(),
            updated_at: "2026-12-12T10:00:00Z".into(),
        }
    }

    #[test]
    fn selects_current_html_then_honors_changes_budget_tombstones_and_symlinks() {
        let root = std::env::temp_dir()
            .canonicalize()
            .unwrap()
            .join(uuid::Uuid::new_v4().to_string());
        std::fs::create_dir(&root).unwrap();
        let html = entry(&root, "z.html");
        let mut manifest = ArtifactManifestRecord {
            manifest_id: "m".into(),
            run_id: "r".into(),
            session_id: "s".into(),
            workspace_root: root.to_string_lossy().into_owned(),
            state: "verified".into(),
            created_at: html.created_at.clone(),
            updated_at: html.updated_at.clone(),
            entries: vec![entry(&root, "a.txt"), html.clone(), html.clone()],
        };
        let inspect = |m: &ArtifactManifestRecord| {
            delivery_view(std::slice::from_ref(m), &mut Inspection::new(), false)
        };
        let view = inspect(&manifest);
        assert_eq!(view["totalFiles"], 2);
        assert_eq!(view["files"][0]["relativePath"], "z.html");
        assert_eq!(view["primaryArtifactPath"], html.canonical_path);

        let mut exhausted = Inspection::new();
        exhausted.remaining = 2;
        let old = delivery_view(std::slice::from_ref(&manifest), &mut exhausted, true);
        assert_eq!(old["totalFiles"], 0);
        assert_eq!(old["stale"], true);

        std::fs::write(&html.canonical_path, b"xyz").unwrap();
        let view = inspect(&manifest);
        assert_eq!(view["files"][0]["relativePath"], "a.txt");
        assert_eq!(
            view["files"][1]["mismatchDetail"],
            "ARTIFACT_CONTENT_CHANGED"
        );
        std::fs::remove_file(&html.canonical_path).unwrap();
        assert_eq!(inspect(&manifest)["unavailable"][0]["state"], "missing");
        std::os::unix::fs::symlink(root.join("a.txt"), &html.canonical_path).unwrap();
        let view = inspect(&manifest);
        assert_eq!(view["totalFiles"], 1);
        assert_eq!(view["stale"], true);
        assert_eq!(view["unavailable"][0]["state"], "unavailable");
        std::fs::remove_file(&html.canonical_path).unwrap();
        manifest.entries.insert(
            0,
            ArtifactEntryRecord {
                operation: "deleted".into(),
                updated_at: "2026-12-12T10:00:01Z".into(),
                ..html
            },
        );
        let view = inspect(&manifest);
        assert_eq!(view["totalFiles"], 1);
        assert_eq!(view["unavailable"][0]["state"], "deleted");
        assert_eq!(view["stale"], false);
        std::fs::remove_dir_all(root).unwrap();
    }
}
