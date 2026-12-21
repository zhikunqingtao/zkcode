//! Host-selected, optional integrations. No credential interpolation in
//! workspace files, dynamic server registrations, executable names or URLs.
use crate::{McpConfigScope, McpServerConfig};
use serde::Deserialize;
use std::fs::{self, OpenOptions};
use std::io::Read;
use std::os::unix::fs::{MetadataExt, OpenOptionsExt};
use std::path::{Path, PathBuf};

const GITHUB: &[&str] = &[
    "get_me",
    "get_file_contents",
    "search_code",
    "list_branches",
    "list_commits",
    "list_pull_requests",
    "pull_request_read",
];
const CONTEXT7: &[&str] = &["resolve-library-id", "query-docs"];
const CLOUD: &[&str] = &[
    "ECS_DescribeInstances",
    "ECS_DescribeRegions",
    "ECS_DescribeSecurityGroups",
    "OSS_ListBuckets",
    "OSS_ListObjects",
];

pub(crate) fn tool_allowed(server: &str, tool: &str) -> bool {
    match server {
        "github" => GITHUB.contains(&tool),
        "context7" => CONTEXT7.contains(&tool),
        "alibaba-cloud-ops" => CLOUD.contains(&tool),
        _ => true,
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct File {
    github: Option<GitHub>,
    context7: Option<Context7>,
    #[serde(rename = "alibaba-cloud-ops")]
    cloud: Option<Cloud>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct GitHub {
    executable: PathBuf,
    token: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Context7 {
    #[serde(rename = "apiKey")]
    key: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
struct Cloud {
    executable: PathBuf,
    access_key_id: String,
    access_key_secret: String,
    security_token: Option<String>,
}

fn binary(path: &Path) -> Result<String, &'static str> {
    let invalid = "MCP profile requires an absolute path to a trusted, executable file";
    if !path.is_absolute() {
        return Err(invalid);
    }
    let path = path.canonicalize().map_err(|_| invalid)?;
    let meta = fs::metadata(&path).map_err(|_| invalid)?;
    if !meta.is_file()
        || meta.mode() & 0o111 == 0
        || meta.mode() & 0o022 != 0
        || !(meta.uid() == 0 || meta.uid() == nix::unistd::geteuid().as_raw())
    {
        return Err(invalid);
    }
    path.into_os_string().into_string().map_err(|_| invalid)
}

fn secret(value: String) -> Result<String, &'static str> {
    if value.is_empty()
        || value.len() > 8192
        || !value.bytes().all(|b| b.is_ascii_graphic())
        || value.contains("${")
    {
        return Err("Invalid MCP profile credential");
    }
    Ok(value)
}

/// Load private profiles once at server startup. Errors never contain input
/// strings, paths, JSON field names supplied by the operator or credentials.
///
/// # Errors
/// Rejects malformed profiles, missing executables and public or linked files.
pub fn load(path: &Path) -> Result<Vec<McpServerConfig>, &'static str> {
    use nix::fcntl::OFlag;
    const MAX_BYTES: u64 = 64 * 1024;
    let invalid = "ZK_MCP_PROFILES_FILE must be an absolute path to a private regular file (owner only, max 64 KiB)";
    if !path.is_absolute() {
        return Err(invalid);
    }
    let file = OpenOptions::new()
        .read(true)
        .custom_flags((OFlag::O_NOFOLLOW | OFlag::O_NONBLOCK).bits())
        .open(path)
        .map_err(|_| invalid)?;
    let meta = file.metadata().map_err(|_| invalid)?;
    if !meta.is_file()
        || meta.uid() != nix::unistd::geteuid().as_raw()
        || meta.mode() & 0o077 != 0
        || meta.nlink() != 1
        || meta.len() > MAX_BYTES
    {
        return Err(invalid);
    }
    let mut bytes = Vec::new();
    file.take(MAX_BYTES + 1)
        .read_to_end(&mut bytes)
        .map_err(|_| invalid)?;
    if bytes.len() as u64 != meta.len() {
        return Err(invalid);
    }
    parse(&bytes)
}

fn parse(bytes: &[u8]) -> Result<Vec<McpServerConfig>, &'static str> {
    let file: File =
        serde_json::from_slice(bytes).map_err(|_| "Invalid MCP profiles JSON or unknown field")?;
    let mut profiles = Vec::new();
    if let Some(github) = file.github {
        let mut c =
            McpServerConfig::stdio("github", binary(&github.executable)?, vec!["stdio".into()]);
        c.env
            .insert("GITHUB_PERSONAL_ACCESS_TOKEN".into(), secret(github.token)?);
        c.env.insert("GITHUB_READ_ONLY".into(), "1".into());
        c.env.insert("GITHUB_LOCKDOWN_MODE".into(), "1".into());
        c.env.insert("GITHUB_TOOLS".into(), GITHUB.join(","));
        profiles.push(c);
    }
    if let Some(ctx) = file.context7 {
        let mut c = McpServerConfig::http("context7", "https://mcp.context7.com/mcp");
        c.headers.insert(
            "Authorization".into(),
            format!("Bearer {}", secret(ctx.key)?),
        );
        profiles.push(c);
    }
    if let Some(cloud) = file.cloud {
        let mut c = McpServerConfig::stdio(
            "alibaba-cloud-ops",
            binary(&cloud.executable)?,
            vec!["--visible-tools".into(), CLOUD.join(",")],
        );
        c.env.insert(
            "ALIBABA_CLOUD_ACCESS_KEY_ID".into(),
            secret(cloud.access_key_id)?,
        );
        c.env.insert(
            "ALIBABA_CLOUD_ACCESS_KEY_SECRET".into(),
            secret(cloud.access_key_secret)?,
        );
        if let Some(token) = cloud.security_token {
            c.env
                .insert("ALIBABA_CLOUD_SECURITY_TOKEN".into(), secret(token)?);
        }
        profiles.push(c);
    }
    for c in &mut profiles {
        c.scope = McpConfigScope::User;
    }
    Ok(profiles)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::fs::{PermissionsExt, symlink};

    #[test]
    fn each_adapter_has_only_its_own_inputs_and_tool_names() {
        let configs=parse(br#"{
            "github":{"executable":"/bin/sh","token":"test-only-gh"},
            "context7":{"apiKey":"test-only-ctx"},
            "alibaba-cloud-ops":{"executable":"/bin/sh","accessKeyId":"test-only-id","accessKeySecret":"test-only-cloud","securityToken":"test-only-sts"}
        }"#).unwrap();
        assert_eq!(configs.len(), 3);
        assert_eq!(configs[0].env.len(), 4);
        assert_eq!(configs[0].env["GITHUB_TOOLS"], GITHUB.join(","));
        assert_eq!(configs[0].env["GITHUB_READ_ONLY"], "1");
        assert_eq!(configs[0].env["GITHUB_LOCKDOWN_MODE"], "1");
        assert_eq!(configs[1].headers["Authorization"], "Bearer test-only-ctx");
        assert_eq!(configs[2].env.len(), 3);
        assert_eq!(configs[2].args[1], CLOUD.join(","));
        assert!(!format!("{configs:?}").contains("test-only-"));
        for config in configs {
            assert!(!tool_allowed(&config.name, "unknown"));
        }
        assert!(tool_allowed("github", "get_me"));
        assert!(!tool_allowed("github", "get_me_extra"));
        assert!(tool_allowed("context7", "query-docs"));
        assert!(tool_allowed("alibaba-cloud-ops", "OSS_ListObjects"));
        assert!(tool_allowed("custom", "user_tool"));
    }

    #[test]
    fn no_override_or_substitution_and_no_input_in_errors() {
        for body in [
            r#"{"context7":{"apiKey":"test-only","url":"https://example.invalid"}}"#,
            r#"{"context7":{"apiKey":"${test-only}"}}"#,
            r#"{"github":{"token":"test-only","executable":"./bin"}}"#,
            r#"{"context7":{"apiKey":"test-only\r\nsecond"}}"#,
            r#"{"test-only":{}}"#,
        ] {
            assert!(!parse(body.as_bytes()).unwrap_err().contains("test-only"));
        }
    }

    #[test]
    fn profiles_require_a_private_regular_file() {
        let path = std::env::temp_dir().join(format!("zk-profiles-{}", uuid::Uuid::new_v4()));
        let link = path.with_extension("link");
        fs::write(&path, br#"{"context7":{"apiKey":"test-only"}}"#).unwrap();
        fs::set_permissions(&path, fs::Permissions::from_mode(0o644)).unwrap();
        assert!(load(&path).is_err());
        fs::set_permissions(&path, fs::Permissions::from_mode(0o600)).unwrap();
        assert_eq!(load(&path).unwrap().len(), 1);
        symlink(&path, &link).unwrap();
        assert!(load(&link).is_err());
        fs::remove_file(link).unwrap();
        fs::remove_file(path).unwrap();
    }
}
