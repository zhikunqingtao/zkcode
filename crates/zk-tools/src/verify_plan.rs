//! `VerifyPlanExecution` 工具——验证计划模式下的任务执行结果（Batch 7）。
//!
//! 语义来源（旧仓库只读）：`VerifyPlanExecutionTool.java`（277L）。
//! 四种验证类型：`file_exists` / `content_matches` / `test_passes` / `command_succeeds`。
//!
//! # 有意差异
//!
//! - 使用受控进程执行 argv，沿用资源登记、取消、进程组回收与有界输出。
//! - 计划和任务 ID 只作调用方提供的核对标签。实际归属由执行器指定。
//! - 仅执行显式 command，避免把预期结果文本解释为程序。
//! - 命令解析器（`parseSimpleCommand`）逐字对齐：拒绝管道 `|`、重定向
//!   `>`/`<`、分号 `;`、`&&`、`||`、`$(`、反引号。

use std::fmt::Write as _;
use std::time::Duration;

use futures::future::BoxFuture;
use serde_json::{Value, json};

use crate::input::{failure, optional_str, required_str, resolve_path};
use crate::process::{self, ProcessOutcome};
use crate::tool::{Tool, ToolContext, ToolOutput};

/// 命令执行超时（对照旧 `COMMAND_TIMEOUT_SECONDS = 60`）。
const COMMAND_TIMEOUT: Duration = Duration::from_mins(1);

/// 输出截断上限（对照旧 `MAX_OUTPUT_LENGTH = 10_000`）。
const MAX_OUTPUT_LENGTH: usize = 10_000;

/// `VerifyPlanExecution` 工具。
#[derive(Clone, Copy, Debug, Default)]
pub struct VerifyPlanExecutionTool;

impl Tool for VerifyPlanExecutionTool {
    fn name(&self) -> &'static str {
        "VerifyPlanExecution"
    }

    fn description(&self) -> &'static str {
        "验证计划模式下的任务执行结果是否符合预期"
    }

    fn parameters(&self) -> Value {
        json!({
            "type": "object",
            "required": ["verification_type"],
            "properties": {
                "plan_id": {"type":"string","maxLength":128,"description":"可选计划标签"},
                "task_id": {"type":"string","maxLength":128,"description":"可选任务标签"},
                "verification_type": {
                    "type": "string",
                    "enum": ["file_exists","content_matches","test_passes","command_succeeds"]
                },
                "expected_outcome": {
                    "type": "string",
                    "description": "预期结果"
                },
                "file_path": {
                    "type": "string",
                    "description": "工作区内的普通文件路径，供 file_exists 和 content_matches 使用"
                },
                "command": {
                    "type": "string",
                    "description": "要执行的命令（test_passes/command_succeeds 时使用）"
                },
                "content_pattern": {
                    "type": "string",
                    "description": "非空文字片段，按原文匹配。省略时使用 expected_outcome"
                }
            }
        })
    }

    fn execute(&self, input: Value, ctx: ToolContext) -> BoxFuture<'_, ToolOutput> {
        Box::pin(async move { run(input, ctx).await })
    }
}

async fn run(input: Value, ctx: ToolContext) -> ToolOutput {
    let verification_type = match required_str(&input, "verification_type") {
        Ok(v) => v,
        Err(e) => return e,
    };

    for key in ["plan_id", "task_id"] {
        if input.get(key).is_some()
            && optional_str(&input, key)
                .is_none_or(|id| id.chars().count() > 128 || id.chars().any(char::is_control))
        {
            return failure("PLAN_LABEL_INVALID", format!("Invalid {key}"));
        }
    }
    let mut output = match verification_type {
        "file_exists" => verify_file_exists(&input, &ctx).await,
        "content_matches" => verify_content_match(&input, &ctx).await,
        "test_passes" | "command_succeeds" => verify_command_execution(&input, &ctx).await,
        other => {
            return failure(
                "PLAN_VERIFICATION_TYPE_UNSUPPORTED",
                format!("Unknown verification type: {other}"),
            );
        }
    };
    let receipt = &mut output.metadata.get_or_insert_with(|| json!({}))["structuredResult"];
    receipt["verificationType"] = json!(verification_type);
    receipt["passed"] = json!(!output.is_error);
    for (key, label) in [("plan_id", "计划"), ("task_id", "任务")] {
        if let Some(id) = optional_str(&input, key) {
            receipt["requestedLabels"][key] = json!(id);
            let _ = write!(output.content, "\n{label}标签 {id}");
        }
    }
    output
}

async fn verification_path(raw: &str, ctx: &ToolContext) -> Result<std::path::PathBuf, ToolOutput> {
    let workspace = tokio::fs::canonicalize(ctx.working_dir())
        .await
        .map_err(|_| failure("PLAN_WORKSPACE_MISSING", "Workspace unavailable"))?;
    let requested = resolve_path(raw, ctx);
    let relative = requested
        .strip_prefix(ctx.working_dir())
        .or_else(|_| requested.strip_prefix(&workspace))
        .map_err(|_| failure("PLAN_FILE_MISSING", "File unavailable"))?;
    if !crate::safe_file::searchable_relative_file(relative) {
        return Err(failure("PLAN_FILE_PROTECTED", "Protected workspace path"));
    }
    let path = tokio::fs::canonicalize(requested)
        .await
        .map_err(|_| failure("PLAN_FILE_MISSING", "File unavailable"))?;
    if !path.starts_with(&workspace) {
        return Err(failure(
            "PLAN_FILE_OUTSIDE_WORKSPACE",
            "File must be in the workspace",
        ));
    }
    let relative = path.strip_prefix(&workspace).expect("checked above");
    if !crate::safe_file::searchable_relative_file(relative) {
        return Err(failure("PLAN_FILE_PROTECTED", "Protected workspace path"));
    }
    Ok(path)
}

async fn verify_file_exists(input: &Value, ctx: &ToolContext) -> ToolOutput {
    let Some(file_path) =
        optional_str(input, "file_path").or_else(|| optional_str(input, "expected_outcome"))
    else {
        return failure("PLAN_FILE_MISSING", "File path not specified");
    };
    let path = match verification_path(file_path, ctx).await {
        Ok(path) => path,
        Err(failure) => return failure,
    };
    if tokio::task::spawn_blocking(move || crate::safe_file::open_bound_regular(&path).is_ok())
        .await
        .unwrap_or(false)
    {
        ToolOutput::ok("验证通过: 文件存在")
    } else {
        failure("PLAN_FILE_MISSING", "Expected a regular file")
    }
}

async fn verify_content_match(input: &Value, ctx: &ToolContext) -> ToolOutput {
    let Some(file_path) = optional_str(input, "file_path") else {
        return failure("PLAN_FILE_MISSING", "File path not specified");
    };
    let field = if input.get("content_pattern").is_some() {
        "content_pattern"
    } else {
        "expected_outcome"
    };
    let Some(expected) = optional_str(input, field) else {
        return failure("PLAN_CONTENT_REQUIRED", "A non-empty literal is required");
    };
    let path = match verification_path(file_path, ctx).await {
        Ok(path) => path,
        Err(failure) => return failure,
    };
    let content = tokio::task::spawn_blocking(move || {
        use std::io::Read;
        const LIMIT: u64 = 10 * 1024 * 1024;
        let file = crate::safe_file::open_bound_regular(&path).map_err(|_| "File unavailable")?;
        let mut bytes = Vec::new();
        file.take(LIMIT + 1)
            .read_to_end(&mut bytes)
            .map_err(|_| "Cannot read file")?;
        if bytes.len() as u64 > LIMIT {
            return Err("Content check limited to 10 MiB");
        }
        let decoded = crate::text_encoding::decode(&bytes, None)?;
        if decoded.fallback {
            return Err("Cannot determine text encoding");
        }
        Ok(decoded.text)
    })
    .await;
    let content = match content {
        Ok(Ok(text)) => text,
        Ok(Err(message)) => return failure("PLAN_VERIFICATION_EXECUTION_ERROR", message),
        Err(_) => {
            return failure(
                "PLAN_VERIFICATION_EXECUTION_ERROR",
                "Content check interrupted",
            );
        }
    };

    if content.contains(expected) {
        ToolOutput::ok("验证通过: 内容匹配")
    } else {
        failure(
            "PLAN_CONTENT_MISMATCH",
            "Content does not match expected outcome",
        )
    }
}

async fn verify_command_execution(input: &Value, ctx: &ToolContext) -> ToolOutput {
    let Some(command) = optional_str(input, "command") else {
        return failure("PLAN_VERIFICATION_FAILED", "No command specified");
    };

    let Some(argv) = parse_simple_command(command) else {
        return failure(
            "PLAN_VERIFICATION_COMMAND_REJECTED",
            format!(
                "Command contains unsupported shell features (pipes, redirects, semicolons, etc.): {command}"
            ),
        );
    };

    if ctx.cancel.is_cancelled() {
        return failure("PLAN_VERIFICATION_CANCELLED", "Cancelled before execution");
    }
    match process::run_program(
        &argv[0],
        &argv[1..],
        ctx.working_dir(),
        COMMAND_TIMEOUT,
        ctx,
    )
    .await
    {
        Err(e) => failure(
            "PLAN_VERIFICATION_EXECUTION_ERROR",
            format!("Execution error: {e}"),
        ),
        Ok(outcome) => command_result(outcome),
    }
}

fn command_result(outcome: ProcessOutcome) -> ToolOutput {
    let mut combined = outcome.stdout;
    if !combined.is_empty() && !outcome.stderr.is_empty() {
        combined.push('\n');
    }
    combined.push_str(&outcome.stderr);
    let (preview, clipped) = process::preview(combined, MAX_OUTPUT_LENGTH);
    let mut output = if !outcome.termination_confirmed {
        failure(
            "PLAN_TERMINATION_UNCONFIRMED",
            "Process cleanup unconfirmed",
        )
    } else if outcome.cancelled {
        failure("PLAN_VERIFICATION_CANCELLED", "Verification was cancelled")
    } else if outcome.timed_out {
        failure(
            "PLAN_VERIFICATION_TIMEOUT",
            format!("Command timed out after {}s", COMMAND_TIMEOUT.as_secs()),
        )
    } else if outcome.exit_code != 0 {
        failure(
            "PLAN_VERIFICATION_FAILED",
            format!("Command exited with code {}", outcome.exit_code),
        )
    } else {
        ToolOutput::ok("验证通过: 命令执行成功")
    };
    if !preview.is_empty() {
        output.content.push('\n');
        output.content.push_str(&preview);
    }
    output.metadata = Some(json!({"structuredResult":{
        "exitCode":outcome.exit_code,
        "timedOut":outcome.timed_out,
        "cancelled":outcome.cancelled,
        "terminationConfirmed":outcome.termination_confirmed,
        "truncated":clipped || outcome.truncated,
        "retryability":"NEVER",
        "effectState":if output.is_error {"UNKNOWN"} else {"confirmed"},
    }}));
    output
}

/// 将命令字符串解析为 argv 列表。
///
/// 支持：空格分割、单引号/双引号。
/// 拒绝（返回 `None`）：管道 `|`、分号 `;`、`&&`、`||`、反引号、`$(`、`>`、`<`。
fn parse_simple_command(command: &str) -> Option<Vec<String>> {
    if command.trim().is_empty() {
        return None;
    }
    // 快速检测不安全 shell 元字符。
    for ch in command.chars() {
        if matches!(ch, '|' | ';' | '`' | '<' | '>') {
            return None;
        }
    }
    if command.contains("$(") || command.contains("&&") || command.contains("||") {
        return None;
    }

    let mut argv: Vec<String> = Vec::new();
    let mut current = String::new();
    let mut in_single = false;
    let mut in_double = false;
    let mut chars = command.chars().peekable();
    let mut started = false;

    while let Some(c) = chars.next() {
        if in_single {
            if c == '\'' {
                in_single = false;
            } else {
                current.push(c);
            }
        } else if in_double {
            if c == '"' {
                in_double = false;
            } else if c == '\\' {
                if let Some(&next) = chars.peek() {
                    if matches!(next, '"' | '\\' | '$' | '`') {
                        current.push(next);
                        chars.next();
                    } else {
                        current.push(c);
                    }
                } else {
                    current.push(c);
                }
            } else {
                current.push(c);
            }
        } else if c == '\'' {
            in_single = true;
            started = true;
        } else if c == '"' {
            in_double = true;
            started = true;
        } else if c == '\\' {
            current.push(chars.next()?);
        } else if c.is_whitespace() {
            if started || !current.is_empty() {
                argv.push(std::mem::take(&mut current));
                started = false;
            }
        } else {
            current.push(c);
        }
    }

    if in_single || in_double {
        return None;
    }
    if started || !current.is_empty() {
        argv.push(current);
    }
    argv.first()
        .is_some_and(|program| !program.is_empty())
        .then_some(argv)
}

#[cfg(test)]
mod tests {
    use serde_json::json;
    use tokio::sync::mpsc;
    use tokio_util::sync::CancellationToken;

    use super::*;

    fn ctx() -> ToolContext {
        let (tx, _rx) = mpsc::unbounded_channel();
        ToolContext::new(CancellationToken::new(), tx).with_working_dir(std::env::temp_dir())
    }

    #[tokio::test]
    async fn file_exists_passes() {
        let dir = std::env::temp_dir().join(format!("zk-verify-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir(&dir).expect("dir");
        let path = dir.join("exists.txt");
        std::fs::write(&path, "content").expect("write");
        let tool = VerifyPlanExecutionTool;
        let output = tool
            .execute(
                json!({
                    "verification_type": "file_exists",
                    "file_path": path.to_str().unwrap()
                }),
                ctx(),
            )
            .await;
        assert!(!output.is_error);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[tokio::test]
    async fn file_exists_fails() {
        let tool = VerifyPlanExecutionTool;
        let output = tool
            .execute(
                json!({
                    "verification_type": "file_exists",
                    "file_path": "/nope/zk-missing.txt"
                }),
                ctx(),
            )
            .await;
        assert!(output.is_error);
        assert!(output.content.contains("PLAN_FILE_MISSING"));
    }

    #[tokio::test]
    async fn content_matches_passes() {
        let dir = std::env::temp_dir().join(format!("zk-verify-content-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir(&dir).expect("dir");
        let path = dir.join("match.txt");
        std::fs::write(&path, "hello world\nfoo bar\n").expect("write");
        let tool = VerifyPlanExecutionTool;
        let output = tool
            .execute(
                json!({
                    "verification_type": "content_matches",
                    "file_path": path.to_str().unwrap(),
                    "expected_outcome": "foo bar"
                }),
                ctx(),
            )
            .await;
        assert!(!output.is_error);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[tokio::test]
    async fn patterns_are_literal_and_cannot_pass_by_accident() {
        let dir = std::env::temp_dir().join(format!("zk-plan-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir(&dir).unwrap();
        std::fs::write(dir.join("file"), "a.b 中文").unwrap();
        for (value, passed) in [
            (json!("中文"), true),
            (json!("a.b"), true),
            (json!("a.*"), false),
            (json!("missing"), false),
            (json!(""), false),
            (json!(null), false),
        ] {
            let result = VerifyPlanExecutionTool
                .execute(
                    json!({"verification_type":"content_matches","plan_id":"plan-A","task_id":"t-5",
                       "file_path":"file", "content_pattern":value,"expected_outcome":"中文"}),
                    ctx().with_working_dir(&dir),
                )
                .await;
            assert_eq!(!result.is_error, passed);
            let receipt = &result.metadata.unwrap()["structuredResult"];
            assert_eq!(receipt["passed"], passed);
            assert_eq!(receipt["requestedLabels"]["task_id"], "t-5");
        }
        for input in [
            json!({"verification_type":"content_matches","file_path":"file"}),
            json!({"verification_type":"file_exists","file_path":"."}),
            json!({"verification_type":"file_exists","file_path":"file","task_id":"bad\nlabel"}),
            json!({"verification_type":"content_matches","file_path":"/etc/hosts","content_pattern":"localhost"}),
        ] {
            let result = VerifyPlanExecutionTool
                .execute(input, ctx().with_working_dir(&dir))
                .await;
            assert!(result.is_error);
        }
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn command_receipt_keeps_unicode_tail_and_never_promotes_unknown_termination() {
        let output = command_result(ProcessOutcome {
            stdout: "中文".repeat(MAX_OUTPUT_LENGTH),
            stderr: "错误详情".into(),
            exit_code: 0,
            cancelled: false,
            timed_out: false,
            termination_confirmed: false,
            truncated: false,
        });
        assert!(output.is_error);
        assert!(output.content.ends_with("错误详情"));
        let receipt = &output.metadata.unwrap()["structuredResult"];
        assert_eq!(receipt["truncated"], true);
        assert_eq!(receipt["terminationConfirmed"], false);
    }

    #[tokio::test]
    async fn expectations_are_never_executable() {
        for kind in ["test_passes", "command_succeeds"] {
            let result = VerifyPlanExecutionTool
                .execute(
                    json!({"verification_type":kind, "expected_outcome":"echo success"}),
                    ctx(),
                )
                .await;
            assert!(result.is_error && result.content.contains("No command specified"));
        }
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn existence_and_content_checks_reject_protected_aliases() {
        let dir = std::env::temp_dir().join(format!("zk-plan-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(dir.join(".ssh")).unwrap();
        let protected = dir.join(".ssh").join("example");
        std::fs::write(&protected, "example").unwrap();
        std::os::unix::fs::symlink(&protected, dir.join("alias")).unwrap();
        for kind in ["file_exists", "content_matches"] {
            let result = VerifyPlanExecutionTool.execute(
                json!({"verification_type":kind, "file_path":"alias", "content_pattern":"example"}),
                ctx().with_working_dir(&dir),
            ).await;
            assert!(result.is_error && result.content.contains("PLAN_FILE_PROTECTED"));
        }
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[tokio::test]
    async fn managed_commands_require_runtime_owner_and_honor_cancellation() {
        let input = json!({"verification_type":"test_passes","command":"echo hello"});
        let result = VerifyPlanExecutionTool
            .execute(input.clone(), ctx().with_run_id("owned"))
            .await;
        assert!(
            result
                .content
                .contains("EXECUTION_TASK_SUPERVISOR_REQUIRED")
        );
        let cancelled = ctx();
        cancelled.cancel.cancel();
        let result = VerifyPlanExecutionTool.execute(input, cancelled).await;
        assert!(result.content.contains("PLAN_VERIFICATION_CANCELLED"));
        let failed = VerifyPlanExecutionTool
            .execute(
                json!({"verification_type":"test_passes","command":"false"}),
                ctx(),
            )
            .await;
        assert!(failed.is_error);
        assert_eq!(failed.metadata.unwrap()["structuredResult"]["exitCode"], 1);
    }

    #[tokio::test]
    async fn command_succeeds_passes() {
        let tool = VerifyPlanExecutionTool;
        let output = tool
            .execute(
                json!({
                    "verification_type": "command_succeeds",
                    "command": "echo hello"
                }),
                ctx(),
            )
            .await;
        assert!(!output.is_error);
        assert!(output.content.contains("hello"));
    }

    #[tokio::test]
    async fn command_with_pipe_is_rejected() {
        let tool = VerifyPlanExecutionTool;
        let output = tool
            .execute(
                json!({
                    "verification_type": "command_succeeds",
                    "command": "echo hello | grep hello"
                }),
                ctx(),
            )
            .await;
        assert!(output.is_error);
        assert!(
            output
                .content
                .contains("PLAN_VERIFICATION_COMMAND_REJECTED")
        );
    }

    #[test]
    fn parse_simple_command_valid() {
        assert_eq!(
            parse_simple_command("cargo test --lib"),
            Some(vec!["cargo".into(), "test".into(), "--lib".into()])
        );
    }

    #[test]
    fn parse_simple_command_rejects_pipe() {
        assert!(parse_simple_command("echo a | cat").is_none());
    }

    #[test]
    fn parse_simple_command_rejects_redirect() {
        assert!(parse_simple_command("echo a > file").is_none());
    }

    #[test]
    fn parse_simple_command_rejects_and() {
        assert!(parse_simple_command("a && b").is_none());
    }

    #[test]
    fn parse_simple_command_quoted() {
        assert_eq!(
            parse_simple_command("printf '' ok \"\"").unwrap(),
            ["printf", "", "ok", ""]
        );
        assert!(parse_simple_command("echo \\").is_none());
        assert_eq!(
            parse_simple_command(r#"echo "hello world""#),
            Some(vec!["echo".into(), "hello world".into()])
        );
    }

    #[tokio::test]
    async fn unsupported_verification_type() {
        let tool = VerifyPlanExecutionTool;
        let output = tool
            .execute(
                json!({
                    "verification_type": "magic_check"
                }),
                ctx(),
            )
            .await;
        assert!(output.is_error);
        assert!(
            output
                .content
                .contains("PLAN_VERIFICATION_TYPE_UNSUPPORTED")
        );
    }
}
