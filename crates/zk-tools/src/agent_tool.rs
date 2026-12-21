//! AgentTool——子代理系统核心工具，对照旧 `AgentTool.java`（271L）。
//!
//! 创建子代理执行独立任务。子代理继承父代理权限，但工具集受限
//! （禁止 Agent/Task 工具防止递归）。
//!
//! # 依赖方向
//!
//! zk-tools 不依赖 zk-engine。经 [`AgentToolBackend`] 端口反转注入：
//! 具体实现（桥接到 `SubAgentExecutor`）落 zk-server 组合根。

use std::collections::BTreeSet;
use std::path::{Path, PathBuf};
use std::time::Duration;

use crate::input::optional_str;
use crate::task_runtime_v4_generated::{
    AGENT_ALLOWED_FIELDS, AGENT_ISOLATION_DEFAULT, AGENT_ISOLATION_VALUES, AGENT_LEGACY_FIELDS,
    AGENT_SUBAGENT_TYPE_VALUES, AGENT_WAIT_MODE_DEFAULT, AGENT_WAIT_MODE_VALUES,
    agent_input_schema,
};
use crate::task_tools::{
    TaskPortError, TaskSnapshot, optional_v4_string, required_v4_string, v4_failure,
    validate_v4_fields,
};
use crate::tool::{Tool, ToolContext, ToolOutput};
use futures::future::BoxFuture;
use serde_json::{Value, json};
use tokio_util::sync::CancellationToken;

/// An exact set of files, fixed to the authorized physical workspace when the
/// parent delegates. No directory prefix, pattern or shell command is a grant.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SharedWriteScope {
    root: PathBuf,
    paths: BTreeSet<String>,
}

impl SharedWriteScope {
    async fn parse(input: &Value, workspace: &Path) -> Result<Option<Self>, ToolOutput> {
        let Some(value) = input.get("writePaths") else {
            return Ok(None);
        };
        let invalid = || {
            v4_failure(
                "INVALID_WRITE_PATHS",
                "sharedWorkspace requires 1–32 distinct, normalized, workspace-relative file names for writes",
            )
        };
        if input["isolation"] != "sharedWorkspace" {
            return Err(invalid());
        }
        let entries = value
            .as_array()
            .filter(|v| (1..=32).contains(&v.len()))
            .ok_or_else(invalid)?;
        let root = tokio::fs::canonicalize(workspace)
            .await
            .map_err(|_| invalid())?;
        let mut scope = Self {
            root,
            paths: BTreeSet::new(),
        };
        for entry in entries {
            let path = entry.as_str().ok_or_else(invalid)?;
            if path.contains(['\\', ':', '*', '?', '[', ']'])
                || path.chars().any(char::is_control)
                || path
                    .split('/')
                    .any(|part| matches!(part, "" | "." | "..") || part != part.trim())
                || !scope.paths.insert(path.to_owned())
                || !scope.permits(&scope.root.join(path)).await
            {
                return Err(invalid());
            }
        }
        Ok(Some(scope))
    }

    /// Paths shown in the child's instructions and durable policy.
    #[must_use]
    pub const fn paths(&self) -> &BTreeSet<String> {
        &self.paths
    }

    /// Check the path after hooks and again against the final admitted file
    /// while holding the workspace lease. Missing components allow new files.
    pub async fn permits(&self, requested: &Path) -> bool {
        let absolute = self.root.join(requested);
        let Ok(relative) = absolute.strip_prefix(&self.root) else {
            return false;
        };
        if !relative.to_str().is_some_and(|s| self.paths.contains(s))
            || tokio::fs::canonicalize(&self.root).await.as_ref().ok() != Some(&self.root)
        {
            return false;
        }
        let mut path = self.root.clone();
        for component in relative {
            path.push(component);
            match tokio::fs::symlink_metadata(&path).await {
                Ok(meta) if path != absolute && meta.is_dir() => {}
                Ok(meta) if path == absolute && meta.is_file() =>
                {
                    #[cfg(unix)]
                    if std::os::unix::fs::MetadataExt::nlink(&meta) != 1 {
                        return false;
                    }
                }
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => return true,
                _ => return false,
            }
        }
        true
    }
}

/// Complete parent invocation identity passed across the zk-tools/engine boundary.
/// No field is inferred from process-global state by the production backend.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AgentInvocation {
    /// Complete task prompt.
    pub prompt: String,
    /// Short task description retained by the task store for display.
    pub description: String,
    /// Requested child agent specialization.
    pub subagent_type: Option<String>,
    /// Optional model alias override.
    pub model_override: Option<String>,
    /// Isolation mode (`readOnly`, `worktree`, or gated `sharedWorkspace`).
    pub isolation: String,
    /// Explicit file-only write scope for a shared workspace.
    pub write_paths: Option<SharedWriteScope>,
    /// Whether the caller waits for a terminal result or receives a durable background handle.
    pub wait_mode: String,
    /// Authoritative parent session identifier.
    pub parent_session_id: String,
    /// Authoritative parent run identifier.
    pub parent_run_id: String,
    /// Authorized workspace inherited from the parent session.
    pub working_directory: PathBuf,
    /// Parent Agent tool-use identifier.
    pub tool_use_id: String,
    /// Optional caller policy that can only narrow the production child tool pool.
    pub allowed_tools: Option<BTreeSet<String>>,
}

/// 子代理执行后端端口（zk-tools 不依赖 zk-engine）。
///
/// zk-server 组合根装配具体实现：桥接到
/// `zk_engine::agent::SubAgentExecutor::execute_sync`。
pub trait AgentToolBackend: Send + Sync {
    /// 执行子代理。
    ///
    /// # 参数
    /// The invocation contains only the V4 contract: durable parent identity,
    /// `waitMode`, and fail-closed `isolation`. Legacy background flags are rejected
    /// before this port is called.
    ///
    /// # 返回
    /// A DB-authoritative task snapshot. Submission success always includes durable IDs.
    fn execute_agent(
        &self,
        invocation: AgentInvocation,
        cancel: CancellationToken,
    ) -> BoxFuture<'_, Result<TaskSnapshot, TaskPortError>>;
}

/// 子代理工具——创建子代理执行独立任务。
pub struct AgentTool {
    backend: std::sync::Arc<dyn AgentToolBackend>,
}

impl AgentTool {
    /// 构造工具（注入后端端口）。
    #[must_use]
    pub fn new(backend: std::sync::Arc<dyn AgentToolBackend>) -> Self {
        Self { backend }
    }
}

/// 子代理超时（30 分钟，对照旧 `getMaxExecutionTimeMs = 1_800_000L`）。
const AGENT_TOOL_TIMEOUT: Duration = Duration::from_mins(30);

impl Tool for AgentTool {
    fn stops_batch(&self, output: &ToolOutput) -> bool {
        crate::task_tools::failed_submission(output)
    }

    fn batch_mode(&self, input: &Value) -> crate::BatchMode {
        if self.is_read_only(input)
            || (input["isolation"] == "sharedWorkspace" && input["writePaths"].is_array())
        {
            crate::BatchMode::Task
        } else {
            crate::BatchMode::Serial
        }
    }

    fn name(&self) -> &'static str {
        "Agent"
    }

    fn description(&self) -> &'static str {
        "Submit one attached child Agent through the durable TaskRuntime. Both terminal and \
         background modes return taskId/runId values. Use waitMode=terminal when blocked on a \
         result. For background tasks, continue independent work and use TaskOutput with waitMs \
         when needed. Avoid Sleep and file polling. The default isolation is readOnly. \
         For authorized sharedWorkspace changes, list exact relative files in writePaths. \
         Only Edit/Write can modify these files. Never delegate command execution in this mode. \
         A timed-out child can return partial evidence: synthesize available \
         results with their limitations instead of automatically repeating the whole task."
    }

    fn parameters(&self) -> Value {
        agent_input_schema()
    }

    fn timeout(&self) -> Duration {
        AGENT_TOOL_TIMEOUT
    }

    fn timeout_policy(&self) -> crate::tool::ToolTimeoutPolicy {
        crate::tool::ToolTimeoutPolicy::TaskRuntime
    }

    fn uses_execution_slot(&self) -> bool {
        false
    }

    #[allow(clippy::too_many_lines)] // validates the complete public V4 Agent contract in one gate
    fn execute(&self, input: Value, ctx: ToolContext) -> BoxFuture<'_, ToolOutput> {
        let backend = std::sync::Arc::clone(&self.backend);
        Box::pin(async move {
            if let Err(error) =
                validate_v4_fields(&input, AGENT_ALLOWED_FIELDS, AGENT_LEGACY_FIELDS)
            {
                return error;
            }
            let prompt = match required_v4_string(&input, "prompt") {
                Ok(p) => p.to_owned(),
                Err(e) => return e,
            };
            let description = match optional_v4_string(&input, "description") {
                Ok(description) => description.unwrap_or("sub-agent task"),
                Err(error) => return error,
            };
            let subagent_type = match optional_v4_string(&input, "subagentType") {
                Ok(subagent_type) => subagent_type.map(String::from),
                Err(error) => return error,
            };
            if subagent_type
                .as_deref()
                .is_some_and(|agent_type| !AGENT_SUBAGENT_TYPE_VALUES.contains(&agent_type))
            {
                return v4_failure(
                    "INVALID_SUBAGENT_TYPE",
                    "subagentType is not supported by the V4 contract",
                );
            }
            let model = match optional_v4_string(&input, "model") {
                Ok(model) => model.map(String::from),
                Err(error) => return error,
            };
            let wait_mode = match optional_v4_string(&input, "waitMode") {
                Ok(wait_mode) => wait_mode.unwrap_or(AGENT_WAIT_MODE_DEFAULT).to_owned(),
                Err(error) => return error,
            };
            if !AGENT_WAIT_MODE_VALUES.contains(&wait_mode.as_str()) {
                return v4_failure("INVALID_WAIT_MODE", "expected terminal or background");
            }
            let isolation = match optional_v4_string(&input, "isolation") {
                Ok(isolation) => isolation.unwrap_or(AGENT_ISOLATION_DEFAULT).to_owned(),
                Err(error) => return error,
            };
            if !AGENT_ISOLATION_VALUES.contains(&isolation.as_str()) {
                return v4_failure(
                    "INVALID_ISOLATION",
                    "expected readOnly, worktree, or sharedWorkspace",
                );
            }
            let write_paths = match SharedWriteScope::parse(&input, ctx.working_dir()).await {
                Ok(paths) => paths,
                Err(error) => return error,
            };
            let Some(parent_session_id) = ctx.session_id().map(str::to_owned) else {
                return v4_failure("AGENT_CONTEXT_INCOMPLETE", "parent session id is required");
            };
            let Some(parent_run_id) = ctx.run_id().map(str::to_owned) else {
                return v4_failure("AGENT_CONTEXT_INCOMPLETE", "parent run id is required");
            };
            let Some(tool_use_id) = ctx.tool_use_id().map(str::to_owned) else {
                return v4_failure("AGENT_CONTEXT_INCOMPLETE", "tool use id is required");
            };

            // The child may only receive capabilities that were visible in the
            // exact, already-authorized parent directory snapshot for this tool
            // invocation.  An absent catalog is fail-closed rather than meaning
            // "all child defaults": production always injects the snapshot, and
            // direct/test callers must opt capabilities in explicitly.
            let allowed_tools = ctx
                .tool_catalog()
                .unwrap_or_default()
                .iter()
                .map(|spec| spec.name.clone())
                .collect::<BTreeSet<_>>();

            let can_read_more = allowed_tools.contains("TaskOutput");
            let background = wait_mode == "background";
            let invocation = AgentInvocation {
                prompt,
                description: description.to_owned(),
                subagent_type,
                model_override: model,
                isolation,
                write_paths,
                wait_mode,
                parent_session_id,
                parent_run_id,
                working_directory: ctx.working_dir().to_path_buf(),
                tool_use_id,
                allowed_tools: Some(allowed_tools),
            };

            match backend.execute_agent(invocation, ctx.cancel.clone()).await {
                Ok(mut snapshot) => {
                    // Keep the user-facing task description in the durable store,
                    // without echoing caller-authored instructions in the receipt.
                    if background {
                        snapshot.description = None;
                        // The next model boundary delivers the immutable result.
                        snapshot.output = None;
                        snapshot.error = None;
                        snapshot.workspace_changes = None;
                    }
                    // Background returns a submission receipt. Terminal waits
                    // report the child outcome, including any partial evidence.
                    let mut structured = snapshot.structured_result();
                    if snapshot.next_cursor.is_some() {
                        structured["taskOutputAvailable"] = serde_json::json!(can_read_more);
                    }
                    ToolOutput {
                        content: serde_json::to_string_pretty(&structured)
                            .unwrap_or_else(|_| "{}".to_owned()),
                        is_error: !background && snapshot.status != "succeeded",
                        metadata: Some(json!({"structuredResult": structured})),
                    }
                }
                Err(error) => error.into_output(),
            }
        })
    }

    fn is_destructive(&self, input: &Value) -> bool {
        optional_str(input, "isolation").unwrap_or(AGENT_ISOLATION_DEFAULT)
            != AGENT_ISOLATION_DEFAULT
    }

    fn is_read_only(&self, input: &Value) -> bool {
        !self.is_destructive(input)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Mutex;
    use tokio::sync::mpsc;

    fn task_snapshot(status: &str) -> TaskSnapshot {
        TaskSnapshot {
            task_type: "agent".into(),
            lifecycle: "attached".into(),
            task_id: "550e8400-e29b-41d4-a716-446655440000".into(),
            session_id: "internal-session".into(),
            parent_task_id: Some("root-task".into()),
            run_id: Some("550e8400-e29b-41d4-a716-446655440001".into()),
            status: status.into(),
            reason: None,
            description: Some("agent test".into()),
            output: None,
            display_output: None,
            error: None,
            result_version: Some(1),
            partial: false,
            result_ref: Some("result:550e8400-e29b-41d4-a716-446655440000:1".into()),
            next_cursor: None,
            cleanup_status: "confirmed".into(),
            usage_summary: json!({"complete": true}),
            workspace_changes: None,
            wait_expired: false,
            created_at: 0,
            child_count: 0,
        }
    }

    struct StubBackend(&'static str);
    impl AgentToolBackend for StubBackend {
        fn execute_agent(
            &self,
            invocation: AgentInvocation,
            _cancel: CancellationToken,
        ) -> BoxFuture<'_, Result<TaskSnapshot, TaskPortError>> {
            let mut task = task_snapshot(self.0);
            if invocation.prompt == "paged fixture" {
                task.next_cursor = Some("65536".into());
            }
            task.output = Some(format!("result for: {}", invocation.prompt));
            Box::pin(async move { Ok(task) })
        }
    }

    #[derive(Default)]
    struct RecordingBackend(Mutex<Option<AgentInvocation>>);

    impl AgentToolBackend for RecordingBackend {
        fn execute_agent(
            &self,
            invocation: AgentInvocation,
            _cancel: CancellationToken,
        ) -> BoxFuture<'_, Result<TaskSnapshot, TaskPortError>> {
            *self.0.lock().expect("invocation") = Some(invocation);
            Box::pin(async { Ok(task_snapshot("succeeded")) })
        }
    }

    fn ctx() -> ToolContext {
        let (tx, _rx) = mpsc::unbounded_channel();
        ToolContext::new(CancellationToken::new(), tx)
            .with_session_id("parent-session")
            .with_run_id("parent-run")
            .with_tool_use_id("tool-use-1")
            .with_working_dir("/tmp/zkcode-agent-tool")
    }

    #[tokio::test]
    async fn paging_is_distinct_from_partial_and_respects_parent_tool_availability() {
        let tool = AgentTool::new(std::sync::Arc::new(StubBackend("succeeded")));
        let out = tool
            .execute(
                json!({"prompt":"paged fixture","waitMode":"terminal"}),
                ctx(),
            )
            .await;
        assert!(!out.is_error);
        let result = &out.metadata.unwrap()["structuredResult"];
        assert_eq!(result["nextCursor"], "65536");
        assert_eq!(result["resultVersion"], 1);
        assert_eq!(result["truncated"], true);
        assert_eq!(result["partial"], false);
        assert_eq!(result["taskOutputAvailable"], false);
    }

    #[tokio::test]
    async fn shared_workspace_accepts_only_a_bounded_list_of_exact_files() {
        let dir = std::env::temp_dir();
        for value in [
            json!([]),
            json!(null),
            json!(["a", "a"]),
            json!(["a/../b"]),
            json!(["a//b"]),
            json!(["a/"]),
            json!(["./a"]),
            json!(["/tmp/b"]),
            json!(["a\\b"]),
            json!(["*"]),
            json!([1]),
            json!((0..33).map(|i| format!("file{i}")).collect::<Vec<_>>()),
        ] {
            let input = json!({"isolation":"sharedWorkspace", "writePaths":value});
            assert!(
                SharedWriteScope::parse(&input, &dir).await.is_err(),
                "{value}"
            );
        }
        for mode in ["readOnly", "worktree"] {
            let input = json!({"isolation":mode, "writePaths":["file"]});
            assert!(SharedWriteScope::parse(&input, &dir).await.is_err());
        }
        let input = json!({"isolation":"sharedWorkspace"});
        assert!(
            SharedWriteScope::parse(&input, &dir)
                .await
                .unwrap()
                .is_none()
        );
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn shared_workspace_rejects_links_created_after_delegation() {
        let root = std::env::temp_dir().join(format!("zk-scope-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir(&root).unwrap();
        let input = json!({"isolation":"sharedWorkspace", "writePaths":["a","dir/b","c"]});
        let scope = SharedWriteScope::parse(&input, &root)
            .await
            .unwrap()
            .unwrap();
        assert!(scope.permits(Path::new("dir/b")).await);
        assert!(!scope.permits(Path::new("dir/b/c")).await);
        assert!(!scope.permits(Path::new("b")).await);
        std::fs::write(root.join("other"), b"original").unwrap();
        std::os::unix::fs::symlink("other", root.join("a")).unwrap();
        std::os::unix::fs::symlink(".", root.join("dir")).unwrap();
        std::fs::hard_link(root.join("other"), root.join("c")).unwrap();
        for name in ["a", "dir/b", "c"] {
            assert!(!scope.permits(Path::new(name)).await, "{name}");
        }
        assert!(SharedWriteScope::parse(&input, &root).await.is_err());
        std::fs::remove_dir_all(root).unwrap();
    }

    #[tokio::test]
    async fn only_independent_agents_overlap_and_only_runtime_failure_stops_followups() {
        let tool = AgentTool::new(std::sync::Arc::new(StubBackend("succeeded")));
        assert_eq!(tool.batch_mode(&json!({})), crate::BatchMode::Task);
        assert_eq!(
            tool.batch_mode(&json!({"isolation":"sharedWorkspace", "writePaths":["a"]})),
            crate::BatchMode::Task
        );
        assert_eq!(
            tool.batch_mode(&json!({"isolation":"sharedWorkspace"})),
            crate::BatchMode::Serial
        );
        assert!(!tool.stops_batch(&v4_failure("INVALID_ISOLATION", "validation")));
        assert!(tool.stops_batch(
            &TaskPortError::new("AGENT_TASK_NEEDS_ATTENTION", "blocked", false).into_output()
        ));
        for (wait_mode, status, is_error) in [
            ("background", "queued", false),
            ("background", "running", false),
            ("terminal", "succeeded", false),
            ("terminal", "failed", true),
            ("terminal", "partial", true),
            ("terminal", "cancelled", true),
        ] {
            let tool = AgentTool::new(std::sync::Arc::new(StubBackend(status)));
            let output = tool
                .execute(json!({"prompt":"inspect","waitMode":wait_mode}), ctx())
                .await;
            assert_eq!(output.is_error, is_error, "{wait_mode} {status}");
            assert_eq!(tool.stops_batch(&output), is_error, "{wait_mode} {status}");
            assert_eq!(
                output.metadata.unwrap()["structuredResult"]["status"],
                status
            );
        }
    }

    #[tokio::test]
    async fn execute_success() {
        let tool = AgentTool::new(std::sync::Arc::new(StubBackend("succeeded")));
        let input = json!({"prompt": "do stuff"});
        let output = tool.execute(input, ctx()).await;
        assert!(!output.is_error);
        assert!(output.content.contains("result for: do stuff"));
    }

    #[tokio::test]
    async fn background_receipt_retains_task_identity_without_echoing_instructions() {
        let backend = std::sync::Arc::new(RecordingBackend::default());
        let tool = AgentTool::new(backend.clone());
        let output = tool
            .execute(
                json!({"waitMode":"background","prompt":"untrusted prompt","description":"agent test"}),
                ctx(),
            )
            .await;
        let receipt = &output.metadata.as_ref().unwrap()["structuredResult"];
        assert!(!output.is_error);
        assert_eq!(receipt["taskId"], task_snapshot("succeeded").task_id);
        assert!(receipt["description"].is_null());
        assert!(!output.content.contains("agent test"));
        assert!(!output.content.contains("untrusted prompt"));
        let invocation = backend.0.lock().unwrap().take().unwrap();
        assert_eq!(invocation.description, "agent test");
        assert_eq!(invocation.prompt, "untrusted prompt");
    }

    #[tokio::test]
    async fn child_capabilities_are_exactly_the_parent_directory_snapshot() {
        let backend = std::sync::Arc::new(RecordingBackend::default());
        let tool = AgentTool::new(backend.clone());
        let catalog = vec![
            crate::tool::ToolSpec {
                name: "Agent".to_owned(),
                description: String::new(),
                parameters: json!({}),
            },
            crate::tool::ToolSpec {
                name: "Grep".to_owned(),
                description: String::new(),
                parameters: json!({}),
            },
        ];
        let output = tool
            .execute(
                json!({"prompt": "inspect"}),
                ctx().with_tool_catalog(std::sync::Arc::new(catalog)),
            )
            .await;
        assert!(!output.is_error, "{}", output.content);
        let invocation = backend.0.lock().expect("invocation").clone().unwrap();
        assert_eq!(
            invocation.allowed_tools,
            Some(BTreeSet::from(["Agent".to_owned(), "Grep".to_owned()]))
        );

        let output = tool.execute(json!({"prompt": "inspect"}), ctx()).await;
        assert!(!output.is_error, "{}", output.content);
        assert_eq!(
            backend
                .0
                .lock()
                .expect("invocation")
                .as_ref()
                .unwrap()
                .allowed_tools,
            Some(BTreeSet::new()),
            "missing parent directory must fail closed"
        );
    }

    #[tokio::test]
    async fn execute_missing_prompt() {
        let tool = AgentTool::new(std::sync::Arc::new(StubBackend("succeeded")));
        let output = tool.execute(json!({}), ctx()).await;
        assert!(output.is_error);
        assert_eq!(
            output.metadata.expect("structured error")["structuredResult"]["code"],
            "MISSING_PARAMETER"
        );
    }

    #[tokio::test]
    async fn legacy_background_write_entry_is_rejected() {
        let tool = AgentTool::new(std::sync::Arc::new(StubBackend("succeeded")));
        for input in [
            json!({"prompt": "x", "run_in_background": true}),
            json!({"prompt": "x", "runInBackground": true}),
        ] {
            let output = tool.execute(input, ctx()).await;
            assert!(output.is_error);
            assert_eq!(
                output.metadata.expect("structured error")["structuredResult"]["code"],
                "LEGACY_ARGUMENT_UNSUPPORTED"
            );
        }
    }

    #[tokio::test]
    async fn execute_timeout() {
        struct TimeoutBackend;
        impl AgentToolBackend for TimeoutBackend {
            fn execute_agent(
                &self,
                _: AgentInvocation,
                _cancel: CancellationToken,
            ) -> BoxFuture<'_, Result<TaskSnapshot, TaskPortError>> {
                Box::pin(async { Err(TaskPortError::new("AGENT_TIMEOUT", "timed out", false)) })
            }
        }
        let tool = AgentTool::new(std::sync::Arc::new(TimeoutBackend));
        let output = tool.execute(json!({"prompt": "x"}), ctx()).await;
        assert!(output.is_error);
        assert!(output.content.contains("timed out"));
    }

    #[tokio::test]
    async fn incomplete_parent_context_fails_closed() {
        let tool = AgentTool::new(std::sync::Arc::new(StubBackend("succeeded")));
        let (tx, _rx) = mpsc::unbounded_channel();
        let output = tool
            .execute(
                json!({"prompt": "x"}),
                ToolContext::new(CancellationToken::new(), tx),
            )
            .await;
        assert!(output.is_error);
        assert_eq!(
            output.metadata.expect("structured error")["structuredResult"]["code"],
            "AGENT_CONTEXT_INCOMPLETE"
        );
    }

    #[test]
    fn name_and_description() {
        let tool = AgentTool::new(std::sync::Arc::new(StubBackend("succeeded")));
        assert_eq!(tool.name(), "Agent");
        assert!(!tool.description().is_empty());
    }

    #[test]
    fn parameters_has_prompt_required() {
        let tool = AgentTool::new(std::sync::Arc::new(StubBackend("succeeded")));
        let params = tool.parameters();
        assert_eq!(params["type"], "object");
        assert_eq!(params["additionalProperties"], false);
        let required = params["required"].as_array().expect("array");
        assert_eq!(required.len(), 1);
        assert_eq!(required[0], "prompt");
        let paths = &params["properties"]["writePaths"];
        assert_eq!(paths["minItems"], 1);
        assert_eq!(paths["maxItems"], 32);
        assert_eq!(paths["uniqueItems"], true);
    }
}
