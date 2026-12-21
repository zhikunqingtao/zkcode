//! Two real attached children share the production executor and admission stack.
//! Only the model responses are scripted. The database and workspace are isolated.

use std::sync::Arc;
use std::time::Duration;

use futures::{StreamExt, stream};
use serde_json::json;
use tokio::sync::{Barrier, mpsc};
use tokio_util::sync::CancellationToken;
use zk_llm::{
    ChatProvider, ChatRequest, FinishReason, ProviderError, ProviderEvent, ProviderRegistry, Role,
};
use zk_protocol::Usage;
use zk_server::{config::Config, state::AppState};

const MODEL: &str = "qwen3.8-max-0902";

struct WorkspaceProvider(Arc<Barrier>);
impl ChatProvider for WorkspaceProvider {
    fn provider_name(&self) -> &'static str {
        "workspace-fixture"
    }

    fn chat_stream(
        &self,
        request: ChatRequest,
        _: CancellationToken,
    ) -> Result<stream::BoxStream<'static, ProviderEvent>, ProviderError> {
        let name = &request
            .messages
            .iter()
            .find(|m| m.role == Role::User)
            .unwrap()
            .content;
        assert!(request.tools.iter().any(|t| t.name == "Write"));
        assert!(!request.tools.iter().any(|t| matches!(
            t.name.as_str(),
            "Agent" | "Edit" | "NotebookEdit" | "Bash" | "REPL"
        )));
        let results = request
            .messages
            .iter()
            .filter(|m| m.role == Role::Tool)
            .collect::<Vec<_>>();
        let step = results.len();
        let mut events = Vec::new();
        if step > 0 {
            assert!(
                results[0].content.contains("AGENT_WRITE_PATH_DENIED"),
                "{:?}",
                results[0].content
            );
        }
        if step < 2 {
            let target = if step == 0 {
                "outside.txt"
            } else {
                name.as_str()
            };
            let id = format!("{name}-{step}");
            events.push(ProviderEvent::ToolUseStart {
                id: id.clone(),
                name: "Write".into(),
            });
            events.push(ProviderEvent::ToolInputDelta {
                id,
                delta: json!({"file_path":target, "content": name}).to_string(),
            });
        } else {
            events.push(ProviderEvent::TextDelta {
                text: "done".into(),
            });
        }
        events.push(ProviderEvent::Finish {
            finish_reason: if step < 2 {
                FinishReason::ToolUse
            } else {
                FinishReason::EndTurn
            },
            usage: Some(Usage {
                input_tokens: 10,
                output_tokens: 2,
                ..Usage::default()
            }),
        });
        let barrier = self.0.clone();
        Ok(stream::once(async move {
            if step == 0 {
                barrier.wait().await;
            }
            events
        })
        .flat_map(stream::iter)
        .boxed())
    }
}

#[tokio::test]
#[allow(clippy::too_many_lines)] // Exercise both consumers against one durable parent.
async fn shared_workspace_parallel_writers_keep_parent_tool_and_file_limits() {
    let root = std::env::temp_dir().join(format!("zk-shared-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir(&root).unwrap();
    let root = root.canonicalize().unwrap();
    let mut config = Config::test_config();
    config.agent_enabled = true;
    config.agent_write_enabled = true;
    config.shared_workspace_enabled = true;
    config.workspace_default_root = root.to_string_lossy().into_owned();
    config.snapshot_dir = Some(root.join("snapshots"));
    config.scratchpad_system_root = root.join("scratchpad");
    config.mcp_registry_path = root.join("mcp.json");
    let db = zk_db::Db::open_in_memory().unwrap();
    let state = AppState::new(db.clone(), config);
    let epoch = db.begin_runtime_startup_epoch().await.unwrap();
    state.set_startup_epoch(epoch).unwrap();
    let mut providers = ProviderRegistry::new();
    providers.register(
        "fixture",
        Arc::new(WorkspaceProvider(Arc::new(Barrier::new(2)))),
        vec![MODEL.into()],
    );
    state.providers.swap(providers);
    let tools = state.tools();
    let session = db
        .create_session(MODEL, root.to_str().unwrap())
        .await
        .unwrap();
    state
        .authz
        .modes
        .set_mode(&session.id, zk_authz::model::PermissionMode::AcceptEdits)
        .await
        .unwrap();
    let run = uuid::Uuid::new_v4().to_string();
    db.start_root_run_with_budget_at_epoch(
        &run,
        &session.id,
        None,
        MODEL,
        &zk_db::TaskBudgetLimits {
            token_limit: Some(1_000_000),
            cost_limit_nanos_usd: Some(1_000_000_000_000),
            deadline_at_ms: Some(zk_db::time::now_millis() + 60_000),
        },
        epoch,
    )
    .await
    .unwrap();
    let delegate = |file: &'static str, writer: bool, wait: &'static str| {
        let (tx, _rx) = mpsc::unbounded_channel();
        let mut catalog = tools.specs();
        catalog.retain(|t| t.name != "Edit" && (writer || t.name != "Write"));
        let ctx = zk_tools::ToolContext::new(CancellationToken::new(), tx)
            .with_session_id(&session.id)
            .with_run_id(&run)
            .with_tool_use_id(file)
            .with_working_dir(&root)
            .with_tool_catalog(Arc::new(catalog));
        let agent = tools.get("Agent").unwrap();
        async move {
            agent
                .execute(
                    json!({
                        "prompt":file,"isolation":"sharedWorkspace","writePaths":[file],
                        "waitMode":wait
                    }),
                    ctx,
                )
                .await
        }
    };
    let denied = delegate("no-authority.txt", false, "terminal").await;
    assert!(
        denied.is_error && denied.content.contains("AGENT_WRITE_NOT_ALLOWED"),
        "{}",
        denied.content
    );
    let (a, b) = tokio::time::timeout(Duration::from_secs(20), async {
        tokio::join!(
            delegate("a.txt", true, "terminal"),
            delegate("b&b.txt", true, "background")
        )
    })
    .await
    .expect("both child model requests must overlap");
    let handle = &b.metadata.as_ref().unwrap()["structuredResult"];
    assert!(handle.get("workspaceChanges").is_none());
    let (tx, _rx) = mpsc::unbounded_channel();
    let output = tools.get("TaskOutput").unwrap();
    let ctx = zk_tools::ToolContext::new(CancellationToken::new(), tx)
        .with_session_id(&session.id)
        .with_run_id(&run);
    let page = output
        .execute(json!({"taskId":handle["taskId"],"waitMs":15000}), ctx)
        .await;
    let tail = db
        .read_task_result(handle["taskId"].as_str().unwrap(), None, 1, 64)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(tail.content, "one");
    assert!(tail.workspace_changes.is_none());
    for (result, name) in [(a, "a.txt"), (page, "b&b.txt")] {
        assert!(!result.is_error, "{}", result.content);
        let task = &result.metadata.as_ref().unwrap()["structuredResult"];
        assert_eq!(task["output"], "done");
        let changes = &task["workspaceChanges"];
        assert_eq!(changes["runId"], task["runId"]);
        let manifest = db
            .find_artifact_manifest_by_run(task["runId"].as_str().unwrap())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(manifest.entries.len(), 1);
        let entry = &manifest.entries[0];
        assert_eq!(changes["manifestId"], manifest.manifest_id);
        assert_eq!(
            changes["files"],
            json!([{
                "path":name,"operation":"created","artifactId":entry.artifact_id,
                "producerInvocationId":entry.producer_invocation_id
            }])
        );
        assert_eq!(std::fs::read_to_string(root.join(name)).unwrap(), name);
    }
    let collected = db.collect_child_results(&run, 0).await.unwrap();
    assert!(
        collected
            .iter()
            .any(|message| message.content.iter().any(|block| {
                matches!(block, zk_db::StoredBlock::Text {text}
            if text.contains("<workspace-changes>") && text.contains("b&amp;b.txt")
                && !text.contains("outside.txt") && !text.contains(root.to_str().unwrap()))
            }))
    );
    assert!(!root.join("outside.txt").exists());
    assert!(!root.join("no-authority.txt").exists());
    std::fs::remove_dir_all(root).unwrap();
}
