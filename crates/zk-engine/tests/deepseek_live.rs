//! Explicit opt-in. A single synthetic tool turn and a final answer use the
//! official endpoint. No project files, ambient configuration or user history.
use futures::future::BoxFuture;
use std::{collections::HashSet, sync::Arc, time::Duration};
use zk_db::Db;
use zk_engine::{ConversationRunOptions, ConversationService, Engine, MessageSink};
use zk_llm::{
    ApiKey, OpenAiCompatProvider, ProviderConfig, ProviderRegistry, RetryPolicy, ThinkingMode,
};
use zk_tools::{EchoTool, ToolRegistry};

struct Sink;
impl MessageSink for Sink {
    fn push<'a>(&'a self, _: &'a str, _: zk_protocol::ServerMessage) -> BoxFuture<'a, ()> {
        Box::pin(async {})
    }
}

fn official_provider(model: &str) -> ProviderRegistry {
    let key = std::env::var("LLM_PROVIDER_DEEPSEEK_API_KEY").expect("explicit credential required");
    assert!(!key.is_empty() && !key.contains(','));
    let config = ProviderConfig::new(
        "deepseek",
        zk_llm::config::DEEPSEEK_BASE_URL,
        ApiKey::new(key),
        model,
        vec![model.into()],
    );
    let client = reqwest::Client::builder()
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none())
        .timeout(Duration::from_secs(45))
        .build()
        .unwrap();
    let mut providers = ProviderRegistry::new().with_retry_policy(RetryPolicy::none());
    providers.register(
        "deepseek",
        Arc::new(OpenAiCompatProvider::with_client(config, client)),
        vec![model.into()],
    );
    providers
}

#[tokio::test]
#[ignore = "requires LLM_PROVIDER_DEEPSEEK_API_KEY and two paid official requests"]
async fn official_deepseek_tool_turn_and_receipt() {
    let model = "deepseek-flash";
    let providers = official_provider(model);
    let db = Db::open_in_memory().unwrap();
    let dir = std::env::temp_dir().join(format!("zk-synthetic-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir(&dir).unwrap();
    let session = db
        .create_session(model, dir.to_str().unwrap())
        .await
        .unwrap();
    let mut tools = ToolRegistry::new();
    tools.register(Arc::new(EchoTool));
    let engine = Engine::with_tools(
        db.clone(),
        Arc::new(providers),
        Arc::new(Sink),
        Arc::new(tools),
    );
    let prompt =
        "Call Echo exactly once with text ZK42. Then copy the tool result as your complete answer.";
    let options = ConversationRunOptions {
        max_turns: 2,
        system_prompt: Some("Follow the test exactly. Output only the result.".into()),
        allowed_tools: Some(HashSet::from(["Echo".into()])),
        fallback_models: Some(Vec::new()),
        thinking: Some(ThinkingMode::Disabled),
        deadline: Some(Duration::from_secs(90)),
        token_budget: Some(2048),
        cost_budget_nanos_usd: Some(10_000_000),
        ..ConversationRunOptions::default()
    };
    ConversationService::new(Arc::new(engine), db.clone())
        .execute_with_options(&session.id, prompt.into(), options)
        .await;
    std::fs::remove_dir(&dir).unwrap();
    let run = db
        .find_latest_root_run_by_session(&session.id)
        .await
        .unwrap()
        .unwrap();
    let result = db
        .read_task_result(&run.task_id, None, 0, 4096)
        .await
        .unwrap()
        .unwrap();
    let diagnostic = db
        .find_task_diagnostic(&run.task_id)
        .await
        .unwrap()
        .unwrap();
    for call in &diagnostic.llm_calls {
        eprintln!(
            "channel={} model={} HTTP={:?} usage={:?}/{:?} complete={} status={} error={:?}",
            call.provider,
            call.model,
            call.transport.as_ref().and_then(|v| v.http_status),
            call.input_tokens,
            call.output_tokens,
            call.usage_complete,
            call.status,
            call.error_code
        );
        assert_eq!(call.provider, "deepseek");
        assert_eq!(call.model, model);
        assert_eq!(call.status, "completed");
        assert_eq!(
            call.transport.as_ref().and_then(|v| v.http_status),
            Some(200)
        );
        assert!(call.usage_complete && call.input_tokens > Some(0) && call.output_tokens > Some(0));
    }
    assert_eq!(diagnostic.llm_calls.len(), 2);
    let successes: i64 = db
        .with_conn_blocking(|conn| {
            conn.query_row(
            "SELECT COUNT(*) FROM tool_invocations WHERE tool_name='Echo' AND status='succeeded'",
            [],
            |row| row.get(0),
        ).map_err(Into::into)
        })
        .unwrap();
    assert_eq!(successes, 1);
    assert_eq!(run.exit_reason.as_deref(), Some("modelFinished"));
    assert_eq!(result.result.status, zk_db::ResultStatus::Complete);
    assert_eq!(result.content.trim(), "ZK42");
}
