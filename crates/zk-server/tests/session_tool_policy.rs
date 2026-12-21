//! Session preferences reach the live Engine and cannot widen an admitted Run.
mod common;

use std::{
    collections::BTreeSet,
    sync::{Arc, Mutex},
};

use axum::http::{Method, StatusCode};
use common::{call, json_body, local_patch, local_post, local_with_headers};
use futures::{StreamExt, stream::BoxStream};
use serde_json::{Value, json};
use tokio_util::sync::CancellationToken;
use zk_db::{Db, tool_ceiling::ToolCeiling};
use zk_llm::{
    ChatProvider, ChatRequest, FinishReason, ProviderError, ProviderEvent, ProviderRegistry,
};
use zk_protocol::Usage;
use zk_server::{
    config::Config, engine_bridge::wire_engine, routes::build_router, state::AppState,
    tool_catalog::ToolSessionState,
};

const MODEL: &str = "qwen3.8-max-0902";

struct Provider {
    requests: Mutex<Vec<Vec<String>>>,
    switches: Arc<ToolSessionState>,
    session: String,
}

impl ChatProvider for Provider {
    fn provider_name(&self) -> &'static str {
        "session-tool-fixture"
    }

    fn chat_stream(
        &self,
        request: ChatRequest,
        _: CancellationToken,
    ) -> Result<BoxStream<'static, ProviderEvent>, ProviderError> {
        let mut requests = self.requests.lock().unwrap();
        requests.push(request.tools.into_iter().map(|tool| tool.name).collect());
        let mut events = vec![];
        let reason = if requests.len() == 1 {
            // Race a re-enable with a provider inventing a tool call already
            // excluded from the request. Only the next root may see the change.
            self.switches.set_tool_state(&self.session, "Bash", true);
            events.push(ProviderEvent::ToolUseStart {
                id: "invented".into(),
                name: "Bash".into(),
            });
            events.push(ProviderEvent::ToolInputDelta {
                id: "invented".into(),
                delta: json!({"command":"printf forbidden > side-effect"}).to_string(),
            });
            FinishReason::ToolUse
        } else {
            events.push(ProviderEvent::TextDelta {
                text: "done".into(),
            });
            FinishReason::EndTurn
        };
        events.push(ProviderEvent::Finish {
            finish_reason: reason,
            usage: Some(Usage {
                input_tokens: 5,
                output_tokens: 2,
                ..Usage::default()
            }),
        });
        Ok(futures::stream::iter(events).boxed())
    }
}

async fn set_bash(app: &mut axum::Router, session: &str, enabled: bool) {
    let body = json!({"sessionId":session,"enabled":enabled}).to_string();
    let (status, _, _) = call(app, local_patch("/api/tools/Bash", Some(body))).await;
    assert_eq!(status, StatusCode::OK);
}

async fn query(app: &mut axum::Router, session: &str, tools: &[&str]) -> Value {
    let body = json!({"prompt":"test","sessionId":session,"tools":tools}).to_string();
    let (status, _, body) = call(app, local_post("/api/query", Some(body))).await;
    let outcome = json_body(&body);
    assert_eq!(status, StatusCode::OK, "{outcome}");
    assert!(outcome["error"].is_null(), "{outcome}");
    outcome
}

#[tokio::test]
async fn patch_is_frozen_before_provider_dispatch_and_only_narrows_the_next_root() {
    let dir = std::env::temp_dir().join(format!("zk-session-tools-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(&dir).unwrap();
    let db = Db::open_in_memory().unwrap();
    let mut config = Config::test_config();
    config.default_model = MODEL.into();
    config.workspace_default_root = dir.to_str().unwrap().into();
    config.mcp_registry_path = dir.join("mcp.json");
    config.snapshot_dir = Some(dir.join("snapshots"));
    let session = db
        .create_session(MODEL, dir.to_str().unwrap())
        .await
        .unwrap()
        .id;
    let other = db
        .create_session(MODEL, dir.to_str().unwrap())
        .await
        .unwrap()
        .id;
    let state = AppState::new(db.clone(), config);
    let provider = Arc::new(Provider {
        requests: Mutex::default(),
        switches: state.tool_session_state.clone(),
        session: session.clone(),
    });
    let mut providers = ProviderRegistry::new();
    providers.register(
        provider.provider_name(),
        provider.clone(),
        vec![MODEL.into()],
    );
    let state = state.with_providers(providers.with_default_model(MODEL));
    state
        .set_startup_epoch(db.begin_runtime_startup_epoch().await.unwrap())
        .unwrap();
    let _engine = wire_engine(&state);
    state
        .authz
        .modes
        .set_mode(&session, zk_authz::model::PermissionMode::AutoApprove)
        .await
        .unwrap();
    let mut app = build_router(state);
    set_bash(&mut app, &session, false).await;
    // A previously known dynamic endpoint may disappear between PATCH and a query.
    provider
        .switches
        .set_tool_state(&session, "mcp__gone__inspect", false);
    let denied = query(&mut app, &session, &["Bash"]).await;
    assert_eq!(denied["toolCalls"][0]["isError"], true, "{denied}");
    assert!(!dir.join("side-effect").exists());
    let id = denied["runId"].as_str().unwrap();
    let ceiling = db.run_tool_ceiling(id).await.unwrap();
    assert!(!ceiling.allows("Bash"));
    assert!(!ceiling.allows("mcp__gone__inspect"));
    query(&mut app, &session, &["Bash"]).await;
    query(&mut app, &session, &[]).await;
    set_bash(&mut app, &session, false).await;
    query(&mut app, &other, &["Bash"]).await;
    let requests = provider.requests.lock().unwrap().clone();
    assert_eq!(requests.len(), 5, "{requests:?}");
    assert!(requests[0].is_empty() && requests[1].is_empty());
    assert_eq!(requests[2], ["Bash"]);
    assert!(requests[3].is_empty());
    assert_eq!(requests[4], ["Bash"]);
    assert_eq!(db.run_tool_ceiling(id).await.unwrap(), ceiling);
    std::fs::remove_dir_all(&dir).unwrap();
}

#[tokio::test]
async fn absent_live_directory_cannot_restore_denied_tools_for_mcp_or_verification() {
    let (mut app, db) = common::app_with_db();
    let dir = std::env::temp_dir().join(format!("zk-session-scope-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(&dir).unwrap();
    let workspace = dir.to_str().unwrap();
    db.create_project("trusted", workspace).await.unwrap();
    for (allowed, expected) in [(vec!["Read", "Bash"], vec!["Read"]), (vec![], vec![])] {
        let session = db.create_session(MODEL, workspace).await.unwrap().id;
        let run = uuid::Uuid::new_v4().to_string();
        db.start_conversation_run_with_policy(
            &run,
            &session,
            MODEL,
            None,
            0,
            &ToolCeiling {
                allowed: Some(allowed.into_iter().map(str::to_owned).collect()),
                denied: BTreeSet::from(["Bash".into()]),
            },
        )
        .await
        .unwrap();
        let headers = [
            ("x-session-id", session.as_str()),
            ("x-run-id", run.as_str()),
        ];
        let request = |method, params| {
            local_with_headers(
                "/mcp",
                Method::POST,
                Some(
                    json!({"id":1, "jsonrpc":"2.0", "method":method, "params":params}).to_string(),
                ),
                &headers,
            )
        };
        let (_, _, body) = call(&mut app, request("tools/list", json!({}))).await;
        let outcome = json_body(&body);
        let names = outcome["result"]["tools"]
            .as_array()
            .unwrap()
            .iter()
            .map(|t| t["name"].as_str().unwrap())
            .collect::<Vec<_>>();
        assert_eq!(names, expected);
        let (_, _, body) = call(
            &mut app,
            request(
                "tools/call",
                json!({"name":"Bash","arguments":{"command":"pwd"}}),
            ),
        )
        .await;
        assert_eq!(json_body(&body)["error"]["code"], -32601);
        let body =
            json!({"runId":run, "checks":[{"kind":"custom","command":"pwd","timeout_ms":5000}]});
        let (status, _, body) = call(
            &mut app,
            local_with_headers(
                "/api/verify/run-checks",
                Method::POST,
                Some(body.to_string()),
                &headers,
            ),
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert_eq!(json_body(&body)["code"], "VERIFY_BASH_UNAVAILABLE");
        let count = db
            .with_reader(move |conn| {
                Ok(conn.query_row(
                    "SELECT COUNT(*) FROM tool_invocations WHERE run_id=?1",
                    [run],
                    |r| r.get::<_, i64>(0),
                )?)
            })
            .await
            .unwrap();
        assert_eq!(count, 0);
    }
    std::fs::remove_dir_all(&dir).unwrap();
}

#[tokio::test]
async fn temporary_run_without_live_scope_cannot_use_the_host_directory() {
    let (mut app, db) = common::app_with_db();
    let (session, _lease) = db
        .create_ephemeral_session(MODEL, "/tmp", "DONT_ASK")
        .await
        .unwrap();
    let run = uuid::Uuid::new_v4().to_string();
    db.start_conversation_run_with_policy(&run, &session, MODEL, None, 0, &ToolCeiling::default())
        .await
        .unwrap();
    let headers = [
        ("x-session-id", session.as_str()),
        ("x-run-id", run.as_str()),
    ];
    for method in ["tools/list", "tools/call"] {
        let body =
            json!({"id":1,"jsonrpc":"2.0","method":method,"params":{"name":"Read","arguments":{}}});
        let (_, _, body) = call(
            &mut app,
            local_with_headers("/mcp", Method::POST, Some(body.to_string()), &headers),
        )
        .await;
        assert_eq!(
            json_body(&body)["error"]["message"],
            "EPHEMERAL_RUN_SCOPE_REQUIRED"
        );
    }
    let request = json!({"runId":run,"checks":[{"kind":"custom","command":"pwd"}]});
    let (_, _, body) = call(
        &mut app,
        local_with_headers(
            "/api/verify/run-checks",
            Method::POST,
            Some(request.to_string()),
            &headers,
        ),
    )
    .await;
    assert_eq!(json_body(&body)["code"], "EPHEMERAL_RUN_SCOPE_REQUIRED");
}

#[tokio::test]
async fn session_assertions_never_switch_another_sessions_tool_state() {
    let (mut app, db) = common::app_with_db();
    let session = db.create_session(MODEL, "/tmp").await.unwrap().id;
    let other = db.create_session(MODEL, "/tmp").await.unwrap().id;
    let body = json!({"sessionId":session, "enabled":false}).to_string();
    let url = format!("/api/tools?sessionId={session}&toolName=Bash");
    for (asserted, expected) in [(&other, StatusCode::NOT_FOUND), (&session, StatusCode::OK)] {
        let headers = [
            ("X-Session-Id", asserted.as_str()),
            ("Content-Type", "application/json"),
        ];
        let (status, _, _) = call(
            &mut app,
            local_with_headers(
                "/api/tools/Bash",
                Method::PATCH,
                Some(body.clone()),
                &headers,
            ),
        )
        .await;
        assert_eq!(status, expected);
        let (status, _, bytes) = call(
            &mut app,
            local_with_headers(
                &url,
                Method::GET,
                None,
                &[("X-Session-Id", session.as_str())],
            ),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        let list = json_body(&bytes);
        let bash = list["tools"]
            .as_array()
            .unwrap()
            .iter()
            .find(|row| row["name"] == "Bash")
            .unwrap();
        assert_eq!(bash["enabled"], asserted != &session);
    }
}
