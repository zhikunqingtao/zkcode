//! Session-scoped, privacy-preserving usage reporting.

mod common;

use axum::http::{Method, StatusCode};
use common::{call, json_body, local_get, local_with_headers};
use zk_db::{LlmUsageCompletion, NewLlmCall};

#[tokio::test]
async fn usage_is_scoped_and_rejects_invalid_parameters() {
    let (mut app, db) = common::app_with_db();
    let sid = db
        .create_session("model-a", "/private-work")
        .await
        .unwrap()
        .id;
    let other = db
        .create_session("model-b", "/other-work")
        .await
        .unwrap()
        .id;
    record(&db, &sid, "run-a").await;
    let usage_url = format!("/api/runs/session/{sid}/usage");
    let summary_url = "/api/usage/summary";
    let get = |url: &str, session: &str| {
        local_with_headers(url, Method::GET, None, &[("x-session-id", session)])
    };
    for url in [usage_url.as_str(), summary_url] {
        let (status, _, _) = call(&mut app, local_get(url)).await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        let (status, headers, body) = call(&mut app, get(url, &sid)).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(headers["cache-control"], "private, no-store");
        assert!(!String::from_utf8_lossy(&body).contains("private"));
        let payload = json_body(&body);
        if url == summary_url {
            assert_eq!(payload["groups"][0]["key"], "fallback-model");
            assert_eq!(payload["groups"][0]["totalTokens"], 102);
            assert_eq!(payload["groups"][0]["unpricedRuns"], 1);
            assert_eq!(payload["currency"], "CNY");
        } else {
            assert_eq!(payload["turn"]["totalTokens"], 102);
            assert_eq!(payload["session"]["totalTokens"], 102);
            assert!(payload["turn"]["estimatedCostCny"].is_null());
            assert_eq!(
                payload["turn"].get("ledgerCostUsd"),
                Some(&serde_json::Value::Null)
            );
            assert_eq!(
                payload["session"].get("ledgerCostUsd"),
                Some(&serde_json::Value::Null)
            );
            assert!(!payload.as_object().unwrap().contains_key("totalCostUsd"));
            assert!(payload["turn"]["cacheReadTokens"].is_null());
        }
    }
    let (status, _, _) = call(&mut app, get(&usage_url, &other)).await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    let (_, _, body) = call(&mut app, get(summary_url, &other)).await;
    assert_eq!(json_body(&body)["groups"], serde_json::json!([]));
    let (_, _, body) = call(&mut app, get("/api/usage/summary?groupBy=agent_type", &sid)).await;
    assert_eq!(json_body(&body)["groups"][0]["key"], "query");
    let (_, _, body) = call(&mut app, get("/api/usage/summary?to=2000-03-01", &sid)).await;
    assert_eq!(json_body(&body)["from"], "2000-02-01");
    assert_eq!(json_body(&body)["groups"], serde_json::json!([]));
    for query in [
        "groupBy=route",
        "from=2026-02-29",
        "to=2000-02-31",
        "from=2026-01-02&to=2026-01-01",
    ] {
        let (status, _, _) = call(&mut app, get(&format!("{summary_url}?{query}"), &sid)).await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
    }
}

async fn record(db: &zk_db::Db, sid: &str, run: &str) {
    db.start_run(run, sid, None, Some("query"), "model-a")
        .await
        .unwrap();
    db.start_llm_call(&NewLlmCall {
        call_id: format!("private-{run}"),
        run_id: run.into(),
        task_id: run.into(),
        provider: "private-provider".into(),
        model: "fallback-model".into(),
        route: Some("private-route".into()),
        provider_request_id: None,
    })
    .await
    .unwrap();
    db.finish_llm_call(
        &format!("private-{run}"),
        "completed",
        &LlmUsageCompletion {
            input_tokens: Some(100),
            output_tokens: Some(2),
            cache_read_tokens: Some(10),
            cache_create_tokens: Some(5),
            usage_complete: true,
            ..LlmUsageCompletion::default()
        },
    )
    .await
    .unwrap();
}

#[tokio::test]
async fn admin_summary_is_opt_in_aggregate_only_and_excludes_temporary_sessions() {
    use sha2::{Digest, Sha256};
    const URL: &str = "/api/admin/usage/summary";
    let pass = uuid::Uuid::new_v4().to_string();
    let auth = format!("Bearer {pass}");
    let request =
        |token: &str| local_with_headers(URL, Method::GET, None, &[("authorization", token)]);
    let (mut off, _) = common::app_with_db();
    assert_eq!(
        call(&mut off, request(&auth)).await.0,
        StatusCode::FORBIDDEN
    );
    let mut config = zk_server::config::Config::test_config();
    config.admin_password_hash = Some(format!("{:x}", Sha256::digest(pass.as_bytes())));
    let (mut app, db) = common::app_with_config(config);
    for run in ["persistent-1", "persistent-2"] {
        let sid = db
            .create_session("model-a", "/private-work")
            .await
            .unwrap()
            .id;
        record(&db, &sid, run).await;
    }
    let (temp, _lease) = db
        .create_ephemeral_session("model-a", "/private-work", "DONT_ASK")
        .await
        .unwrap();
    record(&db, &temp, "ephemeral-1").await;
    for invalid in [
        local_get(URL),
        request("Bearer untrusted"),
        local_with_headers(URL, Method::GET, None, &[("x-session-id", &temp)]),
    ] {
        assert_eq!(call(&mut app, invalid).await.0, StatusCode::FORBIDDEN);
    }
    let mixed = local_with_headers(
        URL,
        Method::GET,
        None,
        &[("authorization", &auth), ("x-session-id", &temp)],
    );
    assert_eq!(call(&mut app, mixed).await.0, StatusCode::BAD_REQUEST);
    let (status, headers, body) = call(&mut app, request(&auth)).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(headers["cache-control"], "private, no-store");
    assert!(!String::from_utf8_lossy(&body).contains("private"));
    let payload = json_body(&body);
    let groups = payload["groups"].as_array().unwrap();
    assert_eq!(groups.len(), 1);
    assert_eq!(groups[0]["runs"], 2);
    assert_eq!(groups[0]["totalTokens"], 204);
}
