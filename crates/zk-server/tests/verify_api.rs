//! WP-06 engineering verification admission and durable evidence tests.

mod common;

use axum::http::{Method, StatusCode};
use common::{call, json_body, local_with_headers};
use rusqlite::params;

#[tokio::test]
#[allow(clippy::too_many_lines)] // End-to-end fixture keeps admission, execution, and evidence assertions together.
async fn short_custom_check_runs_through_admission_and_persists_evidence() {
    let (mut app, db) = common::app_with_db();
    let workspace = std::env::temp_dir().join(format!("zkcode-verify-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(&workspace).expect("workspace");
    let session = db
        .create_session("test-model", workspace.to_str().expect("utf8 path"))
        .await
        .expect("session");
    db.create_project("verify-test", workspace.to_str().expect("utf8 path"))
        .await
        .expect("trusted project");
    db.start_run(
        "verify-run",
        &session.id,
        None,
        Some(zk_db::run::AGENT_TYPE_QUERY),
        "test-model",
    )
    .await
    .expect("run");
    let request = serde_json::json!({
        "runId": "verify-run",
        "claim": "short verification passes password=FixtureCanary999",
        "checks": [{
            "kind": "custom",
            "command": "printf 'password=FixtureCanary999 token=FixtureCanary888 api_key=FixtureCanary777 test-note\\n'; pwd",
            "timeout_ms": 5000
        }]
    })
    .to_string();
    let (status, _, body) = call(
        &mut app,
        local_with_headers(
            "/api/verify/run-checks",
            Method::POST,
            Some(request),
            &[("x-session-id", &session.id)],
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{}", String::from_utf8_lossy(&body));
    let response = json_body(&body);
    assert!(!response.to_string().contains("FixtureCanary"));
    assert!(response.to_string().contains("test-note"));
    assert_eq!(response["report"]["status"], "pass", "response: {response}");
    assert_eq!(response["report"]["checks"][0]["status"], "pass");
    assert_eq!(response["evidence"]["verdict"], "verified");
    let bundle_id = response["evidence"]["bundleId"]
        .as_str()
        .expect("bundle id");
    let producer_invocation_id = response["evidence"]["producerInvocationId"]
        .as_str()
        .expect("single successful machine check has one producer invocation")
        .to_owned();
    let persisted = db
        .find_evidence_bundle(bundle_id)
        .await
        .expect("evidence query")
        .expect("evidence");
    assert_eq!(persisted.run_id.as_deref(), Some("verify-run"));
    assert_eq!(
        persisted.producer_invocation_id.as_deref(),
        Some(producer_invocation_id.as_str())
    );
    assert_eq!(persisted.items.len(), 1);
    assert!(
        !serde_json::to_string(&persisted)
            .unwrap()
            .contains("FixtureCanary")
    );
    let sha = persisted.items[0].blob_sha256.as_deref().unwrap();
    let output =
        std::fs::read_to_string(workspace.join(".zk/blobs").join(&sha[..2]).join(sha)).unwrap();
    assert!(!output.contains("FixtureCanary"));
    assert!(output.contains("test-note"));
    let source = producer_invocation_id.clone();
    let stored: String = db
        .with_conn_blocking(move |conn| {
            Ok(conn.query_row(
                "SELECT input_json FROM tool_invocations WHERE invocation_id=?1",
                [source],
                |r| r.get(0),
            )?)
        })
        .unwrap();
    assert!(!stored.contains("FixtureCanary"));
    let (_, _, workbench) = call(&mut app, current_workbench(&session.id)).await;
    assert!(!String::from_utf8_lossy(&workbench).contains("FixtureCanary"));
    let view = json_body(&workbench);
    assert!(
        view["verification"]["technicalChecks"]
            .as_array()
            .unwrap()
            .iter()
            .any(|check| check["id"] == "technical-engineering-verification"
                && check["status"] == "PASSED")
    );
    assert_eq!(
        persisted.items[0].producer_invocation_id.as_deref(),
        Some(producer_invocation_id.as_str())
    );
    assert!(
        persisted.items[0]
            .meta
            .as_ref()
            .is_none_or(|meta| meta.get("producerInvocationId").is_none()),
        "producer identity must not be accepted from item metadata"
    );

    let activity_page = db
        .session_activity_page(&session.id, None, 0, 50)
        .await
        .unwrap();
    assert_eq!(activity_page.total, 1);
    let entry = &activity_page.activities[0];
    assert_eq!(entry["invocationId"], producer_invocation_id);
    assert_eq!(entry["evidenceBundleId"], bundle_id);
    assert_eq!(entry["evidenceItemStatus"], "pass");
    assert_eq!(entry["evidenceVerdict"], "verified");
    assert_eq!(entry["executionStatus"], "succeeded");
    assert!(entry.get("decision").is_none());
    assert!(!entry.to_string().contains("pwd"));
    let expected_invocation = producer_invocation_id.clone();
    let (task_id, run_id, status, cleanup_status, output_ref, released_resources) = db
        .with_conn_blocking(move |connection| {
            let invocation = connection.query_row(
                "SELECT task_id,run_id,status,cleanup_status,output_ref
                   FROM tool_invocations WHERE invocation_id=?1",
                params![expected_invocation],
                |row| {
                    Ok((
                        row.get::<_, String>(0)?,
                        row.get::<_, String>(1)?,
                        row.get::<_, String>(2)?,
                        row.get::<_, String>(3)?,
                        row.get::<_, Option<String>>(4)?,
                    ))
                },
            )?;
            let released_resources = connection.query_row(
                "SELECT COUNT(*) FROM execution_resources
                  WHERE invocation_id=?1 AND status='released'",
                params![expected_invocation],
                |row| row.get::<_, i64>(0),
            )?;
            Ok((
                invocation.0,
                invocation.1,
                invocation.2,
                invocation.3,
                invocation.4,
                released_resources,
            ))
        })
        .expect("invocation and resource projection");
    assert_eq!(task_id, "verify-run");
    assert_eq!(run_id, "verify-run");
    assert_eq!(status, "succeeded");
    assert_eq!(cleanup_status, "confirmed");
    assert!(output_ref.is_some_and(|value| value.starts_with("evidenceBlob:")));
    assert_eq!(released_resources, 1);

    let events = db
        .get_run_events("verify-run", 0, 20)
        .await
        .expect("events");
    assert!(
        events
            .iter()
            .any(|event| event.event_type == "tool_started")
    );
    assert!(
        events
            .iter()
            .any(|event| event.event_type == "tool_finished")
    );

    std::fs::remove_dir_all(&workspace).expect("remove isolated test workspace");
}

#[tokio::test]
async fn failing_custom_check_closes_invocation_after_confirmed_process_cleanup() {
    let (mut app, db) = common::app_with_db();
    let workspace = std::env::temp_dir().join(format!("zkcode-verify-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(&workspace).expect("workspace");
    let session = db
        .create_session("test-model", workspace.to_str().expect("utf8 path"))
        .await
        .expect("session");
    db.create_project("verify-failure", workspace.to_str().expect("utf8 path"))
        .await
        .expect("trusted project");
    db.start_run(
        "verify-failure-run",
        &session.id,
        None,
        Some(zk_db::run::AGENT_TYPE_QUERY),
        "test-model",
    )
    .await
    .expect("run");
    let request = serde_json::json!({
        "runId": "verify-failure-run",
        "checks": [{
            "kind": "custom",
            "command": "false",
            "timeout_ms": 5000
        }]
    })
    .to_string();
    let (status, _, body) = call(
        &mut app,
        local_with_headers(
            "/api/verify/run-checks",
            Method::POST,
            Some(request),
            &[("x-session-id", &session.id)],
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{}", String::from_utf8_lossy(&body));
    let response = json_body(&body);
    assert_eq!(response["report"]["status"], "fail");
    let (_, _, workbench) = call(&mut app, current_workbench(&session.id)).await;
    let view = json_body(&workbench);
    let checks = view["verification"]["technicalChecks"].as_array().unwrap();
    assert!(
        checks
            .iter()
            .any(|c| c["id"] == "technical-engineering-verification" && c["status"] == "FAILED")
    );
    assert!(
        checks
            .iter()
            .any(|c| c["id"] == "technical-runtime-verification" && c["status"] == "NOT_VERIFIED")
    );
    let invocation_id = response["evidence"]["producerInvocationId"]
        .as_str()
        .expect("failed verdict is produced by a completed verifier invocation")
        .to_owned();
    assert_eq!(
        response["evidence"]["items"][0]["producerInvocationId"],
        invocation_id
    );
    assert!(response["evidence"]["items"][0]["meta"]["producerInvocationId"].is_null());

    let expected_invocation = invocation_id.clone();
    let (invocation_status, cleanup_status, error_code, released_resources) = db
        .with_conn_blocking(move |connection| {
            let invocation = connection.query_row(
                "SELECT status,cleanup_status,error_code FROM tool_invocations
                  WHERE invocation_id=?1 AND task_id='verify-failure-run'
                    AND run_id='verify-failure-run'",
                params![expected_invocation],
                |row| {
                    Ok((
                        row.get::<_, String>(0)?,
                        row.get::<_, String>(1)?,
                        row.get::<_, Option<String>>(2)?,
                    ))
                },
            )?;
            let released_resources = connection.query_row(
                "SELECT COUNT(*) FROM execution_resources
                  WHERE invocation_id=?1 AND status='released'",
                params![expected_invocation],
                |row| row.get::<_, i64>(0),
            )?;
            Ok((invocation.0, invocation.1, invocation.2, released_resources))
        })
        .expect("failed invocation and resource projection");
    assert_eq!(invocation_status, "succeeded");
    assert_eq!(cleanup_status, "confirmed");
    assert_eq!(error_code, None);
    assert_eq!(released_resources, 1);

    std::fs::remove_dir_all(&workspace).expect("remove isolated test workspace");
}

#[tokio::test]
async fn multi_check_restore_and_history_link_every_step_without_conflating_the_group_verdict() {
    let (mut app, db) = common::app_with_db();
    let workspace = std::env::temp_dir().join(format!("zkcode-verify-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(&workspace).unwrap();
    let path = workspace.to_str().unwrap();
    let session = db.create_session("test-model", path).await.unwrap().id;
    db.create_project("verify-mixed", path).await.unwrap();
    let run = "verify-mixed-run";
    db.start_run(
        run,
        &session,
        None,
        Some(zk_db::run::AGENT_TYPE_QUERY),
        "test-model",
    )
    .await
    .unwrap();
    let request = serde_json::json!({
        "runId": run,
        "checks": [
            {"kind":"typecheck","command":"pwd","timeout_ms":5000},
            {"kind":"lint","command":"false","timeout_ms":5000}
        ],
        "failFast": false
    });
    let (status, _, body) = call(
        &mut app,
        local_with_headers(
            "/api/verify/run-checks",
            Method::POST,
            Some(request.to_string()),
            &[("x-session-id", &session)],
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{}", String::from_utf8_lossy(&body));
    let response = json_body(&body);
    let evidence = &response["evidence"];
    assert_eq!(evidence["verdict"], "failed");
    assert_eq!(evidence["items"].as_array().unwrap().len(), 2);
    let bundle_id = evidence["bundleId"].as_str().unwrap();
    let assert_projection = |rows: &[serde_json::Value], verdict: &str| {
        assert_eq!(rows.len(), 2);
        for (i, outcome) in ["pass", "fail"].iter().enumerate() {
            let producer = &evidence["items"][i]["producerInvocationId"];
            let entry = rows
                .iter()
                .find(|row| &row["invocationId"] == producer)
                .unwrap();
            assert_eq!(entry["executionStatus"], "succeeded");
            assert_eq!(entry["evidenceBundleId"], bundle_id);
            assert_eq!(entry["evidenceVerdict"], verdict);
            assert_eq!(entry["evidenceItemStatus"], *outcome);
            assert!(!entry.to_string().contains(path));
        }
    };
    let restored = db
        .get_session_runtime_restore(&session)
        .await
        .unwrap()
        .unwrap();
    assert_projection(&restored.activity_page.activities, "failed");
    assert!(
        db.update_evidence_verdict(bundle_id, "inconclusive")
            .await
            .unwrap()
    );
    let (status, _, body) = call(
        &mut app,
        common::local_get(&format!("/api/sessions/{session}/activities")),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_projection(
        json_body(&body)["activities"].as_array().unwrap(),
        "inconclusive",
    );
    std::fs::remove_dir_all(workspace).unwrap();
}

#[tokio::test]
async fn verify_rejects_caller_selected_working_directory() {
    let mut app = common::app();
    let request = serde_json::json!({
        "runId": "unused",
        "workingDirectory": "/tmp",
        "checks": ["compile"]
    })
    .to_string();
    let (status, _, body) = call(
        &mut app,
        local_with_headers(
            "/api/verify/run-checks",
            Method::POST,
            Some(request),
            &[("x-session-id", "unused")],
        ),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(
        json_body(&body)["code"],
        "VERIFY_WORKING_DIRECTORY_FORBIDDEN"
    );
}

#[tokio::test]
async fn checks_measure_the_actual_checkout_and_revalidate_index_files_and_new_sources() {
    let dir = std::env::temp_dir().join(format!("zk-checkout-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(&dir).unwrap();
    let dir = dir.canonicalize().unwrap();
    seed_checkout(&dir);
    let (mut app, db) = common::app_with_db();
    let session = db
        .create_session("test-model", dir.to_str().unwrap())
        .await
        .unwrap();
    db.create_project("checkout", dir.to_str().unwrap())
        .await
        .unwrap();
    db.start_run(
        "checkout-run",
        &session.id,
        None,
        Some("query"),
        "test-model",
    )
    .await
    .unwrap();
    let check = || {
        let data = serde_json::json!({
            "runId":"checkout-run",
            "checks":[{"kind":"custom","command":"test -s README.md","timeout_ms":5000}]
        });
        local_with_headers(
            "/api/verify/run-checks",
            Method::POST,
            Some(data.to_string()),
            &[("x-session-id", &session.id)],
        )
    };
    let (status, _, body) = call(&mut app, check()).await;
    assert_eq!(status, StatusCode::OK, "{}", String::from_utf8_lossy(&body));
    let view = json_body(&body);
    let first = &view["evidence"];
    let baseline = &first["items"][0]["meta"]["baseline"];
    assert_eq!(baseline["scope"], "worktree", "{view}");
    assert_eq!(baseline["tracked"], 1);
    assert_eq!(
        first["items"][0]["meta"]["workingDirectory"],
        dir.canonicalize().unwrap().to_str().unwrap()
    );
    let current = current_workbench(&session.id);
    let summary = json_body(&call(&mut app, current).await.2);
    let safe = &summary["verification"]["evidence"][0];
    assert!(
        safe["baseline"]
            .as_str()
            .unwrap()
            .contains(&baseline["head"].as_str().unwrap()[..12])
    );
    assert!(safe.get("workingDirectory").is_none());
    assert_eq!(first["verdict"], "verified");
    let id = first["bundleId"].as_str().unwrap();
    let read = || {
        local_with_headers(
            &format!("/api/evidence/{id}"),
            Method::GET,
            None,
            &[("x-session-id", &session.id)],
        )
    };
    assert_eq!(
        json_body(&call(&mut app, read()).await.2)["verdict"],
        "verified"
    );
    std::fs::write(dir.join("README.md"), "").unwrap();
    assert_eq!(
        json_body(&call(&mut app, read()).await.2)["verdict"],
        "stale"
    );
    let failed = json_body(&call(&mut app, check()).await.2);
    assert_eq!(failed["evidence"]["verdict"], "failed", "{failed}");
    checkout_git(&dir, &["add", "README.md"]);
    let staged = json_body(&call(&mut app, check()).await.2);
    assert_ne!(
        staged["evidence"]["items"][0]["meta"]["baseline"]["sha256"],
        failed["evidence"]["items"][0]["meta"]["baseline"]["sha256"]
    );
    std::fs::write(dir.join("new.rs"), "fn main() {}").unwrap();
    let view = json_body(&call(&mut app, current_workbench(&session.id)).await.2);
    assert_eq!(view["verification"]["overallStatus"], "STALE", "{view}");
    assert_eq!(
        db.find_evidence_bundle(id).await.unwrap().unwrap().verdict,
        "verified"
    );
    std::fs::remove_dir_all(dir).unwrap();
}

fn checkout_git(dir: &std::path::Path, args: &[&str]) {
    let output = std::process::Command::new("git")
        .current_dir(dir)
        .args([
            "-c",
            "core.hooksPath=/dev/null",
            "-c",
            "core.fsmonitor=false",
        ])
        .args(args)
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
}

fn seed_checkout(dir: &std::path::Path) {
    // Borrow an existing immutable HEAD. Only this disposable index is written.
    let source = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../..")
        .canonicalize()
        .unwrap();
    checkout_git(
        dir,
        &[
            "clone",
            "--shared",
            "--no-checkout",
            source.to_str().unwrap(),
            ".",
        ],
    );
    checkout_git(dir, &["checkout", "HEAD", "--", "README.md"]);
}

fn current_workbench(session: &str) -> axum::http::Request<axum::body::Body> {
    local_with_headers(
        &format!("/api/sessions/{session}/workbench/current"),
        Method::GET,
        None,
        &[("x-session-id", session)],
    )
}
