//! An authorization refusal is not a measured project failure.

mod common;

use axum::http::{Method, StatusCode};
use common::{call, json_body, local_with_headers};
use serde_json::json;

#[tokio::test]
async fn denied_check_remains_distinct_from_machine_failure_and_respects_fail_fast() {
    let (mut app, db) = common::app_with_db();
    let workspace = std::env::temp_dir().join(format!("zk-verify-denial-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(&workspace).unwrap();
    let path = workspace.to_str().unwrap();
    db.create_project("verify-denial", path).await.unwrap();
    for fail_fast in [false, true] {
        let session = db.create_session("fixture", path).await.unwrap();
        let run = uuid::Uuid::new_v4().to_string();
        db.start_run(
            &run,
            &session.id,
            None,
            Some(zk_db::run::AGENT_TYPE_QUERY),
            "fixture",
        )
        .await
        .unwrap();
        // The inert printf literal matches a built-in absolute-deny pattern
        // even if the policy under test were ever accidentally relaxed.
        let request = json!({
            "runId": run,
            "failFast": fail_fast,
            "checks": [
                {"kind":"custom", "command":"printf 'mkfs.placeholder'"},
                {"kind":"custom", "command":"pwd"}
            ]
        });
        let (status, _, body) = call(
            &mut app,
            local_with_headers(
                "/api/verify/run-checks",
                Method::POST,
                Some(request.to_string()),
                &[("X-Session-Id", &session.id)],
            ),
        )
        .await;
        let response = json_body(&body);
        assert_eq!(status, StatusCode::FORBIDDEN, "{response}");
        assert_eq!(response["code"], "VERIFY_ADMISSION_DENIED");
        assert!(!response.to_string().contains("mkfs.placeholder"));
        assert!(!response.to_string().contains(path));
        assert!(db.find_evidence_by_run(&run).await.unwrap().is_empty());
        let history = db
            .session_activity_page(&session.id, None, 0, 50)
            .await
            .unwrap();
        assert_eq!(history.total, if fail_fast { 1 } else { 2 });
        assert!(history.activities.iter().any(
            |item| item["executionStatus"] == "failed" && item.get("evidenceVerdict").is_none()
        ));
        assert_eq!(
            history
                .activities
                .iter()
                .any(|item| item["executionStatus"] == "succeeded"),
            !fail_fast
        );
    }
    std::fs::remove_dir_all(workspace).unwrap();
}
