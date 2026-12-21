//! Durable request/result workbench and acceptance-criteria endpoints.

mod delivery;
mod summary;
use delivery::{Inspection, delivery_view};
use std::path::Path as FsPath;
use summary::structured_summary;

use axum::Json;
use axum::extract::{Path, Query, State};
use axum::http::{HeaderMap, StatusCode};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use zk_db::model::{MessageRecord, StoredBlock};
use zk_db::{
    ArtifactManifestRecord, PreviousWorkbenchDelivery, ResearchProjection, SessionSummary,
    VerificationKind, WorkbenchEvidence, WorkbenchRecord,
};

use crate::error::ApiError;
use crate::session_access::{accessible_run, can_access_session, require_session_header};
use crate::state::AppState;

/// Read a root-run workbench after run object authorization.
pub(crate) async fn get_workbench(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(run_id): Path<String>,
) -> Result<Json<Value>, ApiError> {
    let asserted = require_session_header(&headers)?;
    let run = accessible_run(&state, &run_id, &asserted)
        .await?
        .ok_or_else(|| ApiError::not_found("RUN_NOT_FOUND", "Run not found"))?;
    let workbench = state
        .db
        .find_workbench(&run_id)
        .await?
        .ok_or_else(|| ApiError::not_found("WORKBENCH_NOT_FOUND", "Run workbench not found"))?;
    let research = state
        .db
        .find_research_projection_by_root_run(&run_id, &asserted)
        .await?
        .unwrap_or_else(|| ResearchProjection {
            root_task_id: run.task_id,
            ..ResearchProjection::default()
        });
    Ok(Json(json!({
        "binding": workbench.binding,
        "criteria": workbench.criteria,
        "research": research,
    })))
}

/// Read the latest root-run workbench for an authorized session.
pub(crate) async fn get_current_workbench(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(session_id): Path<String>,
) -> Result<Json<Value>, ApiError> {
    let asserted = require_session_header(&headers)?;
    if !can_access_session(&state, &session_id, &asserted).await? {
        return Err(ApiError {
            status: StatusCode::FORBIDDEN,
            code: "SESSION_ACCESS_DENIED".into(),
            message: "Session access denied".into(),
        });
    }
    let mut projection = state
        .db
        .find_current_workbench_projection(&session_id)
        .await?
        .ok_or_else(|| ApiError::session_not_found(&session_id))?;
    let mut bundles = Vec::with_capacity(projection.evidence.len());
    for record in &mut projection.evidence {
        bundles.push(&mut record.bundle);
    }
    super::verify_baseline::recheck(&state.db, bundles).await?;
    let read_only = headers.contains_key("x-forwarded-host");
    tokio::task::spawn_blocking(move || {
        let mut view = current_view(&projection);
        view["verification"]["readOnly"] = read_only.into();
        view
    })
    .await
    .map(Json)
    .map_err(|_| ApiError::internal())
}

// Read only after the authorization and database snapshot have completed.
fn current_view(projection: &zk_db::CurrentWorkbenchProjection) -> Value {
    let Some(root) = projection.root_run.as_ref() else {
        return empty_projection();
    };
    let persisted = projection.workbench.as_ref();
    let correlation = if persisted.is_some() {
        "EXACT"
    } else {
        "UNBOUND"
    };
    let request = projection.request_message.as_ref().map(message_view);
    let result = projection.result_message.as_ref().map(message_view);
    let mut inspection = Inspection::new();
    let delivery = delivery_view(&projection.manifests, &mut inspection, false);
    let verification = verification_view(projection, root, &delivery);
    let failure = if root.is_terminal() && root.status != "completed" {
        Some(json!({
            "status": root.status,
            "reason": root.error_summary.as_deref()
                .or(root.abort_reason.as_deref())
                .or(root.waiting_reason.as_deref())
                .or(root.exit_reason.as_deref()),
        }))
    } else {
        None
    };
    let previous_delivery = projection
        .previous_deliveries
        .iter()
        .find_map(|previous| previous_delivery_view(previous, &mut inspection));
    let request_id = projection
        .request_message
        .as_ref()
        .map(|message| message.id.as_str());
    let result_id = projection
        .result_message
        .as_ref()
        .map(|message| message.id.as_str());
    let result_text = result.as_ref().and_then(|value| value["text"].as_str());
    json!({
        "correlationMode": correlation,
        "requestMessageId": request_id,
        "resultMessageId": result_id,
        "rootTask": projection.root_task,
        "taskTree": projection.task_tree,
        "rootRun": root,
        "runTree": projection.run_tree,
        "usage": projection.usage,
        "eventHighWater": projection.event_high_water,
        "activeTools": projection.active_tools,
        "request": request,
        "result": result,
        "structuredSummary": structured_summary(result_text),
        "delivery": delivery,
        "verification": verification,
        "pendingActionCount": projection.pending_actions.len(),
        "pendingActions": projection.pending_actions,
        "activities": projection.activities,
        "activityCount": projection.activity_count,
        "research": projection.research,
        "previousAvailableDelivery": previous_delivery,
        "currentFailure": failure,
    })
}

fn previous_delivery_view(
    previous: &PreviousWorkbenchDelivery,
    inspection: &mut Inspection,
) -> Option<Value> {
    let delivery = delivery_view(&previous.manifests, inspection, true);
    if delivery["totalFiles"] == 0 {
        return None;
    }
    Some(json!({
        "rootRunId": previous.root_run.id,
        "finishedAt": previous.root_run.finished_at,
        "result": previous.result_message.as_ref().map(message_view),
        "delivery": delivery,
    }))
}

fn empty_projection() -> Value {
    json!({
        "correlationMode": "EMPTY",
        "requestMessageId": null,
        "resultMessageId": null,
        "rootTask": null,
        "taskTree": [],
        "rootRun": null,
        "runTree": [],
        "usage": {
            "inputTokens": 0, "outputTokens": 0, "cacheReadTokens": 0,
            "cacheCreateTokens": 0, "costNanosUsd": 0, "complete": true
        },
        "eventHighWater": 0,
        "activeTools": [],
        "request": null,
        "result": null,
        "structuredSummary": structured_summary(None),
        "delivery": {"manifests": [], "files": [], "stale": false, "totalFiles": 0, "primaryArtifactPath": null},
        "verification": {
            "businessCriteria": [], "technicalChecks": [], "evidence": [],
            "overallStatus": "NOT_VERIFIED"
        },
        "pendingActionCount": 0,
        "pendingActions": [],
        "activities": [],
        "activityCount": 0,
        "research": {
            "rootTaskId": "", "truncated": false, "captures": [], "sources": [], "findings": [],
            "conflicts": [], "openQuestions": [], "requirementCoverage": []
        },
        "previousAvailableDelivery": null,
        "currentFailure": null,
    })
}

fn message_view(message: &MessageRecord) -> Value {
    let text = message
        .content
        .iter()
        .filter_map(|block| match block {
            StoredBlock::Text { text } => Some(text.as_str()),
            _ => None,
        })
        .collect::<Vec<_>>()
        .join("\n");
    json!({
        "messageId": message.id,
        "text": text,
        "timestamp": crate::iso::format_rfc3339_micros(message.created_at),
    })
}

fn normalize_claim(value: &str) -> String {
    value
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ")
        .to_lowercase()
}

fn criterion_view(
    criterion: &zk_db::AcceptanceCriterionRecord,
    evidence: &[WorkbenchEvidence],
) -> Value {
    if criterion.criterion_id.starts_with("overflow-") {
        return json!({"type":"coverage","text":criterion.source_text,"status":"NOT_VERIFIED"});
    }
    let mut status = "NOT_VERIFIED".to_owned();
    let bundle_id = criterion.evidence_bundle_id.as_deref();
    let mut candidate = None;
    let mut detail = "尚无明确关联的确定性证据";
    if let Some(id) = bundle_id {
        // A persisted decision can become stale after its original evidence is superseded.
        match evidence
            .iter()
            .map(|record| &record.bundle)
            .find(|item| item.bundle_id == id && item.origin.can_verify())
            .map(|e| e.verdict.as_str())
        {
            Some("failed") => {
                status = "FAILED".into();
                detail = "已绑定的证据表明检查失败";
            }
            Some("verified") => {
                status = criterion.status.to_uppercase();
                detail = "已绑定确定性证据";
            }
            Some("stale") | None => {
                status = "STALE".into();
                detail = "已绑定证据失效或不可用";
            }
            _ => {
                if matches!(criterion.status.as_str(), "passed" | "partial") {
                    status = "PARTIAL".into();
                }
                detail = "已绑定证据尚无确定结论";
            }
        }
    } else {
        // A matching claim is a lead, never proof of full coverage. Only accept
        // machine/human observations from this run subtree, newest first.
        let expected = normalize_claim(&criterion.source_text);
        if !expected.is_empty()
            && let Some(item) = evidence.iter().map(|record| &record.bundle).find(|e| {
                e.origin.can_verify()
                    && e.claim
                        .as_ref()
                        .is_some_and(|text| normalize_claim(text) == expected)
            })
        {
            candidate = Some(&item.bundle_id);
            detail = "有描述相符的候选证据，请核对覆盖范围后再绑定";
        }
    }
    json!({"id":criterion.criterion_id,"type":criterion.criterion_type,"text":criterion.source_text,"status":status,"detail":detail,"evidenceBundleId":bundle_id, "candidateEvidenceBundleId":candidate})
}

fn manifest_verdict(manifests: &[ArtifactManifestRecord], stale: bool) -> &'static str {
    if manifests.is_empty() {
        "NOT_VERIFIED"
    } else if manifests.iter().any(|manifest| manifest.state == "failed") {
        "FAILED"
    } else if stale
        || manifests
            .iter()
            .any(|manifest| manifest.state == "unverified")
    {
        "STALE"
    } else if manifests
        .iter()
        .all(|manifest| manifest.state == "verified")
    {
        "PASSED"
    } else {
        "PARTIAL"
    }
}

fn check_verdict(
    evidence: &[WorkbenchEvidence],
    engineering: bool,
    applicable: bool,
) -> &'static str {
    let mut stale = false;
    let mut incomplete = false;
    let mut measured = false;
    for record in evidence {
        let Some(kind) = record.verifier else {
            continue;
        };
        if (kind == VerificationKind::Engineering) != engineering {
            continue;
        }
        let bundle = &record.bundle;
        match bundle.verdict.as_str() {
            "failed" => return "FAILED",
            "stale" => stale = true,
            "verified" => {
                let mut steps = bundle
                    .items
                    .iter()
                    .filter(|item| item.item_type == kind.step())
                    .peekable();
                if steps.peek().is_none() {
                    incomplete = true;
                    continue;
                }
                for item in steps {
                    let valid = item.producer_invocation_id.is_some()
                        && item.meta.as_ref().is_some_and(|meta| {
                            if engineering {
                                matches!(meta["status"].as_str(), Some("pass" | "fail"))
                            } else {
                                meta["ok"].is_boolean()
                                    && item.producer_invocation_id == bundle.producer_invocation_id
                            }
                        });
                    incomplete |= !valid;
                    measured |= valid;
                }
            }
            _ => incomplete = true,
        }
    }
    if stale {
        "STALE"
    } else if !measured {
        if applicable || incomplete {
            "NOT_VERIFIED"
        } else {
            "NOT_APPLICABLE"
        }
    } else if incomplete {
        "PARTIAL"
    } else {
        "PASSED"
    }
}

// This summary is also exposed through the mobile gateway. Full observations,
// command output, recording handles and blob references stay on the detail API.
fn evidence_summary(record: &WorkbenchEvidence) -> Value {
    let bundle = &record.bundle;
    let baseline = if record.verifier == Some(VerificationKind::Engineering) {
        bundle.items.first().and_then(|item| {
            let data = item.meta.as_ref()?.get("baseline")?;
            match data["scope"].as_str()? {
                "worktree" => Some(format!(
                    "本次工作树 HEAD {} · 索引与文件摘要 {} · 已跟踪 {} · 新增 {} · 排除 {}",
                    data["head"].as_str()?.get(..12)?,
                    data["sha256"].as_str()?.get(..12)?,
                    data["tracked"].as_u64()?,
                    data["untracked"].as_u64()?,
                    data["excluded"].as_u64()?
                )),
                "directory" => Some("仅验证命令执行时的工作目录，未建立 Git 基线".to_owned()),
                _ => Some("本次未取得完整工作树基线".to_owned()),
            }
        })
    } else {
        None
    };
    json!({
        "bundleId": bundle.bundle_id, "runId": bundle.run_id,
        "verdict": bundle.verdict, "origin": bundle.origin,
        "kind": super::verify::display_text(&bundle.kind),
        "claim": bundle.claim.as_deref().map(super::verify::display_text),
        "version": record.version, "baseline": baseline,
        "steps": bundle.items.iter().filter(|item| record.verifier.is_some_and(|kind| item.item_type == kind.step()))
            .filter_map(|item| item.summary.as_deref()).map(super::verify::display_text).collect::<Vec<_>>(),
    })
}

fn execution_verdict(
    root: &zk_db::run::RunEnvelopeView,
    projection: &zk_db::CurrentWorkbenchProjection,
) -> (&'static str, String) {
    let tree = &projection.run_tree;
    let failed_children = tree
        .iter()
        .filter(|r| {
            r.parent_run_id.is_some()
                && matches!(r.status.as_str(), "failed" | "interrupted" | "cancelled")
                && !projection.stopped_service_runs.contains(&r.id)
        })
        .count();
    if !root.is_terminal() {
        ("NOT_VERIFIED", "执行尚未结束".to_owned())
    } else if root.status != "completed" {
        (
            "FAILED",
            root.error_summary
                .clone()
                .unwrap_or_else(|| "根任务未成功完成".into()),
        )
    } else if projection
        .root_task
        .as_ref()
        .is_some_and(|t| matches!(t.status.as_db(), "failed" | "cancelled"))
    {
        ("FAILED", "根任务失败或取消".to_owned())
    } else if projection
        .task_tree
        .iter()
        .any(|task| task.status.as_db() == "partial" || !task.status.is_terminal())
    {
        ("PARTIAL", "任务树中仍有部分完成或未结束的任务".to_owned())
    } else if failed_children > 0 {
        (
            "PARTIAL",
            format!("根任务已完成，有 {failed_children} 个子运行失败、中断或取消"),
        )
    } else {
        (
            "PASSED",
            "执行正常结束，交付与验收结果见各项检查".to_owned(),
        )
    }
}

fn technical_checks(
    file_status: &str,
    manifest_status: &str,
    runtime_status: &str,
    engineering_status: &str,
    execution: (&str, String),
) -> [Value; 5] {
    let (outcome, detail) = execution;
    let check = |id: &str, text: &str, status: &str, detail: &str| {
        json!({
            "id": id, "type": "technical", "text": text, "status": status,
            "detail": if status == "NOT_APPLICABLE" { "当前要求不涉及这项检查" } else { detail }, "evidenceBundleId": null
        })
    };
    [
        check(
            "technical-primary-artifact",
            "本轮有可读取的交付文件",
            file_status,
            match file_status {
                "PASSED" => "至少一个文件可读取，内容一致性单独核对",
                "STALE" => "未能复核当前交付文件",
                _ => "本轮没有可列出的交付文件记录",
            },
        ),
        check(
            "technical-manifest-integrity",
            "交付文件与清单一致",
            manifest_status,
            if manifest_status == "STALE" {
                "有文件发生变化、不可读取或超出本次检查上限"
            } else {
                "只统计本轮根任务和子任务的交付清单"
            },
        ),
        check(
            "technical-runtime-verification",
            "页面或程序完成运行时检查",
            runtime_status,
            match runtime_status {
                "FAILED" => "本轮存在明确失败证据",
                "NOT_VERIFIED" => "没有可判定的 Journey 步骤",
                _ => "结果仅覆盖本轮实际检查的步骤",
            },
        ),
        check(
            "technical-engineering-verification",
            "构建或测试等工程检查",
            engineering_status,
            match engineering_status {
                "FAILED" => "本轮工程检查存在失败",
                "NOT_VERIFIED" => "未取得可判定的工程检查结果",
                "STALE" => "工程检查的工作区基线已失效",
                _ => "只覆盖实际执行的命令",
            },
        ),
        check(
            "technical-no-failure-evidence",
            "任务与子运行的执行状态",
            outcome,
            &detail,
        ),
    ]
}

struct RequestedChecks {
    files: bool,
    runtime: bool,
    engineering: bool,
}

fn requested_checks(
    projection: &zk_db::CurrentWorkbenchProjection,
    business: &[Value],
) -> RequestedChecks {
    let request = projection.request_message.as_ref().map(message_view);
    let requirements = std::iter::once(
        request
            .as_ref()
            .and_then(|v| v["text"].as_str())
            .unwrap_or(""),
    )
    .chain(business.iter().filter_map(|v| v["text"].as_str()))
    .collect::<Vec<_>>()
    .join("\n")
    .to_lowercase();
    let mentions = |terms: &[&str]| terms.iter().any(|term| requirements.contains(term));
    // Only explicit static review / document requests narrow the default set.
    // A later steering requirement or a delivered artifact can expand it again.
    let static_only = mentions(&[
        "只审查",
        "仅审查",
        "只做静态",
        "仅做静态",
        "仅静态",
        "review only",
        "static review only",
    ]);
    let document = mentions(&[
        "生成报告",
        "编写报告",
        "撰写文档",
        "build the report",
        "generate a report",
    ]);
    let runtime_requested = mentions(&[
        "浏览器",
        "页面验证",
        "运行验证",
        "实际运行",
        "实测",
        "接口验证",
        "journey",
        "browser",
        "http",
    ]);
    let engineering_requested =
        mentions(&["构建", "编译", "测试", "test", "compile", "cargo ", "npm "]);
    let needs_files = !static_only
        || mentions(&[
            "交付文件",
            "生成文件",
            "生成报告",
            "生成文档",
            "deliver file",
        ])
        || !projection.manifests.is_empty();
    RequestedChecks {
        files: needs_files,
        runtime: runtime_requested || !(static_only || document),
        engineering: engineering_requested || !(static_only || document),
    }
}

fn verification_view(
    projection: &zk_db::CurrentWorkbenchProjection,
    root: &zk_db::run::RunEnvelopeView,
    delivery: &Value,
) -> Value {
    let evidence = &projection.evidence;
    let business = projection
        .workbench
        .as_ref()
        .map_or_else(Vec::new, |workbench| {
            workbench
                .criteria
                .iter()
                .map(|criterion| criterion_view(criterion, evidence))
                .collect()
        });
    // Reuse the files inspected for this response, including tombstones and the read budget.
    let stale = delivery["stale"] == true;
    let requested = requested_checks(projection, &business);
    let file_status = if !requested.files {
        "NOT_APPLICABLE"
    } else if delivery["totalFiles"].as_u64().is_some_and(|n| n > 0) {
        "PASSED"
    } else if stale {
        "STALE"
    } else {
        "NOT_VERIFIED"
    };
    let manifest_status = if requested.files {
        manifest_verdict(&projection.manifests, stale)
    } else {
        "NOT_APPLICABLE"
    };
    let runtime_status = check_verdict(evidence, false, requested.runtime);
    let engineering_status = check_verdict(evidence, true, requested.engineering);
    let execution = execution_verdict(root, projection);
    let technical = technical_checks(
        file_status,
        manifest_status,
        runtime_status,
        engineering_status,
        execution,
    );
    // Execution and readable files alone cannot verify a user requirement.
    let has_status = |status: &str| {
        business
            .iter()
            .chain(&technical)
            .any(|c| c["status"] == status)
    };
    let overall = if has_status("FAILED") {
        "FAILED"
    } else if has_status("STALE") {
        "STALE"
    } else if !business.is_empty()
        && business
            .iter()
            .chain(&technical)
            .all(|c| c["status"] == "PASSED" || c["status"] == "NOT_APPLICABLE")
    {
        "PASSED"
    } else if business
        .iter()
        .any(|c| c["status"] == "PASSED" || c["status"] == "PARTIAL")
        || matches!(manifest_status, "PASSED" | "PARTIAL")
        || matches!(runtime_status, "PASSED" | "PARTIAL")
        || matches!(engineering_status, "PASSED" | "PARTIAL")
    {
        "PARTIAL"
    } else {
        "NOT_VERIFIED"
    };
    json!({
        "businessCriteria": business,
        "technicalChecks": technical,
        "evidence": evidence.iter().map(evidence_summary).collect::<Vec<_>>(),
        "overallStatus": overall,
    })
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct UpdateWorkbenchRequest {
    criteria: Vec<zk_db::CriterionDecision>,
}

/// Bind explicit evidence-backed acceptance decisions.
pub(crate) async fn update_workbench(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(run_id): Path<String>,
    Json(request): Json<UpdateWorkbenchRequest>,
) -> Result<Json<WorkbenchRecord>, ApiError> {
    let asserted = require_session_header(&headers)?;
    let run = accessible_run(&state, &run_id, &asserted)
        .await?
        .ok_or_else(|| ApiError::not_found("RUN_NOT_FOUND", "Run not found"))?;
    let workbench = state
        .db
        .find_workbench(&run_id)
        .await?
        .ok_or_else(|| ApiError::not_found("WORKBENCH_NOT_FOUND", "Run workbench not found"))?;
    let run_tree = state.db.find_run_tree(&run_id).await?;
    for decision in &request.criteria {
        if !matches!(
            decision.status.as_str(),
            "passed" | "failed" | "partial" | "not_verified"
        ) {
            return Err(ApiError::validation_with_code(
                "ACCEPTANCE_STATUS_INVALID",
                "Acceptance status is invalid",
            ));
        }
        if !workbench
            .criteria
            .iter()
            .any(|criterion| criterion.criterion_id == decision.criterion_id)
        {
            return Err(ApiError::not_found(
                "ACCEPTANCE_CRITERION_NOT_FOUND",
                "Acceptance criterion not found",
            ));
        }
        let mut evidence = state
            .db
            .find_evidence_bundle(&decision.evidence_bundle_id)
            .await?
            .ok_or_else(|| {
                ApiError::not_found("EVIDENCE_NOT_FOUND", "Evidence bundle not found")
            })?;
        if run.parent_run_id.is_some()
            || !run_tree.iter().any(|tree_run| {
                evidence.run_id.as_deref() == Some(tree_run.id.as_str())
                    && tree_run.session_id == evidence.session_id
            })
        {
            return Err(ApiError {
                status: StatusCode::FORBIDDEN,
                code: "EVIDENCE_ACCESS_DENIED".into(),
                message: "Evidence does not belong to this run tree".into(),
            });
        }
        super::verify_baseline::recheck(&state.db, [&mut evidence]).await?;
        if !evidence.supports_decision(&decision.status) {
            return Err(ApiError::validation_with_code(
                "EVIDENCE_VERDICT_MISMATCH",
                "Acceptance status must match deterministic machine or human evidence",
            ));
        }
    }
    Ok(Json(
        state
            .db
            .bind_criterion_evidence(&run_id, request.criteria)
            .await?,
    ))
}

#[derive(Debug, Deserialize, Default)]
pub(crate) struct TaskSearchQuery {
    query: Option<String>,
}

#[derive(Clone, Copy, Debug, Serialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
enum WorkbenchTaskGroup {
    ActionRequired,
    Running,
    Reviewable,
    Other,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
struct WorkbenchTaskItem {
    session_id: String,
    title: String,
    folder_name: String,
    status: WorkbenchTaskGroup,
    updated_at: String,
    pending_count: usize,
    hint: String,
}

#[derive(Debug, Serialize)]
struct WorkbenchTaskGroupView {
    status: WorkbenchTaskGroup,
    label: &'static str,
    tasks: Vec<WorkbenchTaskItem>,
}

#[derive(Debug, Serialize)]
pub(crate) struct WorkbenchTaskListView {
    groups: Vec<WorkbenchTaskGroupView>,
}

/// Search and group the global durable Session task history.
///
/// This endpoint intentionally has no `X-Session-Id`: it is the navigation
/// source used before a session is selected. Object-level authorization still
/// applies when the user opens one of the returned sessions.
pub(crate) async fn search_tasks(
    State(state): State<AppState>,
    Query(query): Query<TaskSearchQuery>,
) -> Result<Json<WorkbenchTaskListView>, ApiError> {
    let needle = query
        .query
        .as_deref()
        .map(str::trim)
        .unwrap_or_default()
        .to_lowercase();
    let sessions = state.db.workbench_task_overviews().await?;
    let mut action_required = Vec::new();
    let mut running = Vec::new();
    let mut reviewable = Vec::new();
    let mut other = Vec::new();

    for overview in sessions {
        let session = overview.session;
        let title = task_title(&session);
        let folder = task_folder(&session.working_directory);
        let haystack = format!(
            "{title} {folder} {}",
            session.goal_preview.as_deref().unwrap_or_default()
        )
        .to_lowercase();
        if !needle.is_empty() && !haystack.contains(&needle) {
            continue;
        }

        let pending_count = overview.pending_count;
        let group = task_group(overview.latest, pending_count, overview.has_result);
        let item = WorkbenchTaskItem {
            session_id: session.id,
            title,
            folder_name: folder,
            status: group,
            updated_at: zk_db::time::format_rfc3339_micros(session.updated_at),
            pending_count,
            hint: task_hint(group, pending_count),
        };
        match group {
            WorkbenchTaskGroup::ActionRequired => action_required.push(item),
            WorkbenchTaskGroup::Running => running.push(item),
            WorkbenchTaskGroup::Reviewable => reviewable.push(item),
            WorkbenchTaskGroup::Other => other.push(item),
        }
    }

    Ok(Json(WorkbenchTaskListView {
        groups: vec![
            WorkbenchTaskGroupView {
                status: WorkbenchTaskGroup::ActionRequired,
                label: "待我处理",
                tasks: action_required,
            },
            WorkbenchTaskGroupView {
                status: WorkbenchTaskGroup::Running,
                label: "进行中",
                tasks: running,
            },
            WorkbenchTaskGroupView {
                status: WorkbenchTaskGroup::Reviewable,
                label: "可查看结果",
                tasks: reviewable,
            },
            WorkbenchTaskGroupView {
                status: WorkbenchTaskGroup::Other,
                label: "其他任务",
                tasks: other,
            },
        ],
    }))
}

fn task_group(
    latest: Option<zk_db::RunStatus>,
    pending_count: usize,
    has_result: bool,
) -> WorkbenchTaskGroup {
    if pending_count > 0 {
        return WorkbenchTaskGroup::ActionRequired;
    }
    match latest {
        Some(status) if !status.is_terminal() => WorkbenchTaskGroup::Running,
        None | Some(zk_db::RunStatus::Completed) if !has_result => WorkbenchTaskGroup::Other,
        _ => WorkbenchTaskGroup::Reviewable,
    }
}

fn task_hint(group: WorkbenchTaskGroup, pending_count: usize) -> String {
    match group {
        WorkbenchTaskGroup::ActionRequired => format!("{pending_count} 项需要处理"),
        WorkbenchTaskGroup::Running => "正在执行".to_owned(),
        WorkbenchTaskGroup::Reviewable => "结果可查看".to_owned(),
        WorkbenchTaskGroup::Other => "尚未开始执行".to_owned(),
    }
}

fn task_title(session: &SessionSummary) -> String {
    if let Some(title) = session
        .title
        .as_ref()
        .filter(|value| !value.trim().is_empty())
    {
        return title.clone();
    }
    if let Some(goal) = session
        .goal_preview
        .as_ref()
        .filter(|value| !value.trim().is_empty())
    {
        return goal.clone();
    }
    let folder = task_folder(&session.working_directory);
    if folder.trim().is_empty() {
        "未命名任务".to_owned()
    } else {
        format!("在 {folder} 中的新任务")
    }
}

fn task_folder(working_directory: &str) -> String {
    if working_directory.trim().is_empty() {
        return "未选择文件夹".to_owned();
    }
    FsPath::new(working_directory).file_name().map_or_else(
        || working_directory.to_owned(),
        |name| name.to_string_lossy().into_owned(),
    )
}
