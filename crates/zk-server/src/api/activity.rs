//! Session history and review annotations. Both WebSocket and REST read the same projection.

use axum::Json;
use axum::extract::{Path as AxumPath, Query, State};
use axum::http::HeaderMap;
use serde_json::{Value, json};
use std::collections::HashMap;

use crate::api::http_params::parse_spring_int;
use crate::error::ApiError;
use crate::session_access::check_session_assertion;
use crate::state::AppState;

/// 旧 `ActivityController.MAX_LIMIT`。
const MAX_LIMIT: i32 = 100;

#[derive(serde::Deserialize)]
#[serde(rename_all = "lowercase")]
pub(crate) enum ActivityDecision {
    Approved,
    Rejected,
}

#[derive(serde::Deserialize)]
pub(crate) struct ActivityDecisionRequest {
    decision: ActivityDecision,
}

/// Records a UI review decision; never grants tool or Git authorization.
pub(crate) async fn update_decision(
    State(state): State<AppState>,
    AxumPath((session_id, activity_id)): AxumPath<(String, String)>,
    headers: HeaderMap,
    request: Result<Json<ActivityDecisionRequest>, axum::extract::rejection::JsonRejection>,
) -> Result<Json<Value>, ApiError> {
    check_session_assertion(&state, &headers, Some(&session_id)).await?;
    let Json(request) = request.map_err(|_| {
        ApiError::validation_with_code(
            "ACTIVITY_DECISION_INVALID",
            "decision must be approved or rejected",
        )
    })?;
    let decision = match request.decision {
        ActivityDecision::Approved => "approved",
        ActivityDecision::Rejected => "rejected",
    };
    let result =
        json!({"success":true,"id":activity_id,"sessionId":session_id,"decision":decision});
    let changed = state
        .db
        .review_activity(session_id, activity_id, decision)
        .await?;
    if !changed {
        return Err(ApiError::not_found(
            "ACTIVITY_NOT_FOUND",
            "Activity not found in this session",
        ));
    }
    Ok(Json(result))
}

/// `GET /api/sessions/{sessionId}/activities`——会话活动分页（旧 `getActivities`）。
#[utoipa::path(
    get,
    path = "/api/sessions/{sessionId}/activities",
    tag = "sessions",
    params(("sessionId" = String, Path, description = "会话 ID")),
    responses(
        (status = 200, description = "{activities:[{...}], hasMore:bool, total:number}")
    )
)]
pub(crate) async fn get_activities(
    State(state): State<AppState>,
    AxumPath(session_id): AxumPath<String>,
    headers: HeaderMap,
    Query(query): Query<HashMap<String, String>>,
) -> Result<Json<Value>, ApiError> {
    check_session_assertion(&state, &headers, Some(&session_id)).await?;
    let mut offset = parse_spring_int(query.get("offset").map(String::as_str), 0)?;
    let mut limit = parse_spring_int(query.get("limit").map(String::as_str), 50)?;
    // 旧参数校验：`if (offset < 0) offset = 0; if (limit <= 0 || limit > 100) limit = 50;`。
    if offset < 0 {
        offset = 0;
    }
    if limit <= 0 || limit > MAX_LIMIT {
        limit = 50;
    }

    let before = query.get("before").cloned();
    if before.is_some() && offset != 0 {
        return Err(ApiError::validation("Cannot combine before with offset"));
    }
    let page = state
        .db
        .session_activity_page(&session_id, before, i64::from(offset), i64::from(limit))
        .await?;
    Ok(Json(json!(page)))
}
