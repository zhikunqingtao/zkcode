//! 会话域 8 端点 handler（U2；路由注册见 `routes`）。
//!
//! 分层：handler（本模块，参数校验/映射/信封）→ zk-db Repository（语义）。
//! 响应形状权威：`docs/baseline/samples/` 会话域样例逐键对齐；samples 为空
//! 列表的部分（messages 元素 / compact / markdown export）以旧仓库
//! `SessionController.java` 源码为准（见完成报告依据表）。

use std::collections::HashMap;

use axum::Json;
use axum::body::{Body, Bytes};
use axum::extract::{Path, Query, State};
use axum::http::{StatusCode, header};
use axum::response::Response;
use serde_json::Value;
use zk_authz::model::PermissionMode;
use zk_db::SessionDetail;
use zk_db::model::SessionPage;

use crate::api::dto::{
    CompactResponse, CreateSessionRequest, CreateSessionResponse, DeleteSessionResponse,
    MessageListResponse, ResumeSessionResponse,
};
use crate::api::mapping;
use crate::error::ApiError;
use crate::iso::format_rfc3339_micros;
use crate::state::AppState;

/// `GET /api/sessions` 与 messages 端点的 `limit` 缺省值（旧 `@RequestParam
/// defaultValue`：会话列表 20、消息列表 50）。
const SESSIONS_DEFAULT_LIMIT: u32 = 20;
const MESSAGES_DEFAULT_LIMIT: u32 = 50;

/// `POST /api/sessions`——空体/全可选体，`workingDirectory` 非空拒绝（旧设计）；
/// `projectId` 非空时解析项目 workspace 为会话工作目录（2.1）。
#[utoipa::path(
    post,
    path = "/api/sessions",
    tag = "sessions",
    responses(
        (status = 201, description = "创建成功（POST_api-sessions.json 样例形状）"),
        (status = 400, description = "体非法、模型/workingDirectory/permissionMode 非法"),
        (status = 404, description = "projectId 未知（PROJECT_NOT_FOUND）")
    )
)]
pub(crate) async fn create_session(
    State(state): State<AppState>,
    body: Bytes,
) -> Result<(StatusCode, Json<CreateSessionResponse>), ApiError> {
    let request = parse_create_session_request(&body)?;
    let model = resolve_new_session_model(
        &state,
        request.as_ref().and_then(|req| req.model.as_deref()),
    )
    .await?;
    // 新建会话默认授予完全访问权限（免首轮逐次工具确认）；请求显式携带
    // permissionMode 时以请求为准，非法值按 query 端同规则 400。
    let permission_mode = request
        .as_ref()
        .and_then(|req| req.permission_mode.as_deref())
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map_or(Some(PermissionMode::AutoApprove), PermissionMode::parse)
        .ok_or_else(|| {
            ApiError::validation_with_code(
                "INVALID_PERMISSION_MODE",
                "Session permissionMode is invalid",
            )
        })?;
    // working_dir 解析（旧 `resolveWorkspace(projectId)`）：projectId 非空
    // → 查库 + 存量绑定复核（未知 404）；缺省 → 服务器进程当前目录
    // （Phase 1 行为不变，旧 `${user.dir}` 等价）。
    let project_id = request
        .as_ref()
        .and_then(|req| req.project_id.as_deref())
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(str::to_owned);
    let working_dir = if let Some(project_id) = project_id {
        let record = state.db.get_project(&project_id).await?.ok_or_else(|| {
            crate::workspace::failure(
                StatusCode::NOT_FOUND,
                "PROJECT_NOT_FOUND",
                &format!("Project with id '{project_id}' was not found"),
            )
        })?;
        let config = state.config.clone();
        tokio::task::spawn_blocking(move || {
            crate::workspace::require_current_binding(&config, &record.workspace_root)
        })
        .await
        .map_err(|err| {
            tracing::error!(error = %err, "workspace binding task failed");
            ApiError::internal()
        })??
        .to_string_lossy()
        .into_owned()
    } else {
        std::env::current_dir().map_or_else(
            |_| ".".to_owned(),
            |path| path.to_string_lossy().into_owned(),
        )
    };
    let summary = state
        .db
        .create_session_with_permission(
            &uuid::Uuid::new_v4().to_string(),
            &model,
            &working_dir,
            Some(permission_mode.as_str()),
        )
        .await?;
    // Permission was stored with creation. Persistent sessions must read that
    // authoritative value; only genuinely ephemeral verifier sessions use overrides.
    // SessionStart runs at the first durable conversation Root, where cancellation,
    // the total deadline and physical resource ownership exist (also for WS users).
    Ok((
        StatusCode::CREATED,
        Json(CreateSessionResponse {
            // 先借用后移动：web_socket_url/created_at 在 session_id move 前求值。
            web_socket_url: ws_url(&summary.id),
            created_at: format_rfc3339_micros(summary.created_at),
            session_id: summary.id,
            model,
            permission_mode: permission_mode.as_str().to_owned(),
        }),
    ))
}

fn parse_create_session_request(body: &[u8]) -> Result<Option<CreateSessionRequest>, ApiError> {
    let request = if body.is_empty() {
        None
    } else {
        Some(
            serde_json::from_slice::<CreateSessionRequest>(body)
                .map_err(|_| ApiError::invalid_request_body())?,
        )
    };
    if let Some(req) = &request {
        let rejected = req
            .working_directory
            .as_deref()
            .is_some_and(|value| !value.trim().is_empty());
        if rejected {
            return Err(ApiError::validation_with_code(
                "SESSION_WORKING_DIRECTORY_UNSUPPORTED",
                "Use projectId instead of workingDirectory",
            ));
        }
    }
    Ok(request)
}

/// Saved defaults affect only new sessions; selecting a current-session model never writes them.
pub(super) async fn resolve_new_session_model(
    state: &AppState,
    requested: Option<&str>,
) -> Result<String, ApiError> {
    match requested.map(str::trim).filter(|value| !value.is_empty()) {
        None | Some("default" | "inherit") => {
            Ok(super::config::load_user_config(state).await?.default_model)
        }
        explicit => resolve_model(state, explicit),
    }
}

pub(super) fn resolve_model(state: &AppState, requested: Option<&str>) -> Result<String, ApiError> {
    let providers = state.providers.load();
    let requested = requested.map(str::trim).filter(|model| !model.is_empty());
    let resolved = match requested {
        None | Some("default" | "inherit") => providers.effective_default_model(),
        Some(model) => providers.resolve_model_alias(model),
    };
    if !providers.supports_model(resolved) {
        return Err(ApiError::validation_with_code(
            "INVALID_MODEL",
            &format!("Unsupported model: {}", requested.unwrap_or_default()),
        ));
    }
    Ok(resolved.to_owned())
}

/// 以 compare-and-set 恢复已下线模型；并发模型选择获胜时采用其最新值。
pub(crate) async fn recover_retired_session_model(
    state: &AppState,
    detail: &mut SessionDetail,
) -> Result<(), ApiError> {
    let replacement = {
        let providers = state.providers.load();
        let resolved = providers.resolve_model_alias(&detail.model);
        if providers.supports_model(resolved) {
            (resolved != detail.model).then(|| resolved.to_owned())
        } else {
            Some(providers.effective_default_model().to_owned())
        }
    };
    let Some(replacement) = replacement else {
        return Ok(());
    };
    let previous = detail.model.clone();
    if state
        .db
        .update_session_model_if_current(&detail.session_id, &previous, &replacement)
        .await?
    {
        detail.model = replacement;
        return Ok(());
    }

    let current = state
        .db
        .get_session(&detail.session_id)
        .await?
        .ok_or_else(|| ApiError::session_not_found(&detail.session_id))?;
    if state.providers.load().supports_model(&current.model) {
        *detail = current;
        return Ok(());
    }
    tracing::error!(
        session_id = %detail.session_id,
        model = %current.model,
        "session model recovery compare-and-set lost without a valid replacement"
    );
    Err(ApiError::internal())
}

/// WebSocket 通道 URL（Phase 1 骨架值，S8 接线真实端点）。
fn ws_url(session_id: &str) -> String {
    format!("/ws/session/{session_id}")
}

/// `GET /api/sessions`——游标分页（`Base64("updated_at|id")`）。
#[utoipa::path(
    get,
    path = "/api/sessions",
    tag = "sessions",
    params(
        ("limit" = Option<u32>, Query, description = "页大小（缺省 20）"),
        ("cursor" = Option<String>, Query, description = "分页游标")
    ),
    responses((status = 200, description = "会话摘要页（GET_api-sessions.json 样例形状）"))
)]
pub(crate) async fn list_sessions(
    State(state): State<AppState>,
    Query(query): Query<HashMap<String, String>>,
) -> Result<Json<SessionPage>, ApiError> {
    let limit = parse_limit(
        query.get("limit").map(String::as_str),
        SESSIONS_DEFAULT_LIMIT,
    )?;
    let page = state
        .db
        .search_sessions(
            query.get("cursor").map(String::as_str),
            limit,
            query
                .get("q")
                .or_else(|| query.get("query"))
                .map_or("", String::as_str),
        )
        .await?;
    Ok(Json(page))
}

/// `GET /api/sessions/{id}`——详情（null 剥离出口）。
#[utoipa::path(
    get,
    path = "/api/sessions/{id}",
    tag = "sessions",
    params(("id" = String, Path, description = "会话 ID")),
    responses(
        (status = 200, description = "会话详情（GET_api-sessions-id.json 样例形状）"),
        (status = 404, description = "SESSION_NOT_FOUND")
    )
)]
pub(crate) async fn get_session_detail(
    State(state): State<AppState>,
    Path(session_id): Path<String>,
) -> Result<Json<Value>, ApiError> {
    let detail = load_session(&state, &session_id, true).await?;
    Ok(Json(mapping::detail_to_value(&detail)))
}

/// `DELETE /api/sessions/{id}`——幂等删除（不存在亦 success）。
#[utoipa::path(
    delete,
    path = "/api/sessions/{id}",
    tag = "sessions",
    params(("id" = String, Path, description = "会话 ID")),
    responses((status = 200, description = "恒 `{\"success\":true}`（幂等）"))
)]
pub(crate) async fn delete_session(
    State(state): State<AppState>,
    Path(session_id): Path<String>,
) -> Result<Json<DeleteSessionResponse>, ApiError> {
    super::session_hooks::execute(state, session_id, super::session_hooks::Operation::Delete)
        .await?;
    Ok(Json(DeleteSessionResponse { success: true }))
}

/// `POST /api/sessions/{id}/resume`——加载详情 + 恢复负载（旧 `resumeSession`
/// = `loadSession` 的 REST 面）。
#[utoipa::path(
    post,
    path = "/api/sessions/{id}/resume",
    tag = "sessions",
    params(("id" = String, Path, description = "会话 ID")),
    responses(
        (status = 200, description = "恢复负载（POST_api-sessions-id-resume.json 样例形状）"),
        (status = 404, description = "SESSION_NOT_FOUND")
    )
)]
pub(crate) async fn resume_session(
    State(state): State<AppState>,
    Path(session_id): Path<String>,
) -> Result<Json<ResumeSessionResponse>, ApiError> {
    require_durable_conversation(&state, &session_id).await?;
    let detail = load_session(&state, &session_id, true).await?;
    Ok(Json(ResumeSessionResponse {
        session_id: detail.session_id.clone(),
        web_socket_url: ws_url(&detail.session_id),
        messages: mapping::api_messages(&detail.messages),
    }))
}

/// `POST /api/sessions/{id}/compact`——确定性压缩 + 落 `summary` 位。
#[utoipa::path(
    post,
    path = "/api/sessions/{id}/compact",
    tag = "sessions",
    params(("id" = String, Path, description = "会话 ID")),
    responses(
        (status = 200, description = "压缩结果（success/tokensBefore/tokensAfter）"),
        (status = 404, description = "SESSION_NOT_FOUND")
    )
)]
pub(crate) async fn compact_session(
    State(state): State<AppState>,
    Path(session_id): Path<String>,
) -> Result<Json<CompactResponse>, ApiError> {
    match super::session_hooks::execute(state, session_id, super::session_hooks::Operation::Compact)
        .await?
    {
        super::session_hooks::Response::Compacted(result) => Ok(Json(result)),
        super::session_hooks::Response::Deleted => Err(ApiError::internal()),
    }
}

/// `POST /api/sessions/{id}/export`——JSON（独立序列化语义）或 markdown。
#[utoipa::path(
    post,
    path = "/api/sessions/{id}/export",
    tag = "sessions",
    params(
        ("id" = String, Path, description = "会话 ID"),
        ("format" = Option<String>, Query, description = "json（缺省）或 markdown/md")
    ),
    responses(
        (status = 200, description = "附件下载（application/json 或 text/plain）"),
        (status = 404, description = "SESSION_NOT_FOUND")
    )
)]
pub(crate) async fn export_session(
    State(state): State<AppState>,
    Path(session_id): Path<String>,
    Query(query): Query<HashMap<String, String>>,
) -> Result<Response, ApiError> {
    require_durable_conversation(&state, &session_id).await?;
    let detail = load_session(&state, &session_id, false).await?;
    let format = query
        .get("format")
        .map(String::as_str)
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .unwrap_or("json");
    let (content_type, filename, payload) = if format == "markdown" || format == "md" {
        // 旧 `MediaType.TEXT_PLAIN`（Spring 实发 `text/plain;charset=UTF-8`）。
        (
            "text/plain; charset=utf-8",
            format!("session-{session_id}.md"),
            mapping::export_markdown(&detail),
        )
    } else {
        let pretty =
            serde_json::to_string_pretty(&mapping::export_to_value(&detail)).map_err(|err| {
                tracing::error!(error = %err, "export serialization failed");
                ApiError::internal()
            })?;
        (
            "application/json",
            format!("session-{session_id}.json"),
            pretty,
        )
    };
    let response = Response::builder()
        .status(StatusCode::OK)
        .header(header::CONTENT_TYPE, content_type)
        .header(
            header::CONTENT_DISPOSITION,
            format!("attachment; filename=\"{filename}\""),
        )
        .body(Body::from(payload))
        .map_err(|err| {
            tracing::error!(error = %err, "export response build failed");
            ApiError::internal()
        })?;
    Ok(response)
}

/// `GET /api/sessions/{id}/messages`——P0 索引游标分页。
#[utoipa::path(
    get,
    path = "/api/sessions/{id}/messages",
    tag = "sessions",
    params(
        ("id" = String, Path, description = "会话 ID"),
        ("limit" = Option<u32>, Query, description = "页大小（缺省 50）"),
        ("cursor" = Option<String>, Query, description = "分页游标")
    ),
    responses(
        (status = 200, description = "消息页（messages/hasMore/nextCursor?）"),
        (status = 404, description = "SESSION_NOT_FOUND")
    )
)]
pub(crate) async fn list_session_messages(
    State(state): State<AppState>,
    Path(session_id): Path<String>,
    Query(query): Query<HashMap<String, String>>,
) -> Result<Json<MessageListResponse>, ApiError> {
    let limit = parse_limit(
        query.get("limit").map(String::as_str),
        MESSAGES_DEFAULT_LIMIT,
    )?;
    let page = state
        .db
        .list_messages_for_display(&session_id, query.get("cursor").map(String::as_str), limit)
        .await?
        .ok_or_else(|| ApiError::session_not_found(&session_id))?;
    Ok(Json(MessageListResponse {
        messages: mapping::api_messages(&page.messages),
        has_more: page.has_more,
        next_cursor: page.next_cursor,
    }))
}

/// Enforce retention before decoding content, including after its RAM lease ends.
/// Live detail/messages reads remain legal while an ephemeral scope is active.
async fn require_durable_conversation(state: &AppState, session_id: &str) -> Result<(), ApiError> {
    if state.db.session_retention(session_id).await? == zk_db::content::ContentRetention::Ephemeral
    {
        return Err(ApiError::validation_with_code(
            "EPHEMERAL_OPERATION_UNSUPPORTED",
            "Temporary conversations cannot be exported or resumed",
        ));
    }
    Ok(())
}

/// 详情加载 + 404 映射（detail / resume / compact / export 共用）。
async fn load_session(
    state: &AppState,
    session_id: &str,
    display: bool,
) -> Result<zk_db::model::SessionDetail, ApiError> {
    if state.db.is_merge_billing_session(session_id).await? {
        return Err(ApiError::session_not_found(session_id));
    }
    let detail = if display {
        state.db.get_session_for_display(session_id).await?
    } else {
        state.db.get_session(session_id).await?
    };
    detail.ok_or_else(|| ApiError::session_not_found(session_id))
}

/// UI projections are scoped separately from the canonical conversation body.
#[utoipa::path(
    get, path = "/api/sessions/{id}/tool-presentations", tag = "sessions",
    params(("id" = String, Path), ("X-Session-Id" = String, Header), ("after" = Option<i64>, Query)),
    responses((status = 200, description = "Scoped presentation page"), (status = 400, description = "Invalid cursor"), (status = 404, description = "Session not accessible"))
)]
pub(crate) async fn tool_presentations(
    State(state): State<AppState>,
    Path(session_id): Path<String>,
    headers: axum::http::HeaderMap,
    Query(query): Query<HashMap<String, String>>,
) -> Result<Json<Value>, ApiError> {
    let asserted = crate::session_access::require_session_header(&headers)?;
    if !crate::session_access::can_access_session(&state, &session_id, &asserted).await? {
        return Err(ApiError::session_not_found(&session_id));
    }
    let after = query
        .get("after")
        .map_or(Ok(0), |value| value.parse::<i64>())
        .map_err(|_| ApiError::validation("Invalid presentation cursor"))?;
    if after < 0 {
        return Err(ApiError::validation("Invalid presentation cursor"));
    }
    let records = state.db.hook_presentations(&session_id, after, 200).await?;
    let next = (records.len() == 200)
        .then(|| records.last().map(|record| record.sequence))
        .flatten();
    Ok(Json(
        serde_json::json!({"presentations":records,"nextCursor":next}),
    ))
}

/// limit 解析：缺省/空白取默认；非法或 0 → 400 `INVALID_REQUEST`。
fn parse_limit(raw: Option<&str>, default: u32) -> Result<u32, ApiError> {
    match raw.map(str::trim).filter(|value| !value.is_empty()) {
        None => Ok(default),
        Some(value) => value.parse::<u32>().map_err(|_| {
            ApiError::validation(format!("limit must be a positive integer, got {value:?}"))
        }),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;

    use futures::stream::BoxStream;
    use tokio_util::sync::CancellationToken;
    use zk_llm::{ChatProvider, ChatRequest, ProviderError, ProviderEvent, ProviderRegistry};

    struct StubProvider;

    impl ChatProvider for StubProvider {
        fn provider_name(&self) -> &'static str {
            "stub"
        }

        fn chat_stream(
            &self,
            _request: ChatRequest,
            _cancel: CancellationToken,
        ) -> Result<BoxStream<'static, ProviderEvent>, ProviderError> {
            Ok(Box::pin(futures::stream::empty()))
        }
    }

    fn state_with_models(models: Vec<String>, default_model: &str) -> AppState {
        let mut providers = ProviderRegistry::new();
        providers.register("stub", Arc::new(StubProvider), models);
        AppState::for_tests().with_providers(providers.with_default_model(default_model))
    }

    #[test]
    fn limit_parsing_defaults_and_errors() {
        assert_eq!(parse_limit(None, 20).ok(), Some(20));
        assert_eq!(parse_limit(Some("  "), 50).ok(), Some(50));
        assert_eq!(parse_limit(Some(" 7 "), 20).ok(), Some(7));
        assert!(parse_limit(Some("abc"), 20).is_err());
        // 旧系统 limit 为裸 int 透传：0 → `LIMIT 0` 空页 200（非 400）。
        assert_eq!(parse_limit(Some("0"), 20).ok(), Some(0));
        // 负值在旧系统滑入 `LIMIT -1`（无上限）等未定义行为，Phase 1 收紧为 400。
        assert!(parse_limit(Some("-3"), 20).is_err());
    }

    #[test]
    fn ws_url_shape() {
        assert_eq!(ws_url("abc"), "/ws/session/abc");
    }

    #[tokio::test]
    async fn unsupported_model_is_rejected_with_stable_code() {
        let state = state_with_models(vec!["current-model".into()], "current-model");
        let error = create_session(
            State(state),
            Bytes::from(serde_json::json!({"model": "retired-model"}).to_string()),
        )
        .await
        .expect_err("unknown model must be rejected");

        assert_eq!(error.status, StatusCode::BAD_REQUEST);
        assert_eq!(error.code, "INVALID_MODEL");
    }

    #[tokio::test]
    async fn omitted_model_uses_effective_registered_default() {
        let state = state_with_models(vec!["current-model".into()], "retired-model");
        let (_, Json(response)) = create_session(State(state), Bytes::new())
            .await
            .expect("create session");

        assert_eq!(response.model, "current-model");
    }

    #[tokio::test]
    async fn default_alias_uses_effective_registered_default() {
        let state = state_with_models(vec!["current-model".into()], "retired-model");
        let (_, Json(response)) = create_session(
            State(state),
            Bytes::from(serde_json::json!({"model": "default"}).to_string()),
        )
        .await
        .expect("create session");

        assert_eq!(response.model, "current-model");
    }

    #[tokio::test]
    async fn phase_one_empty_catalog_accepts_custom_model() {
        let state = state_with_models(Vec::new(), "company/default-model");
        let (_, Json(response)) = create_session(
            State(state),
            Bytes::from(serde_json::json!({"model": "company/custom-model"}).to_string()),
        )
        .await
        .expect("custom Phase 1 model");

        assert_eq!(response.model, "company/custom-model");
    }
}
